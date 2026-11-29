/*
 * Parseable Server (C) 2022 - 2025 Parseable, Inc.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 */

//! Sealed staging files whose schema conflicts with each other or with the
//! stream are set aside instead of converted.
//!
//! A conversion group in conflict cannot become a Parquet file the stream's
//! schema describes. Converting it anyway used to panic, or published a file
//! that queries then failed on and staged a schema that could not be
//! uploaded. Nothing here tries to repair such a group: its Arrow files are
//! moved, unchanged, into `quarantine/` under the stream's staging directory,
//! where conversion, upload and start-up recovery never look, and an operator
//! decides what to do with them.

use super::conversion_journal::sync_directory;
use super::*;

/// Directory under a stream's staging directory that holds quarantined files,
/// one subdirectory per quarantined group. Its name does not start with
/// `processing_`, and nothing lists the staging directory recursively, so
/// conversion, upload and start-up recovery do not see its contents.
pub(super) const QUARANTINE_DIR: &str = "quarantine";

/// Why a group of sealed Arrow files cannot be converted: the field in the
/// way and the two types (or the missing nullability) that disagree.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct SchemaConflict {
    pub(super) field: String,
    pub(super) detail: String,
}

impl std::fmt::Display for SchemaConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "field {}: {}", self.field, self.detail)
    }
}

/// Finds what keeps the files of one conversion group from becoming a Parquet
/// file the stream's schema describes, if anything does.
///
/// `files` are the schemas of the group's sealed Arrow files, `merged` their
/// union as conversion computed it, and `stream` the stream's committed
/// schema. The group is in conflict when
///
/// 1. the files cannot be merged: two give one field incompatible types;
/// 2. the merged schema contradicts the stream: a field has a type that cannot
///    merge with the stream's field of that name. This is the case of a single
///    file, or of a chunk of a minute, that agrees with itself only;
/// 3. a file's batches cannot be presented under the merged schema: its column
///    has another type than the merged field (merging widened something
///    inside a nested type, such as a list item's nullability), or the file
///    lacks a field the merged schema does not allow to be null.
///
/// Types are compared the way Arrow merges schemas, so differences a merge
/// absorbs (top-level nullability, a null-typed column, extra struct
/// children) are not conflicts with the stream.
pub(super) fn find_schema_conflict(
    stream: &HashMap<String, Arc<Field>>,
    files: &[Arc<Schema>],
    merged: &Result<Schema, ArrowError>,
) -> Option<SchemaConflict> {
    let merged = match merged {
        Ok(merged) => merged,
        Err(err) => return Some(conflict_between_files(files, err)),
    };

    for field in merged.fields() {
        if let Some(committed) = stream.get(field.name())
            && committed.data_type() != field.data_type()
            && committed.as_ref().clone().try_merge(field).is_err()
        {
            return Some(SchemaConflict {
                field: field.name().clone(),
                detail: format!(
                    "the stream's schema has {}, the staged files have {}",
                    committed.data_type(),
                    field.data_type()
                ),
            });
        }
    }

    for file in files {
        if file.fields() == merged.fields() {
            continue;
        }
        let own: HashMap<&str, &Field> = file
            .fields()
            .iter()
            .rev()
            .map(|field| (field.name().as_str(), field.as_ref()))
            .collect();
        for field in merged.fields() {
            match own.get(field.name().as_str()) {
                Some(own) if own.data_type() != field.data_type() => {
                    return Some(SchemaConflict {
                        field: field.name().clone(),
                        detail: format!(
                            "a staged file has {}, which cannot be read as the merged {}",
                            own.data_type(),
                            field.data_type()
                        ),
                    });
                }
                None if !field.is_nullable() => {
                    return Some(SchemaConflict {
                        field: field.name().clone(),
                        detail: format!(
                            "a staged file has no such column and {} does not allow nulls",
                            field.data_type()
                        ),
                    });
                }
                _ => {}
            }
        }
    }
    None
}

/// Names the field two files disagree on, for a merge Arrow refused.
fn conflict_between_files(files: &[Arc<Schema>], err: &ArrowError) -> SchemaConflict {
    let mut seen: HashMap<&str, Field> = HashMap::new();
    for file in files {
        for field in file.fields() {
            match seen.get_mut(field.name().as_str()) {
                Some(union) => {
                    let before = union.data_type().clone();
                    if union.try_merge(field).is_err() {
                        return SchemaConflict {
                            field: field.name().clone(),
                            detail: format!("staged files have {before} and {}", field.data_type()),
                        };
                    }
                }
                None => {
                    seen.insert(field.name().as_str(), field.as_ref().clone());
                }
            }
        }
    }
    // No single field explains it, such as conflicting schema metadata.
    SchemaConflict {
        field: "(schema)".to_owned(),
        detail: err.to_string(),
    }
}

/// Rows in the complete batches of a sealed Arrow file, for the quarantine
/// metric and log. Zero for a file that cannot be read.
fn sealed_arrow_rows(path: &Path) -> u64 {
    let Ok(reader) = File::open(path).and_then(get_reverse_reader) else {
        return 0;
    };
    reader
        .map_while(Result::ok)
        .map(|batch| batch.num_rows() as u64)
        .sum()
}

impl Stream {
    /// The directory quarantined groups of this stream are moved to.
    pub(super) fn quarantine_dir(&self) -> PathBuf {
        self.data_path.join(QUARANTINE_DIR)
    }

    /// Sets a conversion group in schema conflict aside: moves its sealed
    /// Arrow files, unchanged, from their processing directories into a new
    /// subdirectory of `quarantine/` named after the Parquet file the group
    /// would have become, and releases the rows queries were served from
    /// memory for those files.
    ///
    /// Nothing is written for the group: no Parquet part, no journal, no
    /// staged schema, nothing in the stream's schema. It is not retried; the
    /// files stay where they are put until an operator deals with them.
    ///
    /// Each file moves with one rename, so at any moment, and after a crash at
    /// any point, a file is either still in its processing directory or in
    /// quarantine, never in both and never gone. A crash part-way leaves the
    /// files not yet moved in staging: the next conversion judges them again
    /// as the group they then form, and quarantines or converts them. The
    /// caller holds the conversion claim on the processing directories, and
    /// no journal names these files (`check_conversion_sources`), so nothing
    /// else touches them meanwhile.
    ///
    /// On an error some files may already be quarantined; those are accounted
    /// for as such, and the error is returned so the rest are retried.
    pub(super) fn quarantine_arrow_group(
        &self,
        parquet_path: &Path,
        arrow_files: &[PathBuf],
        conflict: &SchemaConflict,
        tenant_id: &Option<String>,
    ) -> Result<(), StagingError> {
        let group = parquet_path.file_stem().unwrap_or(parquet_path.as_os_str());
        let root = self.quarantine_dir();
        let incident = root.join(group);
        let prepared = (|| {
            fs::create_dir_all(&incident)?;
            // Make the new directories durable before anything moves in.
            sync_directory(&root)?;
            sync_directory(&self.data_path)
        })();
        if let Err(err) = prepared {
            error!(
                "Cannot quarantine {} Arrow files of stream {} in schema conflict ({conflict}): cannot create {}: {err}; retaining them",
                arrow_files.len(),
                self.stream_name,
                incident.display()
            );
            return Err(err.into());
        }
        self.conversion_phase(ConversionPhase::QuarantinePrepared);

        let mut moved = Vec::with_capacity(arrow_files.len());
        let mut rows = 0;
        let mut bytes = 0;
        let mut failure = None;
        for (ordinal, source) in arrow_files.iter().enumerate() {
            // Counted before the move so a failed move leaves no trace.
            let source_rows = sealed_arrow_rows(source);
            let source_bytes = source.metadata().map(|meta| meta.len()).unwrap_or(0);
            match Self::move_to_quarantine(source, &incident) {
                Ok(destination) => {
                    rows += source_rows;
                    bytes += source_bytes;
                    moved.push((source.clone(), destination));
                    self.conversion_phase(ConversionPhase::QuarantineMoved {
                        source: source.as_path(),
                        ordinal,
                    });
                }
                Err(err) => {
                    failure = Some(err);
                    break;
                }
            }
        }

        let moved_sources: Vec<PathBuf> = moved.iter().map(|(source, _)| source.clone()).collect();
        // The rows of the moved files are in no Parquet file and never will be
        // through conversion: stop serving them from memory. Rows staged with
        // a type the stream does not have would otherwise fail every query
        // that captures this stream's staging memory.
        {
            let _publication = self
                .publication
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            self.release_pending(&moved_sources);
        }
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        if !moved.is_empty() {
            metrics::STAGING_QUARANTINED_FILES
                .with_label_values(&[self.stream_name.as_str(), tenant])
                .inc_by(moved.len() as u64);
            metrics::STAGING_QUARANTINED_ROWS
                .with_label_values(&[self.stream_name.as_str(), tenant])
                .inc_by(rows);
            metrics::STORAGE_SIZE
                .with_label_values(&["staging", &self.stream_name, ARROW_FILE_EXTENSION, tenant])
                .sub(bytes as i64);
        }
        error!(
            "Schema conflict in staged data of stream {}: {conflict}. Quarantined {} of {} Arrow files ({rows} rows) in {}; they are not converted, uploaded or retried: {:?}",
            self.stream_name,
            moved.len(),
            arrow_files.len(),
            incident.display(),
            moved
                .iter()
                .map(|(_, destination)| destination.display().to_string())
                .collect::<Vec<_>>()
        );
        Self::describe_quarantine(&incident, &self.stream_name, conflict, &moved);

        // Make the moves durable: the destination first, then every source
        // directory, then drop the processing directories this emptied.
        let synced = sync_directory(&incident).and_then(|()| {
            moved_sources
                .iter()
                .filter_map(|source| source.parent())
                .collect::<HashSet<_>>()
                .into_iter()
                .try_for_each(sync_directory)
        });
        self.remove_emptied_processing_dirs(&moved_sources);
        self.conversion_phase(ConversionPhase::QuarantineFinished);

        if let Some(err) = failure {
            error!(
                "Could not quarantine every Arrow file of stream {} for {}: {err}; the rest are retained",
                self.stream_name,
                parquet_path.display()
            );
            return Err(err.into());
        }
        synced?;
        Ok(())
    }

    /// Moves one sealed file into `incident` with a single rename and returns
    /// where it went. A name already taken there (a group can span processing
    /// directories that each hold a file of that name) gets a numeric prefix:
    /// a rename onto an existing file would replace it.
    fn move_to_quarantine(source: &Path, incident: &Path) -> std::io::Result<PathBuf> {
        let name = source
            .file_name()
            .ok_or_else(|| std::io::Error::other("staged Arrow file has no name"))?;
        let mut destination = incident.join(name);
        let mut copy = 1;
        while destination.try_exists()? {
            let mut numbered = std::ffi::OsString::from(format!("{copy}."));
            numbered.push(name);
            destination = incident.join(numbered);
            copy += 1;
        }
        fs::rename(source, &destination)?;
        Ok(destination)
    }

    /// Leaves a note beside the quarantined files saying why they are there.
    /// The note is a convenience for whoever finds the directory: failing to
    /// write it changes nothing else.
    fn describe_quarantine(
        incident: &Path,
        stream_name: &str,
        conflict: &SchemaConflict,
        moved: &[(PathBuf, PathBuf)],
    ) {
        let mut note = format!(
            "Stream: {stream_name}\nSchema conflict: {conflict}\n\nThese are sealed staging files (Arrow IPC streams) that could not be converted to Parquet because of the conflict above. The server does not read this directory.\n\nFiles, with the staging path each was moved from:\n"
        );
        for (source, destination) in moved {
            note.push_str(&format!(
                "{}\t{}\n",
                destination
                    .file_name()
                    .map(|name| name.to_string_lossy())
                    .unwrap_or_default(),
                source.display()
            ));
        }
        if let Err(err) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(incident.join("CONFLICT.txt"))
            .and_then(|mut file| file.write_all(note.as_bytes()))
        {
            warn!(
                "Cannot write the quarantine note in {}: {err}",
                incident.display()
            );
        }
    }
}
