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

//! Sealed staging files whose schema conflicts with the stream, or with each
//! other, are set aside instead of converted.
//!
//! Such a file cannot become part of a Parquet file the stream's schema
//! describes. Converting it anyway used to panic, or published a file that
//! queries then failed on and staged a schema that could not be uploaded.
//! Nothing here tries to repair it: the file is moved, unchanged, into
//! `quarantine/` under the stream's staging directory, where conversion,
//! upload and start-up recovery never look, and an operator decides what to
//! do with it. The decision is made per file, so the other files of the same
//! event minute are converted as usual.

use super::conversion_journal::{JournalFault, sync_directory};
use super::*;
use crate::utils::arrow::widens_losslessly;

/// Directory under a stream's staging directory that holds quarantined files,
/// one subdirectory per conversion group that had any. Its name does not
/// start with `processing_`, and nothing lists the staging directory
/// recursively, so conversion, upload and start-up recovery do not see its
/// contents.
pub(super) const QUARANTINE_DIR: &str = "quarantine";

/// Why a sealed Arrow file cannot be converted: the field in the way and the
/// two types (or the missing nullability) that disagree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SchemaConflict {
    pub(super) field: String,
    pub(super) detail: String,
}

impl std::fmt::Display for SchemaConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "field {}: {}", self.field, self.detail)
    }
}

/// The schema staged files are judged against: the stream's committed schema
/// and, for a field the stream does not have yet, the schema conversion has
/// already staged for upload. The second part makes two groups that introduce
/// one field with different types agree on who came first, whether they are
/// converted in one cycle or on either side of a restart.
pub(super) struct ReferenceSchema<'a> {
    pub(super) stream: &'a HashMap<String, Arc<Field>>,
    pub(super) staged: Option<&'a Schema>,
}

impl ReferenceSchema<'_> {
    fn field(&self, name: &str) -> Option<&Field> {
        if let Some(field) = self.stream.get(name) {
            return Some(field.as_ref());
        }
        self.staged?.field_with_name(name).ok()
    }
}

/// Whether a staged `field` can stand under the reference `committed` field
/// of the same name: the same type, or one Arrow's schema merge absorbs
/// (top-level nullability, a null-typed column, nullability inside a nested
/// type, extra struct children).
fn agrees(committed: &Field, field: &Field) -> bool {
    committed.data_type() == field.data_type() || committed.clone().try_merge(field).is_ok()
}

/// Decides, for the sealed Arrow files of one conversion group, which cannot
/// be converted. `files` are their schemas; the result has, per file, the
/// conflict that sets it aside, or `None` for a file to convert.
///
/// A. A file is set aside when one of its fields has a type that does not
///    agree with the reference field of that name. This is judged per file,
///    so it does not depend on the other files or on their order.
/// B. Among the files left, where the reference has no such field yet: if the
///    files that carry a field do not all agree on it, every file that
///    carries it is set aside. Nothing says which type is right, and the
///    files without the field are not involved.
/// C. Among the files left: a file is set aside when its batches cannot be
///    presented under the schema the files merge to: a column whose type
///    differs from the merged field by more than a lossless widening (a
///    struct with other children, for example), or a column it lacks and the
///    merged schema does not allow to be null. This is the condition under
///    which the conversion reader would fail.
///
/// The verdict of A depends on the file and the reference alone. B and C
/// depend on the set of files but not on their order, except where two
/// struct columns list the same children in another order (C keeps the
/// layout of the first file in `files` order, which callers pass sorted).
pub(super) fn judge_files(
    reference: &ReferenceSchema<'_>,
    files: &[Arc<Schema>],
) -> Vec<Option<SchemaConflict>> {
    let mut verdicts: Vec<Option<SchemaConflict>> = vec![None; files.len()];

    // A: against the reference.
    for (verdict, file) in verdicts.iter_mut().zip(files) {
        *verdict = file.fields().iter().find_map(|field| {
            let committed = reference.field(field.name())?;
            (!agrees(committed, field)).then(|| SchemaConflict {
                field: field.name().clone(),
                detail: format!(
                    "the stream's schema has {}, this file has {}",
                    committed.data_type(),
                    field.data_type()
                ),
            })
        });
    }

    // B: fields the files left do not agree on among themselves.
    let mut unions: HashMap<&str, Field> = HashMap::new();
    let mut disputed: HashMap<&str, String> = HashMap::new();
    for (_, file) in remaining(&verdicts, files) {
        for field in file.fields() {
            match unions.get_mut(field.name().as_str()) {
                Some(union) => {
                    // Merge into a copy: a refused merge may have changed it.
                    let mut merged = union.clone();
                    if merged.try_merge(field).is_ok() {
                        *union = merged;
                    } else {
                        disputed.entry(field.name().as_str()).or_insert_with(|| {
                            format!(
                                "the stream has no such field yet and the staged files give it {} and {}",
                                union.data_type(),
                                field.data_type()
                            )
                        });
                    }
                }
                None => {
                    unions.insert(field.name().as_str(), field.as_ref().clone());
                }
            }
        }
    }
    if !disputed.is_empty() {
        for (verdict, file) in verdicts.iter_mut().zip(files) {
            if verdict.is_some() {
                continue;
            }
            *verdict = file.fields().iter().find_map(|field| {
                let detail = disputed.get(field.name().as_str())?;
                Some(SchemaConflict {
                    field: field.name().clone(),
                    detail: detail.clone(),
                })
            });
        }
    }

    // C: files whose batches cannot be presented under what the rest merge
    // to. Setting one aside changes that schema, so repeat until none is.
    loop {
        let left: Vec<(usize, &Arc<Schema>)> = remaining(&verdicts, files).collect();
        let merged = match Schema::try_merge(left.iter().map(|(_, file)| file.as_ref().clone())) {
            Ok(merged) => merged,
            Err(err) => {
                // No field explains it (B removed those), such as schema
                // metadata that cannot be merged: none of them can be judged.
                for (index, _) in left {
                    verdicts[index] = Some(SchemaConflict {
                        field: "(schema)".to_owned(),
                        detail: err.to_string(),
                    });
                }
                break;
            }
        };
        let mut changed = false;
        for (index, file) in left {
            if file.fields() == merged.fields() {
                continue;
            }
            if let Some(conflict) = unpresentable(file, &merged) {
                verdicts[index] = Some(conflict);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    verdicts
}

/// The files without a verdict yet, with their index.
fn remaining<'f>(
    verdicts: &[Option<SchemaConflict>],
    files: &'f [Arc<Schema>],
) -> impl Iterator<Item = (usize, &'f Arc<Schema>)> {
    files
        .iter()
        .enumerate()
        .filter(|(index, _)| verdicts[*index].is_none())
}

/// Why the batches of `file` cannot be presented under `merged`, if they
/// cannot (rule C of `judge_files`).
fn unpresentable(file: &Schema, merged: &Schema) -> Option<SchemaConflict> {
    // The first column of a name, as the conversion readers resolve it.
    let own: HashMap<&str, &Field> = file
        .fields()
        .iter()
        .rev()
        .map(|field| (field.name().as_str(), field.as_ref()))
        .collect();
    merged.fields().iter().find_map(|field| {
        match own.get(field.name().as_str()) {
            Some(own) if !widens_losslessly(own.data_type(), field.data_type()) => {
                Some(SchemaConflict {
                    field: field.name().clone(),
                    detail: format!(
                        "this file has {}, which cannot be read as the {} the staged files merge to",
                        own.data_type(),
                        field.data_type()
                    ),
                })
            }
            None if !field.is_nullable() => Some(SchemaConflict {
                field: field.name().clone(),
                detail: format!(
                    "this file has no such column and the {} of the other staged files does not allow nulls",
                    field.data_type()
                ),
            }),
            _ => None,
        }
    })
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
    /// The directory quarantined files of this stream are moved to.
    pub(super) fn quarantine_dir(&self) -> PathBuf {
        self.data_path.join(QUARANTINE_DIR)
    }

    /// The sealed Arrow files of one conversion group that cannot be
    /// converted, with the conflict that sets each aside (`judge_files`).
    /// `files` and `schemas` are parallel and in file order.
    pub(super) fn conflicting_arrow_files(
        &self,
        files: &[PathBuf],
        schemas: &[Arc<Schema>],
    ) -> Vec<(PathBuf, SchemaConflict)> {
        let staged = self.staged_schema();
        let metadata = self.metadata.read().expect(LOCK_EXPECT);
        let reference = ReferenceSchema {
            stream: &metadata.schema,
            staged: staged.as_ref(),
        };
        files
            .iter()
            .zip(judge_files(&reference, schemas))
            .filter_map(|(file, verdict)| Some((file.clone(), verdict?)))
            .collect()
    }

    /// The schemas this node has staged for upload: the `.schema` files in the
    /// staging directory and the copy conversion keeps of what it staged last.
    /// The copy matters after the uploader has removed the file: staging a
    /// new schema is checked against both. Nothing for a static schema, which
    /// is never staged.
    fn staged_schemas(&self) -> Vec<Schema> {
        if self.get_static_schema_flag() {
            return Vec::new();
        }
        let mut schemas = self.get_schemas_if_present().unwrap_or_default();
        let cached = self
            .schema_writer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        schemas.extend(cached);
        schemas
    }

    /// `staged_schemas` as one schema: what conversion has staged for upload
    /// and the stream may not have yet. `None` when nothing is staged, or when
    /// the staged schemas cannot be merged with each other and so decide
    /// nothing.
    pub(super) fn staged_schema(&self) -> Option<Schema> {
        Some(self.staged_schemas())
            .filter(|schemas| !schemas.is_empty())
            .and_then(|schemas| Schema::try_merge(schemas).ok())
    }

    /// The schema staged before a restart, for start-up to add to the
    /// stream's schema (`updated_schema`). Nothing has been staged by this
    /// process yet, so only the `.schema` files count. When they cannot be
    /// read or do not merge with each other, start-up goes on without them
    /// and says so: a field staged and not uploaded is then unknown again,
    /// and the first event to carry it decides its type.
    pub(super) fn staged_schema_at_startup(&self) -> Option<Schema> {
        if self.get_static_schema_flag() || !self.data_path.is_dir() {
            return None;
        }
        let reason = match self.get_schemas_if_present() {
            Ok(schemas) if schemas.is_empty() => return None,
            Ok(schemas) => match Schema::try_merge(schemas) {
                Ok(schema) => return Some(schema),
                Err(err) => format!("the staged schema files do not merge with each other: {err}"),
            },
            Err(err) => format!("a staged schema file could not be read: {err}"),
        };
        warn!(
            "Stream {}: the schema staged in {} before the restart is not added to the stream's schema at start-up: {reason}. A field staged and not yet uploaded takes the type of the first event that carries it",
            self.stream_name,
            self.data_path.display()
        );
        None
    }

    /// Reports a conversion group that is published although its schema could
    /// not be staged for upload, and says why if a field explains it.
    ///
    /// This is the one case where a staging conflict does not stop
    /// publication: no file of the group conflicts with the stream's schema
    /// or with what is staged for a field the stream lacks, so the schema
    /// staged on this node is at odds with the stream's own schema, or the
    /// staged schemas with each other. Setting the group aside would set
    /// aside everything the stream converts from then on, so it is published
    /// as before this change. The staged schema cannot be uploaded while this
    /// lasts, which is why every occurrence is logged and counted.
    pub(super) fn report_staged_schema_conflict(
        &self,
        parquet_path: &Path,
        merged: &Schema,
        err: &StagingError,
        tenant_id: &Option<String>,
    ) {
        let disagreement = self.staged_schemas().iter().find_map(|staged| {
            merged.fields().iter().find_map(|field| {
                let staged = staged.field_with_name(field.name()).ok()?;
                (!agrees(staged, field)).then(|| {
                    format!(
                        "field {}: the schema staged for upload has {}, the stream and the files being converted have {}",
                        field.name(),
                        staged.data_type(),
                        field.data_type()
                    )
                })
            })
        });
        metrics::STAGED_SCHEMA_CONFLICTS
            .with_label_values(&[
                self.stream_name.as_str(),
                tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
            ])
            .inc();
        error!(
            "Schema staged for upload contradicts stream {}: {}. Publishing {} as the files agree with the stream's schema; the staged schema in {} cannot be uploaded until this is resolved ({err})",
            self.stream_name,
            disagreement.unwrap_or_else(|| {
                "the staged schema files do not agree with each other".to_owned()
            }),
            parquet_path.display(),
            self.data_path.display()
        );
    }

    /// Sets sealed Arrow files in schema conflict aside: moves each,
    /// unchanged, from its processing directory into the subdirectory of
    /// `quarantine/` named after the Parquet file its group would have
    /// become, and releases the rows queries were served from memory for it.
    ///
    /// Nothing is written on their account: no Parquet part, no journal, no
    /// staged schema, nothing in the stream's schema. They are not retried;
    /// they stay where they are put until an operator deals with them.
    ///
    /// Each file moves with one rename, so at any moment, and after a crash
    /// at any point, a file is either still in its processing directory or in
    /// quarantine, never in both and never gone. A crash part-way leaves the
    /// files not yet moved in staging, and the next conversion judges them
    /// again (`judge_files`). The caller holds the conversion claim on the
    /// processing directories, and no journal names these files
    /// (`check_conversion_sources`), so nothing else touches them meanwhile.
    ///
    /// On an error some files may already be quarantined; those are accounted
    /// for as such, and the error is returned so the group is retried.
    pub(super) fn quarantine_arrow_files(
        &self,
        parquet_path: &Path,
        conflicts: &[(PathBuf, SchemaConflict)],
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
                "Cannot quarantine {} Arrow files of stream {} in schema conflict: cannot create {}: {err}; retaining them",
                conflicts.len(),
                self.stream_name,
                incident.display()
            );
            return Err(err.into());
        }
        self.conversion_phase(ConversionPhase::QuarantinePrepared);

        // (where it was, where it is now, why)
        let mut moved: Vec<(&PathBuf, PathBuf, &SchemaConflict)> =
            Vec::with_capacity(conflicts.len());
        let mut rows = 0;
        let mut bytes = 0;
        let mut failure = None;
        for (ordinal, (source, conflict)) in conflicts.iter().enumerate() {
            // Counted before the move so a failed move leaves no trace.
            let source_rows = sealed_arrow_rows(source);
            let source_bytes = source.metadata().map(|meta| meta.len()).unwrap_or(0);
            let destination = self
                .fail_journal_io(JournalFault::QuarantineMove)
                .and_then(|()| {
                    // Hold the publication write lock across the rename and
                    // pending release so a failed move leaves pending intact and a
                    // succeeded move never exposes `NotFound` to concurrent queries.
                    let _publication = self
                        .publication
                        .write()
                        .unwrap_or_else(PoisonError::into_inner);
                    let dest = Self::move_to_quarantine(source, &incident)?;
                    self.release_pending(std::slice::from_ref(source));
                    Ok(dest)
                });
            match destination {
                Ok(destination) => {
                    rows += source_rows;
                    bytes += source_bytes;
                    moved.push((source, destination, conflict));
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
        let moved_sources: Vec<PathBuf> = moved
            .iter()
            .map(|(source, _, _)| (*source).clone())
            .collect();
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        if moved.is_empty() {
            // Nothing moved: leave no empty directory behind.
            let _ = fs::remove_dir(&incident);
        } else {
            metrics::STAGING_QUARANTINED_FILES
                .with_label_values(&[self.stream_name.as_str(), tenant])
                .inc_by(moved.len() as u64);
            metrics::STAGING_QUARANTINED_ROWS
                .with_label_values(&[self.stream_name.as_str(), tenant])
                .inc_by(rows);
            metrics::STORAGE_SIZE
                .with_label_values(&["staging", &self.stream_name, ARROW_FILE_EXTENSION, tenant])
                .sub(bytes as i64);
            error!(
                "Schema conflict in staged data of stream {}: quarantined {} Arrow files ({rows} rows) in {}; they are not converted, uploaded or retried: {}",
                self.stream_name,
                moved.len(),
                incident.display(),
                moved
                    .iter()
                    .map(|(_, destination, conflict)| format!(
                        "{} ({conflict})",
                        destination
                            .file_name()
                            .map(|name| name.to_string_lossy())
                            .unwrap_or_default()
                    ))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            Self::describe_quarantine(&incident, &self.stream_name, &moved);
        }

        // Make the moves durable: the destination first, then every source
        // directory, then drop the processing directories this emptied.
        let synced = if moved.is_empty() {
            Ok(())
        } else {
            sync_directory(&incident).and_then(|()| {
                moved_sources
                    .iter()
                    .filter_map(|source| source.parent())
                    .collect::<HashSet<_>>()
                    .into_iter()
                    .try_for_each(sync_directory)
            })
        };
        self.remove_emptied_processing_dirs(&moved_sources);
        self.refresh_quarantine_gauges(tenant_id);
        self.conversion_phase(ConversionPhase::QuarantineFinished);

        if let Some(err) = failure {
            error!(
                "Could not quarantine every conflicting Arrow file of stream {} for {}: {err}; the rest are retained",
                self.stream_name,
                parquet_path.display()
            );
            return Err(err.into());
        }
        synced?;
        Ok(())
    }

    /// Sets the gauges of what this stream's quarantine directory holds from
    /// the directory itself: at start-up, and after every move. Files an
    /// operator removes are reflected the next time either happens.
    pub(super) fn refresh_quarantine_gauges(&self, tenant_id: &Option<String>) {
        let mut files = 0;
        let mut bytes = 0;
        for incident in fs::read_dir(self.quarantine_dir())
            .into_iter()
            .flatten()
            .flatten()
        {
            for entry in fs::read_dir(incident.path())
                .into_iter()
                .flatten()
                .flatten()
            {
                let path = entry.path();
                if path
                    .extension()
                    .is_some_and(|ext| ext == ARROW_FILE_EXTENSION)
                {
                    files += 1;
                    bytes += entry.metadata().map(|meta| meta.len()).unwrap_or(0);
                }
            }
        }
        let labels = [
            self.stream_name.as_str(),
            tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
        ];
        metrics::STAGING_QUARANTINE_FILES
            .with_label_values(&labels)
            .set(files);
        metrics::STAGING_QUARANTINE_BYTES
            .with_label_values(&labels)
            .set(bytes as i64);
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
        moved: &[(&PathBuf, PathBuf, &SchemaConflict)],
    ) {
        let mut note = format!(
            "Stream: {stream_name}

These are sealed staging files (Arrow IPC streams) that could not be converted to Parquet because their schema conflicts with the stream's or with other staged files. The server does not read this directory.

File, schema conflict, staging path it was moved from:
"
        );
        for (source, destination, conflict) in moved {
            note.push_str(&format!(
                "{}\t{conflict}\t{}\n",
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
