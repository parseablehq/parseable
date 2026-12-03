/*
 * Parseable Server (C) 2022 - 2025 Parseable, Inc.
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

//! Process-interruption recovery and mixed-schema restart tests for #95.
//! Panics simulate kills. Unwinding runs Drop (unlike a kill), but restart uses
//! a fresh Stream, so released in-memory claims do not affect restart behavior.
//! This is not a power-loss or HTTP/object-store integration test. Successful
//! pushes form the ID ledger. Each recovery oracle includes two further
//! quiescent restarts before checking multiplicity.

use std::{
    collections::BTreeMap,
    panic::{AssertUnwindSafe, catch_unwind},
};

use arrow_array::{Array, Int32Array, StringArray, TimestampMillisecondArray};
use arrow_schema::{DataType, TimeUnit};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use sha2::{Digest, Sha256};
use temp_dir::TempDir;

use super::conversion_journal::journal_path;
use super::*;

const NAME: &str = "issue95-conversion-recovery";
const IDS: [i32; 4] = [101, 102, 103, 104];
const CRASH: &str = "issue95 injected crash after Parquet publication";
type Pair = (i32, Option<String>);

#[derive(Clone, Copy, Debug, Default)]
struct Case {
    removed_source: Option<usize>,
    multiple_dirs: bool,
    uploaded: bool,
    crash_again: bool,
    mixed: bool,
    boundary: Boundary,
    /// Convert with opt-in clustering on `id`, which reverses the reverse
    /// reader's physical order, so every boundary also covers that writer.
    clustered: bool,
}

#[derive(Clone, Copy, Debug, Default)]
enum Boundary {
    PartSynced,
    JournalInstalled,
    #[default]
    AfterPublish,
    SourcesRetired,
}

fn arm_boundary(stream: &Stream, boundary: Boundary) {
    *stream.conversion_hook.lock().unwrap() = Some(Arc::new(move |phase| {
        let hit = matches!(
            (boundary, phase),
            (Boundary::PartSynced, ConversionPhase::PartSynced)
                | (
                    Boundary::JournalInstalled,
                    ConversionPhase::JournalInstalled
                )
                | (Boundary::AfterPublish, ConversionPhase::AfterPublish)
                | (Boundary::SourcesRetired, ConversionPhase::SourcesRetired)
        );
        if hit {
            panic!("{CRASH}");
        }
    }));
}

fn expected_pairs(mixed: bool) -> Vec<Pair> {
    IDS.into_iter()
        .map(|id| (id, (mixed && id >= 103).then(|| format!("v{id}"))))
        .collect()
}

fn schema(evolved: bool) -> Schema {
    let mut fields = vec![
        Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("id", DataType::Int32, false),
    ];
    if evolved {
        fields.push(Field::new("added", DataType::Utf8, true));
    }
    Schema::new(fields)
}

fn fresh(options: Arc<Options>) -> StreamRef {
    Stream::new(options, NAME, LogStreamMetadata::default(), None, &None)
}

fn fixture(dir: &TempDir, case: Case) -> StreamRef {
    fixture_named(dir, case, NAME)
}

fn fixture_named(dir: &TempDir, case: Case, name: &str) -> StreamRef {
    let stream = Stream::new(
        Arc::new(Options {
            local_staging_path: dir.path().to_path_buf(),
            row_group_size: 1048576,
            log_severity_cluster_column: case.clustered.then(|| "id".to_owned()),
            ..Default::default()
        }),
        name,
        LogStreamMetadata::default(),
        None,
        &None,
    );
    stream.writer.lock().unwrap().mem = Some(Default::default());
    stream.stage_schema_file(schema(false)).unwrap();
    let now = DateTime::parse_from_rfc3339("2020-01-02T12:34:30.500Z")
        .unwrap()
        .with_timezone(&Utc);
    for (index, key) in ["schema-a", "schema-b"].into_iter().enumerate() {
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMillisecondArray::from(vec![
                now.timestamp_millis();
                2
            ])),
            Arc::new(Int32Array::from(IDS[index * 2..index * 2 + 2].to_vec())),
        ];
        let evolved = case.mixed && index == 1;
        if evolved {
            columns.push(Arc::new(StringArray::from(vec!["v103", "v104"])));
        }
        let batch = RecordBatch::try_new(Arc::new(schema(evolved)), columns).unwrap();
        stream
            .push(
                key,
                &batch,
                now.naive_utc(),
                &HashMap::new(),
                StreamType::UserDefined,
            )
            .unwrap();
        if case.multiple_dirs {
            stream.flush_with_clock(true, || now).unwrap();
            let sources = stream.arrow_files();
            assert_eq!(sources.len(), 1, "fixture: one source per processing dir");
            let directory = stream
                .data_path
                .join(format!("{INPROCESS_DIR_PREFIX}{}", ['a', 'b'][index]));
            fs::create_dir_all(&directory).unwrap();
            fs::rename(&sources[0], directory.join(sources[0].file_name().unwrap())).unwrap();
        }
    }
    stream.flush_with_clock(true, || now).unwrap();
    assert!(stream.writer.lock().unwrap().disk.is_empty());
    assert_eq!(
        stream.arrow_files().len(),
        if case.multiple_dirs { 0 } else { 2 }
    );
    assert_eq!(
        stream.inprocess_arrow_files().len(),
        if case.multiple_dirs { 2 } else { 0 }
    );
    stream
}

fn batch_pairs(batch: &RecordBatch) -> Vec<Pair> {
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let added = batch
        .column_by_name("added")
        .map(|column| column.as_any().downcast_ref::<StringArray>().unwrap());
    (0..batch.num_rows())
        .map(|row| {
            assert!(!ids.is_null(row), "oracle: NULL id is unaccounted for");
            (
                ids.value(row),
                added
                    .filter(|array| !array.is_null(row))
                    .map(|array| array.value(row).to_owned()),
            )
        })
        .collect()
}

fn source_pairs(path: &Path) -> Vec<Pair> {
    let reader = arrow_ipc::reader::StreamReader::try_new(File::open(path).unwrap(), None).unwrap();
    let mut pairs = reader
        .map(Result::unwrap)
        .flat_map(|batch| batch_pairs(&batch))
        .collect::<Vec<_>>();
    pairs.sort();
    pairs
}

/// Independently enumerate disk, rather than trusting parquet_files(), which
/// validates and silently filters invalid outputs. Every listed file is read.
fn listed_parquet(directory: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            paths.extend(listed_parquet(&path));
        } else if path
            .extension()
            .is_some_and(|extension| extension == "parquet")
        {
            paths.push(path);
        }
    }
    paths.sort();
    paths
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    pairs: Vec<Pair>,
    parquet_sha256: BTreeMap<PathBuf, String>,
    /// Physical `id` order of each file, in path order.
    physical_ids: Vec<Vec<i32>>,
}

fn read_all(paths: &[PathBuf]) -> Snapshot {
    let mut pairs = Vec::new();
    let mut parquet_sha256 = BTreeMap::new();
    let mut physical = BTreeMap::new();
    for path in paths {
        let file = File::open(path)
            .unwrap_or_else(|error| panic!("oracle: cannot open {path:?}: {error}"));
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap_or_else(|error| panic!("oracle: invalid listed Parquet {path:?}: {error}"));
        let expected_rows = builder.metadata().file_metadata().num_rows() as usize;
        let mut actual_rows = 0;
        for batch in builder
            .build()
            .unwrap_or_else(|error| panic!("oracle: cannot build reader {path:?}: {error}"))
        {
            let batch =
                batch.unwrap_or_else(|error| panic!("oracle: cannot decode {path:?}: {error}"));
            actual_rows += batch.num_rows();
            let batch_pairs = batch_pairs(&batch);
            physical
                .entry(path.clone())
                .or_insert_with(Vec::new)
                .extend(batch_pairs.iter().map(|(id, _)| *id));
            pairs.extend(batch_pairs);
        }
        assert_eq!(
            actual_rows, expected_rows,
            "oracle: unaccounted rows in {path:?}"
        );
        assert!(
            parquet_sha256
                .insert(
                    path.clone(),
                    format!("{:x}", Sha256::digest(fs::read(path).unwrap()))
                )
                .is_none()
        );
    }
    pairs.sort();
    Snapshot {
        pairs,
        parquet_sha256,
        physical_ids: physical.into_values().collect(),
    }
}

fn snapshot(stream: &Stream, remote: &Path) -> Snapshot {
    let mut staging = listed_parquet(&stream.data_path);
    let mut selected = stream.parquet_files();
    selected.sort();
    assert_eq!(
        staging, selected,
        "oracle: raw staging listing differs from validated scan"
    );
    staging.extend(listed_parquet(remote));
    let result = read_all(&staging);
    assert_eq!(
        result.parquet_sha256.len(),
        staging.len(),
        "oracle: every listed file must be read"
    );
    result
}

fn assert_injected_crash(action: impl FnOnce()) {
    let panic =
        catch_unwind(AssertUnwindSafe(action)).expect_err("fixture must hit Published crash");
    assert_eq!(
        panic.downcast_ref::<String>().map(String::as_str),
        Some(CRASH),
        "fixture: unexpected setup panic"
    );
}

fn arm_crash(stream: &Stream, remove: Vec<PathBuf>) {
    if remove.is_empty() {
        arm_boundary(stream, Boundary::AfterPublish);
    } else {
        *stream.conversion_hook.lock().unwrap() = Some(Arc::new(move |phase| {
            if let ConversionPhase::SourceRemoved { source, ordinal } = phase {
                assert_eq!(ordinal, 0);
                assert!(remove.iter().any(|path| path == source));
                panic!("{CRASH}");
            }
        }));
    }
}

fn crash_initial(stream: &Stream, case: Case) -> PathBuf {
    let now = SystemTime::now();
    let (claim, mut groups) = stream.claim_conversion_groups(
        now,
        minute_from_system_time(now) - 1,
        case.multiple_dirs,
        true,
    );
    assert_eq!(groups.len(), 1, "fixture: one consolidated output");
    let (output, mut sources) = groups.pop().unwrap();
    sources.sort_by_key(|path| source_pairs(path)[0].0);
    assert_eq!(sources.len(), 2);
    for (index, source) in sources.iter().enumerate() {
        assert_eq!(
            source_pairs(source),
            expected_pairs(case.mixed)[index * 2..index * 2 + 2]
        );
    }
    if case.multiple_dirs {
        assert_ne!(sources[0].parent(), sources[1].parent());
    }
    let remove = case
        .removed_source
        .map(|index| vec![sources[index].clone()])
        .unwrap_or_default();
    if let Some(index) = case.removed_source {
        // Drive the actual unlink loop in both logical source directions.
        sources.swap(0, index);
    }
    arm_crash(stream, remove.clone());
    if case.removed_source.is_none() {
        arm_boundary(stream, case.boundary);
    }
    assert_injected_crash(|| {
        stream
            .convert_arrow_group(output.clone(), sources.clone(), None, None, &None)
            .unwrap();
    });
    let before_publish = matches!(
        case.boundary,
        Boundary::PartSynced | Boundary::JournalInstalled
    );
    let encoded = if before_publish {
        parquet_part_path(&output)
    } else {
        output.clone()
    };
    assert_eq!(read_all(&[encoded]).pairs, expected_pairs(case.mixed));
    assert_eq!(parquet_part_path(&output).exists(), before_publish);
    assert_eq!(
        journal_path(&output).exists(),
        !matches!(case.boundary, Boundary::PartSynced)
    );
    for path in &sources {
        assert_eq!(
            path.exists(),
            !remove.contains(path) && !matches!(case.boundary, Boundary::SourcesRetired)
        );
    }
    assert_eq!(
        stream.inprocess_arrow_files().len(),
        if matches!(case.boundary, Boundary::SourcesRetired) {
            0
        } else {
            2 - remove.len()
        }
    );
    drop(claim);
    output
}

fn observe(case: Case, control: bool) -> Snapshot {
    let dir = TempDir::new().unwrap();
    let remote = dir.path().join("fake-remote");
    fs::create_dir(&remote).unwrap();
    let stream = fixture(&dir, case);
    let options = Arc::clone(&stream.options);
    let mut original_output = None;
    if control {
        stream.prepare_parquet(false, true, &None).unwrap();
        assert_eq!(snapshot(&stream, &remote).pairs, expected_pairs(case.mixed));
    } else {
        let output = crash_initial(&stream, case);
        original_output = Some(output.clone());
        if case.uploaded {
            // A durable fake remote object plus local deletion; no real upload,
            // manifest publication, query capture, or remote schema is modeled.
            let destination = remote.join(output.file_name().unwrap());
            fs::copy(&output, &destination).unwrap();
            fs::remove_file(&output).unwrap();
            assert_eq!(read_all(&[destination]).pairs, expected_pairs(case.mixed));
        }
    }
    drop(stream);

    if case.crash_again {
        let restarted = fresh(Arc::clone(&options));
        arm_boundary(&restarted, case.boundary);
        assert_injected_crash(|| {
            restarted
                .prepare_startup_sync(None)
                .unwrap()
                .execute()
                .unwrap()
        });
        drop(restarted);
    }

    let mut previous = None;
    // First successful recovery, then TWO additional clean/quiescent restarts.
    for _restart in 1..=3 {
        let restarted = fresh(Arc::clone(&options));
        restarted
            .prepare_startup_sync(None)
            .unwrap()
            .execute()
            .unwrap();
        restarted.prepare_parquet(false, true, &None).unwrap();
        assert_clean_residue(&restarted);
        assert!(
            restarted.arrow_files().is_empty(),
            "fixture: root sources not drained"
        );
        assert!(
            restarted.inprocess_arrow_files().is_empty(),
            "fixture: processing sources not drained"
        );
        if case.mixed {
            let staged = Schema::try_merge(restarted.get_schemas_if_present().unwrap()).unwrap();
            assert!(
                staged.field_with_name("added").is_ok(),
                "evolved field must survive source retirement"
            );
        }
        let current = snapshot(&restarted, &remote);
        if !control
            && matches!(
                case.boundary,
                Boundary::JournalInstalled | Boundary::SourcesRetired
            )
        {
            let original = original_output.as_ref().unwrap();
            let expected = if case.uploaded {
                remote.join(original.file_name().unwrap())
            } else {
                original.clone()
            };
            assert_eq!(
                current.parquet_sha256.keys().cloned().collect::<Vec<_>>(),
                vec![expected],
                "journal recovery must preserve ORIGINAL output identity"
            );
        }
        if let Some(previous) = &previous {
            assert_eq!(
                &current, previous,
                "quiescent restart changed rows or Parquet bytes/paths"
            );
        }
        previous = Some(current);
        drop(restarted);
    }
    previous.unwrap()
}

#[track_caller]
fn exactly_once(case: Case) {
    let snapshot = observe(case, false);
    if case.clustered {
        for ids in &snapshot.physical_ids {
            assert!(
                ids.windows(2).all(|pair| pair[0] < pair[1]),
                "clustered output must be physically ordered by id: {ids:?} ({case:?})"
            );
        }
    }
    let actual = snapshot.pairs;
    if case.mixed {
        assert_eq!(
            actual,
            expected_pairs(true),
            "exactly-once values and NULLs: {case:?}"
        );
    } else {
        let actual_ids = actual
            .into_iter()
            .map(|(id, value)| {
                assert_eq!(value, None, "oracle: unexpected value in ID-only fixture");
                id
            })
            .collect::<Vec<_>>();
        assert_eq!(actual_ids, IDS, "exactly-once IDs: {case:?}");
    }
}

#[test]
fn clustered_conversion_is_exactly_once_at_every_boundary() {
    for boundary in [
        Boundary::PartSynced,
        Boundary::JournalInstalled,
        Boundary::AfterPublish,
        Boundary::SourcesRetired,
    ] {
        for (mixed, crash_again, uploaded) in [
            (false, false, false),
            (true, false, false),
            (false, true, false),
            (false, false, true),
        ] {
            // The fixture uploads the published output, which only exists
            // from AfterPublish on.
            if uploaded && matches!(boundary, Boundary::PartSynced | Boundary::JournalInstalled) {
                continue;
            }
            exactly_once(Case {
                clustered: true,
                boundary,
                mixed,
                crash_again,
                uploaded,
                ..Case::default()
            });
        }
    }
    exactly_once(Case {
        clustered: true,
        removed_source: Some(0),
        multiple_dirs: true,
        ..Case::default()
    });
}

#[test]
fn clustered_cleanup_control_orders_physically() {
    let snapshot = observe(
        Case {
            clustered: true,
            ..Case::default()
        },
        true,
    );
    assert_eq!(snapshot.pairs, expected_pairs(false));
    assert_eq!(snapshot.physical_ids, vec![IDS.to_vec()]);
    // The default control writes the reverse reader's order, so clustering
    // really changed the physical layout.
    let control = observe(Case::default(), true);
    assert_eq!(control.physical_ids.len(), 1);
    assert_ne!(control.physical_ids, vec![IDS.to_vec()]);
}

#[test]
fn completed_cleanup_control() {
    assert_eq!(observe(Case::default(), true).pairs, expected_pairs(false));
}

#[test]
fn all_sources_survive() {
    exactly_once(Case::default());
}

#[test]
fn first_source_removed() {
    exactly_once(Case {
        removed_source: Some(0),
        ..Case::default()
    });
}

#[test]
fn second_source_removed() {
    exactly_once(Case {
        removed_source: Some(1),
        ..Case::default()
    });
}

#[test]
fn multiple_dirs_all_survive() {
    exactly_once(Case {
        multiple_dirs: true,
        ..Case::default()
    });
}

#[test]
fn multiple_dirs_first_source_removed() {
    exactly_once(Case {
        multiple_dirs: true,
        removed_source: Some(0),
        ..Case::default()
    });
}

#[test]
fn multiple_dirs_second_source_removed() {
    exactly_once(Case {
        multiple_dirs: true,
        removed_source: Some(1),
        ..Case::default()
    });
}

#[test]
fn recovery_crashes_again() {
    exactly_once(Case {
        crash_again: true,
        ..Case::default()
    });
}

#[test]
fn uploaded_all_survive() {
    exactly_once(Case {
        uploaded: true,
        ..Case::default()
    });
}

#[test]
fn uploaded_first_source_removed() {
    exactly_once(Case {
        uploaded: true,
        removed_source: Some(0),
        ..Case::default()
    });
}

#[test]
fn uploaded_second_source_removed() {
    exactly_once(Case {
        uploaded: true,
        removed_source: Some(1),
        ..Case::default()
    });
}

#[test]
fn mixed_schema_all_survive() {
    exactly_once(Case {
        mixed: true,
        ..Case::default()
    });
}

#[test]
fn mixed_schema_first_source_removed() {
    exactly_once(Case {
        mixed: true,
        removed_source: Some(0),
        ..Case::default()
    });
}

#[test]
fn mixed_schema_second_source_removed() {
    exactly_once(Case {
        mixed: true,
        removed_source: Some(1),
        ..Case::default()
    });
}

#[test]
fn before_journal_discards_uncommitted_part() {
    exactly_once(Case {
        boundary: Boundary::PartSynced,
        ..Case::default()
    });
}

#[test]
fn journal_installed_recovers_original_output_and_repeated_interruption() {
    exactly_once(Case {
        boundary: Boundary::JournalInstalled,
        crash_again: true,
        ..Case::default()
    });
}

#[test]
fn sources_retired_collects_journal_after_repeated_interruption() {
    exactly_once(Case {
        boundary: Boundary::SourcesRetired,
        crash_again: true,
        ..Case::default()
    });
}

fn clear_hook(stream: &Stream) {
    *stream.conversion_hook.lock().unwrap() = None;
}

/// Exact root residue: only schema files and the independently decoded outputs.
/// This rejects empty processing dirs, journals, parts and journal tmp files too.
fn assert_clean_residue(stream: &Stream) {
    let mut expected = stream.schema_files();
    expected.extend(listed_parquet(&stream.data_path));
    expected.sort();
    let mut actual = fs::read_dir(&stream.data_path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect::<Vec<_>>();
    actual.sort();
    assert_eq!(actual, expected, "unexpected recovery residue");
    assert!(
        actual
            .iter()
            .all(|p| fs::symlink_metadata(p).unwrap().is_file())
    );
}

fn push_extra(stream: &Stream) {
    push_extra_ids(stream, [201, 202]);
}

fn push_extra_ids(stream: &Stream, ids: [i32; 2]) {
    let now = DateTime::parse_from_rfc3339("2020-01-02T12:35:30.500Z")
        .unwrap()
        .with_timezone(&Utc);
    let batch = RecordBatch::try_new(
        Arc::new(schema(false)),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![
                now.timestamp_millis();
                2
            ])),
            Arc::new(Int32Array::from(ids.to_vec())),
        ],
    )
    .unwrap();
    stream
        .push(
            "extra",
            &batch,
            now.naive_utc(),
            &HashMap::new(),
            StreamType::UserDefined,
        )
        .unwrap();
    stream.flush_with_clock(true, || now).unwrap();
}

// Periodic eligibility uses file creation time, not the row timestamp. Advance
// only the conversion clock so newly created fixture files are overdue.
fn next_periodic_cycle(stream: &Stream) {
    *stream.conversion_clock.lock().unwrap() =
        Some(SystemTime::now() + std::time::Duration::from_secs(120));
}

fn expected_with_extra() -> Vec<Pair> {
    let mut pairs = expected_pairs(false);
    pairs.extend([(201, None), (202, None)]);
    pairs
}

#[test]
fn invalid_journal_allows_new_ingestion_and_releases_only_its_memory() {
    for dangling_symlink in [false, true] {
        let dir = TempDir::new().unwrap();
        let case = Case {
            boundary: Boundary::JournalInstalled,
            ..Case::default()
        };
        let stream = fixture(&dir, case);
        let output = crash_initial(&stream, case);
        clear_hook(&stream);
        let journal = journal_path(&output);
        let original_journal = fs::read(&journal).unwrap();
        let part_bytes = fs::read(parquet_part_path(&output)).unwrap();
        let sources = stream
            .inprocess_arrow_files()
            .into_iter()
            .map(|p| {
                let bytes = fs::read(&p).unwrap();
                (p, bytes)
            })
            .collect::<Vec<_>>();
        if dangling_symlink {
            fs::remove_file(&journal).unwrap();
            std::os::unix::fs::symlink(stream.data_path.join("missing-journal"), &journal).unwrap();
        } else {
            fs::write(&journal, b"{").unwrap();
        }
        // Multiple periodic cycles must drain new memory and directories, even
        // though prepare_parquet still reports the unrelated recovery error.
        let mut extras = Vec::new();
        for cycle in 0..3 {
            let ids = [201 + cycle * 10, 202 + cycle * 10];
            push_extra_ids(&stream, ids);
            next_periodic_cycle(&stream);
            assert!(stream.prepare_parquet(false, false, &None).is_err());
            extras.extend(ids.into_iter().map(|id| (id, None)));
            extras.sort();
            assert_eq!(
                capture_pairs(&stream),
                (expected_pairs(false), extras.clone())
            );
            assert_eq!(stream.inprocess_dirs().len(), 1);
            assert_eq!(fs::read(parquet_part_path(&output)).unwrap(), part_bytes);
            for (path, bytes) in &sources {
                assert_eq!(&fs::read(path).unwrap(), bytes);
            }
            if dangling_symlink {
                assert!(
                    fs::symlink_metadata(&journal)
                        .unwrap()
                        .file_type()
                        .is_symlink()
                );
            } else {
                assert_eq!(fs::read(&journal).unwrap(), b"{");
            }
            assert!(
                stream
                    .arrow_files_grouped_exclude_time(SystemTime::now(), 1, true, false)
                    .is_empty()
            );
        }
        if dangling_symlink {
            fs::remove_file(&journal).unwrap();
        }
        fs::write(&journal, original_journal).unwrap();
        stream.prepare_parquet(false, false, &None).unwrap();
        let mut expected = expected_pairs(false);
        expected.extend(extras);
        expected.sort();
        assert_eq!(capture_pairs(&stream), (vec![], expected));
        assert_clean_residue(&stream);
    }
}

#[test]
fn older_claim_is_gated_before_encoding_if_inventory_becomes_invalid() {
    let dir = TempDir::new().unwrap();
    let stream = fixture(
        &dir,
        Case {
            multiple_dirs: true,
            ..Case::default()
        },
    );
    let (claim, mut groups) = stream.claim_conversion_groups(SystemTime::now(), 1, true, false);
    let (output, sources) = groups.pop().unwrap();
    fs::write(stream.data_path.join("bad.parquet.sources"), b"{").unwrap();
    // External corruption becomes visible at the next resolver inventory.
    assert!(stream.resolve_conversion_journals(&None).is_err());
    *stream.lifecycle_hook.lock().unwrap() = Some(Arc::new(|phase| {
        assert!(!matches!(
            phase,
            LifecyclePhase::ConversionReadersOpened { .. } | LifecyclePhase::ParquetPartCreated(_)
        ));
    }));
    assert!(
        stream
            .convert_arrow_group(output.clone(), sources.clone(), None, None, &None)
            .is_err()
    );
    assert!(!parquet_part_path(&output).exists());
    assert!(sources.iter().all(|p| p.exists()));
    drop(claim);
}

#[test]
fn startup_and_init_recover_orphan_arrow_despite_unresolvable_journal() {
    for init in [false, true] {
        for invalid_inventory in [false, true] {
            let dir = TempDir::new().unwrap();
            let stream = fixture(&dir, Case::default());
            let output = crash_initial(&stream, Case::default());
            clear_hook(&stream);
            push_extra(&stream);
            let root = stream.arrow_files().pop().unwrap();
            let mut orphan = root.clone();
            orphan.add_extension("part");
            fs::rename(&root, &orphan).unwrap();
            let journal = journal_path(&output);
            let journal_bytes = fs::read(&journal).unwrap();
            let source = stream.inprocess_arrow_files().pop().unwrap();
            let source_bytes = fs::read(&source).unwrap();
            if invalid_inventory {
                fs::write(&journal, b"{").unwrap();
            } else {
                fs::write(&source, b"wrong source size").unwrap();
            }
            let options = Arc::clone(&stream.options);
            drop(stream);
            let restarted = fresh(options);
            assert_eq!(capture_pairs(&restarted), (vec![], expected_pairs(false)));
            if init {
                assert!(restarted.flush_and_convert(true, false, &None).is_err());
            } else {
                restarted
                    .prepare_startup_sync(None)
                    .unwrap()
                    .execute()
                    .unwrap();
            }
            assert!(
                !orphan.exists(),
                "startup must recover the orphan despite journal failure"
            );
            assert_eq!(restarted.arrow_files().len(), 1);
            next_periodic_cycle(&restarted);
            assert!(restarted.prepare_parquet(false, false, &None).is_err());
            assert_eq!(capture_pairs(&restarted), (vec![], expected_with_extra()));
            assert!(journal.exists());
            fs::write(&journal, journal_bytes).unwrap();
            fs::write(&source, source_bytes).unwrap();
            restarted.prepare_parquet(false, false, &None).unwrap();
            restarted.prepare_parquet(false, false, &None).unwrap();
            assert_eq!(capture_pairs(&restarted), (vec![], expected_with_extra()));
            assert_clean_residue(&restarted);
        }
    }
}

#[test]
fn journal_and_prejournal_failure_sharing_directory_retry_exactly_once() {
    use super::conversion_journal::JournalFault;
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    push_extra(&stream);
    let (claim, mut groups) = stream.claim_conversion_groups(SystemTime::now(), 1, false, true);
    assert_eq!(groups.len(), 2);
    groups.sort_by_key(|(_, sources)| source_pairs(&sources[0])[0].0);
    let (x_output, x_sources) = groups.remove(0);
    let (y_output, y_sources) = groups.remove(0);
    assert_eq!(x_sources[0].parent(), y_sources[0].parent());
    *stream.journal_fault.lock().unwrap() = Some(JournalFault::SourceUnlink);
    assert!(
        stream
            .convert_arrow_group(x_output.clone(), x_sources, None, None, &None)
            .is_err()
    );
    // X already durably staged this schema, so Y skips schema I/O. Inject
    // its pre-journal failure at the part barrier instead.
    *stream.journal_fault.lock().unwrap() = Some(JournalFault::PartSync);
    assert!(
        stream
            .convert_arrow_group(y_output.clone(), y_sources.clone(), None, None, &None)
            .is_err()
    );
    assert!(!journal_path(&y_output).exists());
    assert!(!parquet_part_path(&y_output).exists());
    drop(claim);
    let options = Arc::clone(&stream.options);
    drop(stream);
    let restarted = fresh(options);
    *restarted.journal_fault.lock().unwrap() = Some(JournalFault::SourceUnlink);
    let plan = restarted.prepare_startup_sync(None).unwrap();
    assert!(plan.staging_files.is_empty());
    plan.execute().unwrap();
    *restarted.journal_fault.lock().unwrap() = Some(JournalFault::SourceUnlink);
    assert!(restarted.prepare_parquet(false, false, &None).is_err());
    assert!(y_sources.iter().all(|p| p.exists()));
    assert_eq!(capture_pairs(&restarted), (vec![], expected_pairs(false)));
    restarted.prepare_parquet(false, false, &None).unwrap();
    restarted.prepare_parquet(false, false, &None).unwrap();
    assert_eq!(capture_pairs(&restarted), (vec![], expected_with_extra()));
    assert_clean_residue(&restarted);
}

#[test]
fn overlapping_resolvers_publish_the_same_journal_once() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc::channel,
    };
    use std::time::Duration;
    let dir = TempDir::new().unwrap();
    let case = Case {
        boundary: Boundary::JournalInstalled,
        ..Case::default()
    };
    let stream = fixture(&dir, case);
    let output = crash_initial(&stream, case);
    clear_hook(&stream);
    let (paused_tx, paused_rx) = channel();
    let (resume_tx, resume_rx) = channel();
    let resume_rx = Mutex::new(resume_rx);
    let publications = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&publications);
    *stream.conversion_hook.lock().unwrap() = Some(Arc::new(move |phase| {
        if matches!(phase, ConversionPhase::JournalInstalled) {
            paused_tx.send(()).unwrap();
            resume_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20))
                .unwrap();
        }
        if matches!(phase, ConversionPhase::Published) {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    }));
    let first = {
        let stream = Arc::clone(&stream);
        std::thread::spawn(move || stream.resolve_conversion_journals(&None))
    };
    paused_rx.recv_timeout(Duration::from_secs(20)).unwrap();
    let second = {
        let stream = Arc::clone(&stream);
        std::thread::spawn(move || stream.resolve_conversion_journals(&None))
    };
    second.join().unwrap().unwrap();
    assert!(parquet_part_path(&output).exists());
    assert_eq!(capture_pairs(&stream), (expected_pairs(false), vec![]));
    resume_tx.send(()).unwrap();
    first.join().unwrap().unwrap();
    assert_eq!(publications.load(Ordering::SeqCst), 1);
    assert_eq!(listed_parquet(&stream.data_path), vec![output]);
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(false)));
    assert_clean_residue(&stream);
}

#[test]
fn resolver_collects_abandoned_journal_tmp_but_preserves_live_tmp() {
    use std::sync::mpsc::channel;
    use std::time::Duration;
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    next_periodic_cycle(&stream);
    let (paused_tx, paused_rx) = channel();
    let (resume_tx, resume_rx) = channel();
    let resume_rx = Mutex::new(resume_rx);
    let weak = Arc::downgrade(&stream);
    *stream.conversion_hook.lock().unwrap() = Some(Arc::new(move |phase| {
        if matches!(phase, ConversionPhase::JournalTmpSynced) {
            // A synced tmp must not require holding the registry mutex.
            assert!(weak.upgrade().unwrap().conversion_claims.try_lock().is_ok());
            paused_tx.send(()).unwrap();
            resume_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20))
                .unwrap();
        }
    }));
    let worker = {
        let stream = Arc::clone(&stream);
        std::thread::spawn(move || stream.prepare_parquet(false, false, &None))
    };
    paused_rx.recv_timeout(Duration::from_secs(20)).unwrap();
    let tmp = fs::read_dir(&stream.data_path)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.to_string_lossy().ends_with(".parquet.sources.tmp"))
        .unwrap();
    let bytes = fs::read(&tmp).unwrap();
    let stale = stream.data_path.join("abandoned.parquet.sources.tmp");
    let invalid = stream.data_path.join("bad.parquet.sources");
    fs::write(&stale, b"stale tmp").unwrap();
    fs::write(&invalid, b"{").unwrap();
    assert!(stream.resolve_conversion_journals(&None).is_err());
    assert!(!stale.exists());
    assert_eq!(fs::read(&invalid).unwrap(), b"{");
    assert_eq!(fs::read(&tmp).unwrap(), bytes);
    fs::remove_file(&invalid).unwrap();
    resume_tx.send(()).unwrap();
    worker.join().unwrap().unwrap();
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(false)));
    assert_clean_residue(&stream);
}

fn capture_pairs(stream: &Stream) -> (Vec<Pair>, Vec<Pair>) {
    let (memory, disk) = stream
        .capture_staging(&Arc::new(schema(true)), |dir| {
            read_all(&listed_parquet(dir)).pairs
        })
        .unwrap();
    let mut memory = memory.iter().flat_map(batch_pairs).collect::<Vec<_>>();
    memory.sort();
    (memory, disk)
}

#[test]
fn init_flush_resolves_journal_before_orphan_part_cleanup() {
    let dir = TempDir::new().unwrap();
    let case = Case {
        boundary: Boundary::JournalInstalled,
        ..Case::default()
    };
    let stream = fixture(&dir, case);
    let output = crash_initial(&stream, case);
    let options = Arc::clone(&stream.options);
    drop(stream);
    let restarted = fresh(options);
    use std::sync::atomic::{AtomicUsize, Ordering};
    let scans = Arc::new(AtomicUsize::new(0));
    let scans_hook = Arc::clone(&scans);
    *restarted.conversion_hook.lock().unwrap() = Some(Arc::new(move |phase| {
        if matches!(phase, ConversionPhase::InventoryScan) {
            scans_hook.fetch_add(1, Ordering::Relaxed);
        }
    }));
    restarted.flush_and_convert(true, false, &None).unwrap();
    assert_eq!(
        scans.load(Ordering::Relaxed),
        1,
        "init must reuse its recovery inventory"
    );
    assert_eq!(listed_parquet(&restarted.data_path), vec![output]);
    assert_eq!(
        read_all(&restarted.parquet_files()).pairs,
        expected_pairs(false)
    );
    assert!(restarted.inprocess_arrow_files().is_empty());
}

#[test]
fn orphan_cleanup_preserves_even_zero_length_journaled_part() {
    let dir = TempDir::new().unwrap();
    let case = Case {
        boundary: Boundary::JournalInstalled,
        ..Case::default()
    };
    let stream = fixture(&dir, case);
    let output = crash_initial(&stream, case);
    clear_hook(&stream);
    let part = parquet_part_path(&output);
    fs::write(&part, []).unwrap();
    stream.recover_orphan_part_files();
    assert!(part.exists());
    assert!(stream.resolve_conversion_journals(&None).is_err());
    assert!(journal_path(&output).exists());
    assert_eq!(stream.inprocess_arrow_files().len(), 2);
    assert!(
        stream
            .arrow_files_grouped_exclude_time(SystemTime::now(), 1, true, false)
            .is_empty()
    );
}

#[test]
fn schema_failure_keeps_sources_and_memory_and_periodic_retry_succeeds() {
    use super::conversion_journal::JournalFault;
    let dir = TempDir::new().unwrap();
    let stream = fixture(
        &dir,
        Case {
            mixed: true,
            ..Case::default()
        },
    );
    *stream.journal_fault.lock().unwrap() = Some(JournalFault::Schema);
    assert!(stream.prepare_parquet(false, true, &None).is_err());
    assert!(stream.parquet_files().is_empty());
    assert_eq!(stream.inprocess_arrow_files().len(), 2);
    assert!(
        !fs::read_dir(&stream.data_path)
            .unwrap()
            .flatten()
            .any(|e| e.path().extension().is_some_and(|e| e == "sources"))
    );
    assert_eq!(capture_pairs(&stream), (expected_pairs(true), vec![]));
    stream.prepare_parquet(false, true, &None).unwrap();
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(true)));
    assert!(
        Schema::try_merge(stream.get_schemas_if_present().unwrap())
            .unwrap()
            .field_with_name("added")
            .is_ok()
    );
}

#[test]
fn snapshots_preserve_failed_group_retry_and_deferred_startup_state() {
    use super::conversion_journal::JournalFault;
    for init in [false, true] {
        let dir = TempDir::new().unwrap();
        let stream = fixture(
            &dir,
            Case {
                mixed: true,
                ..Case::default()
            },
        );
        *stream.journal_fault.lock().unwrap() = Some(JournalFault::Schema);
        assert!(stream.prepare_parquet(false, true, &None).is_err());
        let retry = lock_conversion_claims(&stream.conversion_claims)
            .retry_dirs
            .clone();
        assert!(!retry.is_empty());
        // Include a deferred candidate too: neither snapshot mode may consume
        // it or invent another startup replay obligation.
        lock_conversion_claims(&stream.conversion_claims).startup_regroup_dirs = retry.clone();
        stream.arrow_files_grouped_exclude_time(SystemTime::now(), 1, init, false);
        {
            let registry = lock_conversion_claims(&stream.conversion_claims);
            assert_eq!(registry.retry_dirs, retry);
            assert_eq!(registry.startup_regroup_dirs, retry);
        }
        stream.prepare_parquet(false, false, &None).unwrap();
        assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(true)));
        assert_clean_residue(&stream);
    }
}

#[test]
fn journal_removal_collects_processing_directory_without_an_extra_sync() {
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    stream.prepare_parquet(false, true, &None).unwrap();
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(false)));
    assert!(stream.inprocess_dirs().is_empty());
    stream.prepare_parquet(false, false, &None).unwrap();
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(false)));
    assert_clean_residue(&stream);
}

#[test]
fn retirement_cleanup_retries_after_inventory_becomes_invalid() {
    let dir = TempDir::new().unwrap();
    let stream = fixture(
        &dir,
        Case {
            multiple_dirs: true,
            ..Case::default()
        },
    );
    let options = Arc::clone(&stream.options);
    drop(stream);
    let stream = fresh(options);
    let bad = stream.data_path.join("bad.parquet.sources");
    let bad_hook = bad.clone();
    let weak = Arc::downgrade(&stream);
    *stream.conversion_hook.lock().unwrap() = Some(Arc::new(move |phase| {
        if matches!(phase, ConversionPhase::SourcesRetired) {
            fs::write(&bad_hook, b"{").unwrap();
            assert!(
                weak.upgrade()
                    .unwrap()
                    .resolve_conversion_journals(&None)
                    .is_err()
            );
        }
    }));
    stream.prepare_parquet(true, false, &None).unwrap();
    clear_hook(&stream);
    assert!(stream.inprocess_arrow_files().is_empty());
    assert!(!stream.inprocess_dirs().is_empty());
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(false)));
    assert!(stream.prepare_parquet(false, false, &None).is_err());
    fs::remove_file(bad).unwrap();
    stream.prepare_parquet(false, false, &None).unwrap();
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(false)));
    assert_clean_residue(&stream);
}

#[test]
fn unresolvable_journal_does_not_reclaim_an_unrelated_retained_group() {
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    let output = crash_initial(&stream, Case::default());
    clear_hook(&stream);
    let source = stream.inprocess_arrow_files().pop().unwrap();
    let original = fs::read(&source).unwrap();
    fs::write(&source, b"wrong source size").unwrap();
    push_extra(&stream);
    let unrelated = stream.data_path.join("processing_unrelated");
    fs::create_dir(&unrelated).unwrap();
    let extra = stream.arrow_files().pop().unwrap();
    let extra_path = unrelated.join(extra.file_name().unwrap());
    stream.move_arrow_files(vec![extra], &unrelated);
    let extra = extra_path;
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let attempts_hook = Arc::clone(&attempts);
    *stream.lifecycle_hook.lock().unwrap() = Some(Arc::new(move |phase| {
        if let LifecyclePhase::ParquetPartClosed(part) = phase {
            attempts_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            // A deterministic Ok(None) leaves valid inputs retained, as does
            // an unattributable decode failure, without a runtime retry entry.
            fs::write(part, b"invalid footer").unwrap();
        }
    }));
    stream
        .prepare_startup_sync(None)
        .unwrap()
        .execute()
        .unwrap();
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(extra.exists());
    assert!(journal_path(&output).exists());
    let deferred = lock_conversion_claims(&stream.conversion_claims)
        .startup_regroup_dirs
        .clone();
    assert_eq!(
        deferred,
        HashSet::from([source.parent().unwrap().to_path_buf()])
    );
    for _ in 0..3 {
        assert!(stream.prepare_parquet(false, false, &None).is_err());
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            lock_conversion_claims(&stream.conversion_claims).startup_regroup_dirs,
            deferred
        );
        assert!(extra.exists());
    }
    assert_eq!(
        lock_conversion_claims(&stream.conversion_claims).replay_warned_dirs,
        HashSet::from([unrelated])
    );
    *stream.lifecycle_hook.lock().unwrap() = None;
    fs::write(source, original).unwrap();
    // An explicit init pass may retry retained groups, preserving the legacy
    // restart behavior; periodic cycles above must leave this group alone.
    stream.prepare_parquet(true, false, &None).unwrap();
    assert_eq!(capture_pairs(&stream), (vec![], expected_with_extra()));
    assert_clean_residue(&stream);
}

#[test]
fn unlink_failure_reserves_sources_at_restart_and_periodic_retry_finishes() {
    use super::conversion_journal::JournalFault;
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    *stream.journal_fault.lock().unwrap() = Some(JournalFault::SourceUnlink);
    assert!(stream.prepare_parquet(false, true, &None).is_err());
    let original = read_all(&stream.parquet_files());
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(false)));
    let options = Arc::clone(&stream.options);
    drop(stream);
    let restarted = fresh(options);
    *restarted.journal_fault.lock().unwrap() = Some(JournalFault::SourceUnlink);
    let plan = restarted.prepare_startup_sync(None).unwrap();
    assert!(plan.staging_files.is_empty());
    plan.execute().unwrap();
    assert!(
        restarted
            .arrow_files_grouped_exclude_time(SystemTime::now(), 1, true, false)
            .is_empty()
    );
    assert_eq!(restarted.inprocess_arrow_files().len(), 2);
    restarted.prepare_parquet(false, false, &None).unwrap();
    assert!(restarted.inprocess_arrow_files().is_empty());
    assert_eq!(read_all(&restarted.parquet_files()), original);
}

#[test]
fn deferred_startup_regroup_retries_unjournaled_rows_without_restart() {
    use super::conversion_journal::JournalFault;
    for invalid_inventory in [false, true] {
        let dir = TempDir::new().unwrap();
        let stream = fixture(&dir, Case::default());
        let output = crash_initial(&stream, Case::default());
        clear_hook(&stream);
        let source = stream.inprocess_arrow_files().pop().unwrap();
        let extra_dir = if invalid_inventory {
            let path = stream.data_path.join("processing_unrelated");
            fs::create_dir(&path).unwrap();
            path
        } else {
            source.parent().unwrap().to_path_buf()
        };
        let extra = extra_dir.join(format!(
            "extra.{}",
            source.file_name().unwrap().to_str().unwrap()
        ));
        let batch = RecordBatch::try_new(
            Arc::new(schema(false)),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![0; 2])),
                Arc::new(Int32Array::from(vec![201, 202])),
            ],
        )
        .unwrap();
        let mut writer = arrow_ipc::writer::StreamWriter::try_new(
            File::create(&extra).unwrap(),
            batch.schema().as_ref(),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        let journal = journal_path(&output);
        let original = fs::read(&journal).unwrap();
        let options = Arc::clone(&stream.options);
        drop(stream);
        let restarted = fresh(options);
        if invalid_inventory {
            fs::write(&journal, b"{").unwrap();
        } else {
            *restarted.journal_fault.lock().unwrap() = Some(JournalFault::SourceUnlink);
        }
        let plan = restarted.prepare_startup_sync(None).unwrap();
        assert!(plan.staging_files.is_empty());
        plan.execute().unwrap();
        assert!(extra.exists());
        assert_eq!(capture_pairs(&restarted), (vec![], expected_pairs(false)));
        // Also exercise init grouping while a parseable journal reserves the
        // shared directory, independently of the early startup error above.
        if !invalid_inventory {
            let (claim, groups) =
                restarted.claim_conversion_groups(SystemTime::now(), 1, true, false);
            assert!(groups.is_empty());
            drop(claim);
        }
        fs::write(&journal, original).unwrap();
        restarted.prepare_parquet(false, false, &None).unwrap();
        let mut expected = expected_pairs(false);
        expected.extend([(201, None), (202, None)]);
        assert_eq!(capture_pairs(&restarted), (vec![], expected.clone()));
        assert_eq!(
            read_all(&listed_parquet(&restarted.data_path)).pairs,
            expected
        );
        assert!(restarted.inprocess_arrow_files().is_empty());
        assert!(!journal.exists());
        // Another periodic pass must leave the exact multiset unchanged.
        restarted.prepare_parquet(false, false, &None).unwrap();
        assert_eq!(capture_pairs(&restarted), (vec![], expected));
    }
}

#[test]
fn journal_removal_failure_allows_upload_and_empty_stream_runtime_retry() {
    use super::conversion_journal::JournalFault;
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    *stream.journal_fault.lock().unwrap() = Some(JournalFault::JournalRemoval);
    assert!(stream.prepare_parquet(false, true, &None).is_err());
    assert!(stream.inprocess_arrow_files().is_empty());
    let outputs = stream.parquet_files();
    assert_eq!(
        outputs.len(),
        1,
        "lingering journal must not hide upload eligibility"
    );
    let journal = journal_path(&outputs[0]);
    assert!(journal.exists());
    let remote = dir.path().join("remote.parquet");
    fs::copy(&outputs[0], &remote).unwrap();
    fs::remove_file(&outputs[0]).unwrap();
    // No Arrow and no local P: only prepare_parquet can own this retry.
    stream.prepare_parquet(false, false, &None).unwrap();
    assert!(!journal.exists());
    assert!(stream.parquet_files().is_empty());
    assert_eq!(read_all(&[remote]).pairs, expected_pairs(false));
}

fn edit_journal(path: &Path, edit: impl FnOnce(&mut serde_json::Value)) {
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    edit(&mut value);
    let mut journal: ConversionJournal = serde_json::from_value(value).unwrap();
    journal.resign_for_test();
    fs::write(path, serde_json::to_vec(&journal).unwrap()).unwrap();
}

#[test]
fn invalid_inventory_blocks_all_regrouping_and_repair_reopens_stream() {
    let subscriber = tracing_subscriber::fmt()
        .with_test_writer()
        .with_max_level(tracing::Level::WARN)
        .finish();
    let _logging = tracing::subscriber::set_default(subscriber);
    for bad in [
        "truncated",
        "checksum",
        "version",
        "stream",
        "relative",
        "absolute",
        "duplicate",
        "conflict",
        "oversized",
        "symlink",
    ] {
        let dir = TempDir::new().unwrap();
        let case = Case {
            boundary: Boundary::JournalInstalled,
            ..Case::default()
        };
        let stream = fixture(&dir, case);
        let output = crash_initial(&stream, case);
        clear_hook(&stream);
        let journal = journal_path(&output);
        let original = fs::read(&journal).unwrap();
        let spare = stream.data_path.join("processing_spare");
        fs::create_dir(&spare).unwrap();
        let extra_journal = stream.data_path.join("other.parquet.sources");
        match bad {
            "truncated" => fs::write(&journal, b"{").unwrap(),
            "checksum" => {
                let mut bytes = original.clone();
                let index = bytes.iter().position(|b| *b == b'1').unwrap();
                bytes[index] = b'2';
                fs::write(&journal, bytes).unwrap();
            }
            "version" => edit_journal(&journal, |v| v["record"]["version"] = 99.into()),
            "stream" => edit_journal(&journal, |v| v["record"]["stream"] = "other".into()),
            "relative" => edit_journal(&journal, |v| {
                v["record"]["sources"][0]["path"] = "../outside.arrows".into()
            }),
            "absolute" => edit_journal(&journal, |v| {
                v["record"]["sources"][0]["path"] = "/tmp/outside.arrows".into()
            }),
            "duplicate" => edit_journal(&journal, |v| {
                v["record"]["sources"][1] = v["record"]["sources"][0].clone();
            }),
            "conflict" => {
                fs::copy(&journal, &extra_journal).unwrap();
                edit_journal(&extra_journal, |v| {
                    v["record"]["output"] = "other.parquet".into()
                });
            }
            "oversized" => fs::write(&journal, vec![b' '; 4 * 1024 * 1024 + 1]).unwrap(),
            "symlink" => {
                fs::remove_file(&journal).unwrap();
                std::os::unix::fs::symlink(dir.path().join("missing"), &journal).unwrap();
            }
            _ => unreachable!(),
        }
        assert!(stream.resolve_conversion_journals(&None).is_err(), "{bad}");
        assert!(
            stream
                .arrow_files_grouped_exclude_time(SystemTime::now(), 1, true, false)
                .is_empty(),
            "{bad}"
        );
        assert!(lock_conversion_claims(&stream.conversion_claims).journals_blocked);
        let mut gated_claim = ConversionClaim::new(&stream.conversion_claims);
        assert!(
            stream
                .claim_unowned_inprocess_dirs(&mut gated_claim, true)
                .is_empty(),
            "invalid journal must gate even unrelated processing_spare: {bad}"
        );
        assert_eq!(stream.inprocess_arrow_files().len(), 2);
        assert!(parquet_part_path(&output).exists());
        assert!(stream.parquet_files().is_empty());
        stream.recover_orphan_part_files();
        assert!(parquet_part_path(&output).exists());
        // An independent stream's recovery/conversion remains available.
        let other = fixture_named(&dir, Case::default(), "issue95-unaffected");
        other.prepare_parquet(false, true, &None).unwrap();
        assert_eq!(
            read_all(&other.parquet_files()).pairs,
            expected_pairs(false)
        );
        if bad == "conflict" {
            fs::remove_file(extra_journal).unwrap();
        }
        if bad == "symlink" {
            fs::remove_file(&journal).unwrap();
        }
        fs::write(&journal, original).unwrap();
        stream.resolve_conversion_journals(&None).unwrap();
        assert!(!lock_conversion_claims(&stream.conversion_claims).journals_blocked);
        let mut reopened_claim = ConversionClaim::new(&stream.conversion_claims);
        assert!(
            stream
                .claim_unowned_inprocess_dirs(&mut reopened_claim, true)
                .is_empty()
        );
        assert!(
            !spare.exists(),
            "the unreserved empty directory is collected"
        );
        assert_eq!(listed_parquet(&stream.data_path), vec![output]);
        assert_eq!(
            read_all(&stream.parquet_files()).pairs,
            expected_pairs(false)
        );
    }
}

#[test]
fn source_size_mismatch_retains_journal_and_directory_reservation() {
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    let output = crash_initial(&stream, Case::default());
    clear_hook(&stream);
    let source = stream.inprocess_arrow_files().pop().unwrap();
    let original = fs::read(&source).unwrap();
    fs::write(&source, b"replacement of different size").unwrap();
    assert!(stream.resolve_conversion_journals(&None).is_err());
    assert!(journal_path(&output).exists());
    assert!(source.exists());
    assert!(source.parent().unwrap().exists());
    assert!(!lock_conversion_claims(&stream.conversion_claims).journals_blocked);
    assert!(
        stream
            .arrow_files_grouped_exclude_time(SystemTime::now(), 1, true, false)
            .is_empty()
    );
    fs::write(source, original).unwrap();
    stream.resolve_conversion_journals(&None).unwrap();
    assert_eq!(
        read_all(&stream.parquet_files()).pairs,
        expected_pairs(false)
    );
}

#[test]
fn unjournaled_legacy_processing_sources_still_replay_possible_duplicates() {
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    let output = crash_initial(&stream, Case::default());
    // Model pre-journal staging: lineage cannot be reconstructed automatically.
    fs::remove_file(journal_path(&output)).unwrap();
    clear_hook(&stream);
    stream
        .prepare_startup_sync(None)
        .unwrap()
        .execute()
        .unwrap();
    let mut duplicated = expected_pairs(false);
    duplicated.extend(expected_pairs(false));
    duplicated.sort();
    assert_eq!(read_all(&stream.parquet_files()).pairs, duplicated);
}

#[test]
fn live_conversion_journal_is_skipped_by_resolver_and_init_grouping() {
    use std::sync::mpsc::channel;
    use std::time::Duration;
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    let (paused_tx, paused_rx) = channel();
    let (resume_tx, resume_rx) = channel();
    let resume_rx = Mutex::new(resume_rx);
    *stream.conversion_hook.lock().unwrap() = Some(Arc::new(move |phase| {
        if matches!(phase, ConversionPhase::JournalInstalled) {
            paused_tx.send(()).unwrap();
            resume_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20))
                .unwrap();
        }
    }));
    let converter = {
        let stream = Arc::clone(&stream);
        std::thread::spawn(move || stream.prepare_parquet(false, true, &None))
    };
    paused_rx.recv_timeout(Duration::from_secs(20)).unwrap();
    stream.resolve_conversion_journals(&None).unwrap();
    assert!(
        stream
            .arrow_files_grouped_exclude_time(SystemTime::now(), 1, true, false)
            .is_empty()
    );
    assert_eq!(capture_pairs(&stream), (expected_pairs(false), vec![]));
    assert_eq!(stream.inprocess_arrow_files().len(), 2);
    resume_tx.send(()).unwrap();
    converter.join().unwrap().unwrap();
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(false)));
}

#[test]
fn query_capture_sees_memory_xor_parquet_during_conversion_and_resolver_publication() {
    use std::sync::mpsc::{TryRecvError, channel};
    use std::time::Duration;
    for resolver in [false, true] {
        let dir = TempDir::new().unwrap();
        let stream = fixture(&dir, Case::default());
        if resolver {
            crash_initial(
                &stream,
                Case {
                    boundary: Boundary::JournalInstalled,
                    ..Case::default()
                },
            );
            clear_hook(&stream);
        }
        assert_eq!(capture_pairs(&stream), (expected_pairs(false), vec![]));
        let (paused_tx, paused_rx) = channel();
        let (resume_tx, resume_rx) = channel();
        let resume_rx = Mutex::new(resume_rx);
        let weak = Arc::downgrade(&stream);
        *stream.conversion_hook.lock().unwrap() = Some(Arc::new(move |phase| {
            let hit = if resolver {
                matches!(phase, ConversionPhase::Published)
            } else {
                matches!(phase, ConversionPhase::AfterPublish)
            };
            if hit {
                assert_eq!(
                    weak.upgrade().unwrap().publication.try_read().is_err(),
                    resolver
                );
                paused_tx.send(()).unwrap();
                resume_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(20))
                    .unwrap();
            }
        }));
        let worker = {
            let stream = Arc::clone(&stream);
            std::thread::spawn(move || {
                if resolver {
                    stream.resolve_conversion_journals(&None)
                } else {
                    stream.prepare_parquet(false, true, &None)
                }
            })
        };
        paused_rx.recv_timeout(Duration::from_secs(20)).unwrap();
        let (captured_tx, captured_rx) = channel();
        let (started_tx, started_rx) = channel();
        let query = {
            let stream = Arc::clone(&stream);
            std::thread::spawn(move || {
                assert_eq!(stream.publication.try_read().is_err(), resolver);
                started_tx.send(()).unwrap();
                captured_tx.send(capture_pairs(&stream)).unwrap();
            })
        };
        started_rx.recv_timeout(Duration::from_secs(20)).unwrap();
        if resolver {
            assert!(matches!(captured_rx.try_recv(), Err(TryRecvError::Empty)));
            resume_tx.send(()).unwrap();
            assert_eq!(
                captured_rx.recv_timeout(Duration::from_secs(20)).unwrap(),
                (vec![], expected_pairs(false))
            );
        } else {
            assert_eq!(
                captured_rx.recv_timeout(Duration::from_secs(20)).unwrap(),
                (vec![], expected_pairs(false))
            );
            resume_tx.send(()).unwrap();
        }
        query.join().unwrap();
        worker.join().unwrap().unwrap();
        assert_eq!(
            read_all(&stream.parquet_files()).pairs,
            expected_pairs(false)
        );
    }
}

#[test]
fn resolver_interrupted_after_each_remaining_unlink_keeps_exact_values() {
    for removed_source in [0, 1] {
        let dir = TempDir::new().unwrap();
        let remote = dir.path().join("remote");
        fs::create_dir(&remote).unwrap();
        let case = Case {
            removed_source: Some(removed_source),
            multiple_dirs: true,
            mixed: true,
            ..Case::default()
        };
        let stream = fixture(&dir, case);
        let output = crash_initial(&stream, case);
        let options = Arc::clone(&stream.options);
        drop(stream);
        let restarted = fresh(Arc::clone(&options));
        *restarted.conversion_hook.lock().unwrap() = Some(Arc::new(|phase| {
            if let ConversionPhase::SourceRemoved { ordinal, .. } = phase {
                assert_eq!(ordinal, 1);
                panic!("{CRASH}");
            }
        }));
        assert_injected_crash(|| {
            restarted
                .prepare_startup_sync(None)
                .unwrap()
                .execute()
                .unwrap()
        });
        assert!(restarted.inprocess_arrow_files().is_empty());
        assert!(journal_path(&output).exists());
        drop(restarted);
        let mut previous = None;
        for _ in 0..3 {
            let restarted = fresh(Arc::clone(&options));
            restarted
                .prepare_startup_sync(None)
                .unwrap()
                .execute()
                .unwrap();
            let current = snapshot(&restarted, &remote);
            assert_eq!(
                current.pairs,
                expected_pairs(true),
                "exactly-once values and NULLs"
            );
            assert_eq!(
                current.parquet_sha256.keys().cloned().collect::<Vec<_>>(),
                vec![output.clone()]
            );
            if let Some(previous) = previous {
                assert_eq!(current, previous);
            }
            previous = Some(current);
        }
    }
}

#[test]
fn publication_collision_retains_original_part_journal_and_pending_memory() {
    let dir = TempDir::new().unwrap();
    let case = Case {
        boundary: Boundary::JournalInstalled,
        ..Case::default()
    };
    let stream = fixture(&dir, case);
    let output = crash_initial(&stream, case);
    clear_hook(&stream);
    let part = parquet_part_path(&output);
    let original = fs::read(&part).unwrap();
    fs::write(&output, b"unrelated existing output").unwrap();
    assert!(stream.resolve_conversion_journals(&None).is_err());
    assert_eq!(fs::read(&part).unwrap(), original);
    assert_eq!(fs::read(&output).unwrap(), b"unrelated existing output");
    assert!(journal_path(&output).exists());
    assert_eq!(stream.inprocess_arrow_files().len(), 2);
    assert_eq!(
        stream
            .recordbatches_cloned(&Arc::new(schema(false)))
            .unwrap()
            .iter()
            .flat_map(batch_pairs)
            .collect::<Vec<_>>()
            .len(),
        4
    );
    fs::remove_file(&output).unwrap();
    stream.resolve_conversion_journals(&None).unwrap();
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(false)));
}

#[test]
fn poisoned_publication_never_discards_journaled_part() {
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _guard = stream.publication.write().unwrap();
            panic!("poison publication for test");
        }))
        .is_err()
    );
    assert!(stream.prepare_parquet(false, true, &None).is_err());
    assert!(stream.parquet_files().is_empty());
    let parts: Vec<_> = fs::read_dir(&stream.data_path)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.to_string_lossy().ends_with(".parquet.part"))
        .collect();
    assert_eq!(parts.len(), 1);
    assert!(has_journal_for_part(&parts[0]));
    assert_eq!(read_all(&parts).pairs, expected_pairs(false));
    assert_eq!(stream.inprocess_arrow_files().len(), 2);
    assert!(
        stream
            .capture_staging(&Arc::new(schema(false)), |_| ())
            .is_err()
    );
    assert_eq!(
        stream
            .recordbatches_cloned(&Arc::new(schema(false)))
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        4
    );
    let options = Arc::clone(&stream.options);
    drop(stream);
    let restarted = fresh(options);
    restarted
        .prepare_startup_sync(None)
        .unwrap()
        .execute()
        .unwrap();
    assert_eq!(
        read_all(&restarted.parquet_files()).pairs,
        expected_pairs(false)
    );
}

#[test]
fn unreadable_footer_retains_journal_and_all_sources() {
    let dir = TempDir::new().unwrap();
    let case = Case {
        boundary: Boundary::JournalInstalled,
        ..Case::default()
    };
    let stream = fixture(&dir, case);
    let output = crash_initial(&stream, case);
    clear_hook(&stream);
    let part = parquet_part_path(&output);
    let original = fs::read(&part).unwrap();
    let mut corrupted = original.clone();
    let len = corrupted.len();
    corrupted[len - 4..].fill(0);
    fs::write(&part, corrupted).unwrap();
    assert!(stream.resolve_conversion_journals(&None).is_err());
    assert!(part.exists());
    assert!(journal_path(&output).exists());
    assert_eq!(stream.inprocess_arrow_files().len(), 2);
    fs::write(&part, original).unwrap();
    stream.resolve_conversion_journals(&None).unwrap();
    assert_eq!(
        read_all(&stream.parquet_files()).pairs,
        expected_pairs(false)
    );
}

#[test]
fn empty_source_directories_remain_reserved_until_journal_collection() {
    use super::conversion_journal::JournalFault;
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    let now = SystemTime::now();
    let (claim, mut groups) = stream.claim_conversion_groups(now, 4242, false, true);
    let (output, sources) = groups.pop().unwrap();
    let parent = sources[0].parent().unwrap().to_path_buf();
    assert_eq!(parent, Stream::inprocess_folder(&stream.data_path, 4242));
    *stream.journal_fault.lock().unwrap() = Some(JournalFault::JournalRemoval);
    assert!(
        stream
            .convert_arrow_group(output.clone(), sources, None, None, &None)
            .is_err()
    );
    drop(claim);
    assert!(parent.is_dir());
    assert_eq!(fs::read_dir(&parent).unwrap().count(), 0);
    // Even if external housekeeping removed the empty directory, a surviving
    // journal prevents a runtime conversion from taking the same path.
    fs::remove_dir(&parent).unwrap();
    let mut new_claim = ConversionClaim::new(&stream.conversion_claims);
    let new_dir = stream
        .claim_new_inprocess_folder(&mut new_claim, 4242)
        .unwrap();
    assert_ne!(new_dir, parent);
    stream.prepare_parquet(false, false, &None).unwrap();
    assert!(!journal_path(&output).exists());
    assert!(!parent.exists());
}

#[test]
fn static_schema_conversion_preserves_no_staging_policy() {
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    stream.metadata.write().unwrap().static_schema_flag = true;
    for file in stream.schema_files() {
        fs::remove_file(file).unwrap();
    }
    stream.prepare_parquet(false, true, &None).unwrap();
    assert!(stream.schema_files().is_empty());
    assert_eq!(
        read_all(&stream.parquet_files()).pairs,
        expected_pairs(false)
    );
}

#[test]
fn conversion_schema_cache_skips_second_group_and_retire_skips_inventory() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    let writes = Arc::new(AtomicUsize::new(0));
    let scans = Arc::new(AtomicUsize::new(0));
    let writes_hook = Arc::clone(&writes);
    let scans_hook = Arc::clone(&scans);
    let weak = Arc::downgrade(&stream);
    *stream.conversion_hook.lock().unwrap() = Some(Arc::new(move |phase| match phase {
        ConversionPhase::SchemaStaged => {
            writes_hook.fetch_add(1, Ordering::Relaxed);
        }
        ConversionPhase::InventoryScan => {
            // Inventory must not scan while holding the claims lock.
            assert!(weak.upgrade().unwrap().conversion_claims.try_lock().is_ok());
            scans_hook.fetch_add(1, Ordering::Relaxed);
        }
        _ => {}
    }));
    // Preserve another group with the same schema in the root for cycle two.
    let root_sources = stream.arrow_files();
    let saved: Vec<_> = root_sources
        .iter()
        .map(|path| (path.clone(), fs::read(path).unwrap()))
        .collect();
    stream.prepare_parquet(false, true, &None).unwrap();
    assert_eq!(writes.load(Ordering::Relaxed), 1);
    assert_eq!(scans.load(Ordering::Relaxed), 1);
    for (path, bytes) in saved {
        fs::write(path, bytes).unwrap();
    }
    stream.prepare_parquet(false, true, &None).unwrap();
    assert_eq!(
        writes.load(Ordering::Relaxed),
        1,
        "covered schema must not be written twice"
    );
    assert_eq!(
        scans.load(Ordering::Relaxed),
        2,
        "one journal inventory per healthy cycle, none in retire"
    );
    let mut twice = expected_pairs(false);
    twice.extend(expected_pairs(false));
    twice.sort();
    assert_eq!(capture_pairs(&stream), (vec![], twice));
    assert_clean_residue(&stream);
}

#[test]
fn schema_conflict_still_publishes_exactly_once_and_reports_cycle_error() {
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    fs::write(
        stream.data_path.join(".ingestor.conflict.schema"),
        serde_json::to_vec(&Schema::new(vec![Field::new("id", DataType::Utf8, false)])).unwrap(),
    )
    .unwrap();
    // The staged schema files disagree with each other, not with the stream
    // or with the group, so the group is published, and that is counted.
    let conflicts = || {
        metrics::STAGED_SCHEMA_CONFLICTS
            .with_label_values(&[NAME, DEFAULT_TENANT])
            .get()
    };
    let before = conflicts();
    assert!(matches!(
        stream.prepare_parquet(false, true, &None),
        Err(StagingError::Arrow(_))
    ));
    assert!(conflicts() > before);
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(false)));
    assert_clean_residue(&stream);
    let options = Arc::clone(&stream.options);
    drop(stream);
    let restarted = fresh(options);
    restarted.prepare_parquet(true, false, &None).unwrap();
    restarted.prepare_parquet(false, false, &None).unwrap();
    assert_eq!(capture_pairs(&restarted), (vec![], expected_pairs(false)));
    assert_clean_residue(&restarted);
}

#[test]
fn uploader_deleted_schema_is_restaged_with_cached_and_new_fields() {
    let dir = TempDir::new().unwrap();
    let stream = fixture(
        &dir,
        Case {
            mixed: true,
            ..Case::default()
        },
    );
    stream.stage_conversion_schema(schema(false)).unwrap();
    fs::remove_file(stream.data_path.join(".schema")).unwrap();
    stream.prepare_parquet(false, true, &None).unwrap();
    let staged = Schema::try_merge(stream.get_schemas_if_present().unwrap()).unwrap();
    assert!(staged.contains(&schema(true)));
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(true)));
    assert_clean_residue(&stream);
    // Even a covered group is restaged after an uploader deletion.
    fs::remove_file(stream.data_path.join(".schema")).unwrap();
    stream.stage_conversion_schema(schema(false)).unwrap();
    let staged = Schema::try_merge(stream.get_schemas_if_present().unwrap()).unwrap();
    assert!(
        staged.contains(&schema(true)),
        "cached union preserves earlier fields"
    );
}

#[test]
fn deterministic_pre_journal_failure_stops_encoding_until_restart() {
    use super::conversion_journal::JournalFault;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    let encodes = Arc::new(AtomicUsize::new(0));
    let encodes_hook = Arc::clone(&encodes);
    let weak = Arc::downgrade(&stream);
    *stream.conversion_hook.lock().unwrap() = Some(Arc::new(move |phase| {
        if matches!(phase, ConversionPhase::PartSynced) {
            encodes_hook.fetch_add(1, Ordering::Relaxed);
            *weak.upgrade().unwrap().journal_fault.lock().unwrap() = Some(JournalFault::Schema);
        }
    }));
    for attempt in 0..MAX_CONVERSION_ATTEMPTS + 4 {
        let result = stream.prepare_parquet(false, attempt == 0, &None);
        assert_eq!(result.is_err(), attempt < MAX_CONVERSION_ATTEMPTS);
    }
    assert_eq!(encodes.load(Ordering::Relaxed), MAX_CONVERSION_ATTEMPTS);
    assert_eq!(capture_pairs(&stream), (expected_pairs(false), vec![]));
    assert!(listed_parquet(&stream.data_path).is_empty());
    assert!(fs::read_dir(&stream.data_path).unwrap().all(|e| {
        !e.unwrap()
            .path()
            .to_string_lossy()
            .ends_with(".parquet.part")
    }));
    let options = Arc::clone(&stream.options);
    drop(stream);
    let restarted = fresh(options);
    restarted.prepare_parquet(true, false, &None).unwrap();
    assert_eq!(capture_pairs(&restarted), (vec![], expected_pairs(false)));
    assert_clean_residue(&restarted);
    let registry = lock_conversion_claims(&restarted.conversion_claims);
    assert!(registry.retry_attempts.is_empty());
    assert!(registry.replay_warned_dirs.is_empty());
}

#[test]
fn removed_directory_prunes_exhausted_retry_and_replay_warning() {
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    let gone = stream.data_path.join("processing_gone");
    let corrupt_dir = stream.data_path.join("processing_corrupt");
    fs::create_dir(&corrupt_dir).unwrap();
    let corrupt = corrupt_dir.join("invalid.arrows");
    fs::write(&corrupt, b"invalid IPC").unwrap();
    {
        let mut registry = lock_conversion_claims(&stream.conversion_claims);
        registry.retry_dirs.insert(gone.clone());
        registry
            .retry_attempts
            .insert(gone.clone(), MAX_CONVERSION_ATTEMPTS);
        registry.replay_warned_dirs.insert(gone);
        registry.retry_attempts.insert(corrupt_dir.clone(), 1);
        registry.replay_warned_dirs.insert(corrupt_dir.clone());
    }
    stream.remove_invalid_arrow_files(&[corrupt], &None);
    assert!(!corrupt_dir.exists());
    assert!(
        !lock_conversion_claims(&stream.conversion_claims)
            .retry_attempts
            .contains_key(&corrupt_dir)
    );
    stream.prepare_parquet(false, true, &None).unwrap();
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(false)));
    assert_clean_residue(&stream);
    let registry = lock_conversion_claims(&stream.conversion_claims);
    assert!(registry.retry_attempts.is_empty());
    assert!(registry.replay_warned_dirs.is_empty());
}

#[test]
fn cycle_schema_merge_is_deferred_and_preserves_first_error() {
    let incompatible = vec![
        schema(false),
        Schema::new(vec![Field::new("id", DataType::Utf8, false)]),
    ];
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    // Preparation does not need a union across independently published groups.
    stream
        .finish_arrow_file_conversion(ArrowFileConversionOutcome {
            schemas: incompatible.clone(),
            ..Default::default()
        })
        .unwrap();
    assert!(matches!(
        ArrowFileConversionOutcome {
            schemas: incompatible.clone(),
            ..Default::default()
        }
        .into_result(),
        Err(StagingError::Arrow(_))
    ));
    let error = ArrowFileConversionOutcome {
        schemas: incompatible,
        first_error: Some(std::io::Error::other("original group error").into()),
        ..Default::default()
    }
    .into_result()
    .unwrap_err();
    assert!(error.to_string().contains("original group error"));
}

#[test]
fn failed_part_sync_removes_unjournaled_part_and_retries_sources() {
    use super::conversion_journal::JournalFault;
    let dir = TempDir::new().unwrap();
    let stream = fixture(&dir, Case::default());
    *stream.journal_fault.lock().unwrap() = Some(JournalFault::PartSync);
    assert!(stream.prepare_parquet(false, true, &None).is_err());
    assert_eq!(capture_pairs(&stream), (expected_pairs(false), vec![]));
    assert!(fs::read_dir(&stream.data_path).unwrap().all(|entry| {
        let path = entry.unwrap().path();
        !path.to_string_lossy().ends_with(".parquet.part")
            && !path.to_string_lossy().ends_with(".sources")
    }));
    stream.prepare_parquet(false, false, &None).unwrap();
    assert_eq!(capture_pairs(&stream), (vec![], expected_pairs(false)));
    assert_clean_residue(&stream);
}

#[test]
fn zstd_parquet_and_compressed_staging_zero_memory_recovers_every_boundary() {
    use crate::parseable::staging::{StagingMemoryBudget, writer::MemWriter};

    for boundary in [
        Boundary::PartSynced,
        Boundary::JournalInstalled,
        Boundary::AfterPublish,
        Boundary::SourcesRetired,
    ] {
        let dir = TempDir::new().unwrap();
        let options = Arc::new(Options {
            local_staging_path: dir.path().to_path_buf(),
            row_group_size: 1048576,
            parquet_compression: crate::option::Compression::Zstd,
            ..Default::default()
        });
        let stream = fresh(options.clone());
        // Force disk-only staging (0-byte memory budget) with batches above the
        // IPC compression threshold (>= 100 rows) and Zstd Parquet output.
        let budget = StagingMemoryBudget::new(0);
        stream.writer.lock().unwrap().mem = Some(MemWriter::with_budget(budget));
        stream.stage_schema_file(schema(false)).unwrap();

        let now = DateTime::parse_from_rfc3339("2020-01-02T12:34:30.500Z")
            .unwrap()
            .with_timezone(&Utc);
        let total_rows = 250i32;
        for (key, start, end) in [("batch-a", 0, 125), ("batch-b", 125, total_rows)] {
            let count = (end - start) as usize;
            let columns: Vec<ArrayRef> = vec![
                Arc::new(TimestampMillisecondArray::from(vec![
                    now.timestamp_millis();
                    count
                ])),
                Arc::new(Int32Array::from((start..end).collect::<Vec<_>>())),
            ];
            let batch = RecordBatch::try_new(Arc::new(schema(false)), columns).unwrap();
            stream
                .push(
                    key,
                    &batch,
                    now.naive_utc(),
                    &HashMap::new(),
                    StreamType::UserDefined,
                )
                .unwrap();
        }
        // Before flush, disk-backed capture must see every acknowledged row.
        let expected: Vec<Pair> = (0..total_rows).map(|id| (id, None)).collect();
        let (mut staged_before_flush, parquet_before_flush) = capture_pairs(&stream);
        staged_before_flush.sort();
        assert_eq!(staged_before_flush, expected, "boundary={boundary:?}");
        assert!(parquet_before_flush.is_empty());

        stream.flush_with_clock(true, || now).unwrap();
        arm_boundary(&stream, boundary);
        let crashed = catch_unwind(AssertUnwindSafe(|| {
            let _ = stream.prepare_parquet(false, true, &None);
        }));
        assert!(crashed.is_err(), "expected crash at {boundary:?}");
        drop(stream);

        // Fresh Stream restart recovers and converges cleanly over two cycles.
        for _ in 0..2 {
            let restarted = fresh(options.clone());
            restarted
                .prepare_startup_sync(None)
                .unwrap()
                .execute()
                .unwrap();
            restarted.prepare_parquet(false, true, &None).unwrap();
            let (staged_after, mut parquet_after) = capture_pairs(&restarted);
            parquet_after.sort();
            assert!(staged_after.is_empty(), "boundary={boundary:?}");
            assert_eq!(parquet_after, expected, "boundary={boundary:?}");
            assert_clean_residue(&restarted);
        }
    }
}

fn push_id_range_at(stream: &Stream, key: &str, ids: std::ops::Range<i32>, at: DateTime<Utc>) {
    let count = ids.len();
    let batch = RecordBatch::try_new(
        Arc::new(schema(false)),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![
                at.timestamp_millis();
                count
            ])),
            Arc::new(Int32Array::from(ids.collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    stream
        .push(
            key,
            &batch,
            at.naive_utc(),
            &HashMap::new(),
            StreamType::UserDefined,
        )
        .unwrap();
}

#[test]
fn sigkill_orphan_part_in_current_minute_is_immediately_queryable_and_converts_once() {
    for (use_init_flush, append_truncated_tail) in
        [(false, false), (false, true), (true, false), (true, true)]
    {
        let dir = TempDir::new().unwrap();
        let options = Arc::new(Options {
            local_staging_path: dir.path().to_path_buf(),
            row_group_size: 1048576,
            ..Default::default()
        });
        let stream = fresh(Arc::clone(&options));
        stream.writer.lock().unwrap().mem = Some(Default::default());
        stream.stage_schema_file(schema(false)).unwrap();

        // Stage both a compressed batch (>= 100 rows) and a small uncompressed batch
        // in the current wall-clock minute.
        let now = Utc::now();
        push_id_range_at(&stream, "schema-a", 0..120, now);
        push_id_range_at(&stream, "schema-a", 120..135, now);

        // Simulate SIGKILL: Drop (EOS marker + rename) never runs, leaving an
        // open `.data.arrows.part` file in the root staging directory.
        let leaked = stream.writer.lock().unwrap().take_flushable_disk(true);
        assert_eq!(leaked.len(), 1);
        let part_path = leaked.values().next().unwrap().path().to_path_buf();
        std::mem::forget(leaked);
        drop(stream);

        if append_truncated_tail {
            // Simulate a crash mid-write of an unacknowledged batch after the
            // last flushed IPC message boundary.
            use std::io::Write;
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(&part_path)
                .unwrap();
            f.write_all(&[0xff, 0xff, 0xff, 0xff, 0x40, 0x00, 0x00, 0x00, 0xde, 0xad])
                .unwrap();
        }
        assert!(part_path.exists());

        // Restart inside the SAME minute with a fresh Stream (empty mem.pending).
        let restarted = fresh(Arc::clone(&options));
        restarted.writer.lock().unwrap().mem = Some(Default::default());
        if use_init_flush {
            restarted.flush_and_convert(true, false, &None).unwrap();
        } else {
            restarted
                .prepare_startup_sync(None)
                .unwrap()
                .execute()
                .unwrap();
        }

        // The orphan `.part` was renamed to root `.arrows`, and NOT yet converted
        // to Parquet because startup init skips root `.arrows` files.
        assert!(!part_path.exists());
        assert_eq!(restarted.arrow_files().len(), 1);
        assert!(restarted.parquet_files().is_empty());

        let expected: Vec<Pair> = (0..135).map(|id| (id, None)).collect();

        // Immediately queryable BEFORE minute rollover or shutdown!
        assert_eq!(
            capture_pairs(&restarted),
            (expected.clone(), vec![]),
            "recovered rows must be visible immediately (init={use_init_flush}, tail={append_truncated_tail})"
        );

        // Also exercise the DataFusion disk-source path (`capture_staging_sources`).
        let (capture, parquet) = restarted
            .capture_staging_sources(&Arc::new(schema(false)), |dir| listed_parquet(dir))
            .unwrap();
        assert!(parquet.is_empty());
        assert_eq!(capture.disk.len(), 1);
        let plan = capture.disk[0].plan_prefix().unwrap();
        assert_eq!(plan.messages.len(), 2);

        // A second startup recovery pass must be idempotent (no duplicate pending entry).
        restarted
            .prepare_startup_sync(None)
            .unwrap()
            .execute()
            .unwrap();
        assert_eq!(capture_pairs(&restarted), (expected.clone(), vec![]));

        // Periodic sync inside the same minute keeps the file in root, still visible once.
        restarted.prepare_parquet(false, false, &None).unwrap();
        assert_eq!(restarted.arrow_files().len(), 1);
        assert_eq!(capture_pairs(&restarted), (expected.clone(), vec![]));

        // Minute rollover (periodic sync) converts to Parquet and releases pending atomically.
        next_periodic_cycle(&restarted);
        restarted.prepare_parquet(false, false, &None).unwrap();
        assert_eq!(capture_pairs(&restarted), (vec![], expected));
        assert_clean_residue(&restarted);
    }
}

#[test]
fn preexisting_root_arrow_on_restart_is_immediately_queryable_and_converts_once() {
    for shutdown_convert in [false, true] {
        let dir = TempDir::new().unwrap();
        let options = Arc::new(Options {
            local_staging_path: dir.path().to_path_buf(),
            row_group_size: 1048576,
            ..Default::default()
        });
        let stream = fresh(Arc::clone(&options));
        stream.writer.lock().unwrap().mem = Some(Default::default());
        stream.stage_schema_file(schema(false)).unwrap();

        let now = Utc::now();
        push_id_range_at(&stream, "schema-a", 0..110, now);
        push_id_range_at(&stream, "schema-b", 110..125, now);
        // Flush seals `.part` -> `.arrows` (with 8-byte EOS marker) in root/.
        stream.flush_with_clock(true, || now).unwrap();
        assert_eq!(stream.arrow_files().len(), 2);
        assert!(stream.parquet_files().is_empty());
        drop(stream);

        // Restart with a fresh Stream while sealed `.arrows` already sit in root/.
        let restarted = fresh(Arc::clone(&options));
        restarted.writer.lock().unwrap().mem = Some(Default::default());
        restarted
            .prepare_startup_sync(None)
            .unwrap()
            .execute()
            .unwrap();

        assert_eq!(restarted.arrow_files().len(), 2);
        assert!(restarted.parquet_files().is_empty());

        let expected: Vec<Pair> = (0..125).map(|id| (id, None)).collect();
        // Immediately queryable before rollover or shutdown!
        assert_eq!(
            capture_pairs(&restarted),
            (expected.clone(), vec![]),
            "pre-existing root .arrows must be queryable immediately"
        );

        // Idempotent across repeated init passes.
        restarted.flush_and_convert(true, false, &None).unwrap();
        assert_eq!(capture_pairs(&restarted), (expected.clone(), vec![]));

        // Convert via either periodic rollover or shutdown sync: zero duplicates.
        if shutdown_convert {
            restarted.prepare_parquet(false, true, &None).unwrap();
        } else {
            next_periodic_cycle(&restarted);
            restarted.prepare_parquet(false, false, &None).unwrap();
        }
        assert_eq!(capture_pairs(&restarted), (vec![], expected));
        assert_clean_residue(&restarted);
    }

    // With memory staging disabled (`writer.mem = None`), unconverted rows
    // remain intentionally unqueried until Parquet conversion.
    let dir = TempDir::new().unwrap();
    let options = Arc::new(Options {
        local_staging_path: dir.path().to_path_buf(),
        row_group_size: 1048576,
        ..Default::default()
    });
    let stream = fresh(Arc::clone(&options));
    stream.stage_schema_file(schema(false)).unwrap();
    let now = Utc::now();
    push_id_range_at(&stream, "schema-a", 0..10, now);
    stream.flush_with_clock(true, || now).unwrap();
    drop(stream);

    let restarted = fresh(Arc::clone(&options));
    restarted.writer.lock().unwrap().mem = None;
    restarted
        .prepare_startup_sync(None)
        .unwrap()
        .execute()
        .unwrap();
    assert_eq!(capture_pairs(&restarted), (vec![], vec![]));
    restarted.prepare_parquet(false, true, &None).unwrap();
    assert_eq!(
        capture_pairs(&restarted),
        (vec![], (0..10).map(|id| (id, None)).collect())
    );
}

#[test]
fn same_minute_ingestion_after_restart_coexists_with_recovered_rows_without_collision_or_loss() {
    // Part 1: Subsequent ingest into the exact same key and minute AFTER startup recovery,
    // plus pre-existing root .arrows + recovered .part + concurrent query capture during conversion.
    {
        let dir = TempDir::new().unwrap();
        let options = Arc::new(Options {
            local_staging_path: dir.path().to_path_buf(),
            row_group_size: 1048576,
            ..Default::default()
        });
        let stream = fresh(Arc::clone(&options));
        stream.writer.lock().unwrap().mem = Some(Default::default());
        stream.stage_schema_file(schema(false)).unwrap();

        let now = Utc::now();
        // Sealed root `.arrows` holding 0..50
        push_id_range_at(&stream, "schema-a", 0..50, now);
        stream.flush_with_clock(true, || now).unwrap();
        // Open `.part` (SIGKILL orphan) holding 50..200 for the exact same key and minute
        push_id_range_at(&stream, "schema-a", 50..200, now);
        let leaked = stream.writer.lock().unwrap().take_flushable_disk(true);
        std::mem::forget(leaked);
        drop(stream);

        let restarted = fresh(Arc::clone(&options));
        restarted.writer.lock().unwrap().mem = Some(Default::default());
        restarted
            .prepare_startup_sync(None)
            .unwrap()
            .execute()
            .unwrap();

        let recovered_expected: Vec<Pair> = (0..200).map(|id| (id, None)).collect();
        assert_eq!(capture_pairs(&restarted), (recovered_expected, vec![]));

        // Subsequent ingestion into the exact same schema key and minute.
        push_id_range_at(&restarted, "schema-a", 200..350, now);
        let all_expected: Vec<Pair> = (0..350).map(|id| (id, None)).collect();
        assert_eq!(capture_pairs(&restarted), (all_expected.clone(), vec![]));

        // Flush the new writer (must not clobber recovered `.arrows`), still visible once.
        restarted.flush_with_clock(true, || now).unwrap();
        assert_eq!(restarted.arrow_files().len(), 3);
        assert_eq!(capture_pairs(&restarted), (all_expected.clone(), vec![]));

        // Concurrent queries during conversion must observe exact-once handoff
        // (zero gaps and zero duplicates at every point in time).
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done_reader = Arc::clone(&done);
        let reader_stream = Arc::clone(&restarted);
        let expected_for_reader = all_expected.clone();
        let querier = std::thread::spawn(move || {
            let mut checks = 0usize;
            while !done_reader.load(std::sync::atomic::Ordering::Acquire) || checks == 0 {
                let (staged, parquet) = capture_pairs(&reader_stream);
                let mut combined = staged;
                combined.extend(parquet);
                combined.sort();
                assert_eq!(
                    combined, expected_for_reader,
                    "query capture must see every row exactly once during conversion"
                );
                checks += 1;
            }
            checks
        });

        restarted.prepare_parquet(false, true, &None).unwrap();
        done.store(true, std::sync::atomic::Ordering::Release);
        assert!(querier.join().unwrap() > 0);
        assert_eq!(capture_pairs(&restarted), (vec![], all_expected));
        assert_clean_residue(&restarted);
    }

    // Part 2: Concurrent/early ingestion into the exact same key and minute BEFORE
    // startup recovery reaches the stream.
    {
        let dir = TempDir::new().unwrap();
        let options = Arc::new(Options {
            local_staging_path: dir.path().to_path_buf(),
            row_group_size: 1048576,
            ..Default::default()
        });
        let stream = fresh(Arc::clone(&options));
        stream.writer.lock().unwrap().mem = Some(Default::default());
        stream.stage_schema_file(schema(false)).unwrap();

        let now = Utc::now();
        push_id_range_at(&stream, "schema-a", 0..150, now);
        let leaked = stream.writer.lock().unwrap().take_flushable_disk(true);
        std::mem::forget(leaked);
        drop(stream);

        let restarted = fresh(Arc::clone(&options));
        restarted.writer.lock().unwrap().mem = Some(Default::default());
        // Ingest arrives for the same key and minute BEFORE startup recovery runs.
        push_id_range_at(&restarted, "schema-a", 150..300, now);

        restarted
            .prepare_startup_sync(None)
            .unwrap()
            .execute()
            .unwrap();

        let all_expected: Vec<Pair> = (0..300).map(|id| (id, None)).collect();
        assert_eq!(capture_pairs(&restarted), (all_expected.clone(), vec![]));

        restarted.prepare_parquet(false, true, &None).unwrap();
        assert_eq!(capture_pairs(&restarted), (vec![], all_expected));
        assert_clean_residue(&restarted);
    }
}
