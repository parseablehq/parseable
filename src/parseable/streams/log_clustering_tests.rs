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

//! Writer-level tests for opt-in log severity clustering.
//!
//! Every clustered file is compared with a file written by the unchanged
//! default path from the same pushes: identical schema, row-group membership,
//! row values, manifest statistics and file naming, with only the order of
//! rows inside each row group (and the dropped footer order claim) differing.

use std::collections::BTreeMap;

use arrow::util::display::{ArrayFormatter, FormatOptions};
use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::{
    Array, BooleanArray, DictionaryArray, Float64Array, Int32Array, Int64Array, StringArray,
    TimestampMillisecondArray, types::Int32Type,
};
use arrow_ipc::writer::StreamWriter as ArrowStreamWriter;
use arrow_schema::{DataType, Field, Fields, TimeUnit};
use chrono::NaiveDate;
use clap::Parser;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use temp_dir::TempDir;

use super::log_clustering::{
    LogClusterKey, LogClusterSkip, cluster_row_group, resolve_cluster_key, stream_is_applicable,
};
use super::*;
use crate::{catalog::manifest::create_from_parquet_file, handlers::TelemetryType};

const SEVERITY: &str = "severity_text";
const ROW_GROUP: usize = 128;
const ROWS: usize = 1000;

type Row = Vec<String>;

fn minute() -> NaiveDateTime {
    NaiveDate::from_ymd_opt(2026, 10, 17)
        .unwrap()
        .and_hms_milli_opt(12, 59, 3, 0)
        .unwrap()
}

fn log_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new("id", DataType::Int64, false),
        Field::new(SEVERITY, DataType::Utf8, true),
        Field::new("message", DataType::Utf8, true),
    ]))
}

/// Deterministic pseudo-random severity, including a case variant and NULL.
fn severity(id: usize) -> Option<&'static str> {
    const VALUES: [Option<&str>; 7] = [
        Some("INFO"),
        Some("DEBUG"),
        Some("INFO"),
        Some("WARN"),
        Some("ERROR"),
        None,
        Some("error"),
    ];
    VALUES[(id * 7919 + 13) % VALUES.len()]
}

/// One request per `chunk` rows. Timestamps are mostly ascending per request
/// with repeats and a few NULLs, as concurrent producers would leave them.
fn requests(schema: &Arc<Schema>, chunk: usize) -> Vec<RecordBatch> {
    (0..ROWS)
        .collect_vec()
        .chunks(chunk)
        .map(|ids| {
            let times = ids
                .iter()
                .map(|id| (id % 97 != 0).then_some(1_760_000_000_000 + (*id as i64 / 3) * 7))
                .collect::<Vec<_>>();
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(times)),
                    Arc::new(Int64Array::from_iter_values(
                        ids.iter().map(|id| *id as i64),
                    )),
                    Arc::new(StringArray::from(
                        ids.iter().map(|id| severity(*id)).collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(
                        ids.iter()
                            .map(|id| (id % 11 != 0).then(|| format!("message {}", id % 23)))
                            .collect::<Vec<_>>(),
                    )),
                ],
            )
            .unwrap()
        })
        .collect()
}

fn stream_with(
    dir: &TempDir,
    cluster: Option<&str>,
    metadata: LogStreamMetadata,
    name: &str,
) -> StreamRef {
    Stream::new(
        Arc::new(Options {
            local_staging_path: dir.path().to_path_buf(),
            row_group_size: ROW_GROUP,
            log_severity_cluster_column: cluster.map(str::to_owned),
            ..Default::default()
        }),
        name,
        metadata,
        None,
        &None,
    )
}

/// Pushes every batch under its schema key, flushes and converts the minute.
/// With a custom partition, each batch carries one value of that column.
fn convert(stream: &StreamRef, batches: &[(&str, RecordBatch)]) -> Vec<PathBuf> {
    let custom_partition = stream.get_custom_partition();
    for (key, batch) in batches {
        let values = custom_partition
            .iter()
            .map(|column| {
                let array = batch.column_by_name(column).unwrap();
                (
                    column.clone(),
                    arrow::util::display::array_value_to_string(array, 0).unwrap(),
                )
            })
            .collect::<HashMap<_, _>>();
        stream
            .push(key, batch, minute(), &values, StreamType::UserDefined)
            .unwrap();
    }
    stream.flush(true).unwrap();
    let time_partition = stream.get_time_partition();
    stream
        .convert_disk_files_to_parquet(
            time_partition.as_ref(),
            custom_partition.as_ref(),
            false,
            true,
            &None,
        )
        .unwrap();
    assert!(stream.arrow_files().is_empty());
    let mut files = stream.parquet_files();
    files.sort();
    assert!(!files.is_empty());
    files
}

fn write_pair(
    metadata: impl Fn() -> LogStreamMetadata,
    cluster: &str,
    batches: &[(&str, RecordBatch)],
) -> (Vec<PathBuf>, Vec<PathBuf>, TempDir, TempDir) {
    let default_dir = TempDir::new().unwrap();
    let clustered_dir = TempDir::new().unwrap();
    let default_files = convert(
        &stream_with(&default_dir, None, metadata(), "clustering"),
        batches,
    );
    let clustered_files = convert(
        &stream_with(&clustered_dir, Some(cluster), metadata(), "clustering"),
        batches,
    );
    (default_files, clustered_files, default_dir, clustered_dir)
}

fn format_rows(batch: &RecordBatch) -> Vec<Row> {
    let options = FormatOptions::default().with_null("<NULL>");
    let formatters = batch
        .columns()
        .iter()
        .map(|column| ArrayFormatter::try_new(column.as_ref(), &options).unwrap())
        .collect::<Vec<_>>();
    (0..batch.num_rows())
        .map(|row| {
            formatters
                .iter()
                .map(|formatter| formatter.value(row).to_string())
                .collect()
        })
        .collect()
}

/// Every row group's rows in physical order.
fn row_groups(path: &Path) -> Vec<Vec<Row>> {
    let groups = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
        .unwrap()
        .metadata()
        .num_row_groups();
    (0..groups)
        .map(|group| {
            ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
                .unwrap()
                .with_row_groups(vec![group])
                .build()
                .unwrap()
                .flat_map(|batch| format_rows(&batch.unwrap()))
                .collect()
        })
        .collect()
}

fn arrow_schema(path: &Path) -> Arc<Schema> {
    ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
        .unwrap()
        .schema()
        .clone()
}

fn footer_sorting(path: &Path) -> Vec<Option<Vec<SortingColumn>>> {
    ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
        .unwrap()
        .metadata()
        .row_groups()
        .iter()
        .map(|group| group.sorting_columns().cloned())
        .collect()
}

/// File name with the per-conversion random segment removed.
fn stable_name(path: &Path) -> String {
    let name = path.file_name().unwrap().to_str().unwrap();
    let (front, _) = name.split_once(".data.").unwrap();
    format!("{front}.data.<random>.parquet")
}

fn column_index(path: &Path, name: &str) -> usize {
    arrow_schema(path).index_of(name).unwrap()
}

/// `(severity ASC NULLS LAST, time DESC NULLS LAST)` holds inside `rows`.
fn assert_clustered(rows: &[Row], severity_idx: usize, time_idx: usize) {
    let key = |row: &Row| {
        let severity = (row[severity_idx] != "<NULL>").then(|| row[severity_idx].clone());
        let time = (row[time_idx] != "<NULL>").then(|| row[time_idx].clone());
        // ISO-8601 strings of one unit order like their instants.
        (
            severity.is_none(),
            severity,
            time.is_none(),
            std::cmp::Reverse(time),
        )
    };
    for pair in rows.windows(2) {
        assert!(
            key(&pair[0]) <= key(&pair[1]),
            "rows out of cluster order: {:?} then {:?}",
            pair[0],
            pair[1]
        );
    }
}

fn sorted(mut rows: Vec<Row>) -> Vec<Row> {
    rows.sort();
    rows
}

/// Clustering changes only the row order inside each row group.
fn assert_same_logical_content(default_files: &[PathBuf], clustered_files: &[PathBuf]) {
    assert_eq!(default_files.len(), clustered_files.len());
    for (default, clustered) in default_files.iter().zip(clustered_files) {
        assert_eq!(stable_name(default), stable_name(clustered));
        assert_eq!(arrow_schema(default), arrow_schema(clustered));
        let default_groups = row_groups(default);
        let clustered_groups = row_groups(clustered);
        assert_eq!(
            default_groups.iter().map(Vec::len).collect_vec(),
            clustered_groups.iter().map(Vec::len).collect_vec(),
            "row-group sizes must match"
        );
        for (default_rows, clustered_rows) in default_groups.into_iter().zip(clustered_groups) {
            assert_eq!(
                sorted(default_rows),
                sorted(clustered_rows),
                "row-group membership must match"
            );
        }

        let default_manifest = create_from_parquet_file("d".into(), default).unwrap();
        let clustered_manifest = create_from_parquet_file("c".into(), clustered).unwrap();
        assert_eq!(default_manifest.num_rows, clustered_manifest.num_rows);
        let columns = |file: &crate::catalog::manifest::File| {
            file.columns
                .iter()
                .map(|column| {
                    (
                        column.name.clone(),
                        (column.null_count, format!("{:?}", column.stats)),
                    )
                })
                .collect::<BTreeMap<_, _>>()
        };
        assert_eq!(
            columns(&default_manifest),
            columns(&clustered_manifest),
            "manifest null counts and min/max must match"
        );
        assert!(!default_manifest.sort_order_id.is_empty());
        assert!(
            clustered_manifest.sort_order_id.is_empty(),
            "clustered files must not claim an order"
        );
    }
}

#[test]
fn clustered_files_keep_row_groups_values_and_manifest_stats() {
    let schema = log_schema();
    let batches = requests(&schema, 37)
        .into_iter()
        .map(|batch| ("logs", batch))
        .collect_vec();
    let (default_files, clustered_files, _a, _b) =
        write_pair(LogStreamMetadata::default, SEVERITY, &batches);
    assert_same_logical_content(&default_files, &clustered_files);

    let path = &clustered_files[0];
    let groups = row_groups(path);
    // 1000 rows at 128 per group: seven full groups and a partial final one.
    assert_eq!(
        groups.iter().map(Vec::len).collect_vec(),
        [128, 128, 128, 128, 128, 128, 128, 104]
    );
    let severity_idx = column_index(path, SEVERITY);
    let time_idx = column_index(path, DEFAULT_TIMESTAMP_KEY);
    for rows in &groups {
        assert_clustered(rows, severity_idx, time_idx);
    }
    // The default layout interleaves severities, so the test is meaningful.
    let default_first = &row_groups(&default_files[0])[0];
    assert!(
        default_first
            .windows(2)
            .any(|pair| pair[0][severity_idx] > pair[1][severity_idx])
    );

    assert!(
        footer_sorting(&default_files[0])
            .iter()
            .all(|claim| claim.is_some())
    );
    assert!(footer_sorting(path).iter().all(Option::is_none));
    // Total row count and timestamp unit are unchanged.
    let total = groups.iter().map(Vec::len).sum::<usize>();
    assert_eq!(total, ROWS);
    assert_eq!(
        arrow_schema(path)
            .field_with_name(DEFAULT_TIMESTAMP_KEY)
            .unwrap()
            .data_type(),
        &DataType::Timestamp(TimeUnit::Millisecond, None)
    );
}

#[test]
fn clustering_ties_keep_writer_order() {
    let schema = log_schema();
    // One timestamp for every row, so only severity and input order decide.
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![Some(5); 6])),
            Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4, 5])),
            Arc::new(StringArray::from(vec![
                Some("b"),
                Some("a"),
                None,
                Some("b"),
                Some("a"),
                None,
            ])),
            Arc::new(StringArray::from(vec![Some("m"); 6])),
        ],
    )
    .unwrap();
    let key = LogClusterKey {
        cluster_indices: vec![2],
        time_idx: Some(0),
    };
    let clustered = cluster_row_group(&schema, vec![batch.slice(0, 4), batch.slice(4, 2)], &key)
        .expect("cluster");
    let ids = clustered
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.values(), &[1, 4, 0, 3, 2, 5]);

    // Time DESC NULLS LAST breaks severity ties.
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![
                Some(1),
                None,
                Some(3),
                Some(2),
            ])),
            Arc::new(Int64Array::from(vec![0, 1, 2, 3])),
            Arc::new(StringArray::from(vec![Some("a"); 4])),
            Arc::new(StringArray::from(vec![Some("m"); 4])),
        ],
    )
    .unwrap();
    let clustered = cluster_row_group(&schema, vec![batch], &key).unwrap();
    let ids = clustered
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.values(), &[2, 3, 0, 1]);
}

#[test]
fn already_clustered_or_tiny_groups_are_returned_unchanged() {
    let schema = log_schema();
    let batch = requests(&schema, 1).remove(0);
    let key = LogClusterKey {
        cluster_indices: vec![2],
        time_idx: Some(0),
    };
    let one = cluster_row_group(&schema, vec![batch.clone()], &key).unwrap();
    assert_eq!(one, batch);
}

#[test]
fn integer_and_dictionary_columns_cluster() {
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new("id", DataType::Int64, false),
        Field::new("severity_number", DataType::Int32, true),
        Field::new(
            "level",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![Some(1); 5])),
            Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4])),
            Arc::new(Int32Array::from(vec![
                Some(9),
                None,
                Some(17),
                Some(9),
                Some(1),
            ])),
            Arc::new(
                vec![
                    Some("warn"),
                    Some("error"),
                    None,
                    Some("error"),
                    Some("info"),
                ]
                .into_iter()
                .collect::<DictionaryArray<Int32Type>>(),
            ),
        ],
    )
    .unwrap();
    let ids = |key: &LogClusterKey| {
        let batch = cluster_row_group(&schema, vec![batch.clone()], key).unwrap();
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec()
    };
    for (column, expected) in [
        ("severity_number", vec![4, 0, 3, 2, 1]),
        ("level", vec![1, 3, 4, 0, 2]),
    ] {
        let key = resolve_cluster_key(Some(column), true, &schema, None).unwrap();
        assert_eq!(ids(&key), expected, "{column}");
    }
}

#[test]
fn resolve_cluster_key_cases() {
    let schema = Schema::new(vec![
        Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new(SEVERITY, DataType::Utf8, true),
        Field::new("view", DataType::Utf8View, true),
        Field::new("big", DataType::LargeUtf8, true),
        Field::new("number", DataType::UInt8, true),
        Field::new("float", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new("text_time", DataType::Utf8, true),
    ]);
    assert_eq!(
        resolve_cluster_key(None, true, &schema, None),
        Err(LogClusterSkip::Disabled)
    );
    assert_eq!(
        resolve_cluster_key(Some(SEVERITY), false, &schema, None),
        Err(LogClusterSkip::NotApplicable)
    );
    assert_eq!(
        resolve_cluster_key(Some("missing"), true, &schema, None),
        Err(LogClusterSkip::MissingColumn)
    );
    for (column, data_type) in [
        ("float", DataType::Float64),
        ("flag", DataType::Boolean),
        (
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
        ),
    ] {
        assert_eq!(
            resolve_cluster_key(Some(column), true, &schema, None),
            Err(LogClusterSkip::UnsupportedType(data_type))
        );
    }
    for (column, index) in [(SEVERITY, 1), ("view", 2), ("big", 3), ("number", 4)] {
        assert_eq!(
            resolve_cluster_key(Some(column), true, &schema, None),
            Ok(LogClusterKey {
                cluster_indices: vec![index],
                time_idx: Some(0)
            })
        );
    }
    // Candidate order, rather than schema order, decides the selected key.
    for (candidates, index) in [
        ("number,severity_text", 4),
        ("severity_text,number", 1),
        ("missing,number", 4),
        ("float,flag,missing,number", 4),
    ] {
        assert_eq!(
            resolve_cluster_key(Some(candidates), true, &schema, None),
            Ok(LogClusterKey {
                cluster_indices: vec![index],
                time_idx: Some(0)
            }),
            "{candidates}"
        );
    }
    assert_eq!(
        resolve_cluster_key(Some("missing,float,absent"), true, &schema, None),
        Err(LogClusterSkip::UnsupportedType(DataType::Float64))
    );
    // A custom time partition supplies the secondary key...
    assert_eq!(
        resolve_cluster_key(Some(SEVERITY), true, &schema, Some("event_time")),
        Ok(LogClusterKey {
            cluster_indices: vec![1],
            time_idx: Some(7)
        })
    );
    // ...but only when it is a timestamp column that exists.
    for time_partition in ["text_time", "absent"] {
        assert_eq!(
            resolve_cluster_key(Some(SEVERITY), true, &schema, Some(time_partition)),
            Ok(LogClusterKey {
                cluster_indices: vec![1],
                time_idx: None
            })
        );
    }
}

#[test]
fn only_user_defined_log_streams_are_applicable() {
    let json = || vec![LogSource::Json];
    assert!(stream_is_applicable(
        StreamType::UserDefined,
        TelemetryType::Logs,
        json()
    ));
    assert!(stream_is_applicable(
        StreamType::UserDefined,
        TelemetryType::Logs,
        vec![LogSource::OtelLogs, LogSource::Kinesis]
    ));
    assert!(stream_is_applicable(
        StreamType::UserDefined,
        TelemetryType::Logs,
        Vec::new()
    ));
    assert!(!stream_is_applicable(
        StreamType::Internal,
        TelemetryType::Logs,
        json()
    ));
    for telemetry in [
        TelemetryType::Metrics,
        TelemetryType::Traces,
        TelemetryType::Events,
    ] {
        assert!(!stream_is_applicable(
            StreamType::UserDefined,
            telemetry,
            json()
        ));
    }
    for source in [
        LogSource::OtelMetrics,
        LogSource::OtelTraces,
        LogSource::Pmeta,
    ] {
        assert!(!stream_is_applicable(
            StreamType::UserDefined,
            TelemetryType::Logs,
            vec![LogSource::OtelLogs, source]
        ));
    }
}

fn file_bytes(files: &[PathBuf]) -> Vec<(String, Vec<u8>)> {
    files
        .iter()
        .map(|path| (stable_name(path), fs::read(path).unwrap()))
        .collect()
}

#[test]
fn candidate_fallback_matches_single_column_output() {
    let schema = log_schema();
    let batches = requests(&schema, 50)
        .into_iter()
        .map(|batch| ("logs", batch))
        .collect_vec();
    let metadata = LogStreamMetadata::default;
    let (_, single_files, _a, _b) = write_pair(metadata, SEVERITY, &batches);
    for candidates in [
        "severity_text,missing",
        "missing,severity_text",
        "p_timestamp,missing,severity_text",
    ] {
        let (_, files, _c, _d) = write_pair(metadata, candidates, &batches);
        assert_eq!(
            file_bytes(&single_files),
            file_bytes(&files),
            "{candidates}"
        );
    }
}

/// With the column configured, non-applicable streams and unusable columns
/// write byte-identical files to the default writer.
#[test]
fn skipped_outputs_are_byte_identical_to_default() {
    let schema = log_schema();
    let batches = requests(&schema, 50)
        .into_iter()
        .map(|batch| ("logs", batch))
        .collect_vec();
    let with_sources = |sources: Vec<LogSource>| {
        move || LogStreamMetadata {
            log_source: sources
                .iter()
                .cloned()
                .map(|source| LogSourceEntry::new(source, HashSet::new()))
                .collect(),
            ..Default::default()
        }
    };
    type MetadataFn = Box<dyn Fn() -> LogStreamMetadata>;
    let cases: Vec<(&str, MetadataFn, &str)> = vec![
        (
            "internal",
            Box::new(|| LogStreamMetadata {
                stream_type: StreamType::Internal,
                ..Default::default()
            }),
            SEVERITY,
        ),
        (
            "traces telemetry",
            Box::new(|| LogStreamMetadata {
                telemetry_type: TelemetryType::Traces,
                ..Default::default()
            }),
            SEVERITY,
        ),
        (
            "otel traces source",
            Box::new(with_sources(vec![LogSource::OtelTraces])),
            SEVERITY,
        ),
        (
            "otel metrics source",
            Box::new(with_sources(vec![LogSource::OtelMetrics])),
            SEVERITY,
        ),
        (
            "missing column",
            Box::new(LogStreamMetadata::default),
            "level",
        ),
        (
            "all candidates missing",
            Box::new(LogStreamMetadata::default),
            "level,severity",
        ),
        (
            "unsupported then missing",
            Box::new(LogStreamMetadata::default),
            "p_timestamp,level",
        ),
        (
            "unsupported timestamp column",
            Box::new(LogStreamMetadata::default),
            DEFAULT_TIMESTAMP_KEY,
        ),
    ];
    for (case, metadata, column) in cases {
        let (default_files, clustered_files, _a, _b) = write_pair(&metadata, column, &batches);
        assert_eq!(
            file_bytes(&default_files),
            file_bytes(&clustered_files),
            "{case}"
        );
    }
}

#[test]
fn unsupported_value_types_are_byte_identical_to_default() {
    for (data_type, column) in [
        (
            DataType::Float64,
            Arc::new(Float64Array::from(vec![Some(1.5), None, Some(0.5)])) as ArrayRef,
        ),
        (
            DataType::Boolean,
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])) as ArrayRef,
        ),
    ] {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(SEVERITY, data_type, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![3, 2, 1])),
                column,
            ],
        )
        .unwrap();
        let (default_files, clustered_files, _a, _b) =
            write_pair(LogStreamMetadata::default, SEVERITY, &[("logs", batch)]);
        assert_eq!(file_bytes(&default_files), file_bytes(&clustered_files));
        assert!(
            footer_sorting(&clustered_files[0])
                .iter()
                .all(Option::is_some)
        );
    }
}

/// A source written before the column existed is adapted with NULLs, which
/// cluster last; an all-NULL file still writes valid unclaimed row groups.
#[test]
fn evolved_and_all_null_columns_cluster_nulls_last() {
    let full = log_schema();
    let without = Arc::new(Schema::new(
        full.fields()
            .iter()
            .filter(|field| field.name() != SEVERITY)
            .cloned()
            .collect::<Vec<_>>(),
    ));
    let mut batches = Vec::new();
    for (index, batch) in requests(&full, 100).into_iter().enumerate() {
        if index % 2 == 0 {
            let columns = batch
                .schema()
                .fields()
                .iter()
                .zip(batch.columns())
                .filter(|(field, _)| field.name() != SEVERITY)
                .map(|(_, column)| column.clone())
                .collect();
            batches.push((
                "old",
                RecordBatch::try_new(without.clone(), columns).unwrap(),
            ));
        } else {
            batches.push(("new", batch));
        }
    }
    let (default_files, clustered_files, _a, _b) =
        write_pair(LogStreamMetadata::default, SEVERITY, &batches);
    assert_same_logical_content(&default_files, &clustered_files);
    let path = &clustered_files[0];
    let severity_idx = column_index(path, SEVERITY);
    let time_idx = column_index(path, DEFAULT_TIMESTAMP_KEY);
    let groups = row_groups(path);
    assert!(
        groups
            .iter()
            .flatten()
            .any(|row| row[severity_idx] == "<NULL>"),
        "fixture must contain adapted NULLs"
    );
    for rows in &groups {
        assert_clustered(rows, severity_idx, time_idx);
    }

    // When no source has the column, the merged schema lacks it too and the
    // default writer runs.
    let only_old = batches
        .iter()
        .filter(|(key, _)| *key == "old")
        .cloned()
        .collect_vec();
    let (default_files, clustered_files, _a, _b) =
        write_pair(LogStreamMetadata::default, SEVERITY, &only_old);
    assert_eq!(file_bytes(&default_files), file_bytes(&clustered_files));

    // All-NULL severity values: membership and order (NULLs keep time order).
    let nulls = requests(&full, 100)
        .into_iter()
        .map(|batch| {
            let mut columns = batch.columns().to_vec();
            columns[2] = arrow_array::new_null_array(&DataType::Utf8, batch.num_rows());
            (
                "nulls",
                RecordBatch::try_new(full.clone(), columns).unwrap(),
            )
        })
        .collect_vec();
    let (default_files, clustered_files, _a, _b) =
        write_pair(LogStreamMetadata::default, SEVERITY, &nulls);
    assert_same_logical_content(&default_files, &clustered_files);
    for rows in row_groups(&clustered_files[0]) {
        assert_clustered(&rows, severity_idx, time_idx);
    }
}

/// A custom time partition is the secondary key; row groups still match.
#[test]
fn custom_time_partition_is_secondary_key() {
    let base = log_schema();
    let mut fields = base.fields().iter().cloned().collect_vec();
    fields.push(Arc::new(Field::new(
        "event_time",
        DataType::Timestamp(TimeUnit::Millisecond, None),
        false,
    )));
    let schema = Arc::new(Schema::new(fields));
    let batches = requests(&base, 64)
        .into_iter()
        .map(|batch| {
            let rows = batch.num_rows() as i64;
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .clone();
            let mut columns = batch.columns().to_vec();
            columns.push(Arc::new(TimestampMillisecondArray::from_iter_values(
                ids.values()
                    .iter()
                    .map(|id| 1_000_000 + (id * 37) % 211 + rows),
            )));
            (
                "logs",
                RecordBatch::try_new(schema.clone(), columns).unwrap(),
            )
        })
        .collect_vec();
    let metadata = || LogStreamMetadata {
        time_partition: Some("event_time".to_owned()),
        ..Default::default()
    };
    let (default_files, clustered_files, _a, _b) = write_pair(metadata, SEVERITY, &batches);
    assert_same_logical_content(&default_files, &clustered_files);
    for path in &clustered_files {
        let severity_idx = column_index(path, SEVERITY);
        let time_idx = column_index(path, "event_time");
        for rows in row_groups(path) {
            assert_clustered(&rows, severity_idx, time_idx);
        }
    }
}

/// Custom-partitioned streams cluster each partition's file independently,
/// with the same column encodings as the default writer.
#[test]
fn custom_partition_files_cluster_independently() {
    let base = log_schema();
    let mut fields = base.fields().iter().cloned().collect_vec();
    fields.push(Arc::new(Field::new("tenant", DataType::Utf8, false)));
    let schema = Arc::new(Schema::new(fields));
    let batches = requests(&base, 40)
        .into_iter()
        .enumerate()
        .map(|(index, batch)| {
            let tenant = ["alpha", "beta", "gamma"][index % 3];
            let mut columns = batch.columns().to_vec();
            columns.push(Arc::new(StringArray::from(vec![tenant; batch.num_rows()])));
            (
                "logs",
                RecordBatch::try_new(schema.clone(), columns).unwrap(),
            )
        })
        .collect_vec();
    let metadata = || LogStreamMetadata {
        custom_partition: Some("tenant".to_owned()),
        ..Default::default()
    };
    let (default_files, clustered_files, _a, _b) = write_pair(metadata, SEVERITY, &batches);
    assert_eq!(clustered_files.len(), 3, "one file per tenant");
    assert_same_logical_content(&default_files, &clustered_files);
    let encodings = |path: &Path| {
        ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
            .unwrap()
            .metadata()
            .row_groups()
            .iter()
            .map(|group| {
                group
                    .columns()
                    .iter()
                    .map(|column| column.encodings().collect_vec())
                    .collect_vec()
            })
            .collect_vec()
    };
    for (default, clustered) in default_files.iter().zip(&clustered_files) {
        assert_eq!(encodings(default), encodings(clustered));
    }
    for path in &clustered_files {
        let severity_idx = column_index(path, SEVERITY);
        let time_idx = column_index(path, DEFAULT_TIMESTAMP_KEY);
        let tenant_idx = column_index(path, "tenant");
        let groups = row_groups(path);
        let tenants = groups
            .iter()
            .flatten()
            .map(|row| row[tenant_idx].clone())
            .unique()
            .collect_vec();
        assert_eq!(tenants.len(), 1, "{path:?}");
        for rows in &groups {
            assert_clustered(rows, severity_idx, time_idx);
        }
    }
}

#[test]
fn zero_row_group_target_is_rejected() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("zero.parquet");
    let schema = log_schema();
    let error = log_clustering::write_clustered_log_parquet(
        &mut File::create(&path).unwrap(),
        requests(&schema, 10).into_iter().map(Ok),
        &schema,
        &WriterProperties::builder().build(),
        0,
        &LogClusterKey {
            cluster_indices: vec![2],
            time_idx: Some(0),
        },
    )
    .unwrap_err();
    assert!(
        matches!(&error, StagingError::Parquet(inner) if inner.to_string().contains("greater than zero")),
        "{error:?}"
    );
}

#[test]
fn cluster_column_option_parses_and_defaults_off() {
    use crate::option::validation::cluster_column;
    assert_eq!(cluster_column(" severity_text ").unwrap(), SEVERITY);
    assert!(cluster_column("  ").is_err());
    assert_eq!(
        cluster_column(" severity_text , level , severity ").unwrap(),
        "severity_text,level,severity"
    );
    for invalid in ["", ",a", "a,", "a,,b", "a,  ,b", "a,a", "a, a"] {
        assert!(cluster_column(invalid).is_err(), "{invalid:?}");
    }
    let limit = (0..16)
        .map(|i| format!("col{i}"))
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(cluster_column(&limit).unwrap(), limit);
    assert!(cluster_column(&format!("{limit},extra")).is_err());

    let parsed = Options::try_parse_from(["parseable"]).unwrap();
    assert_eq!(parsed.log_severity_cluster_column, None);
    let parsed = Options::try_parse_from([
        "parseable",
        "--log-severity-cluster-column",
        "severity_number",
    ])
    .unwrap();
    assert_eq!(
        parsed.log_severity_cluster_column.as_deref(),
        Some("severity_number")
    );
    let parsed = Options::try_parse_from([
        "parseable",
        "--log-severity-cluster-column",
        "severity_text, level",
    ])
    .unwrap();
    assert_eq!(
        parsed.log_severity_cluster_column.as_deref(),
        Some("severity_text,level")
    );
    assert!(
        Options::try_parse_from(["parseable", "--log-severity-cluster-column", "level,level"])
            .is_err()
    );
}

/// Independent reference order: a stable `std` sort with explicit
/// `(severity ASC NULLS LAST, time DESC NULLS LAST)` comparisons.
fn reference_order(batch: &RecordBatch, severity_idx: usize, time_idx: usize) -> Vec<u32> {
    let severity = batch
        .column(severity_idx)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let time = batch
        .column(time_idx)
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .unwrap();
    let key = |row: usize| {
        (
            severity.is_null(row),
            severity.is_valid(row).then(|| severity.value(row)),
            time.is_null(row),
            std::cmp::Reverse(time.is_valid(row).then(|| time.value(row))),
        )
    };
    let mut order = (0..batch.num_rows()).collect_vec();
    order.sort_by_key(|row| key(*row));
    order.into_iter().map(|row| row as u32).collect()
}

fn reference_cluster(schema: &Arc<Schema>, slices: &[RecordBatch]) -> RecordBatch {
    let combined = arrow::compute::concat_batches(schema, slices).unwrap();
    let indices = arrow_array::UInt32Array::from(reference_order(&combined, 2, 0));
    let columns = combined
        .columns()
        .iter()
        .map(|column| arrow::compute::take(column.as_ref(), &indices, None).unwrap())
        .collect_vec();
    RecordBatch::try_new(schema.clone(), columns).unwrap()
}

#[test]
fn interleaved_batches_match_reference_order() {
    let schema = log_schema();
    let key = LogClusterKey {
        cluster_indices: vec![2],
        time_idx: Some(0),
    };
    // Uneven slices, as the row-group buffer receives them from requests.
    let slices = requests(&schema, 37);
    let expected = reference_cluster(&schema, &slices);
    for output_rows in [1, 3, 64, 999, 1000, 8192] {
        let mut out = Vec::new();
        log_clustering::cluster_row_group_into(slices.clone(), &key, output_rows, |batch| {
            out.push(batch);
            Ok(())
        })
        .unwrap();
        assert!(out.iter().all(|b| b.num_rows() <= output_rows));
        assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), ROWS);
        let actual = arrow::compute::concat_batches(&schema, &out).unwrap();
        assert_eq!(actual, expected, "output_rows={output_rows}");
    }

    // Already ordered input is emitted as the original slices, uncopied.
    let ordered = expected.clone();
    let ordered_slices = vec![ordered.slice(0, 400), ordered.slice(400, 600)];
    let mut out = Vec::new();
    log_clustering::cluster_row_group_into(ordered_slices.clone(), &key, 64, |batch| {
        out.push(batch);
        Ok(())
    })
    .unwrap();
    assert_eq!(out, ordered_slices);
}

/// Chunked output must be byte-identical to writing each reordered row group
/// as one batch (the previous concat-and-take implementation).
#[test]
fn chunked_writer_matches_single_batch_write_bytes() {
    const BIG_ROWS: usize = 20_000;
    const TARGET: usize = 16_384;
    let schema = log_schema();
    let batches = (0..BIG_ROWS)
        .collect_vec()
        .chunks(613)
        .map(|ids| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(
                        ids.iter()
                            .map(|id| {
                                (id % 89 != 0).then_some(1_760_000_000_000 + (*id as i64 / 5))
                            })
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(Int64Array::from_iter_values(
                        ids.iter().map(|id| *id as i64),
                    )),
                    Arc::new(StringArray::from(
                        ids.iter().map(|id| severity(*id)).collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(
                        ids.iter()
                            .map(|id| (id % 13 != 0).then(|| format!("message {}", id % 401)))
                            .collect::<Vec<_>>(),
                    )),
                ],
            )
            .unwrap()
        })
        .collect_vec();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(TARGET))
        .build();
    let key = LogClusterKey {
        cluster_indices: vec![2],
        time_idx: Some(0),
    };
    let dir = TempDir::new().unwrap();
    let actual_path = dir.path().join("chunked.parquet");
    let stats = log_clustering::write_clustered_log_parquet(
        &mut File::create(&actual_path).unwrap(),
        batches.clone().into_iter().map(Ok),
        &schema,
        &props,
        TARGET,
        &key,
    )
    .unwrap();
    assert_eq!((stats.rows, stats.row_groups), (BIG_ROWS, 2));

    let combined = arrow::compute::concat_batches(&schema, &batches).unwrap();
    let expected_path = dir.path().join("single.parquet");
    let mut writer = ArrowWriter::try_new(
        File::create(&expected_path).unwrap(),
        schema.clone(),
        Some(props.clone()),
    )
    .unwrap();
    for (offset, len) in [(0, TARGET), (TARGET, BIG_ROWS - TARGET)] {
        writer
            .write(&reference_cluster(&schema, &[combined.slice(offset, len)]))
            .unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();

    assert_eq!(
        std::fs::read(&actual_path).unwrap(),
        std::fs::read(&expected_path).unwrap()
    );
    assert_eq!(
        row_groups(&actual_path).iter().map(Vec::len).collect_vec(),
        vec![TARGET, BIG_ROWS - TARGET]
    );
}

// ---------------------------------------------------------------------------
// Parallel clustered writer: the conversion path writes the bytes of the
// sequential clustered writer, on the conversion pool.
// ---------------------------------------------------------------------------

/// Staged severities: unordered with NULLs, or one value, which leaves the
/// reverse reader's newest-first rows already in cluster order.
#[derive(Clone, Copy)]
enum Severities {
    Mixed,
    Constant,
}

/// A staged log schema with scalar, struct and list columns, so Arrow fields
/// and Parquet leaves do not line up one to one. Odd files have no `message`,
/// so their batches are adapted to the merged schema.
fn staged_schema(with_message: bool) -> Arc<Schema> {
    let mut fields = vec![
        Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new("id", DataType::Int64, false),
        Field::new(SEVERITY, DataType::Utf8, true),
    ];
    if with_message {
        fields.push(Field::new("message", DataType::Utf8, true));
    }
    fields.push(Field::new(
        "attrs",
        DataType::Struct(Fields::from(vec![
            Field::new("code", DataType::Int32, true),
            Field::new("label", DataType::Utf8, true),
        ])),
        true,
    ));
    fields.push(Field::new(
        "tags",
        DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
        true,
    ));
    Arc::new(Schema::new(fields))
}

fn staged_batch(
    schema: &Arc<Schema>,
    first: usize,
    rows: usize,
    severities: Severities,
) -> RecordBatch {
    let ids = || first..first + rows;
    let mut tags = ListBuilder::new(StringBuilder::new());
    for id in ids() {
        if id % 9 == 0 {
            tags.append_null();
            continue;
        }
        for tag in 0..id % 3 {
            tags.values().append_value(format!("tag-{}-{tag}", id % 50));
        }
        tags.append(true);
    }
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampMillisecondArray::from_iter_values(
            ids().map(|id| 1_760_000_000_000 + id as i64),
        )),
        Arc::new(Int64Array::from_iter_values(ids().map(|id| id as i64))),
        Arc::new(StringArray::from_iter(ids().map(|id| match severities {
            Severities::Mixed => severity(id),
            Severities::Constant => Some("INFO"),
        }))),
    ];
    if schema.index_of("message").is_ok() {
        columns.push(Arc::new(StringArray::from_iter(ids().map(|id| {
            (id % 11 != 0).then(|| format!("message {} {}", id % 23, "x".repeat(id % 7)))
        }))));
    }
    let DataType::Struct(attr_fields) = schema.field_with_name("attrs").unwrap().data_type() else {
        unreachable!()
    };
    columns.push(Arc::new(arrow_array::StructArray::new(
        attr_fields.clone(),
        vec![
            Arc::new(Int32Array::from_iter(
                ids().map(|id| (id % 4 != 0).then_some((id % 300) as i32)),
            )),
            Arc::new(StringArray::from_iter_values(
                ids().map(|id| format!("label-{}", id % 17)),
            )),
        ],
        None,
    )));
    columns.push(Arc::new(tags.finish()));
    RecordBatch::try_new(schema.clone(), columns).unwrap()
}

/// Stages `files` Arrow files of `batches` batches of `rows` rows, time
/// increasing within a file and no timestamp shared, as ingestion stages them.
fn stage_files(
    dir: &TempDir,
    files: usize,
    batches: usize,
    rows: usize,
    severities: Severities,
) -> Vec<PathBuf> {
    (0..files)
        .map(|file| {
            let schema = staged_schema(file % 2 == 0);
            let path = dir.path().join(format!("{file}.data.arrows"));
            let mut writer =
                ArrowStreamWriter::try_new(File::create(&path).unwrap(), &schema).unwrap();
            for batch in 0..batches {
                let first = (batch * files + file) * rows;
                writer
                    .write(&staged_batch(&schema, first, rows, severities))
                    .unwrap();
            }
            writer.finish().unwrap();
            path
        })
        .collect()
}

fn conversion_reader(files: &[PathBuf]) -> ConversionRecordReader {
    ConversionRecordReader::for_stream(files, false)
}

fn merged_schema_of(files: &[PathBuf]) -> Arc<Schema> {
    Arc::new(conversion_reader(files).merged_schema().unwrap())
}

/// The finished batches the conversion of `files` writes, in order.
fn finished_batches(files: &[PathBuf], schema: &Arc<Schema>) -> Vec<RecordBatch> {
    conversion_reader(files)
        .merged_iter(schema.clone(), None)
        .collect::<Result<_, _>>()
        .unwrap()
}

fn severity_key(schema: &Schema) -> LogClusterKey {
    resolve_cluster_key(Some(SEVERITY), true, schema, None).unwrap()
}

/// The previous, sequential clustered writer's bytes for `files`.
fn sequential_clustered_bytes(
    files: &[PathBuf],
    schema: &Arc<Schema>,
    props: &WriterProperties,
    target_rows: usize,
) -> Vec<u8> {
    let mut out = Vec::new();
    log_clustering::write_clustered_log_parquet(
        &mut out,
        conversion_reader(files).merged_iter(schema.clone(), None),
        schema,
        props,
        target_rows,
        &severity_key(schema),
    )
    .unwrap();
    out
}

#[allow(clippy::too_many_arguments)]
fn parallel_clustered(
    pool: &rayon::ThreadPool,
    files: &[PathBuf],
    schema: &Arc<Schema>,
    props: &WriterProperties,
    target_rows: usize,
    in_flight: usize,
    stats: Option<crate::storage::field_stats::FieldStatsAccumulator>,
) -> (Vec<u8>, log_clustering::ClusteredParquetOutput) {
    let (batches, finisher) = conversion_reader(files).into_log_batches(schema.clone(), None);
    let mut out = Vec::new();
    let output = log_clustering::write_clustered_log_parquet_on_pool(
        pool,
        &mut out,
        batches,
        finisher,
        schema,
        props,
        target_rows,
        &severity_key(schema),
        in_flight,
        stats,
        Path::new("unregistered-clustered-part"),
    )
    .unwrap();
    (out, output)
}

/// Field statistics as the post-write fallback computes them: the written
/// file read back in its physical (clustered) order.
fn reread_field_stats(
    bytes: Vec<u8>,
    stream_name: &str,
    schema: &Schema,
    max_field_statistics: usize,
) -> Vec<crate::storage::field_stats::FieldStat> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .unwrap()
        .with_batch_size(32 * 1024)
        .build()
        .unwrap();
    let mut accumulator = crate::storage::field_stats::FieldStatsAccumulator::new(
        stream_name,
        schema,
        max_field_statistics,
    );
    for batch in reader {
        accumulator.update(&batch.unwrap());
    }
    accumulator.finish()
}

fn row_groups_of_bytes(dir: &TempDir, name: &str, bytes: &[u8]) -> Vec<Vec<Row>> {
    let path = dir.path().join(name);
    std::fs::write(&path, bytes).unwrap();
    row_groups(&path)
}

#[test]
fn parallel_clustered_writer_matches_sequential_bytes() {
    let dir = TempDir::new().unwrap();
    // 18,000 rows: groups of 10,000 hold two 8,192-row gathers, and groups
    // past 1,024 rows encode their columns in parallel.
    let files = stage_files(&dir, 3, 4, 1500, Severities::Mixed);
    let schema = merged_schema_of(&files);
    let total = 18_000;
    let severity_idx = schema.index_of(SEVERITY).unwrap();
    let time_idx = schema.index_of(DEFAULT_TIMESTAMP_KEY).unwrap();
    let pool = &*LOG_CONVERSION_THREADPOOL;

    for target in [97usize, 1000, 10_000, 50_000] {
        let stream = Stream::new(
            Arc::new(Options {
                local_staging_path: dir.path().to_path_buf(),
                row_group_size: target,
                log_severity_cluster_column: Some(SEVERITY.into()),
                parquet_bloom_filter_columns: vec![SEVERITY.into()],
                ..Default::default()
            }),
            "parallel-clustering",
            LogStreamMetadata::default(),
            None,
            &None,
        );
        let production = stream.parquet_writer_props(&schema, None, None, true);
        // A byte limit that `ArrowWriter` reaches inside clustered groups,
        // and a row limit below the clustering target: both split groups.
        let byte_limited = WriterProperties::builder()
            .set_max_row_group_row_count(Some(target))
            .set_max_row_group_bytes(Some(24 * 1024))
            .build();
        let row_limited = WriterProperties::builder()
            .set_max_row_group_row_count(Some(target / 3 + 1))
            .set_max_row_group_bytes(None)
            .build();
        let cases = [
            ("production", &production, vec![1usize, 2, 4]),
            ("byte-limited", &byte_limited, vec![2]),
            ("row-limited", &row_limited, vec![2]),
        ];
        for (name, props, in_flights) in cases {
            let expected = sequential_clustered_bytes(&files, &schema, props, target);
            for in_flight in in_flights {
                let (actual, output) =
                    parallel_clustered(pool, &files, &schema, props, target, in_flight, None);
                assert!(
                    actual == expected,
                    "{name}, target {target}, in_flight {in_flight}: bytes differ"
                );
                let stats = output.write_stats;
                assert_eq!(stats.rows, total);
                assert_eq!(stats.row_groups, total.div_ceil(target));
                assert!(!stats.sequential);
                assert_eq!(
                    output.metadata.file_metadata().num_rows() as usize,
                    total,
                    "{name}"
                );
                // Groups the writer's limits split are those encoded again.
                assert_eq!(
                    stats.split_row_groups > 0,
                    output.metadata.num_row_groups() > stats.row_groups,
                    "{name}, target {target}"
                );
                match name {
                    "production" => assert_eq!(stats.split_row_groups, 0),
                    _ if target >= 10_000 => {
                        assert!(stats.split_row_groups > 0, "{name}, target {target}")
                    }
                    _ => {}
                }
            }
            if name == "production" {
                let (actual, output) =
                    parallel_clustered(pool, &files, &schema, props, target, 2, None);
                assert!(
                    output
                        .metadata
                        .row_groups()
                        .iter()
                        .all(|group| group.sorting_columns().is_none())
                );
                let groups =
                    row_groups_of_bytes(&dir, &format!("parallel-{target}.parquet"), &actual);
                assert_eq!(
                    groups.iter().map(Vec::len).collect_vec(),
                    (0..total.div_ceil(target))
                        .map(|group| target.min(total - group * target))
                        .collect_vec()
                );
                for rows in &groups {
                    assert_clustered(rows, severity_idx, time_idx);
                }
            }
        }
    }

    // Rows already in cluster order are written as the buffered slices.
    let ordered_dir = TempDir::new().unwrap();
    let ordered = stage_files(&ordered_dir, 2, 3, 1700, Severities::Constant);
    let schema = merged_schema_of(&ordered);
    for target in [500usize, 4096, 20_000] {
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(target))
            .build();
        let expected = sequential_clustered_bytes(&ordered, &schema, &props, target);
        let (actual, output) = parallel_clustered(pool, &ordered, &schema, &props, target, 2, None);
        assert!(actual == expected, "ordered input, target {target}");
        assert_eq!(output.write_stats.rows, 10_200);
    }

    // The zero row-group target is rejected as by the sequential writer.
    let (batches, finisher) = conversion_reader(&ordered).into_log_batches(schema.clone(), None);
    let error = log_clustering::write_clustered_log_parquet_on_pool(
        pool,
        &mut Vec::new(),
        batches,
        finisher,
        &schema,
        &WriterProperties::builder().build(),
        0,
        &severity_key(&schema),
        2,
        None,
        Path::new("unregistered-clustered-part"),
    )
    .err()
    .unwrap();
    assert!(
        matches!(&error, StagingError::Parquet(inner) if inner.to_string().contains("greater than zero")),
        "{error:?}"
    );
}

#[test]
fn parallel_clustered_writer_completes_on_one_and_two_thread_pools() {
    let dir = TempDir::new().unwrap();
    let files = stage_files(&dir, 2, 4, 300, Severities::Mixed);
    let schema = merged_schema_of(&files);
    let key = severity_key(&schema);
    // Row groups of 128 rows: many waves, so reading, encoding and appending
    // overlap in every conversion.
    let stream = stream_with(
        &dir,
        Some(SEVERITY),
        LogStreamMetadata::default(),
        "small-pool",
    );
    let props = stream.parquet_writer_props(&schema, None, None, true);
    let expected = sequential_clustered_bytes(&files, &schema, &props, ROW_GROUP);

    for threads in [1usize, 2] {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .unwrap();
        let outputs = (0..6)
            .map(|index| {
                dir.path()
                    .join(format!("pool-{threads}-{index}.parquet.part"))
            })
            .collect_vec();
        // Every thread of the pool converts a stream; none may wait on work
        // that only a busy thread could run.
        pool.install(|| {
            outputs.par_iter().for_each(|path| {
                let mut file = File::create(path).unwrap();
                let artifacts = stream
                    .write_clustered_log_parquet_part_file_on_pool(
                        &pool,
                        path,
                        &mut file,
                        conversion_reader(&files),
                        &schema,
                        &props,
                        None,
                        &key,
                        // Tracks every one of the 2,400 values of a field, so
                        // the counts stay exact and are kept.
                        Some(10_000),
                        2,
                    )
                    .unwrap();
                assert!(artifacts.field_stats.is_some());
            });
        });
        for path in &outputs {
            assert!(
                std::fs::read(path).unwrap() == expected,
                "a {threads}-thread pool wrote different bytes"
            );
        }
    }
}

#[test]
fn clustered_conversion_collects_field_stats_inline() {
    let dir = TempDir::new().unwrap();
    // At most 1,000 values per field: below the tracked-value limit, so
    // statistics do not depend on the order rows are counted in.
    let files = stage_files(&dir, 2, 2, 250, Severities::Mixed);
    let schema = merged_schema_of(&files);
    let key = severity_key(&schema);
    let stream = Stream::new(
        Arc::new(Options {
            local_staging_path: dir.path().to_path_buf(),
            row_group_size: ROW_GROUP,
            log_severity_cluster_column: Some(SEVERITY.into()),
            collect_dataset_stats: true,
            max_field_statistics: 5,
            ..Default::default()
        }),
        "clustered-stats",
        LogStreamMetadata::default(),
        None,
        &None,
    );
    let props = stream.parquet_writer_props(&schema, None, None, true);
    let path = dir.path().join("stats.parquet.part");
    let threads = LOG_PIPELINE_THREADS
        .lock()
        .unwrap()
        .insert(path.clone(), Vec::new());
    assert!(threads.is_none());
    let artifacts = stream
        .write_parquet_part_file(
            &path,
            conversion_reader(&files),
            &schema,
            &props,
            None,
            Some(&key),
        )
        .unwrap()
        .unwrap();
    let threads = LOG_PIPELINE_THREADS.lock().unwrap().remove(&path).unwrap();
    // The clustered conversion ran its pipeline on the conversion pool.
    for stage in [
        LogPipelineStage::Prepare,
        LogPipelineStage::EncodeRowGroup,
        LogPipelineStage::EncodeColumn,
        LogPipelineStage::Append,
    ] {
        assert!(
            threads.iter().any(|(recorded, _)| *recorded == stage),
            "{stage:?}"
        );
    }
    assert!(
        threads
            .iter()
            .all(|(_, thread)| thread.starts_with("log-conversion-")),
        "{threads:?}"
    );

    let bytes = std::fs::read(&path).unwrap();
    let (max_field_statistics, stats) = artifacts.field_stats.unwrap();
    assert_eq!(max_field_statistics, 5);
    let source_order = crate::storage::field_stats::compute_field_stats_from_batches(
        &finished_batches(&files, &schema),
        &stream.stream_name,
        &schema,
        5,
    );
    assert_eq!(stats, source_order);
    assert_eq!(
        stats,
        reread_field_stats(bytes.clone(), &stream.stream_name, &schema, 5)
    );
    assert!(
        stats
            .iter()
            .any(|stat| stat.field_name == SEVERITY && stat.distinct_count >= 5)
    );

    // The footer handed on is the written file's.
    let metadata = artifacts.parquet_metadata.unwrap();
    let written = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .unwrap()
        .metadata()
        .clone();
    assert_eq!(metadata.num_row_groups(), written.num_row_groups());
    assert_eq!(metadata.num_row_groups(), 1000usize.div_ceil(ROW_GROUP));
    assert_eq!(metadata.file_metadata().num_rows(), 1000);
    for (group, written_group) in metadata.row_groups().iter().zip(written.row_groups()) {
        assert_eq!(group.num_rows(), written_group.num_rows());
        assert_eq!(group.total_byte_size(), written_group.total_byte_size());
        assert!(group.sorting_columns().is_none());
    }
    let severity_idx = schema.index_of(SEVERITY).unwrap();
    let time_idx = schema.index_of(DEFAULT_TIMESTAMP_KEY).unwrap();
    for rows in row_groups(&path) {
        assert_clustered(&rows, severity_idx, time_idx);
    }

    // Larger groups and more values: statistics still see the rows in
    // source order, as the unclustered writer's do, while every value of a
    // field is tracked.
    let many = TempDir::new().unwrap();
    let many_files = stage_files(&many, 3, 2, 1500, Severities::Mixed);
    let many_schema = merged_schema_of(&many_files);
    let stats = crate::storage::field_stats::FieldStatsAccumulator::new(
        &stream.stream_name,
        &many_schema,
        10_000,
    );
    let (many_bytes, output) = parallel_clustered(
        &LOG_CONVERSION_THREADPOOL,
        &many_files,
        &many_schema,
        &props,
        4000,
        2,
        Some(stats),
    );
    let inline = output.stats.unwrap().finish();
    assert_eq!(
        inline,
        crate::storage::field_stats::compute_field_stats_from_batches(
            &finished_batches(&many_files, &many_schema),
            &stream.stream_name,
            &many_schema,
            10_000,
        )
    );
    assert_eq!(
        inline,
        reread_field_stats(many_bytes, &stream.stream_name, &many_schema, 10_000)
    );

    // No statistics are collected when the stream does not ask for them.
    let quiet = stream_with(&dir, Some(SEVERITY), LogStreamMetadata::default(), "quiet");
    let quiet_path = dir.path().join("quiet.parquet.part");
    let artifacts = quiet
        .write_parquet_part_file(
            &quiet_path,
            conversion_reader(&files),
            &schema,
            &props,
            None,
            Some(&key),
        )
        .unwrap()
        .unwrap();
    assert!(artifacts.field_stats.is_none());
    assert!(artifacts.parquet_metadata.is_some());
}

/// Files of a wide schema and narrow files of a few of its columns, as
/// schema churn stages them.
fn stage_wide_files(dir: &TempDir, columns: usize) -> Vec<PathBuf> {
    let schema_of = |columns: usize| {
        let mut fields = vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new(SEVERITY, DataType::Utf8, true),
        ];
        fields.extend((0..columns).map(|c| Field::new(format!("c{c:03}"), DataType::Int64, true)));
        Arc::new(Schema::new(fields))
    };
    [columns, 1]
        .into_iter()
        .enumerate()
        .map(|(file, columns)| {
            let schema = schema_of(columns);
            let path = dir.path().join(format!("wide-{file}.data.arrows"));
            let mut writer =
                ArrowStreamWriter::try_new(File::create(&path).unwrap(), &schema).unwrap();
            for batch in 0..3 {
                let first = (batch * 2 + file) * 400;
                let ids = first..first + 400;
                let mut arrays: Vec<ArrayRef> = vec![
                    Arc::new(TimestampMillisecondArray::from_iter_values(
                        ids.clone().map(|id| 1_760_000_000_000 + id as i64),
                    )),
                    Arc::new(StringArray::from_iter(ids.clone().map(severity))),
                ];
                arrays.extend((0..columns).map(|c| {
                    Arc::new(Int64Array::from_iter(
                        ids.clone()
                            .map(|id| ((id + c) % 5 != 0).then_some((id * c) as i64)),
                    )) as ArrayRef
                }));
                writer
                    .write(&RecordBatch::try_new(schema.clone(), arrays).unwrap())
                    .unwrap();
            }
            writer.finish().unwrap();
            path
        })
        .collect()
}

#[test]
fn wide_clustered_row_groups_fall_back_to_the_sequential_writer() {
    // At the default 262,144-row target, 70 Int64 columns estimate a row
    // group above the parallel ceiling: the sequential writer, which holds one
    // row group at a time, writes it. 40 columns pipeline one group per wave.
    for (columns, sequential) in [(70usize, true), (40, false)] {
        let dir = TempDir::new().unwrap();
        let files = stage_wide_files(&dir, columns);
        let schema = merged_schema_of(&files);
        let target = 262_144;
        let estimated = target * merged_schema_adapted_row_bytes(&schema);
        assert_eq!(
            estimated > LOG_PARALLEL_ROW_GROUP_MAX_ADAPTED_BYTES,
            sequential
        );
        assert!(estimated > LOG_PARALLEL_WAVE_SOFT_BYTES);
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(target))
            .build();
        let expected = sequential_clustered_bytes(&files, &schema, &props, target);
        // Every value tracked, so the exact counts are kept.
        let stats =
            crate::storage::field_stats::FieldStatsAccumulator::new("wide", &schema, 10_000);
        let (actual, output) = parallel_clustered(
            &LOG_CONVERSION_THREADPOOL,
            &files,
            &schema,
            &props,
            target,
            4,
            Some(stats),
        );
        assert!(actual == expected, "{columns} columns: bytes differ");
        assert_eq!(output.write_stats.sequential, sequential);
        assert_eq!(output.write_stats.rows, 2400);
        assert_eq!(output.metadata.num_row_groups(), 1);
        // Statistics are collected inline whichever writer runs.
        assert_eq!(
            output.stats.unwrap().finish(),
            crate::storage::field_stats::compute_field_stats_from_batches(
                &finished_batches(&files, &schema),
                "wide",
                &schema,
                10_000,
            )
        );
        let rows = row_groups_of_bytes(&dir, "wide.parquet", &actual);
        assert_clustered(
            &rows[0],
            schema.index_of(SEVERITY).unwrap(),
            schema.index_of(DEFAULT_TIMESTAMP_KEY).unwrap(),
        );
    }
}

// ---------------------------------------------------------------------------
// Memory bounds: large rows, byte-limit splits and inline statistics.

/// Stages two files of `batches` batches of `rows` rows each, every row with
/// a `message` of about `message_bytes` bytes, under one schema.
fn stage_large_rows(
    dir: &TempDir,
    batches: usize,
    rows: usize,
    message_bytes: usize,
) -> Vec<PathBuf> {
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new(SEVERITY, DataType::Utf8, true),
        Field::new("message", DataType::Utf8, true),
    ]));
    (0..2)
        .map(|file| {
            let path = dir.path().join(format!("large-{file}.data.arrows"));
            let mut writer =
                ArrowStreamWriter::try_new(File::create(&path).unwrap(), &schema).unwrap();
            for batch in 0..batches {
                let first = (batch * 2 + file) * rows;
                let ids = first..first + rows;
                let columns: Vec<ArrayRef> = vec![
                    Arc::new(TimestampMillisecondArray::from_iter_values(
                        ids.clone().map(|id| 1_760_000_000_000 + id as i64),
                    )),
                    Arc::new(StringArray::from_iter(ids.clone().map(severity))),
                    Arc::new(StringArray::from_iter_values(
                        ids.map(|id| format!("{id:08}-{}", "m".repeat(message_bytes))),
                    )),
                ];
                writer
                    .write(&RecordBatch::try_new(schema.clone(), columns).unwrap())
                    .unwrap();
            }
            writer.finish().unwrap();
            path
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn parallel_clustered_with_limits(
    files: &[PathBuf],
    schema: &Arc<Schema>,
    props: &WriterProperties,
    target_rows: usize,
    in_flight: usize,
    stats: Option<crate::storage::field_stats::FieldStatsAccumulator>,
    limits: log_clustering::ClusterMemoryLimits,
) -> (Vec<u8>, log_clustering::ClusteredParquetOutput) {
    let (batches, finisher) = conversion_reader(files).into_log_batches(schema.clone(), None);
    let mut out = Vec::new();
    let output = log_clustering::write_clustered_log_parquet_on_pool_with_limits(
        &LOG_CONVERSION_THREADPOOL,
        &mut out,
        batches,
        finisher,
        schema,
        props,
        target_rows,
        &severity_key(schema),
        in_flight,
        stats,
        Path::new("unregistered-clustered-part"),
        limits,
    )
    .unwrap();
    (out, output)
}

/// The sequential fallback writer's output for `files` under `limits`.
fn sequential_decoded_with_limits(
    files: &[PathBuf],
    schema: &Arc<Schema>,
    props: &WriterProperties,
    target_rows: usize,
    stats: Option<crate::storage::field_stats::FieldStatsAccumulator>,
    limits: log_clustering::ClusterMemoryLimits,
) -> (Vec<u8>, log_clustering::ClusteredParquetOutput) {
    let (batches, finisher) = conversion_reader(files).into_log_batches(schema.clone(), None);
    let mut out = Vec::new();
    let output = LOG_CONVERSION_THREADPOOL.install(|| {
        log_clustering::write_clustered_decoded_sequential(
            &mut out,
            batches,
            finisher,
            schema,
            props,
            target_rows,
            &severity_key(schema),
            stats,
            limits,
        )
        .unwrap()
    });
    (out, output)
}

#[test]
fn retained_bytes_count_each_allocation_once() {
    // Separate allocations, as reversed and adapted batches have: the
    // retained bytes are those `get_array_memory_size` counts.
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("message", DataType::Utf8, true),
    ]));
    let rows = 100;
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|_| "x".repeat(2048)),
            )),
        ],
    )
    .unwrap();
    let retained = log_batch_retained_bytes(&batch);
    assert!(retained >= rows * 2048, "{retained}");
    // Less only by the array structs `get_array_memory_size` adds.
    assert!(retained <= batch.get_array_memory_size());
    assert!(batch.get_array_memory_size() - retained < 1024);
    // A slice keeps the whole allocation alive.
    assert_eq!(log_batch_retained_bytes(&batch.slice(10, 5)), retained);

    // A batch decoded from one IPC message shares one allocation, which
    // `get_array_memory_size` counts once per buffer.
    let mut ipc = Vec::new();
    {
        let mut writer = ArrowStreamWriter::try_new(&mut ipc, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }
    let decoded = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(ipc), None)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let decoded_retained = log_batch_retained_bytes(&decoded);
    assert!(decoded_retained >= log_batch_data_bytes(&decoded));
    assert!(decoded_retained <= decoded.get_array_memory_size());
}

#[test]
fn large_rows_cut_clustered_row_groups_and_write_one_group_at_a_time() {
    let dir = TempDir::new().unwrap();
    // 1,600 rows of about 2 KiB: the schema floor estimates a few bytes per
    // row, while each 1,000-row group holds about 2 MiB of strings.
    let files = stage_large_rows(&dir, 4, 200, 2048);
    let schema = merged_schema_of(&files);
    let total = 1600;
    let target = 1000;
    assert!(target * merged_schema_adapted_row_bytes(&schema) < 64 * 1024);
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(target))
        .build();
    let severity_idx = schema.index_of(SEVERITY).unwrap();
    let time_idx = schema.index_of(DEFAULT_TIMESTAMP_KEY).unwrap();
    let default_limits = log_clustering::ClusterMemoryLimits::default();
    let reference = sequential_clustered_bytes(&files, &schema, &props, target);

    // Ordinary limits: the groups keep their rows, and the bytes are those
    // the sequential writer always wrote.
    for in_flight in [1, 4] {
        let (actual, output) = parallel_clustered_with_limits(
            &files,
            &schema,
            &props,
            target,
            in_flight,
            None,
            default_limits,
        );
        assert!(actual == reference, "in_flight {in_flight}: bytes differ");
        assert!(!output.write_stats.serial);
        assert_eq!(output.write_stats.row_groups, 2);
    }

    // Groups retaining more than the overlap limit are read, encoded and
    // appended one at a time, with the same bytes.
    let serial_limits = log_clustering::ClusterMemoryLimits {
        overlap_max_retained_bytes: 128 * 1024,
        ..default_limits
    };
    for in_flight in [1, 4] {
        let (actual, output) = parallel_clustered_with_limits(
            &files,
            &schema,
            &props,
            target,
            in_flight,
            None,
            serial_limits,
        );
        assert!(actual == reference, "serial, in_flight {in_flight}");
        assert!(output.write_stats.serial);
        assert!(!output.write_stats.sequential);
        assert_eq!(output.write_stats.row_groups, 2);
        assert_eq!(output.write_stats.rows, total);
    }

    // Rows stop accumulating into a group at the row-group byte cap: groups
    // of about 128 rows, written alike by both writers.
    let capped_limits = log_clustering::ClusterMemoryLimits {
        row_group_max_bytes: 256 * 1024,
        overlap_max_retained_bytes: 128 * 1024,
        ..default_limits
    };
    let (expected, sequential) =
        sequential_decoded_with_limits(&files, &schema, &props, target, None, capped_limits);
    assert!(sequential.write_stats.sequential);
    for in_flight in [1, 4] {
        let (actual, output) = parallel_clustered_with_limits(
            &files,
            &schema,
            &props,
            target,
            in_flight,
            None,
            capped_limits,
        );
        assert!(actual == expected, "capped, in_flight {in_flight}");
        let stats = output.write_stats;
        assert!(stats.serial);
        assert_eq!(stats.rows, total);
        assert_eq!(stats.row_groups, sequential.write_stats.row_groups);
        assert!(stats.row_groups >= total / 130, "{}", stats.row_groups);
        let groups = row_groups_of_bytes(&dir, &format!("capped-{in_flight}.parquet"), &actual);
        assert_eq!(groups.len(), stats.row_groups);
        for rows in &groups {
            // About 2 KiB a row: never more rows than fit the cap, plus one.
            assert!(rows.len() <= 256 * 1024 / 2048 + 1, "{}", rows.len());
            assert_clustered(rows, severity_idx, time_idx);
        }
        // The same rows as the uncapped file, in more, smaller groups.
        assert_eq!(
            sorted(groups.into_iter().flatten().collect()),
            sorted(
                row_groups_of_bytes(&dir, "reference.parquet", &reference)
                    .into_iter()
                    .flatten()
                    .collect()
            )
        );
    }

    // A cap only above the rows of a group changes nothing.
    let (actual, output) = parallel_clustered_with_limits(
        &files,
        &schema,
        &props,
        target,
        4,
        None,
        log_clustering::ClusterMemoryLimits {
            row_group_max_bytes: 64 * 1024 * 1024,
            ..default_limits
        },
    );
    assert!(actual == reference);
    assert_eq!(output.write_stats.row_groups, 2);
}

#[test]
fn byte_limit_split_encodes_later_row_groups_once() {
    let dir = TempDir::new().unwrap();
    // 36,000 rows in groups of 9,000: two output batches per group, between
    // which `ArrowWriter` checks its limits.
    let files = stage_files(&dir, 3, 8, 1500, Severities::Mixed);
    let schema = merged_schema_of(&files);
    let target = 9000;
    // Small pages, so the writer's size estimate grows as rows are written
    // and reaches the limit inside every group.
    let byte_limited = WriterProperties::builder()
        .set_max_row_group_row_count(Some(target))
        .set_max_row_group_bytes(Some(16 * 1024))
        .set_data_page_size_limit(1024)
        .set_dictionary_enabled(false)
        .build();
    let expected = sequential_clustered_bytes(&files, &schema, &byte_limited, target);
    let parallel = |props: &WriterProperties, in_flight: usize| {
        parallel_clustered(
            &LOG_CONVERSION_THREADPOOL,
            &files,
            &schema,
            props,
            target,
            in_flight,
            None,
        )
    };

    let (actual, output) = parallel(&byte_limited, 1);
    assert!(actual == expected);
    let stats = output.write_stats;
    assert_eq!(stats.row_groups, 4);
    // Every group splits, but only the first is encoded twice.
    assert_eq!(stats.split_row_groups, 4, "{stats:?}");
    assert_eq!(stats.reencoded_row_groups, 1, "{stats:?}");

    // Groups encoded together may each find the split; later waves do not.
    let (actual, output) = parallel(&byte_limited, 2);
    assert!(actual == expected);
    let stats = output.write_stats;
    assert_eq!(stats.split_row_groups, 4, "{stats:?}");
    assert!((1..=2).contains(&stats.reencoded_row_groups), "{stats:?}");

    // A row limit below the group size is known before encoding: no group
    // is encoded twice.
    let row_limited = WriterProperties::builder()
        .set_max_row_group_row_count(Some(target / 3 + 1))
        .set_max_row_group_bytes(None)
        .build();
    let (actual, output) = parallel(&row_limited, 2);
    assert!(actual == sequential_clustered_bytes(&files, &schema, &row_limited, target));
    assert_eq!(output.write_stats.split_row_groups, 4);
    assert_eq!(output.write_stats.reencoded_row_groups, 0);
}

#[test]
fn inline_clustered_stats_are_dropped_when_approximate_or_over_budget() {
    use crate::storage::field_stats::FieldStatsAccumulator;

    let default_limits = log_clustering::ClusterMemoryLimits::default();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROW_GROUP))
        .build();

    // 18,000 distinct ids: more than a field tracks, so its top values would
    // depend on whether rows are counted in source or clustered order.
    let many = TempDir::new().unwrap();
    let many_files = stage_files(&many, 3, 4, 1500, Severities::Mixed);
    let many_schema = merged_schema_of(&many_files);
    let (_, output) = parallel_clustered_with_limits(
        &many_files,
        &many_schema,
        &props,
        ROW_GROUP,
        2,
        Some(FieldStatsAccumulator::new("approx", &many_schema, 5)),
        default_limits,
    );
    assert!(output.stats.is_none());
    let (_, output) = sequential_decoded_with_limits(
        &many_files,
        &many_schema,
        &props,
        ROW_GROUP,
        Some(FieldStatsAccumulator::new("approx", &many_schema, 5)),
        default_limits,
    );
    assert!(output.stats.is_none());
    // The accumulator itself reports it.
    let mut accumulator = FieldStatsAccumulator::new("approx", &many_schema, 5);
    for batch in finished_batches(&many_files, &many_schema) {
        accumulator.update(&batch);
    }
    assert!(accumulator.is_approximate());

    // A conversion hands on no statistics, so the upload path rereads the
    // file for them.
    let stream = Stream::new(
        Arc::new(Options {
            local_staging_path: many.path().to_path_buf(),
            row_group_size: ROW_GROUP,
            log_severity_cluster_column: Some(SEVERITY.into()),
            collect_dataset_stats: true,
            max_field_statistics: 5,
            ..Default::default()
        }),
        "approximate-stats",
        LogStreamMetadata::default(),
        None,
        &None,
    );
    let path = many.path().join("approximate.parquet.part");
    let artifacts = stream
        .write_parquet_part_file(
            &path,
            conversion_reader(&many_files),
            &many_schema,
            &stream.parquet_writer_props(&many_schema, None, None, true),
            None,
            Some(&severity_key(&many_schema)),
        )
        .unwrap()
        .unwrap();
    assert!(artifacts.field_stats.is_none());
    assert!(artifacts.parquet_metadata.is_some());

    // 1,000 rows: exact counts, but more tracked bytes than a small budget.
    let few = TempDir::new().unwrap();
    let files = stage_files(&few, 2, 2, 250, Severities::Mixed);
    let schema = merged_schema_of(&files);
    let mut accumulator = FieldStatsAccumulator::new("budget", &schema, 5);
    for batch in finished_batches(&files, &schema) {
        accumulator.update(&batch);
    }
    assert!(!accumulator.is_approximate());
    assert!(accumulator.retained_bytes() > 1024);
    let small_budget = log_clustering::ClusterMemoryLimits {
        inline_stats_max_bytes: 1024,
        ..default_limits
    };
    let (_, output) = parallel_clustered_with_limits(
        &files,
        &schema,
        &props,
        ROW_GROUP,
        2,
        Some(FieldStatsAccumulator::new("budget", &schema, 5)),
        small_budget,
    );
    assert!(output.stats.is_none());
    let (_, output) = sequential_decoded_with_limits(
        &files,
        &schema,
        &props,
        ROW_GROUP,
        Some(FieldStatsAccumulator::new("budget", &schema, 5)),
        small_budget,
    );
    assert!(output.stats.is_none());

    // Within the budget, both writers keep the exact statistics.
    let expected = accumulator.finish();
    let (_, output) = parallel_clustered_with_limits(
        &files,
        &schema,
        &props,
        ROW_GROUP,
        2,
        Some(FieldStatsAccumulator::new("budget", &schema, 5)),
        default_limits,
    );
    assert_eq!(output.stats.unwrap().finish(), expected);
    let (_, output) = sequential_decoded_with_limits(
        &files,
        &schema,
        &props,
        ROW_GROUP,
        Some(FieldStatsAccumulator::new("budget", &schema, 5)),
        default_limits,
    );
    assert_eq!(output.stats.unwrap().finish(), expected);
}

// ---------------------------------------------------------------------------
// Differential and property tests: packed-u128/u64 fast path vs RowConverter
// ---------------------------------------------------------------------------

mod packed_sort_differential_tests {
    use super::super::log_clustering::{
        LogClusterKey, MAX_FAST_CLUSTER_CARDINALITY, cluster_indices,
        cluster_indices_row_converter, try_fast_cluster_indices,
    };
    use super::*;
    use arrow_array::{
        LargeStringArray, PrimitiveArray, StringViewArray, TimestampMicrosecondArray,
        TimestampNanosecondArray, TimestampSecondArray,
        types::{
            ArrowDictionaryKeyType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type,
            UInt16Type, UInt32Type, UInt64Type,
        },
    };
    use proptest::prelude::*;

    #[derive(Clone, Copy, Debug)]
    enum StringKind {
        Utf8,
        LargeUtf8,
        Utf8View,
        DictInt8Utf8,
        DictInt16LargeUtf8,
        DictInt32Utf8,
        DictInt64Utf8View,
        DictUInt8Utf8,
        DictUInt16LargeUtf8,
        DictUInt32Utf8View,
        DictUInt64Utf8,
    }

    #[derive(Clone, Copy, Debug)]
    enum TimeKind {
        None,
        Second,
        Millisecond,
        MicrosecondUtc,
        NanosecondOffset,
    }

    fn build_string_values(values: &[Option<String>], kind: &DataType) -> ArrayRef {
        match kind {
            DataType::Utf8 => Arc::new(StringArray::from_iter(values.iter().map(|v| v.as_deref()))),
            DataType::LargeUtf8 => Arc::new(LargeStringArray::from_iter(
                values.iter().map(|v| v.as_deref()),
            )),
            DataType::Utf8View => Arc::new(StringViewArray::from_iter(
                values.iter().map(|v| v.as_deref()),
            )),
            other => panic!("unexpected string value type: {other}"),
        }
    }

    /// Builds a dictionary array whose `values` table deliberately contains
    /// an embedded NULL entry (when `embed_null_value` is true) so both
    /// key-nulls and value-nulls are exercised, and whose distinct values are
    /// inserted in reverse/shuffled order relative to lexicographical order.
    fn build_dict_array<K>(
        values: &[Option<String>],
        value_type: &DataType,
        embed_null_value: bool,
        batch_salt: usize,
    ) -> ArrayRef
    where
        K: ArrowDictionaryKeyType,
        K::Native: TryFrom<usize>,
        <K::Native as TryFrom<usize>>::Error: std::fmt::Debug,
    {
        let mut dict_values: Vec<Option<String>> = Vec::new();
        // Optional unused prefix entries so per-batch dictionaries differ.
        for s in 0..(batch_salt % 3) {
            dict_values.push(Some(format!("__unused_{batch_salt}_{s}")));
        }
        let null_val_slot = if embed_null_value {
            let idx = dict_values.len();
            dict_values.push(None);
            Some(idx)
        } else {
            None
        };
        let mut index_by_val: HashMap<String, usize> = HashMap::new();
        let mut keys: Vec<Option<K::Native>> = Vec::with_capacity(values.len());
        for (row_idx, item) in values.iter().enumerate() {
            match item {
                None => {
                    if let Some(slot) = null_val_slot
                        && row_idx % 2 == 1
                    {
                        keys.push(Some(K::Native::try_from(slot).unwrap()));
                    } else {
                        keys.push(None);
                    }
                }
                Some(s) => {
                    let idx = *index_by_val.entry(s.clone()).or_insert_with(|| {
                        let next = dict_values.len();
                        dict_values.push(Some(s.clone()));
                        next
                    });
                    keys.push(Some(K::Native::try_from(idx).unwrap()));
                }
            }
        }
        let keys_arr = PrimitiveArray::<K>::from_iter(keys);
        let vals_arr = build_string_values(&dict_values, value_type);
        Arc::new(DictionaryArray::<K>::try_new(keys_arr, vals_arr).unwrap())
    }

    fn build_cluster_array(
        values: &[Option<String>],
        kind: StringKind,
        batch_salt: usize,
    ) -> ArrayRef {
        match kind {
            StringKind::Utf8 => build_string_values(values, &DataType::Utf8),
            StringKind::LargeUtf8 => build_string_values(values, &DataType::LargeUtf8),
            StringKind::Utf8View => build_string_values(values, &DataType::Utf8View),
            StringKind::DictInt8Utf8 => {
                build_dict_array::<Int8Type>(values, &DataType::Utf8, true, batch_salt)
            }
            StringKind::DictInt16LargeUtf8 => {
                build_dict_array::<Int16Type>(values, &DataType::LargeUtf8, true, batch_salt)
            }
            StringKind::DictInt32Utf8 => {
                build_dict_array::<Int32Type>(values, &DataType::Utf8, true, batch_salt)
            }
            StringKind::DictInt64Utf8View => {
                build_dict_array::<Int64Type>(values, &DataType::Utf8View, true, batch_salt)
            }
            StringKind::DictUInt8Utf8 => {
                build_dict_array::<UInt8Type>(values, &DataType::Utf8, true, batch_salt)
            }
            StringKind::DictUInt16LargeUtf8 => {
                build_dict_array::<UInt16Type>(values, &DataType::LargeUtf8, true, batch_salt)
            }
            StringKind::DictUInt32Utf8View => {
                build_dict_array::<UInt32Type>(values, &DataType::Utf8View, true, batch_salt)
            }
            StringKind::DictUInt64Utf8 => {
                build_dict_array::<UInt64Type>(values, &DataType::Utf8, true, batch_salt)
            }
        }
    }

    fn build_time_array(times: &[Option<i64>], kind: TimeKind) -> Option<ArrayRef> {
        match kind {
            TimeKind::None => None,
            TimeKind::Second => Some(Arc::new(TimestampSecondArray::from(times.to_vec()))),
            TimeKind::Millisecond => {
                Some(Arc::new(TimestampMillisecondArray::from(times.to_vec())))
            }
            TimeKind::MicrosecondUtc => Some(Arc::new(
                TimestampMicrosecondArray::from(times.to_vec()).with_timezone("UTC"),
            )),
            TimeKind::NanosecondOffset => Some(Arc::new(
                TimestampNanosecondArray::from(times.to_vec()).with_timezone("+05:30"),
            )),
        }
    }

    /// Builds a sequence of batches according to `split_lens`, optionally
    /// wrapping a batch in padding rows and slicing it to exercise non-zero
    /// Arrow buffer offsets.
    fn build_batches(
        strings: &[Option<String>],
        times: &[Option<i64>],
        split_lens: &[usize],
        string_kind: StringKind,
        time_kind: TimeKind,
        slice_with_offsets: bool,
    ) -> (Vec<RecordBatch>, LogClusterKey) {
        assert_eq!(strings.len(), times.len());
        let mut batches = Vec::new();
        let mut offset = 0usize;
        let mut salt = 0usize;

        let make_batch = |s_slice: &[Option<String>], t_slice: &[Option<i64>], salt: usize| {
            let cluster_col = build_cluster_array(s_slice, string_kind, salt);
            let mut fields = vec![Field::new("sev", cluster_col.data_type().clone(), true)];
            let mut cols = vec![cluster_col];
            if let Some(time_col) = build_time_array(t_slice, time_kind) {
                fields.push(Field::new("ts", time_col.data_type().clone(), true));
                cols.push(time_col);
            }
            RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
        };

        for &len in split_lens {
            if offset >= strings.len() && len > 0 {
                break;
            }
            let take = len.min(strings.len() - offset);
            let s_slice = &strings[offset..offset + take];
            let t_slice = &times[offset..offset + take];
            let batch = if slice_with_offsets && take > 0 {
                // Prepend 3 dummy rows and append 2 dummy rows, then slice out
                // the middle so array offsets and NullBuffer bit offsets are non-zero.
                let mut padded_s = vec![Some("pad_head".to_owned()), None, Some("zzz".to_owned())];
                padded_s.extend_from_slice(s_slice);
                padded_s.push(Some("pad_tail".to_owned()));
                padded_s.push(None);
                let mut padded_t = vec![Some(i64::MAX), None, Some(i64::MIN)];
                padded_t.extend_from_slice(t_slice);
                padded_t.push(Some(42));
                padded_t.push(None);
                make_batch(&padded_s, &padded_t, salt).slice(3, take)
            } else {
                make_batch(s_slice, t_slice, salt)
            };
            batches.push(batch);
            offset += take;
            salt += 1;
        }
        if offset < strings.len() || batches.is_empty() {
            batches.push(make_batch(&strings[offset..], &times[offset..], salt));
        }

        let key = LogClusterKey {
            cluster_indices: vec![0],
            time_idx: (!matches!(time_kind, TimeKind::None)).then_some(1),
        };
        (batches, key)
    }

    fn assert_fast_matches_row_converter(
        batches: &[RecordBatch],
        rows_len: usize,
        key: &LogClusterKey,
        context: &str,
    ) {
        let expected = cluster_indices_row_converter(batches, rows_len, key).unwrap();
        let fast = try_fast_cluster_indices(batches, rows_len, key);
        assert!(
            fast.is_some(),
            "expected fast path to handle case ({context}), but it fell back"
        );
        assert_eq!(
            fast.unwrap(),
            expected,
            "fast path permutation diverged from RowConverter ({context})"
        );
        let actual = cluster_indices(batches, rows_len, key).unwrap();
        assert_eq!(
            actual, expected,
            "cluster_indices diverged from RowConverter ({context})"
        );
    }

    #[test]
    fn fast_packed_sort_matches_row_converter_edge_cases() {
        let strings: Vec<Option<String>> = vec![
            Some("WARN".into()),
            None,
            Some(String::new()),
            Some("\0".into()),
            Some("\0\0".into()),
            Some("a".into()),
            Some("a\0".into()),
            Some("a\0b".into()),
            Some("aa".into()),
            Some("INFO".into()),
            Some("ERROR".into()),
            Some("error".into()),
            // Non-ASCII UTF-8 bytes & code-point boundaries.
            Some("\u{007f}".into()),
            Some("\u{0080}".into()),
            Some("Ä".into()),
            Some("ä".into()),
            Some("é".into()),
            Some("è".into()),
            Some("日本語".into()),
            Some("中文".into()),
            Some("🔥".into()),
            Some("🚀".into()),
            Some("\u{10ffff}".into()),
            // Long strings straddling 8-, 12-, 32-, and 64-byte boundaries.
            Some("prefix__12345678".into()),
            Some("prefix__1234567".into()),
            Some("prefix__1234567890123456789012345".into()),
            Some("prefix__123456789012345678901234".into()),
            Some(format!("{}A", "x".repeat(64))),
            Some(format!("{}B", "x".repeat(64))),
            // Repeated values to test i64::MIN / i64::MAX / NULL timestamp ties.
            Some("SAME".into()),
            Some("SAME".into()),
            Some("SAME".into()),
            Some("SAME".into()),
            Some("SAME".into()),
            Some("SAME".into()),
            Some("SAME".into()),
            Some("SAME".into()),
            Some("SAME".into()),
            Some("SAME".into()),
            None,
            None,
            None,
            None,
            None,
        ];
        let times: Vec<Option<i64>> = vec![
            Some(10),
            Some(i64::MIN),
            Some(i64::MIN),
            None,
            Some(i64::MAX),
            Some(0),
            Some(-1),
            Some(1),
            Some(i64::MIN + 1),
            Some(i64::MAX - 1),
            Some(500),
            Some(500),
            Some(-100),
            Some(100),
            None,
            Some(0),
            Some(i64::MIN),
            Some(i64::MAX),
            Some(42),
            Some(42),
            None,
            Some(0),
            Some(-1),
            Some(1),
            Some(1),
            Some(2),
            Some(2),
            Some(3),
            Some(3),
            // Exact boundary sweep on "SAME":
            Some(i64::MIN),
            None,
            Some(i64::MAX),
            Some(0),
            Some(-1),
            Some(1),
            Some(i64::MIN),
            None,
            Some(i64::MAX),
            Some(i64::MIN + 1),
            // Boundary sweep on NULL cluster key:
            None,
            Some(i64::MIN),
            Some(i64::MAX),
            Some(0),
            None,
        ];
        let rows_len = strings.len();
        assert_eq!(rows_len, times.len());

        let all_string_kinds = [
            StringKind::Utf8,
            StringKind::LargeUtf8,
            StringKind::Utf8View,
            StringKind::DictInt8Utf8,
            StringKind::DictInt16LargeUtf8,
            StringKind::DictInt32Utf8,
            StringKind::DictInt64Utf8View,
            StringKind::DictUInt8Utf8,
            StringKind::DictUInt16LargeUtf8,
            StringKind::DictUInt32Utf8View,
            StringKind::DictUInt64Utf8,
        ];
        let all_time_kinds = [
            TimeKind::None,
            TimeKind::Second,
            TimeKind::Millisecond,
            TimeKind::MicrosecondUtc,
            TimeKind::NanosecondOffset,
        ];

        for &string_kind in &all_string_kinds {
            for &time_kind in &all_time_kinds {
                for (splits, sliced) in [
                    (vec![rows_len], false),
                    (vec![0, 7, 0, 13, 9, 15], false),
                    (vec![5, 0, 11, 17, 11], true),
                ] {
                    let (batches, key) =
                        build_batches(&strings, &times, &splits, string_kind, time_kind, sliced);
                    let ctx = format!("{string_kind:?}/{time_kind:?}/sliced={sliced}");
                    assert_fast_matches_row_converter(&batches, rows_len, &key, &ctx);

                    // Also verify already-sorted detection returns None identically.
                    if let Some(order) = cluster_indices(&batches, rows_len, &key).unwrap() {
                        let sorted_s: Vec<_> =
                            order.iter().map(|&i| strings[i as usize].clone()).collect();
                        let sorted_t: Vec<_> = order.iter().map(|&i| times[i as usize]).collect();
                        let (sorted_batches, key) = build_batches(
                            &sorted_s,
                            &sorted_t,
                            &splits,
                            string_kind,
                            time_kind,
                            sliced,
                        );
                        let fast_sorted = try_fast_cluster_indices(&sorted_batches, rows_len, &key);
                        assert_eq!(fast_sorted, Some(None), "already-sorted ({ctx})");
                        assert_eq!(
                            cluster_indices_row_converter(&sorted_batches, rows_len, &key).unwrap(),
                            None,
                            "already-sorted RowConverter ({ctx})"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn fast_packed_sort_all_null_and_single_value_cases() {
        for (strings, times) in [
            (
                vec![None, None, None, None],
                vec![Some(1), None, Some(i64::MAX), Some(i64::MIN)],
            ),
            (vec![None, None, None, None], vec![None, None, None, None]),
            (
                vec![Some("INFO".into()); 5],
                vec![Some(10), Some(9), Some(9), Some(i64::MIN), None],
            ),
            (
                vec![Some("INFO".into()); 5],
                vec![Some(i64::MIN), Some(0), Some(i64::MAX), None, Some(5)],
            ),
        ] {
            let rows_len = strings.len();
            for string_kind in [
                StringKind::Utf8,
                StringKind::LargeUtf8,
                StringKind::Utf8View,
                StringKind::DictInt32Utf8,
            ] {
                for time_kind in [TimeKind::None, TimeKind::Millisecond] {
                    let (batches, key) = build_batches(
                        &strings,
                        &times,
                        &[2, rows_len - 2],
                        string_kind,
                        time_kind,
                        true,
                    );
                    assert_fast_matches_row_converter(
                        &batches,
                        rows_len,
                        &key,
                        &format!("{string_kind:?}/{time_kind:?}"),
                    );
                }
            }
        }
    }

    #[test]
    fn fast_packed_sort_high_cardinality_boundary_and_fallback() {
        // Exactly MAX_FAST_CLUSTER_CARDINALITY distinct values: fast path MUST run.
        let at_limit = MAX_FAST_CLUSTER_CARDINALITY;
        let mut strings: Vec<Option<String>> = (0..at_limit)
            .rev()
            .map(|i| Some(format!("val_{i:05}")))
            .collect();
        // Add duplicates and NULLs without exceeding the distinct count cap.
        strings.push(None);
        strings.push(Some("val_00000".into()));
        strings.push(Some(format!("val_{:05}", at_limit - 1)));
        let times: Vec<Option<i64>> = (0..strings.len())
            .map(|i| (i % 17 != 0).then_some((i as i64 * 31) - 10_000))
            .collect();
        let rows_len = strings.len();
        let (batches, key) = build_batches(
            &strings,
            &times,
            &[1500, rows_len - 1500],
            StringKind::Utf8,
            TimeKind::Millisecond,
            false,
        );
        assert_fast_matches_row_converter(&batches, rows_len, &key, "at cardinality cap");

        // MAX_FAST_CLUSTER_CARDINALITY + 1 distinct values: fast path MUST fall back,
        // and cluster_indices MUST still match RowConverter identically.
        strings.push(Some(format!("val_{at_limit:05}")));
        let mut times_over = times.clone();
        times_over.push(Some(999));
        let over_len = strings.len();
        for kind in [
            StringKind::Utf8,
            StringKind::LargeUtf8,
            StringKind::Utf8View,
            StringKind::DictInt32Utf8,
        ] {
            let (batches, key) = build_batches(
                &strings,
                &times_over,
                &[2000, over_len - 2000],
                kind,
                TimeKind::Millisecond,
                false,
            );
            assert_eq!(
                try_fast_cluster_indices(&batches, over_len, &key),
                None,
                "expected fallback above cardinality cap for {kind:?}"
            );
            assert_eq!(
                cluster_indices(&batches, over_len, &key).unwrap(),
                cluster_indices_row_converter(&batches, over_len, &key).unwrap(),
                "fallback result mismatch for {kind:?}"
            );
        }

        // Sliced DictionaryArray with > MAX_FAST_CLUSTER_CARDINALITY entries in its
        // values table, but only 4 entries actually referenced in the slice:
        // lazy dictionary interning MUST stay on the fast path.
        let huge_dict_values: Vec<String> = (0..(MAX_FAST_CLUSTER_CARDINALITY + 500))
            .map(|i| format!("dict_{i:05}"))
            .collect();
        let slice_keys: Vec<Option<i32>> = vec![
            Some((MAX_FAST_CLUSTER_CARDINALITY + 100) as i32),
            None,
            Some(3),
            Some((MAX_FAST_CLUSTER_CARDINALITY + 100) as i32),
            Some(1),
            Some(2),
            Some(3),
        ];
        let dict = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(slice_keys),
            Arc::new(StringArray::from(huge_dict_values)),
        )
        .unwrap();
        let ts = TimestampMillisecondArray::from(vec![
            Some(1),
            Some(2),
            Some(3),
            Some(10),
            None,
            Some(i64::MIN),
            Some(i64::MAX),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("sev", dict.data_type().clone(), true),
            Field::new("ts", ts.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(dict), Arc::new(ts)]).unwrap();
        let key = LogClusterKey {
            cluster_indices: vec![0],
            time_idx: Some(1),
        };
        assert_fast_matches_row_converter(&[batch], 7, &key, "huge unused dictionary values");

        // Composite keys and non-string columns must cleanly fall back.
        let comp_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
            Field::new("n", DataType::Int32, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
        ]));
        let comp_batch = RecordBatch::try_new(
            comp_schema,
            vec![
                Arc::new(StringArray::from(vec![Some("b"), Some("a"), None])),
                Arc::new(StringArray::from(vec![Some("x"), Some("y"), Some("x")])),
                Arc::new(Int32Array::from(vec![Some(5), None, Some(1)])),
                Arc::new(TimestampMillisecondArray::from(vec![
                    Some(10),
                    Some(20),
                    Some(30),
                ])),
            ],
        )
        .unwrap();
        for key in [
            LogClusterKey {
                cluster_indices: vec![0, 1],
                time_idx: Some(3),
            },
            LogClusterKey {
                cluster_indices: vec![2],
                time_idx: Some(3),
            },
        ] {
            assert_eq!(
                try_fast_cluster_indices(&[comp_batch.clone()], 3, &key),
                None
            );
            assert_eq!(
                cluster_indices(&[comp_batch.clone()], 3, &key).unwrap(),
                cluster_indices_row_converter(&[comp_batch.clone()], 3, &key).unwrap()
            );
        }
    }

    fn prop_string_strategy() -> impl Strategy<Value = Option<String>> {
        prop_oneof![
            2 => Just(None),
            1 => Just(Some(String::new())),
            1 => Just(Some("\0".to_owned())),
            1 => Just(Some("a\0b".to_owned())),
            3 => prop::sample::select(vec![
                "INFO", "WARN", "ERROR", "DEBUG", "TRACE", "error", "info",
                "ä", "Ä", "é", "è", "日本語", "🔥", "🚀", "\u{007f}", "\u{0080}",
                "long_prefix_0123456789_0123456789_a",
                "long_prefix_0123456789_0123456789_b",
            ]).prop_map(|s| Some(s.to_owned())),
            2 => prop::collection::vec(prop::sample::select(vec!['a', 'b', 'Z', '\0', 'é', '日']), 0..16)
                .prop_map(|chars| Some(chars.into_iter().collect())),
        ]
    }

    fn prop_timestamp_strategy() -> impl Strategy<Value = Option<i64>> {
        prop_oneof![
            2 => Just(None),
            3 => prop::sample::select(vec![
                i64::MIN,
                i64::MIN + 1,
                -1,
                0,
                1,
                2,
                3,
                i64::MAX - 1,
                i64::MAX,
            ]).prop_map(Some),
            3 => any::<i64>().prop_map(Some),
        ]
    }

    fn prop_string_kind_strategy() -> impl Strategy<Value = StringKind> {
        prop::sample::select(vec![
            StringKind::Utf8,
            StringKind::LargeUtf8,
            StringKind::Utf8View,
            StringKind::DictInt8Utf8,
            StringKind::DictInt16LargeUtf8,
            StringKind::DictInt32Utf8,
            StringKind::DictInt64Utf8View,
            StringKind::DictUInt8Utf8,
            StringKind::DictUInt16LargeUtf8,
            StringKind::DictUInt32Utf8View,
            StringKind::DictUInt64Utf8,
        ])
    }

    fn prop_time_kind_strategy() -> impl Strategy<Value = TimeKind> {
        prop::sample::select(vec![
            TimeKind::None,
            TimeKind::Second,
            TimeKind::Millisecond,
            TimeKind::MicrosecondUtc,
            TimeKind::NanosecondOffset,
        ])
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn proptest_fast_packed_sort_matches_row_converter(
            rows in prop::collection::vec((prop_string_strategy(), prop_timestamp_strategy()), 0..=110),
            splits in prop::collection::vec(0usize..=40, 1..=8),
            string_kind in prop_string_kind_strategy(),
            time_kind in prop_time_kind_strategy(),
            slice_with_offsets in any::<bool>(),
        ) {
            let rows_len = rows.len();
            let (strings, times): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
            let (batches, key) = build_batches(
                &strings,
                &times,
                &splits,
                string_kind,
                time_kind,
                slice_with_offsets,
            );
            let ctx = format!(
                "rows={rows_len}/{string_kind:?}/{time_kind:?}/sliced={slice_with_offsets}"
            );
            assert_fast_matches_row_converter(&batches, rows_len, &key, &ctx);
        }
    }
}
