use super::*;
use proptest::{collection, prelude::*};

#[derive(Clone, Debug)]
enum Operation {
    Push {
        alternate: bool,
        rows: usize,
        minute: i64,
    },
    Query,
    Detach,
    TruncateEndMarker {
        bytes: usize,
    },
    Convert {
        fail_publish: bool,
    },
}

fn operations() -> impl Strategy<Value = Vec<Operation>> {
    collection::vec(
        prop_oneof![
            4 => (any::<bool>(), 1usize..5, 0i64..3).prop_map(|(alternate, rows, minute)| Operation::Push { alternate, rows, minute }),
            2 => Just(Operation::Query),
            2 => Just(Operation::Detach),
            2 => (1usize..=7).prop_map(|bytes| Operation::TruncateEndMarker { bytes }),
            1 => any::<bool>().prop_map(|fail_publish| Operation::Convert { fail_publish }),
        ],
        1..18,
    )
}

fn push_rows(
    stream: &Stream,
    schema: &Arc<Schema>,
    alternate: bool,
    ids: Vec<i32>,
    now: DateTime<Utc>,
) {
    if !alternate {
        push_ids(stream, schema, "base", ids, now);
        return;
    }
    let batch = RecordBatch::try_from_iter_with_nullable([
        (
            DEFAULT_TIMESTAMP_KEY,
            Arc::new(TimestampMillisecondArray::from(vec![
                now.timestamp_millis();
                ids.len()
            ])) as arrow_array::ArrayRef,
            false,
        ),
        (
            "tag",
            Arc::new(StringArray::from(vec!["alternate"; ids.len()])) as _,
            true,
        ),
        ("id", Arc::new(Int32Array::from(ids)) as _, false),
    ])
    .unwrap();
    stream
        .push(
            "alternate",
            &batch,
            now.naive_utc(),
            &HashMap::new(),
            StreamType::UserDefined,
        )
        .unwrap();
}

fn query_ids(stream: &Stream, schema: &Arc<Schema>) -> Vec<i32> {
    let (capture, parquet) = stream
        .capture_staging_sources(schema, |_| stream.parquet_files())
        .unwrap();
    let memory = capture.into_record_batches(schema).unwrap();
    let published = parquet.into_iter().flat_map(|path| {
        ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
            .unwrap()
            .build()
            .unwrap()
            .map(Result::unwrap)
    });
    let mut ids = Vec::new();
    for batch in memory.into_iter().chain(published) {
        let column = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        ids.extend_from_slice(column.values());
    }
    ids.sort_unstable();
    ids
}

fn convert(stream: &StreamRef, schema: &Arc<Schema>, expected: &[i32], fail_publish: bool) {
    let blockers = Arc::new(Mutex::new(Vec::new()));
    let hook_blockers = Arc::clone(&blockers);
    let weak = Arc::downgrade(stream);
    let hook_schema = schema.clone();
    let hook_expected = expected.to_vec();
    set_conversion_hook(stream, move |phase| {
        if matches!(
            phase,
            ConversionPhase::BeforeSealRename(_) | ConversionPhase::BeforePublish(_)
        ) {
            assert_eq!(
                query_ids(&weak.upgrade().unwrap(), &hook_schema),
                hook_expected
            );
            if fail_publish && let ConversionPhase::BeforePublish(path) = phase {
                fs::create_dir(path).unwrap();
                fs::write(path.join("blocker"), b"x").unwrap();
                hook_blockers.lock().unwrap().push(path.to_path_buf());
            }
        }
    });
    stream.flush_with_clock(true, conversion_now).unwrap();
    let had_input = !stream.arrow_files().is_empty();
    let result = stream.prepare_parquet(false, true, &None);
    *stream.conversion_hook.lock().unwrap() = None;
    for path in std::mem::take(&mut *blockers.lock().unwrap()) {
        fs::remove_dir_all(path).unwrap();
    }
    if fail_publish && had_input {
        assert!(result.is_err());
        assert_eq!(query_ids(stream, schema), expected);
        stream.prepare_parquet(true, false, &None).unwrap();
    } else {
        result.unwrap();
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn lifecycle_preserves_acknowledged_row_multiplicity(operations in operations()) {
        let dir = TempDir::new().unwrap();
        let (stream, schema) = conversion_stream(&dir, "track-e-lifecycle");
        fs::create_dir_all(&stream.data_path).unwrap();
        let mut expected = Vec::new();
        for operation in operations {
            match operation {
                Operation::Push { alternate, rows, minute } => {
                    let first = expected.len() as i32;
                    let ids = (first..first + rows as i32).collect::<Vec<_>>();
                    push_rows(&stream, &schema, alternate, ids.clone(), conversion_now() + TimeDelta::minutes(minute));
                    expected.extend(ids);
                }
                Operation::Query => {}
                Operation::Detach => stream.flush_with_clock(true, conversion_now).unwrap(),
                Operation::Convert { fail_publish } => convert(&stream, &schema, &expected, fail_publish),
                Operation::TruncateEndMarker { bytes } => {
                    for path in stream.arrow_files() {
                        let contents = fs::read(&path).unwrap();
                        // Only cut the IPC end marker, which carries no acknowledged rows.
                        if contents.ends_with(&[255, 255, 255, 255, 0, 0, 0, 0]) {
                            fs::OpenOptions::new().write(true).open(path).unwrap()
                                .set_len((contents.len() - bytes) as u64).unwrap();
                            break;
                        }
                    }
                }
            }
            prop_assert_eq!(query_ids(&stream, &schema), &expected[..]);
        }
        convert(&stream, &schema, &expected, false);
        prop_assert_eq!(captured_ids(&stream, &schema), (Vec::new(), expected));
    }
}

#[test]
fn concurrent_push_flush_and_capture_conserve_rows() {
    use crate::parseable::staging::memory_budget::MEMORY_STAGING_MAX_BYTES_VAR;

    const CHILD: &str = "PARSEABLE_TRACK_E_CONCURRENT_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let name = format!(
            "{}::concurrent_push_flush_and_capture_conserve_rows",
            module_path!().split_once("::").unwrap().1,
        );
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--nocapture"])
            .env(CHILD, "1")
            .env(MEMORY_STAGING_MAX_BYTES_VAR, "1")
            .output()
            .unwrap();
        assert!(
            result.status.success() && String::from_utf8_lossy(&result.stdout).contains("1 passed"),
            "{}\n{}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
        return;
    }

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let scenario = spawn(move || {
        run_concurrent_scenario();
        done_tx.send(()).unwrap();
    });
    match done_rx.recv_timeout(CONVERSION_WAIT) {
        Ok(()) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => scenario.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("concurrent push, detach and capture did not finish");
        }
    }
}

fn run_concurrent_scenario() {
    const WRITERS: usize = 16;
    const ROUNDS: usize = 8;
    let dir = TempDir::new().unwrap();
    let (stream, schema) = conversion_stream(&dir, "track-e-concurrent");
    let budget = crate::parseable::staging::memory_budget::global_budget();
    assert_eq!(budget.limit(), 1);
    let start = Barrier::new(WRITERS + 1);
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let (flush_tx, flush_rx) = std::sync::mpsc::channel();
        let (flushed_tx, flushed_rx) = std::sync::mpsc::channel();
        let stream_ref = &stream;
        scope.spawn(move || {
            while let Ok(()) = flush_rx.recv() {
                stream_ref.flush(true).unwrap();
                if flushed_tx.send(()).is_err() {
                    break;
                }
            }
        });
        for writer in 0..WRITERS {
            let (start, stream, schema) = (&start, &stream, &schema);
            let done_tx = done_tx.clone();
            scope.spawn(move || {
                start.wait();
                for row in 0..ROUNDS {
                    let id = (writer * ROUNDS + row) as i32;
                    push_rows(stream, schema, writer % 2 == 0, vec![id], conversion_now());
                    done_tx.send(id).unwrap();
                }
            });
        }
        drop(done_tx);
        start.wait();
        let mut acknowledged = Vec::new();
        for _ in 0..WRITERS * ROUNDS {
            acknowledged.push(done_rx.recv_timeout(CONVERSION_WAIT).unwrap());
            flush_tx.send(()).unwrap();
            let visible = query_ids(&stream, &schema);
            flushed_rx.recv_timeout(CONVERSION_WAIT).unwrap();
            assert_eq!(budget.used(), 0);
            assert!(visible.windows(2).all(|pair| pair[0] < pair[1]));
            assert!(
                acknowledged
                    .iter()
                    .all(|id| visible.binary_search(id).is_ok())
            );
        }
    });
    let expected = (0..(WRITERS * ROUNDS) as i32).collect::<Vec<_>>();
    assert_eq!(query_ids(&stream, &schema), expected);
    convert(&stream, &schema, &expected, false);
    assert_eq!(captured_ids(&stream, &schema), (Vec::new(), expected));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn parquet_row_groups_preserve_wide_rows(
        row_limit in 2usize..8,
        width in 128usize..4096,
    ) {
        let dir = TempDir::new().unwrap();
        let stream = Stream::new(
            Arc::new(Options {
                local_staging_path: dir.path().to_path_buf(),
                row_group_size: row_limit,
                ..Default::default()
            }),
            "track-e-row-groups",
            LogStreamMetadata::default(),
            None,
            &None,
        );
        let rows = row_limit * 2 + 1;
        let batch = RecordBatch::try_from_iter([
            (
                DEFAULT_TIMESTAMP_KEY,
                Arc::new(TimestampMillisecondArray::from_iter_values(0..rows as i64))
                    as arrow_array::ArrayRef,
            ),
            (
                "text",
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|row| format!("{row}{}", "雪".repeat(width))),
                )) as _,
            ),
        ]).unwrap();
        let schema = batch.schema();
        let properties = stream.parquet_writer_props(&schema, None, None, false);
        let mut writer = parquet::arrow::ArrowWriter::try_new(
            Vec::new(), schema, Some(properties),
        ).unwrap();
        writer.write(&batch).unwrap();
        let bytes = bytes::Bytes::from(writer.into_inner().unwrap());
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let groups = reader.metadata().row_groups();
        prop_assert!(groups.len() >= 3);
        prop_assert!(groups.iter().all(|group| (1..=row_limit as i64).contains(&group.num_rows())));
        let decoded = reader.build().unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        prop_assert_eq!(arrow_select::concat::concat_batches(&batch.schema(), &decoded).unwrap(), batch);
    }
}
