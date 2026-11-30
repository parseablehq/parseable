use super::*;
use proptest::{prelude::*, test_runner::TestRunner};
use serde_json::json;

#[test]
fn flat_batch_matches_full_pipeline_at_each_flatten_level() {
    use crate::parseable::install_test_parseable_with_flatten_level;

    const LEVEL_VAR: &str = "PARSEABLE_TRACK_E_FLATTEN_LEVEL";
    let level = match std::env::var(LEVEL_VAR).as_deref() {
        Ok("1") => {
            install_test_parseable_with_flatten_level::<1>();
            1
        }
        Ok("2") => {
            install_test_parseable_with_flatten_level::<2>();
            2
        }
        _ => {
            for level in ["1", "2"] {
                let name = format!(
                    "{}::flat_batch_matches_full_pipeline_at_each_flatten_level",
                    module_path!().split_once("::").unwrap().1,
                );
                let result = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", &name, "--nocapture"])
                    .env(LEVEL_VAR, level)
                    .output()
                    .unwrap();
                assert!(
                    result.status.success()
                        && String::from_utf8_lossy(&result.stdout).contains("1 passed"),
                    "level={level}\n{}\n{}",
                    String::from_utf8_lossy(&result.stdout),
                    String::from_utf8_lossy(&result.stderr)
                );
            }
            return;
        }
    };

    let rows = proptest::collection::vec((any::<String>(), any::<i64>()), 1..10);
    TestRunner::default()
        .run(&(rows, any::<bool>()), |(rows, single)| {
            let mut rows = rows
                .into_iter()
                .map(|(s, i)| json!({"label": format!("{s}雪\n\""), "id": i}))
                .collect::<Vec<_>>();
            let body = if single {
                rows.pop().unwrap()
            } else {
                Value::Array(rows)
            };
            let full = |budget: &mut FlattenBudget| {
                flatten_json_body(
                    body.clone(),
                    None,
                    None,
                    None,
                    SchemaVersion::V1,
                    true,
                    &LogSource::Json,
                    budget,
                )
            };
            let fast = |budget: &mut FlattenBudget| {
                process_non_partitioned(
                    body.clone(),
                    None,
                    None,
                    None,
                    SchemaVersion::V1,
                    &LogSource::Json,
                    budget,
                )
            };
            let rows = match &body {
                Value::Array(rows) => rows.as_slice(),
                row => std::slice::from_ref(row),
            };
            let bytes = rows
                .iter()
                .map(|row| serde_json::to_vec(row).unwrap().len())
                .sum::<usize>();
            let exact = flatten::FlattenLimits {
                max_rows_per_event: 1,
                max_rows_per_request: rows.len(),
                max_bytes_per_request: bytes,
            };
            for (index, limits) in [
                exact,
                flatten::FlattenLimits {
                    max_rows_per_request: rows.len() - 1,
                    ..exact
                },
                flatten::FlattenLimits {
                    max_bytes_per_request: bytes - 1,
                    ..exact
                },
            ]
            .into_iter()
            .enumerate()
            {
                let mut full_budget = FlattenBudget::new(limits);
                let mut fast_budget = FlattenBudget::new(limits);
                match (full(&mut full_budget), fast(&mut fast_budget)) {
                    (Ok(expected), Ok((batches, compact_len))) => {
                        prop_assert!(level == 1 || index == 0);
                        let len = serde_json::to_vec(&expected).unwrap().len() as u64;
                        prop_assert_eq!(batches, vec![expected]);
                        prop_assert_eq!(compact_len, (level >= 2).then_some(len));
                    }
                    (Err(expected), Err(actual)) => {
                        prop_assert!(level == 2 && index > 0);
                        prop_assert_eq!(actual.to_string(), expected.to_string())
                    }
                    (expected, actual) => {
                        prop_assert!(false, "results differ: {expected:?}, {actual:?}")
                    }
                }
                prop_assert_eq!(fast_budget.used(), full_budget.used());
            }
            Ok(())
        })
        .unwrap();
}
