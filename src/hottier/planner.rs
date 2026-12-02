use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

use chrono::{DateTime, Utc};

use crate::{catalog::manifest::Manifest, utils::extract_datetime};

#[derive(Debug)]
pub(super) struct WorkItem {
    pub timestamp: DateTime<Utc>,
    pub path: String,
    pub size: u64,
}

#[derive(Debug, Default)]
pub(super) struct WorkPlan {
    pub source_watermark: Option<DateTime<Utc>>,
    pub inventory_files: usize,
    pub active_minute_paths: BTreeSet<PathBuf>,
    pub items: Vec<WorkItem>,
}

pub(super) fn build_work(
    manifests: &BTreeMap<String, Vec<Manifest>>,
    latest_minutes: u64,
    cache_root: &Path,
    is_valid_local: impl Fn(&Path, u64) -> bool,
) -> WorkPlan {
    let files = manifests
        .values()
        .flatten()
        .flat_map(|manifest| &manifest.files);
    let Some(watermark) = files
        .clone()
        .filter_map(|file| extract_datetime(&file.file_path))
        .max()
        .map(|ts| ts.and_utc())
    else {
        return WorkPlan::default();
    };
    let cutoff = watermark - chrono::Duration::minutes(latest_minutes as i64);
    let mut seen = BTreeSet::new();
    let mut active_minute_paths = BTreeSet::new();
    let mut items = Vec::new();
    for file in files {
        let Some(timestamp) = extract_datetime(&file.file_path).map(|ts| ts.and_utc()) else {
            continue;
        };
        if timestamp <= cutoff || !seen.insert(file.file_path.as_str()) {
            continue;
        }
        let Ok(local_path) = super::hot_tier_disk_path(cache_root, &file.file_path) else {
            continue;
        };
        let Some(minute) = minute_ancestor(&local_path) else {
            continue;
        };
        active_minute_paths.insert(minute.to_owned());
        if !is_valid_local(&local_path, file.file_size) {
            items.push(WorkItem {
                timestamp,
                path: file.file_path.clone(),
                size: file.file_size,
            });
        }
    }
    let inventory_files = seen.len();
    items.sort_by(|left, right| {
        right
            .timestamp
            .cmp(&left.timestamp)
            .then_with(|| right.path.cmp(&left.path))
    });

    WorkPlan {
        source_watermark: Some(watermark),
        inventory_files,
        active_minute_paths,
        items,
    }
}

pub(super) fn minute_ancestor(path: &Path) -> Option<&Path> {
    for ancestor in path.ancestors() {
        let name = ancestor.file_name()?.to_string_lossy();
        if name.starts_with("minute=") {
            let has_hour = ancestor
                .parent()
                .and_then(Path::file_name)
                .and_then(|hour| hour.to_str())
                .is_some_and(|hour| hour.starts_with("hour="));
            let has_date = ancestor
                .parent()
                .and_then(Path::parent)
                .and_then(Path::file_name)
                .and_then(|date| date.to_str())
                .is_some_and(|date| date.starts_with("date="));
            if has_date && has_hour {
                return Some(ancestor);
            }
        }
    }
    None
}

pub(super) fn local_file_matches_expected_size(path: &Path, expected_size: u64) -> bool {
    std::fs::metadata(path).is_ok_and(|metadata| metadata.len() == expected_size)
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, path::Path};

    use chrono::{TimeZone, Utc};

    use crate::catalog::manifest::{File, Manifest};

    use super::{build_work, local_file_matches_expected_size, minute_ancestor};

    fn file(path: &str, size: u64) -> File {
        File {
            file_path: path.to_owned(),
            file_size: size,
            ..File::default()
        }
    }

    #[test]
    fn work_uses_source_watermark_deduplicates_and_orders_newest_first() {
        let mut manifests = BTreeMap::new();
        manifests.insert(
            "date=2026-07-16".to_owned(),
            vec![
                Manifest {
                    files: vec![
                        file("logs/date=2026-07-16/hour=12/minute=14/b.parquet", 2),
                        file("logs/date=2026-07-16/hour=12/minute=00/z.parquet", 3),
                        file("logs/date=2026-07-16/hour=12/minute=14/a.parquet", 1),
                        file("logs/date=2026-07-16/hour=11/minute=59/old.parquet", 4),
                    ],
                    ..Manifest::default()
                },
                Manifest {
                    files: vec![file("logs/date=2026-07-16/hour=12/minute=14/a.parquet", 1)],
                    ..Manifest::default()
                },
            ],
        );

        let plan = build_work(
            &manifests,
            15,
            Path::new("/cache"),
            |_path, _expected_size| false,
        );

        assert_eq!(
            plan.source_watermark,
            Some(Utc.with_ymd_and_hms(2026, 7, 16, 12, 14, 0).unwrap())
        );
        assert_eq!(
            plan.items
                .iter()
                .map(|item| item.path.as_str())
                .collect::<Vec<_>>(),
            vec![
                "logs/date=2026-07-16/hour=12/minute=14/b.parquet",
                "logs/date=2026-07-16/hour=12/minute=14/a.parquet",
                "logs/date=2026-07-16/hour=12/minute=00/z.parquet",
            ]
        );
    }

    #[test]
    fn cutoff_and_duplicates_are_filtered_before_local_checks() {
        let active = "logs/date=2026-07-16/hour=12/minute=15/a.parquet";
        let manifests = BTreeMap::from([(
            "date=2026-07-16".into(),
            vec![Manifest {
                files: vec![
                    file("logs/date=2026-07-16/hour=12/minute=00/old.parquet", 5),
                    file(active, 7),
                    file(active, 999),
                ],
                ..Manifest::default()
            }],
        )]);
        let checks = std::cell::Cell::new(0);
        let plan = build_work(&manifests, 15, Path::new("/cache"), |_, size| {
            checks.set(checks.get() + 1);
            assert_eq!(size, 7);
            false
        });
        assert_eq!(checks.get(), 1);
        assert_eq!(plan.inventory_files, 1);
        let [
            super::WorkItem {
                path,
                size,
                timestamp,
            },
        ] = plan.items.as_slice()
        else {
            panic!("expected one missing file")
        };
        assert_eq!(path, active);
        assert_eq!(*size, 7);
        assert_eq!(Some(*timestamp), plan.source_watermark);
    }

    #[test]
    fn custom_partition_file_groups_by_date_hour_minute_ancestor() {
        let path = Path::new(
            "/cache/logs/date=2026-07-16/hour=12/minute=14/region=west/service=api/a.parquet",
        );

        assert_eq!(
            minute_ancestor(path),
            Some(Path::new("/cache/logs/date=2026-07-16/hour=12/minute=14"))
        );
    }

    #[test]
    fn planning_does_not_remove_wrong_sized_local_file() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("wrong.parquet");
        std::fs::write(&path, [0_u8; 3]).unwrap();

        assert!(!local_file_matches_expected_size(&path, 7));
        assert!(path.exists());
    }
}
