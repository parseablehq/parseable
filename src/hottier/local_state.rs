use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use chrono::{DateTime, Utc};

use super::planner::minute_ancestor;

pub(super) const INDEX_FILENAME: &str = ".hot_tier.index.v1.json";

const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub(super) struct Checkpoint {
    #[serde(default)]
    source_watermark: Option<DateTime<Utc>>,
    #[serde(default)]
    minutes: Arc<BTreeMap<String, MinuteTotals>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub(super) struct MinuteTotals {
    pub bytes: u64,
    pub files: u64,
    #[serde(default)]
    pub verified: bool,
}

#[derive(Debug, Default)]
pub(super) struct RuntimeState {
    checkpoint: Checkpoint,
    scans: HashMap<String, BucketScan>,
    used_bytes: u128,
    reserved_bytes: u64,
    reservations: HashMap<String, u64>,
    inflight_buckets: HashMap<String, usize>,
    generation: u64,
    persisted_generation: u64,
    last_checkpoint: Option<Instant>,
}

impl RuntimeState {
    pub fn take_scans(&mut self) -> HashMap<String, BucketScan> {
        std::mem::take(&mut self.scans)
    }

    pub fn restore_scans(&mut self, scans: HashMap<String, BucketScan>) {
        self.scans = scans;
    }

    pub fn used_bytes(&self) -> u64 {
        self.used_bytes.min(u128::from(u64::MAX)) as u64
    }

    pub fn reserved_bytes(&self) -> u64 {
        self.reserved_bytes
    }

    pub fn source_watermark(&self) -> Option<DateTime<Utc>> {
        self.checkpoint.source_watermark
    }

    pub fn set_source_watermark(&mut self, watermark: DateTime<Utc>) {
        if self.source_watermark() != Some(watermark) {
            self.checkpoint.source_watermark = Some(watermark);
            self.generation += 1;
        }
    }

    pub fn free_bytes(&self, quota: u64) -> u64 {
        quota
            .saturating_sub(self.used_bytes())
            .saturating_sub(self.reserved_bytes)
    }

    pub fn try_reserve(&mut self, path: &str, bytes: u64, quota: u64) -> bool {
        if self.reservations.contains_key(path) || bytes > self.free_bytes(quota) {
            return false;
        }
        self.reservations.insert(path.to_owned(), bytes);
        self.reserved_bytes += bytes;
        self.assert_counters();
        true
    }

    fn take_reservation(&mut self, path: &str) -> Option<u64> {
        let bytes = self.reservations.remove(path)?;
        self.reserved_bytes -= bytes;
        self.assert_counters();
        Some(bytes)
    }

    fn refund(&mut self, path: &str, minute: &str) {
        self.scans.remove(minute);
        self.take_reservation(path);
    }

    pub fn commit(&mut self, path: &str, minute: String) {
        let Some(bytes) = self.take_reservation(path) else {
            return;
        };
        let mut totals = self
            .checkpoint
            .minutes
            .get(&minute)
            .cloned()
            .unwrap_or_default();
        totals.bytes = totals.bytes.saturating_add(bytes);
        totals.files = totals.files.saturating_add(1);
        totals.verified = true;
        self.set_bucket(minute, totals);
    }

    pub fn set_bucket(&mut self, minute: String, totals: MinuteTotals) {
        self.scans.remove(&minute);
        if totals.files == 0 && totals.bytes == 0 {
            self.remove_bucket(&minute);
            return;
        }
        if self.checkpoint.minutes.get(&minute) == Some(&totals) {
            return;
        }
        self.used_bytes += u128::from(totals.bytes);
        if let Some(old) = Arc::make_mut(&mut self.checkpoint.minutes).insert(minute, totals) {
            self.used_bytes -= u128::from(old.bytes);
        }
        self.generation += 1;
        self.assert_counters();
    }

    pub fn remove_file(&mut self, minute: &str, bytes: u64) {
        self.scans.remove(minute);
        if let Some(mut totals) = self.checkpoint.minutes.get(minute).cloned() {
            totals.bytes = totals.bytes.saturating_sub(bytes);
            totals.files = totals.files.saturating_sub(1);
            self.set_bucket(minute.to_owned(), totals);
        }
    }

    pub fn remove_date(&mut self, date: &str) {
        self.scans
            .retain(|minute, _| !Path::new(minute).starts_with(date));
        let minutes: Vec<_> = self
            .checkpoint
            .minutes
            .keys()
            .filter(|minute| Path::new(minute).starts_with(date))
            .cloned()
            .collect();
        for minute in minutes {
            self.remove_bucket(&minute);
        }
    }

    pub fn is_dirty(&self) -> bool {
        self.generation != self.persisted_generation
    }

    pub fn checkpoint_if_due(&self, force: bool, now: Instant) -> Option<(u64, Checkpoint)> {
        if !self.is_dirty()
            || (!force
                && self
                    .last_checkpoint
                    .is_some_and(|last| now.duration_since(last) < CHECKPOINT_INTERVAL))
        {
            return None;
        }
        self.assert_counters();
        // The map is shared until the next mutation. Stream sync serializes normal
        // flushes with downloads, so taking a snapshot does not copy the map.
        Some((self.generation, self.checkpoint.clone()))
    }

    pub fn checkpoint_written(&mut self, generation: u64, now: Instant) {
        self.persisted_generation = self.persisted_generation.max(generation);
        self.last_checkpoint = Some(now);
    }

    fn assert_counters(&self) {
        debug_assert_eq!(
            self.used_bytes,
            self.checkpoint
                .minutes
                .values()
                .map(|m| u128::from(m.bytes))
                .sum::<u128>()
        );
        debug_assert_eq!(self.reserved_bytes, self.reservations.values().sum::<u64>());
    }

    pub fn mark_bucket_inflight(&mut self, minute: &str) {
        *self.inflight_buckets.entry(minute.to_owned()).or_default() += 1;
    }

    pub fn unmark_bucket_inflight(&mut self, minute: &str) {
        let Some(count) = self.inflight_buckets.get_mut(minute) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            self.inflight_buckets.remove(minute);
        }
    }

    pub fn oldest_evictable_bucket_before_with(
        &self,
        target: &str,
        is_pinned: impl Fn(&str) -> bool,
    ) -> Option<&str> {
        self.checkpoint
            .minutes
            .keys()
            .take_while(|minute| minute.as_str() < target)
            .find(|minute| {
                !self.inflight_buckets.contains_key(*minute) && !is_pinned(minute.as_str())
            })
            .map(String::as_str)
    }

    pub fn finish_item(&mut self, path: &str, minute: &str, commit: bool) {
        if commit {
            self.commit(path, minute.to_owned());
        } else {
            self.refund(path, minute);
        }
        self.unmark_bucket_inflight(minute);
    }

    #[cfg(test)]
    pub fn bucket_is_inflight(&self, minute: &str) -> bool {
        self.inflight_buckets.contains_key(minute)
    }

    pub fn remove_bucket(&mut self, minute: &str) -> u64 {
        self.scans.remove(minute);
        if let Some(totals) = Arc::make_mut(&mut self.checkpoint.minutes).remove(minute) {
            self.used_bytes -= u128::from(totals.bytes);
            self.generation += 1;
            self.assert_counters();
            totals.bytes
        } else {
            0
        }
    }
}

pub(super) async fn load_or_rebuild(stream_root: &Path) -> io::Result<RuntimeState> {
    tokio::fs::create_dir_all(stream_root).await?;
    let checkpoint_path = stream_root.join(INDEX_FILENAME);
    let previous = match tokio::fs::read(&checkpoint_path).await {
        Ok(bytes) => serde_json::from_slice::<Checkpoint>(&bytes).ok(),
        Err(_) => None,
    };
    let (minutes, legacy_manifests) = scan_stream_root(stream_root).await?;
    let state = RuntimeState {
        used_bytes: minutes
            .values()
            .map(|minute| u128::from(minute.bytes))
            .sum(),
        checkpoint: Checkpoint {
            source_watermark: previous.as_ref().and_then(|index| index.source_watermark),
            minutes: Arc::new(minutes),
        },
        last_checkpoint: Some(Instant::now()),
        ..RuntimeState::default()
    };
    state.assert_counters();
    if previous.as_ref() != Some(&state.checkpoint) || !legacy_manifests.is_empty() {
        persist_checkpoint(stream_root, state.checkpoint.clone()).await?;
    }

    // A replacement checkpoint is durable and visible before legacy state is removed.
    for manifest in legacy_manifests {
        tokio::fs::remove_file(manifest).await?;
    }
    Ok(state)
}

fn stage_checkpoint(root: &Path, snapshot: &Checkpoint) -> io::Result<tempfile::NamedTempFile> {
    let temp = tempfile::Builder::new()
        .prefix(INDEX_FILENAME)
        .suffix(".partial")
        .tempfile_in(root)?;
    let mut writer = io::BufWriter::new(temp.as_file());
    serde_json::to_writer(&mut writer, snapshot).map_err(io::Error::other)?;
    writer.flush()?;
    drop(writer);
    temp.as_file().sync_all()?;
    Ok(temp)
}

pub(super) async fn persist_checkpoint(stream_root: &Path, snapshot: Checkpoint) -> io::Result<()> {
    let root = stream_root.to_owned();
    let temp = tokio::task::spawn_blocking(move || stage_checkpoint(&root, &snapshot))
        .await
        .map_err(io::Error::other)??;
    // Publish only after the worker returns. A cancelled writer can finish
    // preparing its private temporary file but cannot replace a newer index.
    temp.persist(stream_root.join(INDEX_FILENAME))?;
    #[cfg(unix)]
    {
        let directory = tokio::fs::File::open(stream_root).await?;
        directory.sync_all().await?;
    }
    Ok(())
}

fn walk_files(
    root: &Path,
    mut visit_dir: impl FnMut(&Path) -> io::Result<()>,
    mut visit_file: impl FnMut(fs::DirEntry) -> io::Result<()>,
) -> io::Result<()> {
    let mut pending = vec![root.to_owned()];
    while let Some(directory) = pending.pop() {
        visit_dir(&directory)?;
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() {
                pending.push(entry.path());
            } else if kind.is_file() {
                visit_file(entry)?;
            }
        }
    }
    Ok(())
}

impl MinuteTotals {
    fn count_file(&mut self, size: u64) {
        self.bytes = self.bytes.saturating_add(size);
        self.files += 1;
        self.verified = true;
    }
}

async fn scan_stream_root(
    stream_root: &Path,
) -> io::Result<(BTreeMap<String, MinuteTotals>, Vec<PathBuf>)> {
    let stream_root = stream_root.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut minutes = BTreeMap::<String, MinuteTotals>::new();
        let mut legacy_manifests = Vec::new();
        walk_files(
            &stream_root,
            |_| Ok(()),
            |entry| {
                let path = entry.path();
                if entry.file_name() == "hottier.manifest.json" {
                    legacy_manifests.push(path);
                } else if path.extension().is_some_and(|ext| ext == "parquet")
                    && let Some(minute) = minute_ancestor(&path)
                    && let Ok(key) = minute.strip_prefix(&stream_root)
                {
                    minutes
                        .entry(key.to_string_lossy().into_owned())
                        .or_default()
                        .count_file(entry.metadata()?.len());
                }
                Ok(())
            },
        )?;
        Ok((minutes, legacy_manifests))
    })
    .await
    .map_err(io::Error::other)?
}

#[derive(Debug, PartialEq, Eq)]
struct DirectoryStamp {
    modified: SystemTime,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64),
}

impl DirectoryStamp {
    fn read(path: &Path) -> io::Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        let meta = fs::symlink_metadata(path)?;
        Ok(Self {
            modified: meta.modified()?,
            #[cfg(unix)]
            identity: (meta.dev(), meta.ino(), meta.ctime(), meta.ctime_nsec()),
        })
    }
}

#[derive(Debug, Default)]
pub(super) struct BucketScan {
    pub totals: MinuteTotals,
    directories: Vec<(PathBuf, DirectoryStamp)>,
    manifest: BTreeMap<PathBuf, u64>,
    extra_files: Vec<(PathBuf, u64)>,
}

impl BucketScan {
    pub fn read(root: &Path, manifest: Option<BTreeMap<PathBuf, u64>>) -> io::Result<Self> {
        let cache = manifest.is_some();
        let mut scan = Self {
            manifest: manifest.unwrap_or_default(),
            ..Self::default()
        };
        scan.totals.verified = true;
        if !root.try_exists()? {
            return Ok(scan);
        }
        let started = SystemTime::now();
        let mut reusable = cache;
        let mut scan_matches_inventory = true;
        walk_files(
            root,
            |dir| {
                if reusable {
                    // A second entry change can share the timestamp of a recent
                    // one on coarse filesystems. Cache trees after that tick has passed.
                    match DirectoryStamp::read(dir) {
                        Ok(stamp)
                            if started
                                .duration_since(stamp.modified)
                                .is_ok_and(|age| age > Duration::from_secs(2)) =>
                        {
                            scan.directories.push((dir.to_owned(), stamp));
                        }
                        _ => reusable = false,
                    }
                }
                Ok(())
            },
            |entry| {
                let path = entry.path();
                if path.extension().is_some_and(|ext| ext == "parquet") {
                    let bytes = entry.metadata()?.len();
                    scan.totals.count_file(bytes);
                    if cache {
                        match scan.manifest.get(&path) {
                            Some(expected) if *expected != bytes => scan_matches_inventory = false,
                            None => scan.extra_files.push((path, bytes)),
                            _ => {}
                        }
                    }
                }
                Ok(())
            },
        )?;
        if !reusable || !scan_matches_inventory {
            scan.directories.clear();
            scan.extra_files.clear();
            scan.manifest.clear();
        }
        Ok(scan)
    }

    pub fn unchanged(&self, manifest: &BTreeMap<PathBuf, u64>) -> bool {
        !self.directories.is_empty()
            && &self.manifest == manifest
            && self.directories.iter().all(|(dir, old)| DirectoryStamp::read(dir).as_ref().ok() == Some(old))
            // The planner checked every manifest file. Local extras may grow in
            // place without changing their parent's directory timestamp.
            && self.extra_files.iter().all(|(path, size)| fs::symlink_metadata(path)
                .is_ok_and(|meta| meta.is_file() && meta.len() == *size))
    }
}

pub(super) async fn verify_bucket(stream_root: &Path, minute: &str) -> io::Result<MinuteTotals> {
    let bucket = stream_root.join(minute);
    tokio::task::spawn_blocking(move || Ok(BucketScan::read(&bucket, None)?.totals))
        .await
        .map_err(io::Error::other)?
}

pub(super) async fn cleanup_stale_partials(stream_root: PathBuf) -> io::Result<usize> {
    let mut removed = 0;
    let mut pending = vec![stream_root];
    while let Some(directory) = pending.pop() {
        let mut entries = match tokio::fs::read_dir(directory).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        while let Some(entry) = entries.next_entry().await? {
            if entry.file_type().await?.is_dir() {
                pending.push(entry.path());
            } else {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if name.ends_with(".partial") {
                    tokio::fs::remove_file(entry.path()).await?;
                    removed += 1;
                }
            }
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::tempdir;

    use crate::catalog::manifest::{File, Manifest};

    use super::{
        INDEX_FILENAME, MinuteTotals, RuntimeState, cleanup_stale_partials, load_or_rebuild,
        persist_checkpoint,
    };

    fn runtime_with_minutes(minutes: &[&str]) -> RuntimeState {
        let mut state = RuntimeState::default();
        for minute in minutes {
            state.set_bucket(
                format!("date=2026-07-16/hour=12/{minute}"),
                MinuteTotals {
                    bytes: 10,
                    files: 1,
                    verified: true,
                },
            );
        }
        state
    }

    #[test]
    fn reservations_are_per_file_and_always_refunded_or_committed() {
        let mut state = RuntimeState::default();
        state.set_bucket(
            "date=2026-07-16/hour=11/minute=59".to_owned(),
            MinuteTotals {
                bytes: 20,
                files: 1,
                verified: true,
            },
        );

        assert!(state.try_reserve("a.parquet", 50, 100));
        assert!(!state.try_reserve("oversized.parquet", 40, 100));
        assert_eq!(state.used_bytes(), 20);
        assert_eq!(state.reserved_bytes(), 50);
        assert_eq!(state.free_bytes(100), 30);

        state.refund("a.parquet", "m");
        assert_eq!(state.reserved_bytes(), 0);
        assert_eq!(state.free_bytes(100), 80);

        assert!(state.try_reserve("b.parquet", 50, 100));
        state.commit("b.parquet", "date=2026-07-16/hour=12/minute=00".to_owned());
        assert_eq!(state.used_bytes(), 70);
        assert_eq!(state.reserved_bytes(), 0);
        assert_eq!(state.free_bytes(100), 30);
    }

    #[test]
    fn counters_stay_exact_across_bucket_changes_and_reservation_failures() {
        let mut state = RuntimeState::default();
        let bucket = |bytes| MinuteTotals {
            bytes,
            files: 1,
            verified: true,
        };
        for n in 0..1024 {
            state.set_bucket(format!("date=one/{n}"), bucket(n));
            state.assert_counters();
        }
        let baseline = 1023 * 1024 / 2;
        assert_eq!(state.used_bytes(), baseline);
        state.set_bucket("date=two/m".into(), bucket(90));
        state.set_bucket("date=two/m".into(), bucket(10));
        assert_eq!(state.used_bytes(), baseline + 10);

        let quota = baseline + 100;
        assert!(state.try_reserve("a", 60, quota));
        assert!(!state.try_reserve("a", 1, quota));
        assert!(!state.try_reserve("b", 31, quota));
        assert!(state.try_reserve("b", 30, quota));
        assert_eq!(state.free_bytes(quota), 0);
        state.refund("b", "m");
        state.refund("b", "m");
        state.commit("unknown", "date=two/m".into());
        state.assert_counters();
        assert_eq!(state.reserved_bytes(), 60);
        state.commit("a", "date=two/m".into());
        state.commit("a", "date=two/m".into());
        assert_eq!(state.reserved_bytes(), 0);
        assert_eq!(state.used_bytes(), baseline + 70);

        state.remove_date("date=one");
        state.assert_counters();
        assert_eq!(state.remove_bucket("date=one/1"), 0);
        assert_eq!(state.used_bytes(), 70);
        state.set_bucket("date=two/m".into(), MinuteTotals::default());
        assert_eq!(state.free_bytes(quota), quota);

        state.set_bucket("large".into(), bucket(u64::MAX));
        state.set_bucket("small".into(), bucket(100));
        assert_eq!(state.free_bytes(u64::MAX), 0);
        assert_eq!(state.remove_bucket("large"), u64::MAX);
        assert_eq!(state.used_bytes(), 100);
        state.assert_counters();
    }

    #[test]
    fn local_mutations_invalidate_the_cached_scan() {
        let mut state = RuntimeState::default();
        let key = "date=2026-07-16/hour=12/minute=14";
        let remember = |state: &mut RuntimeState| {
            state.restore_scans([(key.to_owned(), super::BucketScan::default())].into());
        };
        for commit in [true, false] {
            remember(&mut state);
            state.mark_bucket_inflight(key);
            assert!(state.try_reserve("file", 5, 100));
            state.finish_item("file", key, commit);
            assert!(state.take_scans().is_empty());
        }
        remember(&mut state);
        state.remove_file(key, 5);
        assert_eq!(state.used_bytes(), 0);
        assert!(state.take_scans().is_empty());
        remember(&mut state);
        state.remove_bucket(key);
        assert!(state.take_scans().is_empty());
        // Empty scanned directories have no corresponding quota-map entry.
        remember(&mut state);
        state.remove_date("date=2026-07-16");
        assert!(state.take_scans().is_empty());
    }

    #[test]
    fn checkpoint_throttle_and_acknowledgement_preserve_newer_mutations() {
        let now = std::time::Instant::now();
        let mut state = RuntimeState::default();
        assert!(state.try_reserve("a", 10, 100));
        assert!(state.checkpoint_if_due(true, now).is_none());
        state.commit("a", "minute".into());
        let (generation, snapshot) = state.checkpoint_if_due(false, now).unwrap();
        assert!(std::sync::Arc::ptr_eq(
            &snapshot.minutes,
            &state.checkpoint.minutes
        ));

        state.set_source_watermark(chrono::Utc::now());
        state.remove_bucket("minute");
        state.checkpoint_written(generation, now);
        assert_eq!(snapshot.minutes["minute"].bytes, 10);
        assert!(snapshot.source_watermark.is_none());
        assert!(state.is_dirty());
        assert!(state.checkpoint_if_due(false, now).is_none());
        let (current, latest) = state
            .checkpoint_if_due(false, now + super::CHECKPOINT_INTERVAL)
            .unwrap();
        assert_eq!(latest.source_watermark, state.source_watermark());
        assert!(latest.minutes.is_empty());
        assert!(state.checkpoint_if_due(true, now).is_some());
        state.checkpoint_written(current, now);
        state.checkpoint_written(generation, now);
        state.set_source_watermark(latest.source_watermark.unwrap());
        state.remove_bucket("absent");
        assert!(state.checkpoint_if_due(true, now).is_none());
    }

    #[tokio::test]
    async fn restart_ignores_unpublished_index_and_reconciles_committed_files() {
        let temp = tempdir().unwrap();
        let root = temp.path();
        let minute = "date=2026-07-16/hour=12/minute=14";
        let path = root.join(minute);
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("a.parquet"), [0; 11]).unwrap();
        let old = chrono::DateTime::from_timestamp(60, 0).unwrap();
        // A v1 index written before verified was added.
        let legacy = serde_json::json!({"source_watermark": old, "minutes": {minute: {"bytes": 11, "files": 1}}});
        fs::write(
            root.join(INDEX_FILENAME),
            serde_json::to_vec(&legacy).unwrap(),
        )
        .unwrap();
        let mut state = load_or_rebuild(root).await.unwrap();
        let new = old + chrono::Duration::minutes(1);
        state.set_source_watermark(new);
        fs::write(path.join("b.parquet"), [0; 7]).unwrap();
        let staged = super::stage_checkpoint(root, &state.checkpoint).unwrap();
        // Simulate a crash after fsync but before the index rename.
        let (_, partial) = staged.keep().unwrap();
        let recovered = load_or_rebuild(root).await.unwrap();
        assert_eq!(recovered.source_watermark(), Some(old));
        assert_eq!(recovered.used_bytes(), 18);
        assert_eq!(recovered.reserved_bytes(), 0);
        assert!(partial.exists());
        persist_checkpoint(root, state.checkpoint).await.unwrap();
        let published = load_or_rebuild(root).await.unwrap();
        assert_eq!(published.source_watermark(), Some(new));
        assert_eq!(published.used_bytes(), 18);
        assert_eq!(cleanup_stale_partials(root.to_owned()).await.unwrap(), 1);
    }

    #[test]
    fn eviction_selects_oldest_bucket_strictly_before_target() {
        let mut state = runtime_with_minutes(&["minute=00", "minute=05", "minute=14"]);
        state.mark_bucket_inflight("date=2026-07-16/hour=12/minute=00");

        assert_eq!(
            state.oldest_evictable_bucket_before_with("date=2026-07-16/hour=12/minute=14", |_| {
                false
            },),
            Some("date=2026-07-16/hour=12/minute=05")
        );
    }

    #[test]
    fn older_target_cannot_evict_newer_cached_bucket() {
        let state = runtime_with_minutes(&["minute=14"]);

        assert_eq!(
            state.oldest_evictable_bucket_before_with("date=2026-07-16/hour=12/minute=00", |_| {
                false
            },),
            None
        );
    }

    #[test]
    fn same_minute_is_not_an_eviction_candidate() {
        let state = runtime_with_minutes(&["minute=14"]);

        assert_eq!(
            state.oldest_evictable_bucket_before_with("date=2026-07-16/hour=12/minute=14", |_| {
                false
            },),
            None
        );
    }

    #[test]
    fn failed_item_refunds_and_unmarks_target() {
        let mut state = RuntimeState::default();
        let minute = "date=2026-07-16/hour=12/minute=14";
        state.mark_bucket_inflight(minute);
        assert!(state.try_reserve("new.parquet", 10, 100));

        state.finish_item("new.parquet", minute, false);

        assert_eq!(state.reserved_bytes(), 0);
        assert!(!state.bucket_is_inflight(minute));
    }

    #[tokio::test]
    async fn missing_checkpoint_rebuilds_custom_partition_buckets() {
        let temp = tempdir().unwrap();
        let stream_root = temp.path().join("logs");
        let minute = stream_root.join("date=2026-07-16/hour=12/minute=14/region=west/service=api");
        fs::create_dir_all(&minute).unwrap();
        fs::write(minute.join("a.parquet"), [1_u8; 7]).unwrap();
        fs::create_dir_all(stream_root.join("unknown/stuff")).unwrap();
        fs::write(stream_root.join("unknown/stuff/not-data"), [1_u8; 20]).unwrap();

        let state = load_or_rebuild(&stream_root).await.unwrap();

        assert_eq!(state.used_bytes(), 7);
        assert_eq!(state.checkpoint.minutes.len(), 1);
        assert!(stream_root.join(INDEX_FILENAME).exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unreadable_index_is_replaced_from_disk() {
        let temp = tempdir().unwrap();
        let root = temp.path();
        std::os::unix::fs::symlink(INDEX_FILENAME, root.join(INDEX_FILENAME)).unwrap();
        let minute = root.join("date=2026-07-16/hour=12/minute=14");
        fs::create_dir_all(&minute).unwrap();
        fs::write(minute.join("a.parquet"), [0; 7]).unwrap();
        let rebuilt = load_or_rebuild(root).await.unwrap();
        assert_eq!(rebuilt.used_bytes(), 7);
        assert!(root.join(INDEX_FILENAME).is_file());
    }

    #[tokio::test]
    async fn corrupt_checkpoint_falls_back_to_filesystem_rebuild() {
        let temp = tempdir().unwrap();
        let stream_root = temp.path().join("logs");
        let minute = stream_root.join("date=2026-07-16/hour=12/minute=14");
        fs::create_dir_all(&minute).unwrap();
        fs::write(minute.join("a.parquet"), [1_u8; 9]).unwrap();
        fs::write(stream_root.join(INDEX_FILENAME), b"not-json").unwrap();

        let state = load_or_rebuild(&stream_root).await.unwrap();

        assert_eq!(state.used_bytes(), 9);
        serde_json::from_slice::<serde_json::Value>(
            &fs::read(stream_root.join(INDEX_FILENAME)).unwrap(),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn valid_checkpoint_undercount_is_rebuilt_from_disk() {
        let temp = tempdir().unwrap();
        persist_checkpoint(temp.path(), super::Checkpoint::default())
            .await
            .unwrap();
        let minute = temp.path().join("date=2026-07-16/hour=12/minute=14");
        fs::create_dir_all(&minute).unwrap();
        fs::write(minute.join("a.parquet"), [1_u8; 9]).unwrap();

        let restored = load_or_rebuild(temp.path()).await.unwrap();

        assert_eq!(restored.used_bytes(), 9);
    }

    #[tokio::test]
    async fn valid_checkpoint_overcount_is_rebuilt_from_disk() {
        let temp = tempdir().unwrap();
        let mut stale = RuntimeState::default();
        stale.set_bucket(
            "date=2026-07-16/hour=12/minute=14".to_owned(),
            MinuteTotals {
                bytes: 99,
                files: 3,
                verified: true,
            },
        );
        persist_checkpoint(temp.path(), stale.checkpoint)
            .await
            .unwrap();

        let restored = load_or_rebuild(temp.path()).await.unwrap();

        assert_eq!(restored.used_bytes(), 0);
        assert!(restored.checkpoint.minutes.is_empty());
    }

    #[tokio::test]
    async fn legacy_manifest_is_deleted_only_after_checkpoint_is_written() {
        let temp = tempdir().unwrap();
        let stream_root = temp.path().join("logs");
        let minute = stream_root.join("date=2026-07-16/hour=12/minute=14");
        fs::create_dir_all(&minute).unwrap();
        fs::write(minute.join("a.parquet"), [1_u8; 5]).unwrap();
        let legacy_path = stream_root
            .join("date=2026-07-16")
            .join("hottier.manifest.json");
        fs::write(
            &legacy_path,
            serde_json::to_vec(&Manifest {
                files: vec![File {
                    file_path: "logs/date=2026-07-16/hour=12/minute=14/a.parquet".to_owned(),
                    file_size: 5,
                    ..File::default()
                }],
                ..Manifest::default()
            })
            .unwrap(),
        )
        .unwrap();

        let state = load_or_rebuild(&stream_root).await.unwrap();

        assert_eq!(state.used_bytes(), 5);
        assert!(stream_root.join(INDEX_FILENAME).exists());
        assert!(!legacy_path.exists());
    }

    #[tokio::test]
    async fn checkpoint_restart_restores_committed_state_without_reservations() {
        let temp = tempdir().unwrap();
        let minute = temp.path().join("date=2026-07-16/hour=12/minute=14");
        fs::create_dir_all(&minute).unwrap();
        fs::write(minute.join("a.parquet"), [1_u8; 5]).unwrap();
        fs::write(minute.join("b.parquet"), [1_u8; 6]).unwrap();
        let mut state = RuntimeState::default();
        state.set_bucket(
            "date=2026-07-16/hour=12/minute=14".to_owned(),
            MinuteTotals {
                bytes: 11,
                files: 2,
                verified: true,
            },
        );
        assert!(state.try_reserve("inflight.parquet", 7, 100));
        persist_checkpoint(temp.path(), state.checkpoint)
            .await
            .unwrap();

        let restored = load_or_rebuild(temp.path()).await.unwrap();

        assert_eq!(restored.used_bytes(), 11);
        assert_eq!(restored.reserved_bytes(), 0);
    }

    #[tokio::test]
    async fn stale_partial_cleanup_does_not_remove_committed_parquet() {
        let temp = tempdir().unwrap();
        fs::write(temp.path().join("crash.parquet.partial"), [1_u8; 3]).unwrap();
        fs::write(temp.path().join("committed.parquet"), [1_u8; 5]).unwrap();

        let removed = cleanup_stale_partials(temp.path().to_path_buf())
            .await
            .unwrap();

        assert_eq!(removed, 1);
        assert!(!temp.path().join("crash.parquet.partial").exists());
        assert!(temp.path().join("committed.parquet").exists());
    }

    #[tokio::test]
    async fn cleanup_also_removes_legacy_checkpoint_partial() {
        let temp = tempdir().unwrap();
        fs::write(temp.path().join("a.parquet.partial"), [1_u8]).unwrap();
        fs::write(temp.path().join(".hot_tier.index.v1.json.partial"), [2_u8]).unwrap();

        let removed = cleanup_stale_partials(temp.path().to_path_buf())
            .await
            .unwrap();

        assert_eq!(removed, 2);
        assert!(!temp.path().join("a.parquet.partial").exists());
        assert!(!temp.path().join(".hot_tier.index.v1.json.partial").exists());
    }
}
