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

use std::collections::HashMap;
use std::sync::Arc;

use once_cell::sync::Lazy;
use prometheus::core::Collector;
use prometheus::proto::MetricFamily;
use prometheus::{IntCounterVec, IntGaugeVec};
use tracing::warn;

use crate::metrics::{
    DELETED_EVENTS_STORAGE_SIZE, EVENTS_DELETED, EVENTS_DELETED_SIZE, EVENTS_INGESTED,
    EVENTS_INGESTED_DATE, EVENTS_INGESTED_SIZE, EVENTS_INGESTED_SIZE_DATE,
    EVENTS_STORAGE_SIZE_DATE, HEADER_FIELDS_NOT_APPLIED, LIFETIME_EVENTS_INGESTED,
    LIFETIME_EVENTS_INGESTED_SIZE, LIFETIME_EVENTS_STORAGE_SIZE, STAGED_SCHEMA_CONFLICTS,
    STAGING_QUARANTINE_BYTES, STAGING_QUARANTINE_FILES, STAGING_QUARANTINED_FILES,
    STAGING_QUARANTINED_ROWS, STORAGE_SIZE,
};
use crate::option::Mode;
use crate::parseable::{DEFAULT_TENANT, PARSEABLE};
use crate::storage::{ObjectStorage, ObjectStorageError, ObjectStoreFormat};

/// Helper struct type created by copying stats values from metadata
#[derive(Debug, Default, serde::Serialize, serde::Deserialize, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub events: u64,
    pub ingestion: u64,
    pub storage: u64,
}

#[derive(Debug, Default, serde::Serialize, serde::Deserialize, Clone, Copy, PartialEq, Eq)]
pub struct FullStats {
    pub lifetime_stats: Stats,
    pub current_stats: Stats,
    pub deleted_stats: Stats,
}

pub fn get_current_stats(
    stream_name: &str,
    format: &'static str,
    tenant_id: &Option<String>,
) -> Option<FullStats> {
    let event_labels = event_labels(stream_name, format, tenant_id);
    let storage_size_labels = storage_size_labels(stream_name, tenant_id);

    let events_ingested = EVENTS_INGESTED
        .get_metric_with_label_values(&event_labels)
        .ok()?
        .get() as u64;
    let ingestion_size = EVENTS_INGESTED_SIZE
        .get_metric_with_label_values(&event_labels)
        .ok()?
        .get() as u64;
    let storage_size = STORAGE_SIZE
        .get_metric_with_label_values(&storage_size_labels)
        .ok()?
        .get() as u64;
    let events_deleted = EVENTS_DELETED
        .get_metric_with_label_values(&event_labels)
        .ok()?
        .get() as u64;
    let events_deleted_size = EVENTS_DELETED_SIZE
        .get_metric_with_label_values(&event_labels)
        .ok()?
        .get() as u64;
    let deleted_events_storage_size = DELETED_EVENTS_STORAGE_SIZE
        .get_metric_with_label_values(&storage_size_labels)
        .ok()?
        .get() as u64;
    let lifetime_events_ingested = LIFETIME_EVENTS_INGESTED
        .get_metric_with_label_values(&event_labels)
        .ok()?
        .get() as u64;
    let lifetime_ingestion_size = LIFETIME_EVENTS_INGESTED_SIZE
        .get_metric_with_label_values(&event_labels)
        .ok()?
        .get() as u64;
    let lifetime_events_storage_size = LIFETIME_EVENTS_STORAGE_SIZE
        .get_metric_with_label_values(&storage_size_labels)
        .ok()?
        .get() as u64;

    Some(FullStats {
        lifetime_stats: Stats {
            events: lifetime_events_ingested,
            ingestion: lifetime_ingestion_size,
            storage: lifetime_events_storage_size,
        },
        current_stats: Stats {
            events: events_ingested,
            ingestion: ingestion_size,
            storage: storage_size,
        },
        deleted_stats: Stats {
            events: events_deleted,
            ingestion: events_deleted_size,
            storage: deleted_events_storage_size,
        },
    })
}

pub async fn update_deleted_stats(
    storage: &Arc<dyn ObjectStorage>,
    stream_name: &str,
    meta: ObjectStoreFormat,
    dates: Vec<String>,
    tenant_id: &Option<String>,
) -> Result<(), ObjectStorageError> {
    let mut num_row: i64 = 0;
    let mut storage_size: i64 = 0;
    let mut ingestion_size: i64 = 0;
    let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
    let date_segments =
        crate::catalog::retention_date_segments(&dates).map_err(ObjectStorageError::Custom)?;
    let mut manifests = meta.snapshot.manifest_list;
    manifests.retain(|item| {
        crate::catalog::manifest_matches_retention_segments(&item.manifest_path, &date_segments)
    });
    if !manifests.is_empty() {
        for manifest in manifests {
            let manifest_date = manifest.time_lower_bound.date_naive().to_string();
            let _ = EVENTS_INGESTED_DATE.remove_label_values(&[
                stream_name,
                "json",
                &manifest_date,
                tenant,
            ]);
            let _ = EVENTS_INGESTED_SIZE_DATE.remove_label_values(&[
                stream_name,
                "json",
                &manifest_date,
                tenant,
            ]);
            let _ = EVENTS_STORAGE_SIZE_DATE.remove_label_values(&[
                "data",
                stream_name,
                "parquet",
                &manifest_date,
                tenant,
            ]);

            num_row += manifest.events_ingested as i64;
            ingestion_size += manifest.ingestion_size as i64;
            storage_size += manifest.storage_size as i64;
        }
    }
    EVENTS_DELETED
        .with_label_values(&[stream_name, "json", tenant])
        .add(num_row);
    EVENTS_DELETED_SIZE
        .with_label_values(&[stream_name, "json", tenant])
        .add(ingestion_size);
    DELETED_EVENTS_STORAGE_SIZE
        .with_label_values(&["data", stream_name, "parquet", tenant])
        .add(storage_size);
    EVENTS_INGESTED
        .with_label_values(&[stream_name, "json", tenant])
        .sub(num_row);
    EVENTS_INGESTED_SIZE
        .with_label_values(&[stream_name, "json", tenant])
        .sub(ingestion_size);
    STORAGE_SIZE
        .with_label_values(&["data", stream_name, "parquet", tenant])
        .sub(storage_size);
    let stats = get_current_stats(stream_name, "json", tenant_id);
    if let Some(stats) = stats
        && let Err(e) = storage.put_stats(stream_name, &stats, tenant_id).await
    {
        warn!("Error updating stats to objectstore due to error [{}]", e);
    }

    Ok(())
}

pub fn delete_stats(
    stream_name: &str,
    format: &'static str,
    tenant_id: &Option<String>,
) -> prometheus::Result<()> {
    // delete stats only for ingest server or standalone server
    // else skip
    if PARSEABLE.options.mode != Mode::Ingest && PARSEABLE.options.mode != Mode::All {
        return Ok(());
    }
    let event_labels = event_labels(stream_name, format, tenant_id);
    let storage_size_labels = storage_size_labels(stream_name, tenant_id);

    remove_label_values(&EVENTS_INGESTED, &event_labels);
    remove_label_values(&EVENTS_INGESTED_SIZE, &event_labels);
    remove_label_values(&STORAGE_SIZE, &storage_size_labels);
    remove_label_values(&EVENTS_DELETED, &event_labels);
    remove_label_values(&EVENTS_DELETED_SIZE, &event_labels);
    remove_label_values(&DELETED_EVENTS_STORAGE_SIZE, &storage_size_labels);
    remove_label_values(&LIFETIME_EVENTS_INGESTED, &event_labels);
    remove_label_values(&LIFETIME_EVENTS_INGESTED_SIZE, &event_labels);
    remove_label_values(&LIFETIME_EVENTS_STORAGE_SIZE, &storage_size_labels);

    remove_staged_schema_labels(stream_name, tenant_id);

    delete_with_label_prefix(&EVENTS_INGESTED_DATE, &event_labels);
    delete_with_label_prefix(&EVENTS_INGESTED_SIZE_DATE, &event_labels);
    delete_with_label_prefix(&EVENTS_STORAGE_SIZE_DATE, &storage_size_labels);

    Ok(())
}

/// Removes the stream's series of the staged-schema metrics. What its
/// quarantine directory held went with its staging directory, and a stream
/// created later under the same name must not continue the old counts. A
/// stream that never had a conflict has no such series, which is not an error.
fn remove_staged_schema_labels(stream_name: &str, tenant_id: &Option<String>) {
    let labels = [stream_name, tenant_id.as_deref().unwrap_or(DEFAULT_TENANT)];
    let _ = STAGING_QUARANTINE_FILES.remove_label_values(&labels);
    let _ = STAGING_QUARANTINE_BYTES.remove_label_values(&labels);
    let _ = STAGING_QUARANTINED_FILES.remove_label_values(&labels);
    let _ = STAGING_QUARANTINED_ROWS.remove_label_values(&labels);
    let _ = STAGED_SCHEMA_CONFLICTS.remove_label_values(&labels);
    let _ = HEADER_FIELDS_NOT_APPLIED.remove_label_values(&labels);
}

#[inline]
fn remove_label_values(lazy_static: &Lazy<IntGaugeVec>, event_labels: &[&str]) {
    if let Err(e) = lazy_static.remove_label_values(event_labels) {
        warn!("Unable to delete labels- {event_labels:?}\nwith error- {e}");
    }
}

fn delete_with_label_prefix(metrics: &IntCounterVec, prefix: &[&str]) {
    let families: Vec<MetricFamily> = metrics.collect().into_iter().collect();
    for metric in families.iter().flat_map(|m| m.get_metric()) {
        let label_map: HashMap<&str, &str> = metric
            .get_label()
            .iter()
            .map(|l| (l.get_name(), l.get_value()))
            .collect();

        // Check if all prefix elements are present in label values
        let all_prefixes_found = prefix.iter().all(|p| label_map.values().any(|v| v == p));

        if all_prefixes_found && let Err(err) = metrics.remove(&label_map) {
            warn!("Error removing metric with labels {:?}: {err}", label_map);
        }
    }
}

pub fn event_labels<'a>(
    stream_name: &'a str,
    format: &'static str,
    tenant_id: &'a Option<String>,
) -> [&'a str; 3] {
    if let Some(tenant_id) = tenant_id.as_ref() {
        [stream_name, format, tenant_id]
    } else {
        [stream_name, format, DEFAULT_TENANT]
    }
}

pub fn storage_size_labels<'a>(
    stream_name: &'a str,
    tenant_id: &'a Option<String>,
) -> [&'a str; 4] {
    if let Some(tenant_id) = tenant_id.as_ref() {
        ["data", stream_name, "parquet", tenant_id]
    } else {
        ["data", stream_name, "parquet", DEFAULT_TENANT]
    }
}

pub fn event_labels_date<'a>(
    stream_name: &'a str,
    format: &'static str,
    date: &'a str,
    tenant_id: &'a str,
) -> [&'a str; 4] {
    [stream_name, format, date, tenant_id]
}

pub fn storage_size_labels_date<'a>(
    stream_name: &'a str,
    date: &'a str,
    tenant_id: &'a str,
) -> [&'a str; 5] {
    ["data", stream_name, "parquet", date, tenant_id]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The staged-schema metrics of a deleted stream are removed with its
    /// other stats; they used to stay, and a stream created later under the
    /// same name continued the old counts.
    #[test]
    fn deleting_a_stream_removes_its_staged_schema_series() {
        let name = "stats-staged-schema-series";
        let series = || {
            [
                STAGING_QUARANTINE_FILES.collect(),
                STAGING_QUARANTINE_BYTES.collect(),
                STAGING_QUARANTINED_FILES.collect(),
                STAGING_QUARANTINED_ROWS.collect(),
                STAGED_SCHEMA_CONFLICTS.collect(),
                HEADER_FIELDS_NOT_APPLIED.collect(),
            ]
            .iter()
            .flatten()
            .flat_map(|family| family.get_metric())
            .filter(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_value() == name)
            })
            .count()
        };
        let labels = [name, DEFAULT_TENANT];
        STAGING_QUARANTINE_FILES.with_label_values(&labels).set(1);
        STAGING_QUARANTINE_BYTES.with_label_values(&labels).set(1);
        STAGING_QUARANTINED_FILES.with_label_values(&labels).inc();
        STAGING_QUARANTINED_ROWS.with_label_values(&labels).inc();
        STAGED_SCHEMA_CONFLICTS.with_label_values(&labels).inc();
        HEADER_FIELDS_NOT_APPLIED.with_label_values(&labels).inc();
        assert_eq!(series(), 6);

        remove_staged_schema_labels(name, &None);
        assert_eq!(series(), 0);
        // A stream without such series is not an error.
        remove_staged_schema_labels(name, &None);
    }
}
