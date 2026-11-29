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

use crate::INTRA_CLUSTER_CLIENT;
use crate::handlers::http::base_path_without_preceding_slash;
use crate::handlers::http::ingest::PostError;
use crate::handlers::http::modal::Metadata;
use crate::metrics::{METRICS_REGISTRY, encode_registry};
use crate::option::Mode;
use crate::parseable::PARSEABLE;
use chrono::NaiveDateTime;
use chrono::Utc;
use http::header;
use prometheus::Registry;
use prometheus_parse::Sample as PromSample;
use prometheus_parse::Value as PromValue;
use serde::Serialize;
use serde_json::Error as JsonError;
use serde_json::Value as JsonValue;
use tracing::error;
use tracing::warn;
use url::Url;

/// Parses the Prometheus text format, as served by a node's `/metrics`.
pub fn parse_prometheus_text(text: &str) -> Result<Vec<PromSample>, PostError> {
    let lines = text
        .lines()
        .map(|line| Ok::<_, std::io::Error>(line.to_owned()));
    prometheus_parse::Scrape::parse(lines)
        .map(|scrape| scrape.samples)
        .map_err(|err| PostError::CustomError(err.to_string()))
}

/// This node's own samples, without a request to its own address (which fails
/// when the node serves TLS). The registry is encoded and parsed exactly as a
/// scrape of `/metrics` would be, so names, labels and values match what
/// other nodes report over HTTP.
pub fn local_prometheus_samples() -> Result<Vec<PromSample>, PostError> {
    registry_samples(&METRICS_REGISTRY)
}

fn registry_samples(registry: &Registry) -> Result<Vec<PromSample>, PostError> {
    let buffer = encode_registry(registry).map_err(|e| PostError::CustomError(e.to_string()))?;
    let text = String::from_utf8(buffer).map_err(|e| PostError::CustomError(e.to_string()))?;
    parse_prometheus_text(&text)
}

#[derive(Debug, Serialize, Clone)]
pub struct Metrics {
    address: String,
    node_type: String,
    parseable_events_ingested: f64, // all streams
    parseable_events_ingested_size: f64,
    parseable_lifetime_events_ingested: f64, // all streams
    parseable_lifetime_events_ingested_size: f64,
    parseable_deleted_events_ingested: f64, // all streams
    parseable_deleted_events_ingested_size: f64,
    parseable_staging_files: f64,
    process_resident_memory_bytes: f64,
    parseable_storage_size: StorageMetrics,
    parseable_lifetime_storage_size: StorageMetrics,
    parseable_deleted_storage_size: StorageMetrics,
    event_type: String,
    event_time: NaiveDateTime,
    commit: String,
    staging: String,
    process_cpu_usage_percent_avg: f64,
    process_memory_bytes_avg: f64,
}

#[derive(Debug, Serialize, Default, Clone)]
struct StorageMetrics {
    staging: f64,
    data: f64,
}

impl Default for Metrics {
    fn default() -> Self {
        // for now it is only for ingestor
        let url = PARSEABLE.options.get_url(Mode::Ingest);
        let address = format!(
            "http://{}:{}",
            url.domain()
                .unwrap_or(url.host_str().expect("should have a host")),
            url.port().unwrap_or_default()
        );
        Metrics {
            address,
            node_type: "ingestor".to_string(),
            parseable_events_ingested: 0.0,
            parseable_events_ingested_size: 0.0,
            parseable_staging_files: 0.0,
            process_resident_memory_bytes: 0.0,
            parseable_storage_size: StorageMetrics::default(),
            parseable_lifetime_events_ingested: 0.0,
            parseable_lifetime_events_ingested_size: 0.0,
            parseable_deleted_events_ingested: 0.0,
            parseable_deleted_events_ingested_size: 0.0,
            parseable_deleted_storage_size: StorageMetrics::default(),
            parseable_lifetime_storage_size: StorageMetrics::default(),
            event_type: "cluster-metrics".to_string(),
            event_time: Utc::now().naive_utc(),
            commit: "".to_string(),
            staging: "".to_string(),
            process_cpu_usage_percent_avg: 0.0,
            process_memory_bytes_avg: 0.0,
        }
    }
}

impl Metrics {
    fn new(address: String, node_type: String) -> Self {
        Metrics {
            address,
            node_type,
            parseable_events_ingested: 0.0,
            parseable_events_ingested_size: 0.0,
            parseable_staging_files: 0.0,
            process_resident_memory_bytes: 0.0,
            parseable_storage_size: StorageMetrics::default(),
            parseable_lifetime_events_ingested: 0.0,
            parseable_lifetime_events_ingested_size: 0.0,
            parseable_deleted_events_ingested: 0.0,
            parseable_deleted_events_ingested_size: 0.0,
            parseable_deleted_storage_size: StorageMetrics::default(),
            parseable_lifetime_storage_size: StorageMetrics::default(),
            event_type: "cluster-metrics".to_string(),
            event_time: Utc::now().naive_utc(),
            commit: "".to_string(),
            staging: "".to_string(),
            process_cpu_usage_percent_avg: 0.0,
            process_memory_bytes_avg: 0.0,
        }
    }
}

impl Metrics {
    pub fn get_daily_stats_from_samples(
        samples: Vec<PromSample>,
        stream_name: &str,
        date: &str,
    ) -> (u64, u64, u64) {
        let mut events_ingested: u64 = 0;
        let mut ingestion_size: u64 = 0;
        let mut storage_size: u64 = 0;
        for sample in samples {
            if let PromValue::Gauge(val) = sample.value {
                match sample.metric.as_str() {
                    "parseable_events_ingested_date"
                        if sample.labels.get("stream").expect("stream name is present")
                            == stream_name
                            && sample.labels.get("date").expect("date is present") == date =>
                    {
                        events_ingested = val as u64;
                    }
                    "parseable_events_ingested_size_date"
                        if sample.labels.get("stream").expect("stream name is present")
                            == stream_name
                            && sample.labels.get("date").expect("date is present") == date =>
                    {
                        ingestion_size = val as u64;
                    }
                    "parseable_events_storage_size_date"
                        if sample.labels.get("stream").expect("stream name is present")
                            == stream_name
                            && sample.labels.get("date").expect("date is present") == date =>
                    {
                        storage_size = val as u64;
                    }
                    _ => {}
                }
            }
        }
        (events_ingested, ingestion_size, storage_size)
    }
    pub async fn from_prometheus_samples<T: Metadata>(
        samples: Vec<PromSample>,
        metadata: &T,
    ) -> Result<Self, PostError> {
        // Aggregated first, as before: the entry is stamped when it is built,
        // which should be when the samples arrived, not when `/about` answered.
        let mut prom_dress = Self::from_samples(samples, metadata);
        let (commit_id, staging) =
            Self::from_about_api_response(metadata)
                .await
                .map_err(|err| {
                    error!("Fatal: failed to get server info: {:?}", err);
                    PostError::Invalid(err.into())
                })?;

        prom_dress.commit = commit_id;
        prom_dress.staging = staging;

        Ok(prom_dress)
    }

    /// Same as `from_prometheus_samples`, for the node itself: commit and
    /// staging are read in-process, as its `/about` reports them, instead of
    /// through a request to its own address.
    pub fn from_local_prometheus_samples<T: Metadata>(
        samples: Vec<PromSample>,
        metadata: &T,
    ) -> Self {
        let mut prom_dress = Self::from_samples(samples, metadata);
        prom_dress.commit = crate::about::current().commit_hash;
        prom_dress.staging = PARSEABLE.options.staging_dir().display().to_string();
        prom_dress
    }

    /// The aggregation shared by scraped and local samples; `commit` and
    /// `staging` are left for the caller to fill in.
    fn from_samples<T: Metadata>(samples: Vec<PromSample>, metadata: &T) -> Self {
        let mut prom_dress = Metrics::new(
            metadata.domain_name().to_string(),
            metadata.node_type().to_string(),
        );
        for sample in samples {
            if let PromValue::Gauge(val) = sample.value {
                match sample.metric.as_str() {
                    "parseable_events_ingested" => prom_dress.parseable_events_ingested += val,
                    "parseable_events_ingested_size" => {
                        prom_dress.parseable_events_ingested_size += val
                    }
                    "parseable_lifetime_events_ingested" => {
                        prom_dress.parseable_lifetime_events_ingested += val
                    }
                    "parseable_lifetime_events_ingested_size" => {
                        prom_dress.parseable_lifetime_events_ingested_size += val
                    }
                    "parseable_events_deleted" => {
                        prom_dress.parseable_deleted_events_ingested += val
                    }
                    "parseable_events_deleted_size" => {
                        prom_dress.parseable_deleted_events_ingested_size += val
                    }
                    "parseable_staging_files" => prom_dress.parseable_staging_files += val,
                    "process_resident_memory_bytes" => {
                        prom_dress.process_resident_memory_bytes += val
                    }
                    "parseable_process_cpu_usage_percent_avg" => {
                        prom_dress.process_cpu_usage_percent_avg += val
                    }
                    "parseable_process_memory_bytes_avg" => {
                        prom_dress.process_memory_bytes_avg += val
                    }
                    // A storage gauge without a `type` label counts towards
                    // nothing. It comes from another node's answer, so it must
                    // not be able to panic this one.
                    "parseable_storage_size" => match sample.labels.get("type") {
                        Some("staging") => prom_dress.parseable_storage_size.staging += val,
                        Some("data") => prom_dress.parseable_storage_size.data += val,
                        _ => {}
                    },
                    "parseable_lifetime_events_storage_size"
                        if sample.labels.get("type") == Some("data") =>
                    {
                        prom_dress.parseable_lifetime_storage_size.data += val;
                    }
                    "parseable_deleted_events_storage_size"
                        if sample.labels.get("type") == Some("data") =>
                    {
                        prom_dress.parseable_deleted_storage_size.data += val;
                    }
                    _ => {}
                }
            }
        }
        prom_dress
    }

    pub async fn from_about_api_response<T: Metadata>(
        metadata: &T,
    ) -> Result<(String, String), PostError> {
        let uri = Url::parse(&format!(
            "{}{}/about",
            metadata.domain_name(),
            base_path_without_preceding_slash()
        ))
        .map_err(|err| {
            PostError::Invalid(anyhow::anyhow!("Invalid URL in Ingestor Metadata: {}", err))
        })?;
        let res = INTRA_CLUSTER_CLIENT
            .get(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::AUTHORIZATION, metadata.token())
            .send()
            .await;
        if let Ok(res) = res {
            let about_api_json = res.text().await.map_err(PostError::NetworkError)?;
            let about_api_json: serde_json::Value =
                serde_json::from_str(&about_api_json).map_err(PostError::SerdeError)?;
            let commit_id = about_api_json
                .get("commit")
                .and_then(|x| x.as_str())
                .unwrap_or_default();
            let staging = about_api_json
                .get("staging")
                .and_then(|x| x.as_str())
                .unwrap_or_default();
            Ok((commit_id.to_string(), staging.to_string()))
        } else {
            warn!(
                "Failed to fetch about API response from server: {}\n",
                &metadata.domain_name(),
            );
            Err(PostError::Invalid(anyhow::anyhow!(
                "Failed to fetch about API response from server: {}\n",
                metadata.domain_name()
            )))
        }
    }

    #[allow(unused)]
    pub fn to_json(&self) -> Result<JsonValue, JsonError> {
        serde_json::to_value(self)
    }
}

#[cfg(test)]
mod tests {
    use actix_web::{App, HttpResponse, test as actix_test, web};
    use actix_web_prometheus::PrometheusMetricsBuilder;
    use ulid::Ulid;

    use super::*;
    use crate::handlers::http::modal::{NodeMetadata, NodeType};
    use crate::metrics::{
        DELETED_EVENTS_STORAGE_SIZE, EVENTS_DELETED, EVENTS_DELETED_SIZE, EVENTS_INGESTED,
        EVENTS_INGESTED_SIZE, EVENTS_STORAGE_SIZE_DATE, LIFETIME_EVENTS_INGESTED,
        LIFETIME_EVENTS_INGESTED_SIZE, LIFETIME_EVENTS_STORAGE_SIZE, METRICS_NAMESPACE,
        QUERY_EXECUTE_TIME, STAGING_FILES, STORAGE_SIZE, custom_metrics,
    };

    const METRICS_ENDPOINT: &str = "/api/v1/metrics";

    fn of_stream(samples: Vec<PromSample>, stream: &str) -> Vec<PromSample> {
        samples
            .into_iter()
            .filter(|sample| sample.labels.get("stream") == Some(stream))
            .collect()
    }

    /// Name, sorted labels and typed value of a sample.
    type SampleShape = (String, Vec<(String, String)>, String);

    /// The samples in a stable order. The parse timestamp is left out: it is
    /// when the text was parsed.
    fn shape(samples: &[PromSample]) -> Vec<SampleShape> {
        let mut shape: Vec<_> = samples
            .iter()
            .map(|sample| {
                let mut labels: Vec<_> = sample
                    .labels
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect();
                labels.sort();
                (sample.metric.clone(), labels, format!("{:?}", sample.value))
            })
            .collect();
        shape.sort();
        shape
    }

    fn without_event_time(metrics: &Metrics) -> JsonValue {
        let mut json = metrics.to_json().unwrap();
        json.as_object_mut().unwrap().remove("event_time");
        json
    }

    /// The registry read in-process must give what a scrape of the node's
    /// `/metrics` gives, since the two feed the same cluster-metrics entry.
    /// The endpoint is wired as `build_metrics_handler` wires it, on a registry
    /// of its own that holds the server's real collectors.
    #[actix_web::test]
    async fn local_samples_match_a_scrape_of_the_metrics_endpoint() {
        crate::parseable::install_default_test_parseable();
        let registry = Registry::new();
        custom_metrics(&registry);
        #[cfg(target_os = "linux")]
        registry
            .register(Box::new(
                prometheus::process_collector::ProcessCollector::for_self(),
            ))
            .unwrap();
        let endpoint = PrometheusMetricsBuilder::new(METRICS_NAMESPACE)
            .registry(registry.clone())
            .endpoint(METRICS_ENDPOINT)
            .build()
            .unwrap();

        // Two tenants of one stream nobody else writes: gauges with and
        // without a `type` label, a counter and a histogram.
        let stream = format!("self-metrics-{}", Ulid::new());
        let stream = stream.as_str();
        for (tenant, events) in [("tenant-a", 3), ("tenant-b", 4)] {
            for gauge in [
                &EVENTS_INGESTED,
                &EVENTS_INGESTED_SIZE,
                &LIFETIME_EVENTS_INGESTED,
                &LIFETIME_EVENTS_INGESTED_SIZE,
                &EVENTS_DELETED,
                &EVENTS_DELETED_SIZE,
            ] {
                gauge
                    .with_label_values(&[stream, "json", tenant])
                    .set(events);
            }
            STAGING_FILES.with_label_values(&[stream, tenant]).set(2);
            for (kind, bytes) in [("staging", 10 * events), ("data", 100 * events)] {
                STORAGE_SIZE
                    .with_label_values(&[kind, stream, "json", tenant])
                    .set(bytes);
            }
            for gauge in [&LIFETIME_EVENTS_STORAGE_SIZE, &DELETED_EVENTS_STORAGE_SIZE] {
                gauge
                    .with_label_values(&["data", stream, "json", tenant])
                    .set(1000 * events);
            }
            EVENTS_STORAGE_SIZE_DATE
                .with_label_values(&["data", stream, "json", "2026-11-28", tenant])
                .inc_by(5);
            QUERY_EXECUTE_TIME
                .with_label_values(&[stream, tenant])
                .observe(0.3);
        }

        let app = actix_test::init_service(
            App::new()
                .wrap(endpoint)
                .route(METRICS_ENDPOINT, web::get().to(HttpResponse::Ok)),
        )
        .await;
        let request = actix_test::TestRequest::get()
            .uri(METRICS_ENDPOINT)
            .to_request();
        let body = actix_test::read_body(actix_test::call_service(&app, request).await).await;
        let scraped = parse_prometheus_text(std::str::from_utf8(&body).unwrap()).unwrap();
        let local = registry_samples(&registry).unwrap();

        // A value every node reports that is not tied to a stream.
        #[cfg(target_os = "linux")]
        for samples in [&scraped, &local] {
            assert!(samples.iter().any(|sample| {
                sample.metric == "process_resident_memory_bytes"
                    && matches!(sample.value, PromValue::Gauge(_))
            }));
        }

        let scraped = of_stream(scraped, stream);
        let local = of_stream(local, stream);
        let scraped_shape = shape(&scraped);
        assert_eq!(shape(&local), scraped_shape);
        for kind in ["Gauge(", "Counter(", "Histogram("] {
            assert!(
                scraped_shape
                    .iter()
                    .any(|(_, _, value)| value.starts_with(kind)),
                "no {kind} sample in the scrape"
            );
        }
        for tenant in ["tenant-a", "tenant-b"] {
            let tenant_label = ("tenant_id".to_owned(), tenant.to_owned());
            assert!(scraped_shape.iter().any(|(metric, labels, _)| {
                metric == "parseable_events_ingested" && labels.contains(&tenant_label)
            }));
        }

        // The same samples make the same cluster-metrics entry.
        let node = NodeMetadata::new(
            "8000".to_owned(),
            "https://querier.example:8000/".to_owned(),
            "bucket".to_owned(),
            "admin",
            "admin",
            "querier-id".to_owned(),
            "8002".to_owned(),
            None,
            NodeType::Querier,
        );
        // What the HTTP path builds, with the node's `/about` answer filled in.
        let mut from_scrape = Metrics::from_samples(scraped, &node);
        from_scrape.commit = crate::about::current().commit_hash;
        from_scrape.staging = PARSEABLE.options.staging_dir().display().to_string();
        let from_local = Metrics::from_local_prometheus_samples(local, &node);
        assert_eq!(
            without_event_time(&from_local),
            without_event_time(&from_scrape)
        );
        // Tenants are summed, as they are for nodes scraped over HTTP.
        assert_eq!(from_local.address, "https://querier.example:8000/");
        assert_eq!(from_local.node_type, "querier");
        assert_eq!(from_local.parseable_events_ingested, 7.0);
        assert_eq!(from_local.parseable_lifetime_events_ingested_size, 7.0);
        assert_eq!(from_local.parseable_deleted_events_ingested, 7.0);
        assert_eq!(from_local.parseable_staging_files, 4.0);
        assert_eq!(from_local.parseable_storage_size.staging, 70.0);
        assert_eq!(from_local.parseable_storage_size.data, 700.0);
        assert_eq!(from_local.parseable_lifetime_storage_size.data, 7000.0);
        assert_eq!(from_local.parseable_deleted_storage_size.data, 7000.0);
    }

    // These gauges come from another node's scrape. One without its `type`
    // label used to panic the node answering the cluster-metrics request.
    #[test]
    fn a_storage_gauge_without_a_type_label_is_skipped_not_fatal() {
        let samples = parse_prometheus_text(concat!(
            "# TYPE parseable_storage_size gauge\n",
            "parseable_storage_size{stream=\"s\"} 1000\n",
            "parseable_storage_size{type=\"data\",stream=\"s\"} 7\n",
            "parseable_storage_size{type=\"staging\",stream=\"s\"} 3\n",
            "# TYPE parseable_lifetime_events_storage_size gauge\n",
            "parseable_lifetime_events_storage_size{stream=\"s\"} 1000\n",
            "parseable_lifetime_events_storage_size{type=\"data\",stream=\"s\"} 5\n",
            "# TYPE parseable_deleted_events_storage_size gauge\n",
            "parseable_deleted_events_storage_size{stream=\"s\"} 1000\n",
            "# TYPE parseable_events_ingested gauge\n",
            "parseable_events_ingested{stream=\"s\"} 9\n",
        ))
        .unwrap();
        let node = NodeMetadata::new(
            "8000".to_owned(),
            "https://ingestor.example:8000/".to_owned(),
            "bucket".to_owned(),
            "admin",
            "admin",
            "ingestor-id".to_owned(),
            "8002".to_owned(),
            None,
            NodeType::Ingestor,
        );
        let metrics = Metrics::from_samples(samples, &node);
        assert_eq!(metrics.parseable_storage_size.data, 7.0);
        assert_eq!(metrics.parseable_storage_size.staging, 3.0);
        assert_eq!(metrics.parseable_lifetime_storage_size.data, 5.0);
        assert_eq!(metrics.parseable_deleted_storage_size.data, 0.0);
        assert_eq!(metrics.parseable_events_ingested, 9.0);
    }
}
