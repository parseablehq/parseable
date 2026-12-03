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

pub mod utils;
use actix_web::http::StatusCode;
use actix_web::http::header::HeaderMap;
use futures::{StreamExt, future, stream};
use http::header;
use lazy_static::lazy_static;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, Semaphore};

use actix_web::web::Path;
use actix_web::{HttpRequest, Responder};
use bytes::Bytes;
use chrono::Utc;
use itertools::Itertools;
use serde::de::{DeserializeOwned, Error};
use serde_json::error::Error as SerdeError;
use serde_json::{Value as JsonValue, to_vec};
use tracing::{error, warn};
use url::Url;
use utils::{IngestionStats, QueriedStats, StorageStats, check_liveness, to_url_string};

use crate::INTRA_CLUSTER_CLIENT;
use crate::handlers::http::middleware::{
    CLUSTER_SECRET, CLUSTER_SECRET_HEADER, INTRA_CLUSTER_SERVICE_CALL,
    INTRA_CLUSTER_SERVICE_HEADER, INTRA_CLUSTER_TENANT_HEADER,
};
use crate::handlers::http::modal::ingest::SyncRole;
use crate::handlers::http::modal::ingest_server::INGESTOR_META;
use crate::handlers::http::modal::query_server::QUERIER_META;
use crate::handlers::http::query::{Query, QueryError, TIME_ELAPSED_HEADER};
use crate::metrics::prom_utils::{Metrics, local_prometheus_samples, parse_prometheus_text};
use crate::option::Mode;
use crate::parseable::{DEFAULT_TENANT, PARSEABLE};
use crate::rbac::role::model::Role;
use crate::rbac::user::User;
use crate::stats::Stats;
use crate::storage::{ObjectStorageError, ObjectStoreFormat};
use crate::utils::header_parsing::{HeaderBuildError, generated_text_reqwest_header_value};
use crate::utils::{create_intracluster_auth_headermap, get_tenant_id_from_request};

use super::base_path_without_preceding_slash;
use super::ingest::PostError;
use super::logstream::error::StreamError;
use super::modal::{IngestorMetadata, Metadata, NodeMetadata, NodeType, QuerierMetadata};
use super::rbac::RBACError;
use super::role::RoleError;

pub const PMETA_STREAM_NAME: &str = "pmeta";
pub const BILLING_METRICS_STREAM_NAME: &str = "pbilling";

lazy_static! {
    static ref QUERIER_MAP: Arc<RwLock<HashMap<String, QuerierStatus>>> =
        Arc::new(RwLock::new(HashMap::new()));
    static ref LAST_USED_QUERIER: Arc<RwLock<Option<String>>> = Arc::new(RwLock::new(None));
}

#[derive(Debug, serde::Serialize, Clone)]
pub struct BillingMetricEvent {
    pub node_address: String,
    pub node_type: String,
    pub metric_type: String,
    pub date: String,
    pub value: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    pub event_type: String,
    pub event_time: chrono::NaiveDateTime,
}

// Internal structure for collecting metrics from prometheus
#[derive(Debug, Default)]
struct BillingMetricsCollector {
    pub tenant_id: Option<String>,
    pub node_address: String,
    pub node_type: String,
    pub total_events_ingested_by_date: HashMap<String, u64>,
    pub total_events_ingested_size_by_date: HashMap<String, u64>,
    pub total_parquets_stored_by_date: HashMap<String, u64>,
    pub total_parquets_stored_size_by_date: HashMap<String, u64>,
    pub total_query_calls_by_date: HashMap<String, u64>,
    pub total_files_scanned_in_query_by_date: HashMap<String, u64>,
    pub total_bytes_scanned_in_query_by_date: HashMap<String, u64>,
    pub total_object_store_calls_by_date: HashMap<String, HashMap<String, u64>>, // method -> date -> count
    pub total_files_scanned_in_object_store_calls_by_date: HashMap<String, HashMap<String, u64>>,
    pub total_bytes_scanned_in_object_store_calls_by_date: HashMap<String, HashMap<String, u64>>,
    pub total_input_llm_tokens_by_date: HashMap<String, HashMap<String, HashMap<String, u64>>>, // provider -> model -> date -> count
    pub total_output_llm_tokens_by_date: HashMap<String, HashMap<String, HashMap<String, u64>>>,
    pub total_metrics_collected_by_date: HashMap<String, u64>,
    pub total_metrics_collected_size_by_date: HashMap<String, u64>,
    pub total_logs_collected_by_date: HashMap<String, u64>,
    pub total_logs_collected_size_by_date: HashMap<String, u64>,
    pub total_traces_collected_by_date: HashMap<String, u64>,
    pub total_traces_collected_size_by_date: HashMap<String, u64>,
    pub event_time: chrono::NaiveDateTime,
}

impl BillingMetricsCollector {
    pub fn new(node_address: String, node_type: String, tenant_id: Option<String>) -> Self {
        Self {
            tenant_id,
            node_address,
            node_type,
            event_time: Utc::now().naive_utc(),
            ..Default::default()
        }
    }

    /// Convert the collector into individual billing metric events, excluding empty collections
    pub fn into_events(self) -> Vec<BillingMetricEvent> {
        let mut events = Vec::new();

        // Add all different types of metrics
        self.add_simple_metrics(&mut events);
        self.add_object_store_metrics(&mut events);
        self.add_llm_metrics(&mut events);

        events
    }

    /// Add simple date-based metrics to the events vector
    fn add_simple_metrics(&self, events: &mut Vec<BillingMetricEvent>) {
        let add_simple_metric = |events: &mut Vec<BillingMetricEvent>,
                                 metric_type: &str,
                                 data: &HashMap<String, u64>| {
            for (date, value) in data {
                if *value > 0 {
                    events.push(BillingMetricEvent {
                        node_address: self.node_address.clone(),
                        node_type: self.node_type.clone(),
                        metric_type: metric_type.to_string(),
                        date: date.clone(),
                        value: *value,
                        method: None,
                        provider: None,
                        model: None,
                        tenant_id: self.tenant_id.clone(),
                        event_type: "billing-metrics".to_string(),
                        event_time: self.event_time,
                    });
                }
            }
        };

        // Add simple metrics (only if not empty)
        if !self.total_events_ingested_by_date.is_empty() {
            add_simple_metric(
                events,
                "total_events_ingested",
                &self.total_events_ingested_by_date,
            );
        }
        if !self.total_events_ingested_size_by_date.is_empty() {
            add_simple_metric(
                events,
                "total_events_ingested_size",
                &self.total_events_ingested_size_by_date,
            );
        }
        if !self.total_parquets_stored_by_date.is_empty() {
            add_simple_metric(
                events,
                "total_parquets_stored",
                &self.total_parquets_stored_by_date,
            );
        }
        if !self.total_parquets_stored_size_by_date.is_empty() {
            add_simple_metric(
                events,
                "total_parquets_stored_size",
                &self.total_parquets_stored_size_by_date,
            );
        }
        if !self.total_query_calls_by_date.is_empty() {
            add_simple_metric(events, "total_query_calls", &self.total_query_calls_by_date);
        }
        if !self.total_files_scanned_in_query_by_date.is_empty() {
            add_simple_metric(
                events,
                "total_files_scanned_in_query",
                &self.total_files_scanned_in_query_by_date,
            );
        }
        if !self.total_bytes_scanned_in_query_by_date.is_empty() {
            add_simple_metric(
                events,
                "total_bytes_scanned_in_query",
                &self.total_bytes_scanned_in_query_by_date,
            );
        }

        if !self.total_metrics_collected_by_date.is_empty() {
            add_simple_metric(
                events,
                "total_metrics_collected",
                &self.total_metrics_collected_by_date,
            );
        }
        if !self.total_metrics_collected_size_by_date.is_empty() {
            add_simple_metric(
                events,
                "total_metrics_collected_size",
                &self.total_metrics_collected_size_by_date,
            );
        }
        if !self.total_logs_collected_by_date.is_empty() {
            add_simple_metric(
                events,
                "total_logs_collected",
                &self.total_logs_collected_by_date,
            );
        }
        if !self.total_logs_collected_size_by_date.is_empty() {
            add_simple_metric(
                events,
                "total_logs_collected_size",
                &self.total_logs_collected_size_by_date,
            );
        }
        if !self.total_traces_collected_by_date.is_empty() {
            add_simple_metric(
                events,
                "total_traces_collected",
                &self.total_traces_collected_by_date,
            );
        }
        if !self.total_traces_collected_size_by_date.is_empty() {
            add_simple_metric(
                events,
                "total_traces_collected_size",
                &self.total_traces_collected_size_by_date,
            );
        }
    }

    /// Add object store metrics (method-based) to the events vector
    fn add_object_store_metrics(&self, events: &mut Vec<BillingMetricEvent>) {
        let object_store_metrics = [
            (
                "total_object_store_calls",
                &self.total_object_store_calls_by_date,
            ),
            (
                "total_files_scanned_in_object_store_calls",
                &self.total_files_scanned_in_object_store_calls_by_date,
            ),
            (
                "total_bytes_scanned_in_object_store_calls",
                &self.total_bytes_scanned_in_object_store_calls_by_date,
            ),
        ];

        for (metric_type, data) in object_store_metrics {
            if !data.is_empty() {
                for (method, dates) in data {
                    for (date, value) in dates {
                        if *value > 0 {
                            events.push(BillingMetricEvent {
                                node_address: self.node_address.clone(),
                                node_type: self.node_type.clone(),
                                metric_type: metric_type.to_string(),
                                date: date.clone(),
                                value: *value,
                                method: Some(method.clone()),
                                provider: None,
                                model: None,
                                tenant_id: self.tenant_id.clone(),
                                event_type: "billing-metrics".to_string(),
                                event_time: self.event_time,
                            });
                        }
                    }
                }
            }
        }
    }

    /// Add LLM metrics (provider/model-based) to the events vector
    fn add_llm_metrics(&self, events: &mut Vec<BillingMetricEvent>) {
        let llm_metrics = [
            (
                "total_input_llm_tokens",
                &self.total_input_llm_tokens_by_date,
            ),
            (
                "total_output_llm_tokens",
                &self.total_output_llm_tokens_by_date,
            ),
        ];

        for (metric_type, data) in llm_metrics {
            if !data.is_empty() {
                for (provider, models) in data {
                    for (model, dates) in models {
                        for (date, value) in dates {
                            if *value > 0 {
                                events.push(BillingMetricEvent {
                                    node_address: self.node_address.clone(),
                                    node_type: self.node_type.clone(),
                                    metric_type: metric_type.to_string(),
                                    date: date.clone(),
                                    value: *value,
                                    method: None,
                                    provider: Some(provider.clone()),
                                    model: Some(model.clone()),
                                    tenant_id: self.tenant_id.clone(),
                                    event_type: "billing-metrics".to_string(),
                                    event_time: self.event_time,
                                });
                            }
                        }
                    }
                }
            }
        }
    }
}

pub async fn for_each_live_node<F, Fut, E>(tenant_id: &Option<String>, api_fn: F) -> Result<(), E>
where
    F: Fn(NodeMetadata) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<(), E>> + Send,
    E: From<anyhow::Error> + std::error::Error + Send + Sync + 'static,
{
    // Standalone mode has no peers to fan out to, see `get_node_info`.
    if PARSEABLE.options.mode == Mode::All {
        return Ok(());
    }

    let mut nodes = Vec::new();

    let ingestor_infos: Vec<NodeMetadata> = get_node_info(NodeType::Ingestor, tenant_id)
        .await
        .map_err(|err| {
            error!("Fatal: failed to get ingestor info: {:?}", err);
            E::from(err)
        })?;
    nodes.extend(ingestor_infos);

    if !PARSEABLE.options.mode.eq(&Mode::Query) {
        let querier_infos: Vec<NodeMetadata> = get_node_info(NodeType::Querier, tenant_id)
            .await
            .map_err(|err| {
                error!("Fatal: failed to get querier info: {:?}", err);
                E::from(err)
            })?;
        nodes.extend(querier_infos);
    }

    let mut live_nodes = Vec::new();
    for node in nodes {
        if utils::check_liveness(&node.domain_name).await {
            live_nodes.push(node);
        } else {
            warn!("Node {} is not live", node.domain_name);
        }
    }

    // Process all live ingestors in parallel
    let results = futures::future::join_all(live_nodes.into_iter().map(|ingestor| {
        let api_fn = api_fn.clone();
        async move { api_fn(ingestor).await }
    }))
    .await;

    collect_node_results(results)
}

/// A best-effort caller may ignore ordinary node failures, but must still see
/// a header validation failure from any node. Preserve first-error ordering
/// when none of the nodes failed header validation.
fn collect_node_results<E: std::error::Error + 'static>(
    results: impl IntoIterator<Item = Result<(), E>>,
) -> Result<(), E> {
    let mut first_error = None;
    for result in results {
        if let Err(error) = result {
            let mut cause: &(dyn std::error::Error + 'static) = &error;
            loop {
                if cause.is::<HeaderBuildError>() {
                    return Err(error);
                }
                match cause.source() {
                    Some(source) => cause = source,
                    None => break,
                }
            }
            if first_error.is_none() {
                first_error = Some(error);
            }
        }
    }
    first_error.map_or(Ok(()), Err)
}

pub const INTRA_CLUSTER_USERID: &str = "intra-cluster-userid";

/// The `intra-cluster-userid` that [`sync_streams_with_ingestors`] adds when the
/// forwarded headers don't already carry one: the configured username.
/// `put_stream` calls this before mutating the stream so that a username that
/// can't be sent fails the request before any local change or send.
pub fn fallback_intracluster_userid(
    has_userid: bool,
    username: &str,
) -> Result<Option<reqwest::header::HeaderValue>, HeaderBuildError> {
    if has_userid {
        return Ok(None);
    }
    generated_text_reqwest_header_value(username, "configured username").map(Some)
}

/// Removes from a caller's headers the ones that only this node may put on a
/// request it forwards: the cluster secret, every `intra-cluster-*` header
/// (the delegated user, the tenant, the service-call marker) and the Kinesis
/// attributes header, from which a receiving ingest route would rebuild an
/// `Authorization` header. A stream sync copies the caller's headers to the
/// ingestors; a caller who sent one of these would otherwise have the sync
/// refused there, leaving the stream changed on this node only.
pub fn strip_forwarding_headers(headers: &mut HeaderMap) {
    let reserved: Vec<_> = headers
        .keys()
        .filter(|name| {
            let name = name.as_str();
            name.starts_with("intra-cluster-")
                || name == CLUSTER_SECRET_HEADER
                || name == crate::handlers::KINESIS_COMMON_ATTRIBUTES_KEY
        })
        .cloned()
        .collect();
    for name in reserved {
        headers.remove(name);
    }
}

/// Copies the caller's headers for a stream sync, minus the session cookie:
/// sessions live only on the node that issued them, so a peer would reject
/// it. The flag is true when the copy carries no other credential, in which
/// case the sync authenticates with the target node's token.
fn stream_sync_headers(headers: &HeaderMap) -> (reqwest::header::HeaderMap, bool) {
    let mut forwarded = reqwest::header::HeaderMap::new();
    for (key, value) in headers.iter() {
        if key == actix_web::http::header::COOKIE {
            continue;
        }
        // Convert actix header name/value to reqwest header name/value
        if let Ok(name) = reqwest::header::HeaderName::from_bytes(key.as_str().as_bytes())
            && let Ok(val) = reqwest::header::HeaderValue::from_bytes(value.as_bytes())
        {
            forwarded.insert(name, val);
        }
    }
    let has_credentials = [
        CLUSTER_SECRET_HEADER,
        reqwest::header::AUTHORIZATION.as_str(),
        "x-api-key",
    ]
    .into_iter()
    .any(|name| forwarded.contains_key(name));
    (forwarded, !has_credentials)
}

/// Without a credential from the caller, a stream sync authenticates with the
/// node token, i.e. as root in the default tenant. The ingestor would create a
/// tenant's stream in the default tenant, so that needs the cluster secret.
fn check_stream_sync_tenant(
    needs_node_token: bool,
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<(), StreamError> {
    if needs_node_token && let Some(tenant) = tenant_id {
        return Err(StreamError::Custom {
            msg: format!(
                "failed to sync stream {stream_name} of tenant {tenant} to ingestors: P_CLUSTER_SECRET is required"
            ),
            status: StatusCode::INTERNAL_SERVER_ERROR,
        });
    }
    Ok(())
}

/// The headers for one node's stream sync. A node token that can't be encoded
/// fails only this node's sync: the stream already exists locally, so it is a
/// sync failure rather than a header-build error.
fn stream_sync_node_headers(
    headers: &reqwest::header::HeaderMap,
    needs_node_token: bool,
    node: &str,
    node_token: &str,
) -> Result<reqwest::header::HeaderMap, StreamError> {
    let mut headers = headers.clone();
    if needs_node_token {
        let token = generated_text_reqwest_header_value(node_token, "node token").map_err(|e| {
            StreamError::Custom {
                msg: format!("failed to sync stream to ingestor {node}: {e}"),
                status: StatusCode::INTERNAL_SERVER_ERROR,
            }
        })?;
        headers.insert(reqwest::header::AUTHORIZATION, token);
    }
    Ok(headers)
}

// forward the create/update stream request to all ingestors to keep them in sync
pub async fn sync_streams_with_ingestors(
    headers: HeaderMap,
    body: Bytes,
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<(), StreamError> {
    let (mut reqwest_headers, needs_node_token) = stream_sync_headers(&headers);
    check_stream_sync_tenant(needs_node_token, stream_name, tenant_id)?;

    if let Some(userid) = fallback_intracluster_userid(
        reqwest_headers.contains_key(INTRA_CLUSTER_USERID),
        &PARSEABLE.options.username,
    )? {
        reqwest_headers.insert(
            reqwest::header::HeaderName::from_static(INTRA_CLUSTER_USERID),
            userid,
        );
    }

    let body_clone = body.clone();
    let stream_name = stream_name.to_string();
    let reqwest_headers_clone = reqwest_headers.clone();

    for_each_live_node(tenant_id,
        move |ingestor| {
            let url = format!(
                "{}{}/logstream/{}/sync",
                ingestor.domain_name,
                base_path_without_preceding_slash(),
                stream_name
            );
            let headers =
                stream_sync_node_headers(
                &reqwest_headers_clone,
                needs_node_token,
                &ingestor.domain_name,
                &ingestor.token,
            );
            let body = body_clone.clone();
            async move {
                let headers = headers?;
                let res = INTRA_CLUSTER_CLIENT
                    .put(url)
                    .headers(headers)
                    .body(body)
                    .send()
                    .await
                    .map_err(|err| {
                        error!(
                            "Fatal: failed to forward upsert stream request to ingestor: {}\n Error: {:?}",
                            ingestor.domain_name, err
                        );
                        StreamError::Network(err)
                    })?;

                let status = res.status();
                if !status.is_success() {
                    error!(
                        "failed to forward upsert stream request to ingestor: {} answered {status}; the stream on that ingestor is out of sync\nResponse Returned: {:?}",
                        ingestor.domain_name,
                        res.text().await
                    );
                }
                Ok(())
            }
        }
    ).await
}

// forward the role update request to all ingestors to keep them in sync
pub async fn sync_users_with_roles_with_ingestors(
    req: &HttpRequest,
    userid: &str,
    role: &HashSet<String>,
    operation: &str,
    tenant_id: &Option<String>,
    caller_userid: &str,
) -> Result<(), RBACError> {
    match operation {
        "add" | "remove" => {}
        _ => return Err(RBACError::InvalidSyncOperation(operation.to_string())),
    }

    let role_data = to_vec(&role.clone()).map_err(|err| {
        error!("Fatal: failed to serialize role: {:?}", err);
        RBACError::SerdeError(err)
    })?;

    let userid = userid.to_owned();
    let headers = req.headers().clone();
    let op = operation.to_string();
    let caller_userid = caller_userid.to_owned();
    for_each_live_node(tenant_id, move |ingestor| {
        let url = format!(
            "{}{}/user/{}/role/sync/{}",
            ingestor.domain_name,
            base_path_without_preceding_slash(),
            userid,
            op
        );

        let role_data = role_data.clone();
        let headermap =
            create_intracluster_auth_headermap(&headers, &ingestor.token, &caller_userid);
        async move {
            let headermap = headermap?;
            let res = INTRA_CLUSTER_CLIENT
                .patch(url)
                .headers(headermap)
                // .header(header::AUTHORIZATION, &ingestor.token)
                .header(header::CONTENT_TYPE, "application/json")
                .body(role_data)
                .send()
                .await
                .map_err(|err| {
                    error!(
                        "Fatal: failed to forward request to ingestor: {}\n Error: {:?}",
                        ingestor.domain_name, err
                    );
                    RBACError::Network(err)
                })?;

            if !res.status().is_success() {
                error!(
                    "failed to forward request to ingestor: {}\nResponse Returned: {:?}",
                    ingestor.domain_name,
                    res.text().await
                );
            }

            Ok(())
        }
    })
    .await
}

// forward the delete user request to all ingestors to keep them in sync
pub async fn sync_user_deletion_with_ingestors(
    req: &HttpRequest,
    userid: &str,
    tenant_id: &Option<String>,
    caller_userid: &str,
) -> Result<(), RBACError> {
    let userid = userid.to_owned();
    let caller_userid = caller_userid.to_owned();
    let headers = req.headers().clone();
    for_each_live_node(tenant_id, move |ingestor| {
        let url = format!(
            "{}{}/user/{}/sync",
            ingestor.domain_name,
            base_path_without_preceding_slash(),
            userid
        );
        let headermap =
            create_intracluster_auth_headermap(&headers, &ingestor.token, &caller_userid);
        async move {
            let headermap = headermap?;
            let res = INTRA_CLUSTER_CLIENT
                .delete(url)
                // .header(header::AUTHORIZATION, &ingestor.token)
                .headers(headermap)
                .send()
                .await
                .map_err(|err| {
                    error!(
                        "Fatal: failed to forward request to ingestor: {}\n Error: {:?}",
                        ingestor.domain_name, err
                    );
                    RBACError::Network(err)
                })?;

            if !res.status().is_success() {
                error!(
                    "failed to forward request to ingestor: {}\nResponse Returned: {:?}",
                    ingestor.domain_name,
                    res.text().await
                );
            }

            Ok(())
        }
    })
    .await
}

// forward the create user request to all ingestors and queriers to keep them in sync
pub async fn sync_user_creation(
    req: &HttpRequest,
    user: User,
    role: &Option<HashSet<String>>,
    tenant_id: &Option<String>,
    caller_userid: &str,
) -> Result<(), RBACError> {
    let mut user = user.clone();

    if let Some(role) = role {
        user.roles.clone_from(role);
    }
    let userid = user.userid();

    let user_data = to_vec(&user).map_err(|err| {
        error!("Fatal: failed to serialize user: {:?}", err);
        RBACError::SerdeError(err)
    })?;

    let caller_userid = caller_userid.to_owned();
    let userid = userid.to_string();
    let headers = req.headers().clone();
    for_each_live_node(tenant_id, move |node| {
        let url = format!(
            "{}{}/user/{}/sync",
            node.domain_name,
            base_path_without_preceding_slash(),
            userid
        );
        let headermap = create_intracluster_auth_headermap(&headers, &node.token, &caller_userid);
        let user_data = user_data.clone();

        async move {
            let headermap = headermap?;
            let res = INTRA_CLUSTER_CLIENT
                .post(url)
                .headers(headermap)
                .header(header::CONTENT_TYPE, "application/json")
                .body(user_data)
                .send()
                .await
                .map_err(|err| {
                    error!(
                        "Fatal: failed to forward request to node: {}\n Error: {:?}",
                        node.domain_name, err
                    );
                    RBACError::Network(err)
                })?;

            if !res.status().is_success() {
                error!(
                    "failed to forward request to node: {}\nResponse Returned: {:?}",
                    node.domain_name,
                    res.text().await
                );
            }

            Ok(())
        }
    })
    .await
}

// forward the password reset request to all ingestors to keep them in sync
pub async fn sync_password_reset_with_ingestors(
    req: HttpRequest,
    username: &str,
    caller_userid: &str,
) -> Result<(), RBACError> {
    let userid = username.to_owned();
    let tenant_id = get_tenant_id_from_request(&req)?;
    let caller_userid = caller_userid.to_owned();
    let headers = req.headers().clone();
    for_each_live_node(&tenant_id, move |ingestor| {
        let url = format!(
            "{}{}/user/{}/generate-new-password/sync",
            ingestor.domain_name,
            base_path_without_preceding_slash(),
            userid
        );
        let headermap =
            create_intracluster_auth_headermap(&headers, &ingestor.token, &caller_userid);
        async move {
            let headermap = headermap?;
            let res = INTRA_CLUSTER_CLIENT
                .post(url)
                .headers(headermap)
                .header(header::CONTENT_TYPE, "application/json")
                .send()
                .await
                .map_err(|err| {
                    error!(
                        "Fatal: failed to forward request to ingestor: {}\n Error: {:?}",
                        ingestor.domain_name, err
                    );
                    RBACError::Network(err)
                })?;

            if !res.status().is_success() {
                error!(
                    "failed to forward request to ingestor: {}\nResponse Returned: {:?}",
                    ingestor.domain_name,
                    res.text().await
                );
            }

            Ok(())
        }
    })
    .await
}

// forward the put role request to all ingestors and queriers to keep them in sync
pub async fn sync_role_update(
    req: &HttpRequest,
    name: String,
    role: Role,
    tenant_id: &Option<String>,
    caller_userid: &str,
) -> Result<(), RoleError> {
    let tenant = tenant_id.to_owned();
    let userid = caller_userid.to_owned();
    let headers = req.headers().clone();
    for_each_live_node(tenant_id, move |node| {
        let url = format!(
            "{}{}/role/{}/sync",
            node.domain_name,
            base_path_without_preceding_slash(),
            name
        );

        let role = role.clone();
        let headermap = create_intracluster_auth_headermap(&headers, &node.token, &userid);
        let tenant_id = tenant.clone();
        async move {
            let headermap = headermap?;
            let res = INTRA_CLUSTER_CLIENT
                .put(url)
                .headers(headermap)
                .header(header::CONTENT_TYPE, "application/json")
                .json(&SyncRole::new(role, tenant_id.clone()))
                .send()
                .await
                .map_err(|err| {
                    error!(
                        "Fatal: failed to forward request to node: {}\n Error: {:?}",
                        node.domain_name, err
                    );
                    RoleError::Network(err)
                })?;

            if !res.status().is_success() {
                error!(
                    "failed to forward request to node: {}\nResponse Returned: {:?}",
                    node.domain_name,
                    res.text().await
                );
            }

            Ok(())
        }
    })
    .await
}

// forward the put role request to all ingestors and queriers to keep them in sync
pub async fn sync_role_delete(
    req: &HttpRequest,
    name: String,
    tenant_id: &Option<String>,
    caller_userid: &str,
) -> Result<(), RoleError> {
    let userid = caller_userid.to_owned();
    let headers = req.headers().clone();
    for_each_live_node(tenant_id, move |node| {
        let url = format!(
            "{}{}/role/{}/sync",
            node.domain_name,
            base_path_without_preceding_slash(),
            name
        );

        let headermap = create_intracluster_auth_headermap(&headers, &node.token, &userid);
        async move {
            let headermap = headermap?;
            let res = INTRA_CLUSTER_CLIENT
                .delete(url)
                .headers(headermap)
                .header(header::CONTENT_TYPE, "application/json")
                .send()
                .await
                .map_err(|err| {
                    error!(
                        "Fatal: failed to forward request to node: {}\n Error: {:?}",
                        node.domain_name, err
                    );
                    RoleError::Network(err)
                })?;

            if !res.status().is_success() {
                error!(
                    "failed to forward request to node: {}\nResponse Returned: {:?}",
                    node.domain_name,
                    res.text().await
                );
            }

            Ok(())
        }
    })
    .await
}

pub fn fetch_daily_stats(
    date: &str,
    stream_meta_list: &[ObjectStoreFormat],
) -> Result<Stats, StreamError> {
    // for the given date, get the stats from the ingestors
    let mut events_ingested = 0;
    let mut ingestion_size = 0;
    let mut storage_size = 0;

    for meta in stream_meta_list.iter() {
        for manifest in meta.snapshot.manifest_list.iter() {
            if manifest.time_lower_bound.date_naive().to_string() == date {
                events_ingested += manifest.events_ingested;
                ingestion_size += manifest.ingestion_size;
                storage_size += manifest.storage_size;
            }
        }
    }

    let stats = Stats {
        events: events_ingested,
        ingestion: ingestion_size,
        storage: storage_size,
    };
    Ok(stats)
}

/// Returns the cumulative stats of a stream's ingestors, from the stream
/// metadata each ingestor keeps in the store. No node is contacted, so the
/// totals of ingestors that no longer run are included, which is what a
/// standalone node on a store that ingestors wrote to before relies on.
pub async fn fetch_stats_from_ingestors(
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<Vec<utils::QueriedStats>, StreamError> {
    let obs = PARSEABLE
        .metastore
        .get_all_stream_jsons(stream_name, Some(Mode::Ingest), tenant_id, false)
        .await?;

    let mut ingestion_size = 0u64;
    let mut storage_size = 0u64;
    let mut count = 0u64;
    let mut lifetime_ingestion_size = 0u64;
    let mut lifetime_storage_size = 0u64;
    let mut lifetime_count = 0u64;
    let mut deleted_ingestion_size = 0u64;
    let mut deleted_storage_size = 0u64;
    let mut deleted_count = 0u64;
    for ob in obs {
        let stream_metadata: ObjectStoreFormat =
            serde_json::from_slice(&ob).expect("stream.json is valid json");

        count += stream_metadata.stats.current_stats.events;
        ingestion_size += stream_metadata.stats.current_stats.ingestion;
        storage_size += stream_metadata.stats.current_stats.storage;
        lifetime_count += stream_metadata.stats.lifetime_stats.events;
        lifetime_ingestion_size += stream_metadata.stats.lifetime_stats.ingestion;
        lifetime_storage_size += stream_metadata.stats.lifetime_stats.storage;
        deleted_count += stream_metadata.stats.deleted_stats.events;
        deleted_ingestion_size += stream_metadata.stats.deleted_stats.ingestion;
        deleted_storage_size += stream_metadata.stats.deleted_stats.storage;
    }

    let qs = QueriedStats::new(
        "",
        Utc::now(),
        IngestionStats::new(
            count,
            ingestion_size,
            lifetime_count,
            lifetime_ingestion_size,
            deleted_count,
            deleted_ingestion_size,
            "json",
        ),
        StorageStats::new(
            storage_size,
            lifetime_storage_size,
            deleted_storage_size,
            "parquet",
        ),
    );

    Ok(vec![qs])
}

/// send a delete stream request to all ingestors
pub async fn send_stream_delete_request(
    url: &str,
    ingestor: IngestorMetadata,
) -> Result<(), StreamError> {
    if !utils::check_liveness(&ingestor.domain_name).await {
        return Ok(());
    }
    let resp = INTRA_CLUSTER_CLIENT
        .delete(url)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, ingestor.token)
        .send()
        .await
        .map_err(|err| {
            // log the error and return a custom error
            error!(
                "Fatal: failed to delete stream: {}\n Error: {:?}",
                ingestor.domain_name, err
            );
            StreamError::Network(err)
        })?;

    // if the response is not successful, log the error and return a custom error
    // this could be a bit too much, but we need to be sure it covers all cases
    if !resp.status().is_success() {
        error!(
            "failed to delete stream: {}\nResponse Returned: {:?}",
            ingestor.domain_name,
            resp.text().await
        );
    }

    Ok(())
}

pub(crate) fn build_retention_cleanup_headers(
    ingestor_token: &str,
    cluster_secret_hash: Option<&str>,
) -> Result<reqwest::header::HeaderMap, ObjectStorageError> {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::CONTENT_TYPE,
        reqwest::header::HeaderValue::from_static("application/json"),
    );
    headers.insert(
        reqwest::header::AUTHORIZATION,
        generated_text_reqwest_header_value(ingestor_token, "ingestor token")
            .map_err(|e| ObjectStorageError::Custom(e.to_string()))?,
    );
    if let Some(secret_hash) = cluster_secret_hash {
        headers.insert(
            reqwest::header::HeaderName::from_static(CLUSTER_SECRET_HEADER),
            generated_text_reqwest_header_value(secret_hash, "cluster secret hash")
                .map_err(|e| ObjectStorageError::Custom(e.to_string()))?,
        );
        headers.insert(
            reqwest::header::HeaderName::from_static(INTRA_CLUSTER_TENANT_HEADER),
            reqwest::header::HeaderValue::from_static(DEFAULT_TENANT),
        );
        headers.insert(
            reqwest::header::HeaderName::from_static(INTRA_CLUSTER_SERVICE_HEADER),
            reqwest::header::HeaderValue::from_static(INTRA_CLUSTER_SERVICE_CALL),
        );
    }
    Ok(headers)
}

/// send a retention cleanup request to all ingestors
pub async fn send_retention_cleanup_request(
    url: &str,
    ingestor: IngestorMetadata,
    dates: &[String],
) -> Result<(), ObjectStorageError> {
    let secret_hash = CLUSTER_SECRET.get().map(|(_, hash)| hash.as_str());
    let headers = build_retention_cleanup_headers(&ingestor.token, secret_hash)?;
    let resp = INTRA_CLUSTER_CLIENT
        .post(url)
        .headers(headers)
        .json(dates)
        .send()
        .await
        .map_err(|err| {
            // log the error and return a custom error
            error!(
                "Fatal: failed to perform cleanup on retention: {}\n Error: {:?}",
                ingestor.domain_name, err
            );
            ObjectStorageError::Custom(err.to_string())
        })?;

    // if the response is not successful, log the error and return a custom error
    // this could be a bit too much, but we need to be sure it covers all cases
    if !resp.status().is_success() {
        let body = resp.text().await.unwrap_or_default();
        error!(
            "failed to perform cleanup on retention: {}\nResponse Returned: {:?}",
            ingestor.domain_name, body
        );
        return Err(ObjectStorageError::Custom(format!(
            "failed to perform cleanup on retention: {}\nResponse Returned: {:?}",
            ingestor.domain_name, body
        )));
    }

    Ok(())
}

/// Fetches cluster information for all nodes (ingestor, indexer, querier and prism)
pub async fn get_cluster_info(req: HttpRequest) -> Result<impl Responder, StreamError> {
    let tenant_id = get_tenant_id_from_request(&req)?;
    Ok(actix_web::HttpResponse::Ok().json(get_cluster_info_internal(&tenant_id).await?))
}

/// Shared cluster-info implementation for HTTP handlers and in-process callers.
pub async fn get_cluster_info_internal(
    tenant_id: &Option<String>,
) -> Result<Vec<utils::ClusterInfo>, StreamError> {
    // Get querier, ingestor and indexer metadata concurrently
    let (prism_result, querier_result, ingestor_result, indexer_result) = future::join4(
        get_node_info(NodeType::Prism, tenant_id),
        get_node_info(NodeType::Querier, tenant_id),
        get_node_info(NodeType::Ingestor, tenant_id),
        get_node_info(NodeType::Indexer, tenant_id),
    )
    .await;

    // Handle prism metadata result
    let prism_metadata: Vec<NodeMetadata> = prism_result
        .map_err(|err| {
            error!("Fatal: failed to get prism info: {:?}", err);
            PostError::Invalid(err)
        })
        .map_err(|err| StreamError::Anyhow(err.into()))?;

    // Handle querier metadata result
    let querier_metadata: Vec<NodeMetadata> = querier_result
        .map_err(|err| {
            error!("Fatal: failed to get querier info: {:?}", err);
            PostError::Invalid(err)
        })
        .map_err(|err| StreamError::Anyhow(err.into()))?;

    // Handle ingestor metadata result
    let ingestor_metadata: Vec<NodeMetadata> = ingestor_result
        .map_err(|err| {
            error!("Fatal: failed to get ingestor info: {:?}", err);
            PostError::Invalid(err)
        })
        .map_err(|err| StreamError::Anyhow(err.into()))?;

    // Handle indexer metadata result
    let indexer_metadata: Vec<NodeMetadata> = indexer_result
        .map_err(|err| {
            error!("Fatal: failed to get indexer info: {:?}", err);
            PostError::Invalid(err)
        })
        .map_err(|err| StreamError::Anyhow(err.into()))?;

    // Fetch info for all nodes concurrently
    let (prism_infos, querier_infos, ingestor_infos, indexer_infos) = future::join4(
        fetch_nodes_info(prism_metadata),
        fetch_nodes_info(querier_metadata),
        fetch_nodes_info(ingestor_metadata),
        fetch_nodes_info(indexer_metadata),
    )
    .await;

    // Combine results from all node types
    let mut infos = Vec::new();
    infos.extend(prism_infos?);
    infos.extend(querier_infos?);
    infos.extend(ingestor_infos?);
    infos.extend(indexer_infos?);
    Ok(infos)
}

/// Fetches info for a single node
/// call the about endpoint of the node
/// construct the ClusterInfo struct and return it
async fn fetch_node_info<T: Metadata>(node: &T) -> Result<utils::ClusterInfo, StreamError> {
    let uri = Url::parse(&format!(
        "{}{}/about",
        node.domain_name(),
        base_path_without_preceding_slash()
    ))
    .expect("should always be a valid url");

    let resp = INTRA_CLUSTER_CLIENT
        .get(uri)
        .header(header::AUTHORIZATION, node.token().to_owned())
        .header(header::CONTENT_TYPE, "application/json")
        .send()
        .await;

    let (reachable, staging_path, error, status) = if let Ok(resp) = resp {
        let status = Some(resp.status().to_string());

        let resp_data = resp.bytes().await.map_err(|err| {
            error!("Fatal: failed to parse node info to bytes: {:?}", err);
            StreamError::Network(err)
        })?;

        let sp = serde_json::from_slice::<JsonValue>(&resp_data)
            .map_err(|err| {
                error!("Fatal: failed to parse node info: {:?}", err);
                StreamError::SerdeError(err)
            })?
            .get("staging")
            .ok_or(StreamError::SerdeError(SerdeError::missing_field(
                "staging",
            )))?
            .as_str()
            .ok_or(StreamError::SerdeError(SerdeError::custom(
                "staging path not a string/ not provided",
            )))?
            .to_string();

        (true, sp, None, status)
    } else {
        (
            false,
            "".to_owned(),
            resp.as_ref().err().map(|e| e.to_string()),
            resp.unwrap_err().status().map(|s| s.to_string()),
        )
    };

    Ok(utils::ClusterInfo::new(
        node.domain_name(),
        reachable,
        staging_path,
        PARSEABLE.storage.get_endpoint(),
        error,
        status,
        node.node_type(),
    ))
}

/// Fetches info for multiple nodes in parallel
async fn fetch_nodes_info<T: Metadata>(
    nodes: Vec<T>,
) -> Result<Vec<utils::ClusterInfo>, StreamError> {
    let nodes_len = nodes.len();
    if nodes_len == 0 {
        return Ok(vec![]);
    }
    let results = stream::iter(nodes)
        .map(|node| async move { fetch_node_info(&node).await })
        .buffer_unordered(nodes_len) // No concurrency limit
        .collect::<Vec<_>>()
        .await;

    // Collect results, propagating any errors
    let mut infos = Vec::with_capacity(results.len());
    for result in results {
        infos.push(result?);
    }

    Ok(infos)
}

pub async fn get_cluster_metrics(req: HttpRequest) -> Result<impl Responder, PostError> {
    let tenant_id = get_tenant_id_from_request(&req)?;
    Ok(actix_web::HttpResponse::Ok().json(get_cluster_metrics_internal(&tenant_id).await?))
}

/// Shared cluster-metrics implementation for HTTP handlers and in-process callers.
pub async fn get_cluster_metrics_internal(
    tenant_id: &Option<String>,
) -> Result<Vec<Metrics>, PostError> {
    fetch_cluster_metrics(tenant_id).await.map_err(|err| {
        error!("Fatal: failed to fetch cluster metrics: {:?}", err);
        PostError::Invalid(err.into())
    })
}

/// get node info for a specific node type
/// this is used to get the node info for ingestor, indexer, querier and prism
/// it will return the metadata for all nodes of that type
pub async fn get_node_info<T: Metadata + DeserializeOwned>(
    node_type: NodeType,
    tenant_id: &Option<String>,
) -> anyhow::Result<Vec<T>> {
    // Standalone mode serves every role itself and never registers a node.
    // Node records found in the store were left by a distributed deployment
    // that used it before, so no caller may contact them.
    if PARSEABLE.options.mode == Mode::All {
        return Ok(Vec::new());
    }

    let metadata = PARSEABLE
        .metastore
        .get_node_metadata(node_type, tenant_id)
        .await?
        .iter()
        .filter_map(|x| match serde_json::from_slice::<T>(x) {
            Ok(val) => Some(val),
            Err(e) => {
                error!("Failed to parse node metadata: {:?}", e);
                None
            }
        })
        .collect();

    Ok(metadata)
}
/// remove a node from the cluster
/// check liveness of the node
/// if the node is live, return an error
/// if the node is not live, remove the node from the cluster
/// remove the node metadata from the object store
pub async fn remove_node(node_url: Path<String>) -> Result<impl Responder, PostError> {
    let domain_name = to_url_string(node_url.into_inner());

    if check_liveness(&domain_name).await {
        return Err(PostError::Invalid(anyhow::anyhow!(
            "The node is currently live and cannot be removed"
        )));
    }

    // Delete ingestor metadata
    let removed_ingestor = PARSEABLE
        .metastore
        .delete_node_metadata(&domain_name, NodeType::Ingestor)
        .await?;

    // Delete indexer metadata
    let removed_indexer = PARSEABLE
        .metastore
        .delete_node_metadata(&domain_name, NodeType::Indexer)
        .await?;

    // Delete querier metadata
    let removed_querier = PARSEABLE
        .metastore
        .delete_node_metadata(&domain_name, NodeType::Querier)
        .await?;

    // Delete prism metadata
    let removed_prism = PARSEABLE
        .metastore
        .delete_node_metadata(&domain_name, NodeType::Prism)
        .await?;

    if removed_ingestor || removed_indexer || removed_querier || removed_prism {
        return Ok((
            format!("node {domain_name} removed successfully"),
            StatusCode::OK,
        ));
    }
    Err(PostError::Invalid(anyhow::anyhow!(
        "node {domain_name} not found"
    )))
}

/// Fetches metrics for a single node
/// This function is used to fetch metrics from a single node
/// It checks if the node is live and then fetches the metrics
/// If the node is not live, it returns None
async fn fetch_node_metrics<T>(node: &T) -> Result<Option<Metrics>, PostError>
where
    T: Metadata + Send + Sync + 'static,
{
    // Format the metrics URL
    let uri = Url::parse(&format!(
        "{}{}/metrics",
        node.domain_name(),
        base_path_without_preceding_slash()
    ))
    .map_err(|err| PostError::Invalid(anyhow::anyhow!("Invalid URL in node metadata: {}", err)))?;

    // Check if the node is live
    if !check_liveness(node.domain_name()).await {
        warn!("node {} is not live", node.domain_name());
        return Ok(None);
    }

    // Fetch metrics
    let res = INTRA_CLUSTER_CLIENT
        .get(uri)
        .header(header::AUTHORIZATION, node.token())
        .header(header::CONTENT_TYPE, "application/json")
        .send()
        .await;

    match res {
        Ok(res) => {
            let text = res.text().await.map_err(PostError::NetworkError)?;
            let sample = parse_prometheus_text(&text)?;

            let metrics = Metrics::from_prometheus_samples(sample, node)
                .await
                .map_err(|err| {
                    error!("Fatal: failed to get node metrics: {:?}", err);
                    PostError::Invalid(err.into())
                })?;

            Ok(Some(metrics))
        }
        Err(_) => {
            warn!(
                "Failed to fetch metrics from node: {}\n",
                node.domain_name()
            );
            Ok(None)
        }
    }
}

/// Fetches metrics from multiple nodes in parallel
async fn fetch_nodes_metrics<T>(nodes: Vec<T>) -> Result<Vec<Metrics>, PostError>
where
    T: Metadata + Send + Sync + 'static,
{
    let nodes_len = nodes.len();
    if nodes_len == 0 {
        return Ok(vec![]);
    }
    let results = stream::iter(nodes)
        .map(|node| async move { fetch_node_metrics(&node).await })
        .buffer_unordered(nodes_len) // No concurrency limit
        .collect::<Vec<_>>()
        .await;

    // Process results
    let mut metrics = Vec::new();
    for result in results {
        match result {
            Ok(Some(node_metrics)) => metrics.push(node_metrics),
            Ok(_) => {} // node was not live or metrics couldn't be fetched
            Err(err) => return Err(err),
        }
    }

    Ok(metrics)
}

/// The metadata this process registered for itself, if it runs as a cluster node.
fn local_node() -> Option<Arc<NodeMetadata>> {
    QUERIER_META.get().or_else(|| INGESTOR_META.get()).cloned()
}

/// Whether `node` is this very process. The id alone is not trusted: nodes
/// started from copies of one staging directory share it.
fn is_local_node(node: &NodeMetadata, local: Option<&NodeMetadata>) -> bool {
    local.is_some_and(|local| {
        local.node_id == node.node_id
            && local.node_type == node.node_type
            && local.domain_name == node.domain_name
    })
}

/// Metrics of the nodes of one type. This node's own entry is answered from
/// its metrics registry: a request to its own address fails when the node
/// serves TLS, which left it out of the cluster metrics. Every other node is
/// scraped over HTTP as before.
async fn fetch_node_group_metrics(
    nodes: Vec<NodeMetadata>,
    local: Option<&NodeMetadata>,
) -> Result<Vec<Metrics>, PostError> {
    let (own, remote): (Vec<_>, Vec<_>) = nodes
        .into_iter()
        .partition(|node| is_local_node(node, local));
    let mut metrics = Vec::with_capacity(own.len() + remote.len());
    for node in &own {
        metrics.push(Metrics::from_local_prometheus_samples(
            local_prometheus_samples()?,
            node,
        ));
    }
    metrics.extend(fetch_nodes_metrics(remote).await?);
    Ok(metrics)
}

/// Main function to fetch cluster metrics
/// fetches node info for all nodes
/// fetches metrics for all nodes
/// combines all metrics into a single vector
async fn fetch_cluster_metrics(tenant_id: &Option<String>) -> Result<Vec<Metrics>, PostError> {
    // Get ingestor and indexer metadata concurrently
    let (prism_result, querier_result, ingestor_result, indexer_result) = future::join4(
        get_node_info(NodeType::Prism, tenant_id),
        get_node_info(NodeType::Querier, tenant_id),
        get_node_info(NodeType::Ingestor, tenant_id),
        get_node_info(NodeType::Indexer, tenant_id),
    )
    .await;

    // Handle prism metadata result
    let prism_metadata: Vec<NodeMetadata> = prism_result.map_err(|err| {
        error!("Fatal: failed to get prism info: {:?}", err);
        PostError::Invalid(err)
    })?;

    // Handle querier metadata result
    let querier_metadata: Vec<NodeMetadata> = querier_result.map_err(|err| {
        error!("Fatal: failed to get querier info: {:?}", err);
        PostError::Invalid(err)
    })?;
    // Handle ingestor metadata result
    let ingestor_metadata: Vec<NodeMetadata> = ingestor_result.map_err(|err| {
        error!("Fatal: failed to get ingestor info: {:?}", err);
        PostError::Invalid(err)
    })?;
    // Handle indexer metadata result
    let indexer_metadata: Vec<NodeMetadata> = indexer_result.map_err(|err| {
        error!("Fatal: failed to get indexer info: {:?}", err);
        PostError::Invalid(err)
    })?;
    fetch_listed_nodes_metrics(
        prism_metadata,
        querier_metadata,
        ingestor_metadata,
        indexer_metadata,
    )
    .await
}

/// Metrics of the listed nodes, one list per node type. The local node is
/// looked up here, so that its entry never depends on an HTTP request.
async fn fetch_listed_nodes_metrics(
    prism_metadata: Vec<NodeMetadata>,
    querier_metadata: Vec<NodeMetadata>,
    ingestor_metadata: Vec<NodeMetadata>,
    indexer_metadata: Vec<NodeMetadata>,
) -> Result<Vec<Metrics>, PostError> {
    // Fetch metrics from all node types concurrently
    let local = local_node();
    let local = local.as_deref();
    let (prism_metrics, querier_metrics, ingestor_metrics, indexer_metrics) = future::join4(
        fetch_node_group_metrics(prism_metadata, local),
        fetch_node_group_metrics(querier_metadata, local),
        fetch_node_group_metrics(ingestor_metadata, local),
        fetch_node_group_metrics(indexer_metadata, local),
    )
    .await;

    // Combine all metrics
    let mut all_metrics = Vec::new();

    // Add prism metrics
    match prism_metrics {
        Ok(metrics) => all_metrics.extend(metrics),
        Err(err) => return Err(err),
    }

    // Add querier metrics
    match querier_metrics {
        Ok(metrics) => all_metrics.extend(metrics),
        Err(err) => return Err(err),
    }

    // Add ingestor metrics
    match ingestor_metrics {
        Ok(metrics) => all_metrics.extend(metrics),
        Err(err) => return Err(err),
    }

    // Add indexer metrics
    match indexer_metrics {
        Ok(metrics) => all_metrics.extend(metrics),
        Err(err) => return Err(err),
    }

    Ok(all_metrics)
}

/// Extracts billing metrics from prometheus samples
fn extract_billing_metrics_from_samples(
    samples: Vec<prometheus_parse::Sample>,
    node_address: String,
    node_type: String,
) -> Vec<BillingMetricEvent> {
    // Group samples by tenant_id so each tenant gets its own collector
    let mut collectors: HashMap<Option<String>, BillingMetricsCollector> = HashMap::new();

    for sample in samples {
        if let prometheus_parse::Value::Counter(val) = sample.value {
            // Extract tenant_id from labels; treat "DEFAULT_TENANT" or absent as None (single-tenant compat)
            let tenant_id = sample
                .labels
                .get("tenant_id")
                .filter(|t| *t != DEFAULT_TENANT)
                .map(|t| t.to_string());

            let collector = collectors.entry(tenant_id.clone()).or_insert_with(|| {
                BillingMetricsCollector::new(node_address.clone(), node_type.clone(), tenant_id)
            });

            process_sample(collector, &sample, val);
        }
    }

    // Convert all collectors to flattened events
    collectors
        .into_values()
        .flat_map(|c| c.into_events())
        .collect()
}

/// Process a single prometheus sample and update the collector
fn process_sample(
    collector: &mut BillingMetricsCollector,
    sample: &prometheus_parse::Sample,
    val: f64,
) {
    match sample.metric.as_str() {
        metric if is_simple_metric(metric) => {
            process_simple_metric(collector, metric, &sample.labels, val);
        }
        metric if is_object_store_metric(metric) => {
            process_object_store_metric(collector, metric, &sample.labels, val);
        }
        metric if is_llm_metric(metric) => {
            process_llm_metric(collector, metric, &sample.labels, val);
        }
        _ => {}
    }
}

/// Check if a metric is a simple date-based metric
fn is_simple_metric(metric: &str) -> bool {
    matches!(
        metric,
        "parseable_total_events_ingested_by_date"
            | "parseable_total_events_ingested_size_by_date"
            | "parseable_total_parquets_stored_by_date"
            | "parseable_total_parquets_stored_size_by_date"
            | "parseable_total_query_calls_by_date"
            | "parseable_total_files_scanned_in_query_by_date"
            | "parseable_total_bytes_scanned_in_query_by_date"
            | "parseable_total_metrics_collected_by_date"
            | "parseable_total_metrics_collected_size_by_date"
            | "parseable_total_logs_collected_by_date"
            | "parseable_total_logs_collected_size_by_date"
            | "parseable_total_traces_collected_by_date"
            | "parseable_total_traces_collected_size_by_date"
    )
}

/// Check if a metric is an object store metric (requires method label)
fn is_object_store_metric(metric: &str) -> bool {
    matches!(
        metric,
        "parseable_total_object_store_calls_by_date"
            | "parseable_total_files_scanned_in_object_store_calls_by_date"
            | "parseable_total_bytes_scanned_in_object_store_calls_by_date"
    )
}

/// Check if a metric is an LLM metric (requires provider and model labels)
fn is_llm_metric(metric: &str) -> bool {
    matches!(
        metric,
        "parseable_total_input_llm_tokens_by_date" | "parseable_total_output_llm_tokens_by_date"
    )
}

/// Process simple metrics that only require a date label
fn process_simple_metric(
    collector: &mut BillingMetricsCollector,
    metric: &str,
    labels: &std::collections::HashMap<String, String>,
    val: f64,
) {
    if let Some(date) = labels.get("date") {
        let value = val as u64;
        match metric {
            "parseable_total_events_ingested_by_date" => {
                collector
                    .total_events_ingested_by_date
                    .insert(date.to_string(), value);
            }
            "parseable_total_events_ingested_size_by_date" => {
                collector
                    .total_events_ingested_size_by_date
                    .insert(date.to_string(), value);
            }
            "parseable_total_parquets_stored_by_date" => {
                collector
                    .total_parquets_stored_by_date
                    .insert(date.to_string(), value);
            }
            "parseable_total_parquets_stored_size_by_date" => {
                collector
                    .total_parquets_stored_size_by_date
                    .insert(date.to_string(), value);
            }
            "parseable_total_query_calls_by_date" => {
                collector
                    .total_query_calls_by_date
                    .insert(date.to_string(), value);
            }
            "parseable_total_files_scanned_in_query_by_date" => {
                collector
                    .total_files_scanned_in_query_by_date
                    .insert(date.to_string(), value);
            }
            "parseable_total_bytes_scanned_in_query_by_date" => {
                collector
                    .total_bytes_scanned_in_query_by_date
                    .insert(date.to_string(), value);
            }
            "parseable_total_metrics_collected_by_date" => {
                collector
                    .total_metrics_collected_by_date
                    .insert(date.to_string(), value);
            }
            "parseable_total_metrics_collected_size_by_date" => {
                collector
                    .total_metrics_collected_size_by_date
                    .insert(date.to_string(), value);
            }
            "parseable_total_logs_collected_by_date" => {
                collector
                    .total_logs_collected_by_date
                    .insert(date.to_string(), value);
            }
            "parseable_total_logs_collected_size_by_date" => {
                collector
                    .total_logs_collected_size_by_date
                    .insert(date.to_string(), value);
            }
            "parseable_total_traces_collected_by_date" => {
                collector
                    .total_traces_collected_by_date
                    .insert(date.to_string(), value);
            }
            "parseable_total_traces_collected_size_by_date" => {
                collector
                    .total_traces_collected_size_by_date
                    .insert(date.to_string(), value);
            }
            _ => {}
        }
    }
}

/// Process object store metrics that require method and date labels
fn process_object_store_metric(
    collector: &mut BillingMetricsCollector,
    metric: &str,
    labels: &std::collections::HashMap<String, String>,
    val: f64,
) {
    if let (Some(method), Some(date)) = (labels.get("method"), labels.get("date")) {
        let value = val as u64;
        let target_map = match metric {
            "parseable_total_object_store_calls_by_date" => {
                &mut collector.total_object_store_calls_by_date
            }
            "parseable_total_files_scanned_in_object_store_calls_by_date" => {
                &mut collector.total_files_scanned_in_object_store_calls_by_date
            }
            "parseable_total_bytes_scanned_in_object_store_calls_by_date" => {
                &mut collector.total_bytes_scanned_in_object_store_calls_by_date
            }
            _ => return,
        };

        target_map
            .entry(method.to_string())
            .or_insert_with(HashMap::new)
            .insert(date.to_string(), value);
    }
}

/// Process LLM metrics that require provider, model, and date labels
fn process_llm_metric(
    collector: &mut BillingMetricsCollector,
    metric: &str,
    labels: &std::collections::HashMap<String, String>,
    val: f64,
) {
    if let (Some(provider), Some(model), Some(date)) = (
        labels.get("provider"),
        labels.get("model"),
        labels.get("date"),
    ) {
        let value = val as u64;
        let target_map = match metric {
            "parseable_total_input_llm_tokens_by_date" => {
                &mut collector.total_input_llm_tokens_by_date
            }
            "parseable_total_output_llm_tokens_by_date" => {
                &mut collector.total_output_llm_tokens_by_date
            }
            _ => return,
        };

        target_map
            .entry(provider.to_string())
            .or_insert_with(HashMap::new)
            .entry(model.to_string())
            .or_insert_with(HashMap::new)
            .insert(date.to_string(), value);
    }
}

/// Fetches billing metrics for a single node
async fn fetch_node_billing_metrics<T>(node: &T) -> Result<Vec<BillingMetricEvent>, PostError>
where
    T: Metadata + Send + Sync + 'static,
{
    // Format the metrics URL
    let uri = Url::parse(&format!(
        "{}{}/metrics",
        node.domain_name(),
        base_path_without_preceding_slash()
    ))
    .map_err(|err| PostError::Invalid(anyhow::anyhow!("Invalid URL in node metadata: {}", err)))?;

    // Check if the node is live
    if !check_liveness(node.domain_name()).await {
        warn!("node {} is not live", node.domain_name());
        return Ok(Vec::new());
    }

    // Fetch metrics
    let res = INTRA_CLUSTER_CLIENT
        .get(uri)
        .header(header::AUTHORIZATION, node.token())
        .header(header::CONTENT_TYPE, "application/json")
        .send()
        .await;

    match res {
        Ok(res) => {
            let text = res.text().await.map_err(PostError::NetworkError)?;
            let lines: Vec<Result<String, std::io::Error>> =
                text.lines().map(|line| Ok(line.to_owned())).collect_vec();

            let sample = prometheus_parse::Scrape::parse(lines.into_iter())
                .map_err(|err| PostError::CustomError(err.to_string()))?
                .samples;

            let billing_metrics = extract_billing_metrics_from_samples(
                sample,
                node.domain_name().to_string(),
                node.node_type().to_string(),
            );

            Ok(billing_metrics)
        }
        Err(_) => {
            warn!(
                "Failed to fetch billing metrics from node: {}\n",
                node.domain_name()
            );
            Ok(Vec::new())
        }
    }
}

/// Fetches billing metrics from multiple nodes in parallel
async fn fetch_nodes_billing_metrics<T>(nodes: Vec<T>) -> Result<Vec<BillingMetricEvent>, PostError>
where
    T: Metadata + Send + Sync + 'static,
{
    let nodes_len = nodes.len();
    if nodes_len == 0 {
        return Ok(vec![]);
    }

    let results = stream::iter(nodes)
        .map(|node| async move { fetch_node_billing_metrics(&node).await })
        .buffer_unordered(nodes_len) // No concurrency limit
        .collect::<Vec<_>>()
        .await;

    // Collect results, filtering out errors and flattening events
    let mut billing_metrics = Vec::new();
    for result in results {
        match result {
            Ok(metrics) => billing_metrics.extend(metrics), // Flatten all events from all nodes
            Err(err) => {
                error!("Error fetching billing metrics: {:?}", err);
                // Continue with other nodes instead of failing the entire operation
            }
        }
    }

    Ok(billing_metrics)
}

/// Main function to fetch billing metrics from all nodes
pub async fn fetch_cluster_billing_metrics(
    tenant_id: &Option<String>,
) -> Result<Vec<BillingMetricEvent>, PostError> {
    // Get all node types metadata concurrently
    let (prism_result, querier_result, ingestor_result, indexer_result) = future::join4(
        get_node_info(NodeType::Prism, tenant_id),
        get_node_info(NodeType::Querier, tenant_id),
        get_node_info(NodeType::Ingestor, tenant_id),
        get_node_info(NodeType::Indexer, tenant_id),
    )
    .await;

    // Handle results
    let prism_metadata: Vec<NodeMetadata> = prism_result.map_err(|err| {
        error!("Failed to get prism info for billing metrics: {:?}", err);
        PostError::Invalid(err)
    })?;

    let querier_metadata: Vec<NodeMetadata> = querier_result.map_err(|err| {
        error!("Failed to get querier info for billing metrics: {:?}", err);
        PostError::Invalid(err)
    })?;

    let ingestor_metadata: Vec<NodeMetadata> = ingestor_result.map_err(|err| {
        error!("Failed to get ingestor info for billing metrics: {:?}", err);
        PostError::Invalid(err)
    })?;

    let indexer_metadata: Vec<NodeMetadata> = indexer_result.map_err(|err| {
        error!("Failed to get indexer info for billing metrics: {:?}", err);
        PostError::Invalid(err)
    })?;

    // Fetch billing metrics from all nodes concurrently
    let (prism_metrics, querier_metrics, ingestor_metrics, indexer_metrics) = future::join4(
        fetch_nodes_billing_metrics(prism_metadata),
        fetch_nodes_billing_metrics(querier_metadata),
        fetch_nodes_billing_metrics(ingestor_metadata),
        fetch_nodes_billing_metrics(indexer_metadata),
    )
    .await;

    // Combine all billing metrics
    let mut all_billing_metrics = Vec::new();

    // Add metrics from all node types
    match prism_metrics {
        Ok(metrics) => all_billing_metrics.extend(metrics),
        Err(err) => error!("Error fetching prism billing metrics: {:?}", err),
    }

    match querier_metrics {
        Ok(metrics) => all_billing_metrics.extend(metrics),
        Err(err) => error!("Error fetching querier billing metrics: {:?}", err),
    }

    match ingestor_metrics {
        Ok(metrics) => all_billing_metrics.extend(metrics),
        Err(err) => error!("Error fetching ingestor billing metrics: {:?}", err),
    }

    match indexer_metrics {
        Ok(metrics) => all_billing_metrics.extend(metrics),
        Err(err) => error!("Error fetching indexer billing metrics: {:?}", err),
    }

    Ok(all_billing_metrics)
}

#[derive(Clone, Debug)]
struct QuerierStatus {
    metadata: QuerierMetadata,
    available: bool,
    last_used: Option<Instant>,
}

pub async fn get_available_querier(
    tenant_id: &Option<String>,
) -> Result<QuerierMetadata, QueryError> {
    // Get all querier metadata
    let querier_metadata: Vec<NodeMetadata> = get_node_info(NodeType::Querier, tenant_id).await?;

    // No queriers found
    if querier_metadata.is_empty() {
        return Err(QueryError::NoAvailableQuerier);
    }

    // Limit concurrency for liveness checks to avoid resource exhaustion
    const MAX_CONCURRENT_LIVENESS_CHECKS: usize = 10;
    let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_LIVENESS_CHECKS));

    // Update the querier map with new metadata and get an available querier
    let mut map = QUERIER_MAP.write().await;

    let existing_domains: Vec<String> = map.keys().cloned().collect();
    let mut live_domains = std::collections::HashSet::new();

    // Use stream with concurrency limit instead of join_all
    let liveness_results: Vec<(String, bool, NodeMetadata)> = stream::iter(querier_metadata)
        .map(|metadata| {
            let domain = metadata.domain_name.clone();
            let metadata_clone = metadata.clone();
            let semaphore = Arc::clone(&semaphore);

            async move {
                let _permit = semaphore.acquire().await.unwrap();
                let is_live = check_liveness(&domain).await;
                (domain, is_live, metadata_clone)
            }
        })
        .buffer_unordered(MAX_CONCURRENT_LIVENESS_CHECKS)
        .collect()
        .await;

    // Update the map based on liveness results
    for (domain, is_live, metadata) in liveness_results {
        if is_live {
            live_domains.insert(domain.clone());
            // Update existing entry or add new one
            if let Some(status) = map.get_mut(&domain) {
                // Update metadata for existing entry, preserve last_used
                status.metadata = metadata;
            } else {
                // Add new entry
                map.insert(
                    domain,
                    QuerierStatus {
                        metadata,
                        available: true,
                        last_used: None,
                    },
                );
            }
        }
    }

    // Remove entries that are not live anymore
    existing_domains.iter().for_each(|domain| {
        if !live_domains.contains(domain) {
            map.remove(domain);
        }
    });

    // Find the next available querier using round-robin strategy
    if let Some(selected_domain) = select_next_querier(&mut map).await
        && let Some(status) = map.get_mut(&selected_domain)
    {
        status.available = false;
        status.last_used = Some(Instant::now());
        return Ok(status.metadata.clone());
    }

    // If no querier is available, use least-recently-used strategy
    if let Some(selected_domain) = select_least_recently_used_querier(&mut map)
        && let Some(status) = map.get_mut(&selected_domain)
    {
        status.available = false;
        status.last_used = Some(Instant::now());
        return Ok(status.metadata.clone());
    }

    // If no querier is available, return an error
    Err(QueryError::NoAvailableQuerier)
}

/// Select next querier using round-robin strategy
async fn select_next_querier(map: &mut HashMap<String, QuerierStatus>) -> Option<String> {
    // First, try to find any available querier
    let available_queriers: Vec<String> = map
        .iter()
        .filter_map(|(domain, status)| {
            if status.available {
                Some(domain.clone())
            } else {
                None
            }
        })
        .collect();

    if available_queriers.is_empty() {
        return None;
    }

    // Get the last used querier for round-robin
    let last_used = LAST_USED_QUERIER.read().await;

    if let Some(ref last_domain) = *last_used {
        // Find the next querier in the list after the last used one
        let mut found_last = false;
        for domain in &available_queriers {
            if found_last {
                drop(last_used);
                *LAST_USED_QUERIER.write().await = Some(domain.clone());
                return Some(domain.clone());
            }
            if domain == last_domain {
                found_last = true;
            }
        }
        // If we reached here, either last_used querier is not available anymore
        // or it was the last in the list, so wrap around to the first
        if let Some(first_domain) = available_queriers.first() {
            drop(last_used);
            *LAST_USED_QUERIER.write().await = Some(first_domain.clone());
            return Some(first_domain.clone());
        }
    } else {
        // No previous querier, select the first available one
        if let Some(first_domain) = available_queriers.first() {
            drop(last_used);
            *LAST_USED_QUERIER.write().await = Some(first_domain.clone());
            return Some(first_domain.clone());
        }
    }

    None
}

/// Select the least recently used querier when no querier is marked as available
fn select_least_recently_used_querier(map: &mut HashMap<String, QuerierStatus>) -> Option<String> {
    if map.is_empty() {
        return None;
    }

    // Find the querier that was used least recently (or never used)
    let mut least_recently_used_domain: Option<String> = None;
    let mut oldest_time: Option<Instant> = None;

    for (domain, status) in map.iter() {
        match (status.last_used, oldest_time) {
            // Never used - highest priority
            (None, _) => {
                least_recently_used_domain = Some(domain.clone());
                oldest_time = None;
            }
            // Used, but we haven't found any used querier yet
            (Some(used_time), None) => {
                if least_recently_used_domain.is_none() {
                    least_recently_used_domain = Some(domain.clone());
                    oldest_time = Some(used_time);
                }
            }
            // Used, and we have a candidate - compare times
            (Some(used_time), Some(current_oldest)) => {
                if used_time < current_oldest {
                    least_recently_used_domain = Some(domain.clone());
                    oldest_time = Some(used_time);
                }
            }
        }
    }

    least_recently_used_domain
}

// Mark a querier as available again
pub async fn mark_querier_available(domain_name: &str) {
    let mut map = QUERIER_MAP.write().await;
    if let Some(status) = map.get_mut(domain_name) {
        status.available = true;
        // Note: We don't reset last_used here as it's used for LRU selection
    }
}

/// The headers a query is forwarded to a querier with.
///
/// The caller's headers are sent as they are. They either name the user the
/// query is run for (`intra-cluster-userid`), or mark it as a service call
/// that is run for no user (`intra-cluster-service`); this function never
/// invents a user id, so the querier never has to guess which one it got.
///
/// A service call with no credential of its own, for the default tenant, is
/// sent with the querier's node token: that is the identity such a call has
/// always run under there. A named tenant's service call is not given it,
/// because the token belongs to the default tenant; it needs the tenant's
/// stored query credential, and is rejected by the querier without one.
///
/// Without caller headers at all (no cluster secret) the node token is used.
pub(crate) fn query_forward_headers(
    auth_token: Option<&HeaderMap>,
    querier_token: &str,
    tenant_id: &Option<String>,
) -> Result<reqwest::header::HeaderMap, HeaderBuildError> {
    let mut map = reqwest::header::HeaderMap::new();
    let Some(auth) = auth_token else {
        map.insert(
            reqwest::header::AUTHORIZATION,
            generated_text_reqwest_header_value(querier_token, "querier token")?,
        );
        return Ok(map);
    };
    for (key, value) in auth.iter() {
        if let Ok(name) = reqwest::header::HeaderName::from_bytes(key.as_str().as_bytes())
            && let Ok(val) = reqwest::header::HeaderValue::from_bytes(value.as_bytes())
        {
            map.insert(name, val);
        }
    }
    if map.contains_key(INTRA_CLUSTER_SERVICE_HEADER)
        && !map.contains_key(reqwest::header::AUTHORIZATION)
        && tenant_id.is_none()
    {
        map.insert(
            reqwest::header::AUTHORIZATION,
            generated_text_reqwest_header_value(querier_token, "querier token")?,
        );
    }
    Ok(map)
}

pub async fn send_query_request(
    auth_token: Option<HeaderMap>,
    query_request: &Query,
    tenant_id: &Option<String>,
) -> Result<(JsonValue, String), QueryError> {
    let querier = get_available_querier(tenant_id).await?;
    let domain_name = querier.domain_name.clone();

    // Perform the query request
    let fields = query_request.fields;
    let streaming = query_request.streaming;
    let send_null = query_request.send_null;
    let uri = format!(
        "{}api/v1/query?fields={fields}&streaming={streaming}&send_null={send_null}",
        querier.domain_name,
    );

    let body = match serde_json::to_string(&query_request) {
        Ok(body) => body,
        Err(err) => {
            mark_querier_available(&domain_name).await;
            return Err(QueryError::from(err));
        }
    };

    let map = match query_forward_headers(auth_token.as_ref(), querier.token(), tenant_id) {
        Ok(map) => map,
        Err(err) => {
            mark_querier_available(&domain_name).await;
            error!("failed to build the headers for a forwarded query");
            return Err(err.into());
        }
    };
    let res = match INTRA_CLUSTER_CLIENT
        .post(uri)
        .timeout(Duration::from_secs(300))
        .headers(map)
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
    {
        Ok(res) => res,
        Err(err) => {
            mark_querier_available(&domain_name).await;
            return Err(QueryError::from(err));
        }
    };

    // Mark querier as available immediately after the HTTP request completes
    mark_querier_available(&domain_name).await;

    let headers = res.headers();
    let total_time = match headers.get(TIME_ELAPSED_HEADER) {
        Some(v) => {
            let total_time = v.to_str().unwrap_or_default();
            total_time.to_string()
        }
        None => String::default(),
    };

    if res.status().is_success() {
        match res.text().await {
            Ok(text) => {
                let query_response: JsonValue = serde_json::from_str(&text)?;
                Ok((query_response, total_time))
            }
            Err(err) => {
                error!("Error parsing query response: {:?}", err);
                Err(QueryError::Anyhow(err.into()))
            }
        }
    } else {
        let err_text = res.text().await?;
        Err(QueryError::JsonParse(err_text))
    }
}

// Shared with the stats tests, which need the same retired node.
#[cfg(test)]
pub(crate) use standalone_isolation_tests::stale_live_ingestor;

#[cfg(test)]
mod standalone_isolation_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Stores an ingestor record like the one a distributed deployment leaves
    /// behind. Its address is a local listener that answers every request
    /// with `200 OK`, so the node passes a liveness check, and that counts
    /// the connections it receives.
    pub(crate) async fn stale_live_ingestor() -> (NodeMetadata, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let contacts = Arc::new(AtomicUsize::new(0));
        let counter = contacts.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut request = [0u8; 2048];
                    let received = socket.read(&mut request).await.unwrap_or(0);
                    if received > 0 {
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                            )
                            .await;
                    }
                    let _ = socket.shutdown().await;
                });
            }
        });

        let node = NodeMetadata {
            version: "v4".to_owned(),
            port: address.port().to_string(),
            domain_name: format!("http://{address}/"),
            bucket_name: "stale-bucket".to_owned(),
            token: "Basic c3RhbGU6c3RhbGU=".to_owned(),
            node_id: format!("stale{}", ulid::Ulid::new()).to_lowercase(),
            flight_port: address.port().to_string(),
            query_grpc_port: None,
            node_type: NodeType::Ingestor,
        };
        PARSEABLE.metastore.put_node_metadata(&node).await.unwrap();
        (node, contacts)
    }

    #[tokio::test]
    async fn standalone_ignores_stale_node_metadata_and_contacts_no_node() {
        crate::parseable::install_default_test_parseable();
        assert_eq!(PARSEABLE.options.mode, Mode::All);
        let (node, contacts) = stale_live_ingestor().await;

        // What a distributed node reading the same store would find.
        let stored = PARSEABLE
            .metastore
            .get_node_metadata(NodeType::Ingestor, &None)
            .await
            .unwrap();
        let listed = get_node_info::<NodeMetadata>(NodeType::Ingestor, &None).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let fanout = for_each_live_node(&None, move |_node| {
            let seen = seen.clone();
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok::<(), StreamError>(())
            }
        })
        .await;

        let _ = PARSEABLE
            .storage()
            .get_object_store()
            .delete_object(&node.file_path(), &None)
            .await;

        assert!(
            stored
                .iter()
                .filter_map(|bytes| serde_json::from_slice::<NodeMetadata>(bytes).ok())
                .any(|record| record.node_id == node.node_id),
            "the stale record must be in the store for this test to mean anything"
        );
        assert!(listed.unwrap().is_empty());
        assert!(fanout.is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(contacts.load(Ordering::SeqCst), 0);
    }
}

#[cfg(test)]
mod header_build_tests {
    use super::*;
    use actix_web::http::header::{HeaderName, HeaderValue};

    fn actix_headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.append(
                HeaderName::from_static(name),
                HeaderValue::from_static(value),
            );
        }
        map
    }

    #[test]
    fn stream_sync_drops_session_cookie_and_needs_node_token() {
        let (forwarded, needs_node_token) = stream_sync_headers(&actix_headers(&[
            ("cookie", "session=abc"),
            ("x-p-log-source", "json"),
        ]));
        assert!(forwarded.get(reqwest::header::COOKIE).is_none());
        assert_eq!(forwarded.get("x-p-log-source").unwrap(), "json");
        assert!(needs_node_token);
    }

    #[test]
    fn stream_sync_node_headers_add_token_only_without_credentials() {
        let (base, needs_node_token) = stream_sync_headers(&actix_headers(&[
            ("cookie", "session=abc"),
            (INTRA_CLUSTER_USERID, "alice"),
        ]));
        let headers =
            stream_sync_node_headers(&base, needs_node_token, "node", "Basic node").unwrap();
        assert_eq!(
            headers.get(reqwest::header::AUTHORIZATION).unwrap(),
            "Basic node"
        );
        assert_eq!(headers.get(INTRA_CLUSTER_USERID).unwrap(), "alice");

        let headers = stream_sync_node_headers(&base, false, "node", "Basic node").unwrap();
        assert!(headers.get(reqwest::header::AUTHORIZATION).is_none());
    }

    #[test]
    fn stream_sync_bad_node_token_is_a_sync_failure() {
        let err = stream_sync_node_headers(
            &reqwest::header::HeaderMap::new(),
            true,
            "node",
            "Basic josé",
        )
        .unwrap_err();
        assert!(matches!(err, StreamError::Custom { .. }));
        assert!(!err.to_string().contains("josé"));
        assert!(err.to_string().contains("ingestor node"));
    }

    #[test]
    fn stream_sync_node_token_is_only_for_the_default_tenant() {
        let tenant = Some("acme".to_string());
        assert!(check_stream_sync_tenant(true, "logs", &None).is_ok());
        assert!(check_stream_sync_tenant(false, "logs", &tenant).is_ok());
        assert!(matches!(
            check_stream_sync_tenant(true, "logs", &tenant),
            Err(StreamError::Custom { .. })
        ));
        let msg = check_stream_sync_tenant(true, "logs", &tenant)
            .unwrap_err()
            .to_string();
        assert!(msg.contains("logs") && msg.contains("acme"), "{msg}");
    }

    #[test]
    fn stream_sync_keeps_caller_credentials() {
        for credential in [
            ("authorization", "Basic dXNlcjpwYXNz"),
            ("x-api-key", "key"),
            (CLUSTER_SECRET_HEADER, "hash"),
        ] {
            let (forwarded, needs_node_token) =
                stream_sync_headers(&actix_headers(&[("cookie", "session=abc"), credential]));
            assert!(forwarded.get(reqwest::header::COOKIE).is_none());
            assert_eq!(forwarded.get(credential.0).unwrap(), credential.1);
            assert!(!needs_node_token, "{} is a credential", credential.0);
        }
    }

    #[test]
    fn node_header_failure_wins_over_earlier_network_failure() {
        for header_first in [false, true] {
            let network = RBACError::Network(
                reqwest::Client::new()
                    .get("invalid url")
                    .build()
                    .unwrap_err(),
            );
            let header = RBACError::HeaderBuild(HeaderBuildError::Internal("node token"));
            let results = if header_first {
                vec![Err(header), Err(network)]
            } else {
                vec![Err(network), Err(header)]
            };
            let error = collect_node_results(results).unwrap_err();
            assert!(matches!(error, RBACError::HeaderBuild(_)));
            assert_eq!(
                actix_web::ResponseError::status_code(&error),
                StatusCode::INTERNAL_SERVER_ERROR
            );
            assert_eq!(
                error.to_string(),
                "Failed to build internal request headers"
            );
        }
    }

    #[test]
    fn node_header_input_failure_preserves_400_through_role_wrapper() {
        let error = collect_node_results(vec![
            Err(RoleError::Anyhow(anyhow::anyhow!("node unavailable"))),
            Err(RoleError::HeaderBuild(HeaderBuildError::Input(
                crate::utils::header_parsing::ParseHeaderError::InvalidTenantId,
            ))),
        ])
        .unwrap_err();
        assert_eq!(
            actix_web::ResponseError::status_code(&error),
            StatusCode::BAD_REQUEST
        );
        assert!(matches!(error, RoleError::HeaderBuild(_)));
    }

    #[test]
    fn node_results_preserve_first_ordinary_error_and_success() {
        let error = collect_node_results(vec![
            Err(RBACError::Anyhow(anyhow::anyhow!("first node failed"))),
            Err(RBACError::UserDoesNotExist),
        ])
        .unwrap_err();
        assert!(matches!(error, RBACError::Anyhow(_)));
        assert_eq!(error.to_string(), "Error: first node failed");
        assert!(collect_node_results::<ObjectStorageError>([Ok(()), Ok(())]).is_ok());
    }

    #[test]
    fn fallback_intracluster_userid_uses_configured_username() {
        let userid = fallback_intracluster_userid(false, "admin").unwrap();
        assert_eq!(userid.unwrap(), "admin");
    }

    #[test]
    fn fallback_intracluster_userid_defers_to_existing_userid() {
        // an already-present user id wins, so the username is never encoded
        assert!(
            fallback_intracluster_userid(true, "josé")
                .unwrap()
                .is_none()
        );
        assert!(
            fallback_intracluster_userid(true, "ad\nmin")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn fallback_intracluster_userid_rejects_unreadable_username_as_internal() {
        for username in ["ad\nmin", "ad\rmin", "ad\u{7f}min", "josé", "用户"] {
            let err = fallback_intracluster_userid(false, username).unwrap_err();
            assert!(matches!(
                err,
                HeaderBuildError::Internal("configured username")
            ));
            assert!(!err.to_string().contains(username));
            assert_eq!(
                actix_web::ResponseError::status_code(&StreamError::from(err)),
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
            );
        }
    }
}

#[cfg(test)]
mod self_metrics_tests {
    use super::*;
    use crate::test_http::{TestServer, serve};

    /// A node address that closes every connection unanswered, which the
    /// scraper treats as a node that is not live. Any HTTP request to the
    /// node shows up in its connection count.
    async fn silent_node() -> TestServer {
        serve(|_| None).await
    }

    /// A node that is up: it answers the liveness check, the scrape and the
    /// `/about` request the HTTP path makes.
    async fn live_node(events_ingested: u64) -> TestServer {
        serve(move |path| {
            let body = match path.rsplit('/').next() {
                Some("liveness") => String::new(),
                Some("metrics") => format!(
                    "# TYPE parseable_events_ingested gauge\n\
                     parseable_events_ingested{{stream=\"s\",tenant_id=\"t\"}} {events_ingested}\n"
                ),
                Some("about") => {
                    r#"{"commit":"remote-commit","staging":"/remote/staging"}"#.to_owned()
                }
                _ => return Some((404, String::new())),
            };
            Some((200, body))
        })
        .await
    }

    fn querier(domain_name: &str, node_id: &str) -> NodeMetadata {
        NodeMetadata::new(
            "8000".to_owned(),
            domain_name.to_owned(),
            "bucket".to_owned(),
            "admin",
            "admin",
            node_id.to_owned(),
            "8002".to_owned(),
            None,
            NodeType::Querier,
        )
    }

    #[tokio::test]
    async fn own_metrics_come_from_the_registry_without_a_request_to_the_node() {
        crate::parseable::install_default_test_parseable();
        let node = silent_node().await;
        let address = node.base_url.clone();
        let own = querier(&address, "own-node-id");

        let metrics = fetch_node_group_metrics(vec![own.clone()], Some(&own))
            .await
            .unwrap();
        assert_eq!(node.connections(), 0);
        assert_eq!(metrics.len(), 1);
        let entry = metrics[0].to_json().unwrap();
        assert_eq!(entry["address"], address);
        assert_eq!(entry["node_type"], "querier");
        // What the node's `/about` reports, which the HTTP path asks it for.
        assert_eq!(entry["commit"], crate::about::current().commit_hash);
        assert_eq!(
            entry["staging"],
            PARSEABLE.options.staging_dir().display().to_string()
        );

        // The same entry is requested over HTTP when it is another process's:
        // on another node, or with no local node at all (standalone).
        for local in [Some(querier(&address, "another-node-id")), None] {
            let before = node.connections();
            let metrics = fetch_node_group_metrics(vec![own.clone()], local.as_ref())
                .await
                .unwrap();
            assert!(node.connections() > before);
            // It did not answer, so it is left out, as before.
            assert!(metrics.is_empty());
        }
    }

    // The lookup of the local node, and its use by the function the route
    // calls after listing the nodes. Without it the own entry would be
    // requested over HTTP again, and no other test would notice.
    #[tokio::test]
    async fn the_registered_local_node_is_read_locally_while_other_queriers_are_scraped() {
        crate::parseable::install_default_test_parseable();
        let own_address = silent_node().await;
        // What a query server registers at startup. Nothing else in the test
        // process sets it.
        let own = QUERIER_META
            .get_or_init(|| async { Arc::new(querier(&own_address.base_url, "own-node-id")) })
            .await
            .clone();
        assert_eq!(own.domain_name, own_address.base_url);
        assert_eq!(local_node().as_deref(), Some(&*own));

        let remote = live_node(41).await;
        let other = querier(&remote.base_url, "another-node-id");
        let metrics =
            fetch_listed_nodes_metrics(vec![], vec![(*own).clone(), other], vec![], vec![])
                .await
                .unwrap();

        assert_eq!(own_address.connections(), 0);
        assert!(remote.connections() > 0);
        let entries: HashMap<String, JsonValue> = metrics
            .iter()
            .map(|entry| {
                let entry = entry.to_json().unwrap();
                (entry["address"].as_str().unwrap().to_owned(), entry)
            })
            .collect();
        assert_eq!(entries.len(), 2);
        let own_entry = &entries[&own.domain_name];
        assert_eq!(own_entry["commit"], crate::about::current().commit_hash);
        let other_entry = &entries[&remote.base_url];
        assert_eq!(other_entry["commit"], "remote-commit");
        assert_eq!(other_entry["staging"], "/remote/staging");
        assert_eq!(other_entry["parseable_events_ingested"], 41.0);
    }

    #[test]
    fn a_node_is_local_only_if_id_type_and_address_all_match() {
        let own = querier("https://querier-0:8000/", "own-node-id");
        assert!(is_local_node(&own, Some(&own)));
        assert!(!is_local_node(&own, None));
        // Another querier, a stale entry for this address, a node that shares
        // this id at another address, and this id under another node type are
        // all other nodes.
        let other = querier("https://querier-1:8000/", "another-node-id");
        let stale = querier("https://querier-0:8000/", "previous-node-id");
        let same_id = querier("https://querier-9:8000/", "own-node-id");
        let mut ingestor = own.clone();
        ingestor.node_type = NodeType::Ingestor;
        for node in [&other, &stale, &same_id, &ingestor] {
            assert!(!is_local_node(node, Some(&own)));
        }
    }
}
