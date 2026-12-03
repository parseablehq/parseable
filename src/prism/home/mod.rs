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
use actix_web::http::StatusCode;
use actix_web::http::header::ContentType;
use itertools::Itertools;
use serde::Serialize;
use tracing::error;

use crate::{
    alerts::{ALERTS, AlertError},
    event::format::{LogSource, LogSourceEntry},
    handlers::{DatasetTag, TelemetryType, http::logstream::error::StreamError},
    metastore::MetastoreError,
    parseable::{DEFAULT_TENANT, PARSEABLE},
    rbac::{
        Users,
        map::{SessionKey, sessions, users},
        role::Action,
    },
    storage::{ObjectStorageError, ObjectStoreFormat, StreamType},
    users::{dashboards::DASHBOARDS, filters::FILTERS},
    utils::get_tenant_id_from_key,
};

struct StreamMetadata {
    stream: String,
    metadata: Vec<ObjectStoreFormat>,
    dataset_type: TelemetryType,
    time_partition: Option<String>,
    dataset_format: LogSource,
    ingestion: bool,
    tags: Vec<DatasetTag>,
    labels: Vec<String>,
}

type StreamMetadataResponse = Result<StreamMetadata, PrismHomeError>;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DataSet {
    title: String,
    dataset_type: TelemetryType,
    #[serde(skip_serializing_if = "Option::is_none")]
    time_partition: Option<String>,
    dataset_format: LogSource,
    ingestion: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    tags: Vec<DatasetTag>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    labels: Vec<String>,
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Checklist {
    pub data_ingested: bool,
    pub keystone_created: bool,
    pub alert_created: bool,
    pub user_added: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HomeResponse {
    pub datasets: Vec<DataSet>,
    pub checklist: Checklist,
}

#[derive(Debug, Serialize)]
pub enum ResourceType {
    Alert,
    Dashboard,
    Filter,
    DataSet,
}

#[derive(Debug, Serialize)]
pub struct Resource {
    id: String,
    name: String,
    resource_type: ResourceType,
}

#[derive(Debug, Serialize)]
pub struct HomeSearchResponse {
    resources: Vec<Resource>,
}

fn validate_active_session(key: &SessionKey) -> Result<(String, String), PrismHomeError> {
    let Some(identity) = Users.get_userid_from_session(key) else {
        return Err(PrismHomeError::Unauthorized(
            "Your session has expired or is no longer valid. Please re-authenticate to access this resource."
                .to_string(),
        ));
    };
    if sessions().is_session_expired(key) {
        return Err(PrismHomeError::Unauthorized(
            "Your session has expired or is no longer valid. Please re-authenticate to access this resource."
                .to_string(),
        ));
    }
    Ok(identity)
}

pub async fn generate_home_response(
    key: &SessionKey,
    include_internal: bool,
) -> Result<HomeResponse, PrismHomeError> {
    let _ = validate_active_session(key)?;
    let tenant_id = &get_tenant_id_from_key(key);
    // Execute these operations concurrently
    let all_streams = PARSEABLE.metastore.list_streams(tenant_id).await?;

    let stream_titles: Vec<String> = all_streams
        .iter()
        .filter(|logstream| {
            Users.authorize(key.clone(), Action::ListStream, Some(logstream), None)
                == crate::rbac::Response::Authorized
        })
        .cloned()
        .sorted()
        .collect_vec();

    // Process stream metadata concurrently
    let stream_metadata_futures = stream_titles
        .iter()
        .map(|stream| get_stream_metadata(stream.clone(), tenant_id));
    let stream_metadata_results: Vec<StreamMetadataResponse> =
        futures::future::join_all(stream_metadata_futures).await;

    let mut datasets = Vec::new();

    for result in stream_metadata_results {
        match result {
            Ok(sm) => {
                // Skip internal streams if the flag is false
                if !include_internal
                    && sm
                        .metadata
                        .iter()
                        .all(|m| m.stream_type == StreamType::Internal)
                {
                    continue;
                }

                datasets.push(DataSet {
                    title: sm.stream,
                    dataset_type: sm.dataset_type,
                    time_partition: sm.time_partition,
                    dataset_format: sm.dataset_format,
                    ingestion: sm.ingestion,
                    tags: sm.tags,
                    labels: sm.labels,
                });
            }
            Err(e) => {
                error!("Failed to process stream metadata: {:?}", e);
                // Continue with other streams instead of failing entirely
            }
        }
    }

    let data_ingested = datasets.iter().any(|dataset| dataset.ingestion);
    let user_count = users()
        .get(tenant_id.as_deref().unwrap_or(DEFAULT_TENANT))
        .map(|users| {
            users
                .values()
                .filter(|user| !user.protected && !user.is_api_key())
                .count()
        })
        .unwrap_or(0);
    let alert_created = {
        let guard = ALERTS.read().await;
        if let Some(alerts) = guard.as_ref() {
            !alerts
                .list_alerts_for_user(key.clone(), vec![])
                .await?
                .is_empty()
        } else {
            false
        }
    };

    Ok(HomeResponse {
        datasets,
        checklist: Checklist {
            data_ingested,
            keystone_created: false,
            alert_created,
            user_added: user_count > 1,
        },
    })
}

async fn get_stream_metadata(stream: String, tenant_id: &Option<String>) -> StreamMetadataResponse {
    let obs = PARSEABLE
        .metastore
        .get_all_stream_jsons(&stream, None, tenant_id, false)
        .await?;
    let mut stream_jsons = Vec::new();
    for ob in obs {
        let stream_metadata: ObjectStoreFormat = match serde_json::from_slice(&ob) {
            Ok(d) => d,
            Err(e) => {
                error!("Failed to parse stream metadata: {:?}", e);
                continue;
            }
        };
        stream_jsons.push(stream_metadata);
    }

    if stream_jsons.is_empty() {
        return Err(PrismHomeError::Anyhow(anyhow::Error::msg(
            "No stream metadata found",
        )));
    }

    let dataset_type = stream_jsons[0].telemetry_type;
    let time_partition = stream_jsons[0].time_partition.clone();
    let dataset_format = stream_jsons[0]
        .log_source
        .first()
        .cloned()
        .unwrap_or_else(LogSourceEntry::default)
        .log_source_format
        .clone();
    let ingested = stream_jsons
        .iter()
        .any(|s| s.stats.current_stats.events > 0);
    let dataset_tags = stream_jsons
        .iter()
        .flat_map(|s| s.dataset_tags.clone())
        .unique_by(|t| *t)
        .collect_vec();
    let dataset_labels = stream_jsons
        .iter()
        .flat_map(|s| s.dataset_labels.clone())
        .unique_by(|l| l.clone())
        .collect_vec();

    Ok(StreamMetadata {
        stream,
        metadata: stream_jsons,
        dataset_type,
        time_partition,
        dataset_format,
        ingestion: ingested,
        tags: dataset_tags,
        labels: dataset_labels,
    })
}

pub async fn generate_home_search_response(
    key: &SessionKey,
    query_value: &str,
) -> Result<HomeSearchResponse, PrismHomeError> {
    let mut resources = Vec::new();
    let tenant_id = &get_tenant_id_from_key(key);
    let (user_id, _) = validate_active_session(key)?;
    let (alert_titles, dashboard_titles, filter_titles, stream_titles) = tokio::join!(
        get_alert_titles(key, query_value),
        get_dashboard_titles(user_id, query_value, tenant_id),
        get_filter_titles(key, query_value),
        get_stream_titles(key, tenant_id)
    );

    let alerts = alert_titles?;
    resources.extend(alerts);
    let dashboards = dashboard_titles?;
    resources.extend(dashboards);
    let filters = filter_titles?;
    resources.extend(filters);
    let stream_titles = stream_titles?;

    for title in stream_titles {
        if title.to_lowercase().contains(query_value) {
            resources.push(Resource {
                id: title.clone(),
                name: title,
                resource_type: ResourceType::DataSet,
            });
        }
    }
    Ok(HomeSearchResponse { resources })
}

// Helper functions to split the work
async fn get_stream_titles(
    key: &SessionKey,
    tenant_id: &Option<String>,
) -> Result<Vec<String>, PrismHomeError> {
    let stream_titles: Vec<String> = PARSEABLE
        .metastore
        .list_streams(tenant_id)
        .await
        .map_err(|e| PrismHomeError::Anyhow(anyhow::Error::new(e)))?
        .into_iter()
        .filter(|logstream| {
            Users.authorize(key.clone(), Action::ListStream, Some(logstream), None)
                == crate::rbac::Response::Authorized
        })
        .sorted()
        .collect_vec();

    Ok(stream_titles)
}

async fn get_alert_titles(
    key: &SessionKey,
    query_value: &str,
) -> Result<Vec<Resource>, PrismHomeError> {
    let guard = ALERTS.read().await;
    let alerts = if let Some(alerts) = guard.as_ref() {
        alerts
    } else {
        return Err(PrismHomeError::AlertError(AlertError::CustomError(
            "No AlertManager set".into(),
        )));
    };
    let alerts = alerts
        .list_alerts_for_user(key.clone(), vec![])
        .await?
        .iter()
        .filter_map(|alert| {
            if alert.title.to_lowercase().contains(query_value)
                || alert.id.to_string().to_lowercase().contains(query_value)
            {
                Some(Resource {
                    id: alert.id.to_string(),
                    name: alert.title.clone(),
                    resource_type: ResourceType::Alert,
                })
            } else {
                None
            }
        })
        .collect_vec();

    Ok(alerts)
}

async fn get_dashboard_titles(
    user_id: String,
    query_value: &str,
    tenant_id: &Option<String>,
) -> Result<Vec<Resource>, PrismHomeError> {
    let user_id = Some(user_id);
    let dashboard_titles = DASHBOARDS
        .list_dashboards(0, tenant_id)
        .await
        .iter()
        .filter_map(|dashboard| {
            let dashboard_id = *dashboard.dashboard_id.as_ref().unwrap();
            let dashboard_id = dashboard_id.to_string();
            if dashboard.title.to_lowercase().contains(query_value)
                || dashboard_id.to_lowercase().contains(query_value)
                    && dashboard.author.eq(&user_id)
            {
                Some(Resource {
                    id: dashboard_id,
                    name: dashboard.title.clone(),
                    resource_type: ResourceType::Dashboard,
                })
            } else {
                None
            }
        })
        .collect_vec();

    Ok(dashboard_titles)
}

async fn get_filter_titles(
    key: &SessionKey,
    query_value: &str,
) -> Result<Vec<Resource>, PrismHomeError> {
    let filter_titles = FILTERS
        .list_filters(key)
        .await
        .iter()
        .filter_map(|filter| {
            let filter_id = filter.filter_id.as_ref().unwrap().clone();
            if filter.filter_name.to_lowercase().contains(query_value)
                || filter_id.to_lowercase().contains(query_value)
            {
                Some(Resource {
                    id: filter_id,
                    name: filter.filter_name.clone(),
                    resource_type: ResourceType::Filter,
                })
            } else {
                None
            }
        })
        .collect_vec();
    Ok(filter_titles)
}

#[derive(Debug, thiserror::Error)]
pub enum PrismHomeError {
    #[error("Error: {0}")]
    Anyhow(#[from] anyhow::Error),
    #[error("AlertError: {0}")]
    AlertError(#[from] AlertError),
    #[error("StreamError: {0}")]
    StreamError(#[from] StreamError),
    #[error("ObjectStorageError: {0}")]
    ObjectStorageError(#[from] ObjectStorageError),
    #[error("Invalid query parameter: {0}")]
    InvalidQueryParameter(String),
    #[error("Unauthorized: {0}")]
    Unauthorized(String),
    #[error(transparent)]
    MetastoreError(#[from] MetastoreError),
}

impl actix_web::ResponseError for PrismHomeError {
    fn status_code(&self) -> StatusCode {
        match self {
            PrismHomeError::Anyhow(_) => StatusCode::INTERNAL_SERVER_ERROR,
            PrismHomeError::AlertError(e) => e.status_code(),
            PrismHomeError::StreamError(e) => e.status_code(),
            PrismHomeError::ObjectStorageError(_) => StatusCode::INTERNAL_SERVER_ERROR,
            PrismHomeError::InvalidQueryParameter(_) => StatusCode::BAD_REQUEST,
            PrismHomeError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            PrismHomeError::MetastoreError(e) => e.status_code(),
        }
    }

    fn error_response(&self) -> actix_web::HttpResponse<actix_web::body::BoxBody> {
        match self {
            PrismHomeError::MetastoreError(e) => actix_web::HttpResponse::build(e.status_code())
                .insert_header(ContentType::json())
                .json(e.to_detail()),
            _ => actix_web::HttpResponse::build(self.status_code())
                .insert_header(ContentType::plaintext())
                .body(self.to_string()),
        }
    }
}

#[cfg(test)]
mod auth_tests {
    use actix_web::{App, ResponseError, http::StatusCode, test as actix_test, web};
    use base64::Engine;
    use chrono::{TimeDelta, Utc};
    use ulid::Ulid;

    use super::{PrismHomeError, generate_home_response, generate_home_search_response};
    use crate::handlers::http::{modal::server::Server, prism_base_path};
    use crate::rbac::map::{
        ROLES, Roles, SESSIONS, SessionKey, Sessions, USER_GROUPS, USERS, UserGroups,
        Users as UserMap, mut_sessions,
    };

    #[actix_web::test]
    async fn prism_home_routes_reject_unauthenticated_invalid_and_expired_sessions() {
        crate::parseable::install_default_test_parseable();
        USERS.get_or_init(|| parking_lot::RwLock::new(UserMap::default()));
        SESSIONS.get_or_init(|| parking_lot::RwLock::new(Sessions::default()));
        USER_GROUPS.get_or_init(|| parking_lot::RwLock::new(UserGroups::default()));
        ROLES.get_or_init(|| parking_lot::RwLock::new(Roles::default()));

        let app = actix_test::init_service(
            App::new().service(web::scope(&prism_base_path()).service(Server::get_prism_home())),
        )
        .await;

        // 1. Unauthenticated requests to /home and /home/search must return 401, never panic or 500.
        for uri in [
            "/api/prism/v1/home",
            "/api/prism/v1/home/search",
            "/api/prism/v1/home/search?key=logs",
        ] {
            let req = actix_test::TestRequest::get().uri(uri).to_request();
            let status = match actix_test::try_call_service(&app, req).await {
                Ok(resp) => resp.status(),
                Err(err) => err.as_response_error().status_code(),
            };
            assert_eq!(status, StatusCode::UNAUTHORIZED, "uri={uri}");
        }

        // 2. Invalid Basic credentials must return 401.
        let bad_basic = format!(
            "Basic {}",
            base64::prelude::BASE64_STANDARD.encode("nobody:wrong-password")
        );
        for uri in ["/api/prism/v1/home", "/api/prism/v1/home/search?key=logs"] {
            let req = actix_test::TestRequest::get()
                .uri(uri)
                .insert_header(("authorization", bad_basic.as_str()))
                .to_request();
            let status = match actix_test::try_call_service(&app, req).await {
                Ok(resp) => resp.status(),
                Err(err) => err.as_response_error().status_code(),
            };
            assert_eq!(status, StatusCode::UNAUTHORIZED, "bad basic uri={uri}");
        }

        // 3. Expired session cookie must return 401 (never succeed or panic).
        let expired_id = Ulid::new();
        let expired_key = SessionKey::SessionId(expired_id);
        {
            let mut guard = mut_sessions();
            guard.track_new(
                "expired-home-user".to_owned(),
                expired_key.clone(),
                Utc::now() - TimeDelta::seconds(5),
                Vec::new(),
                &None,
            );
        }
        let cookie_header = format!("session={expired_id}");
        for uri in ["/api/prism/v1/home", "/api/prism/v1/home/search?key=logs"] {
            let req = actix_test::TestRequest::get()
                .uri(uri)
                .insert_header(("cookie", cookie_header.as_str()))
                .to_request();
            let status = match actix_test::try_call_service(&app, req).await {
                Ok(resp) => resp.status(),
                Err(err) => err.as_response_error().status_code(),
            };
            assert_eq!(
                status,
                StatusCode::UNAUTHORIZED,
                "expired session uri={uri}"
            );
        }

        // 4. Direct helper calls with unknown or expired sessions return Unauthorized (401), never panic.
        let unknown_key = SessionKey::SessionId(Ulid::new());
        let search_err = generate_home_search_response(&unknown_key, "logs")
            .await
            .unwrap_err();
        assert!(matches!(search_err, PrismHomeError::Unauthorized(_)));
        assert_eq!(search_err.status_code(), StatusCode::UNAUTHORIZED);

        let home_err = generate_home_response(&expired_key, false)
            .await
            .unwrap_err();
        assert!(matches!(home_err, PrismHomeError::Unauthorized(_)));
        assert_eq!(home_err.status_code(), StatusCode::UNAUTHORIZED);
    }
}
