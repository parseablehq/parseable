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

use std::fs;

use actix_web::http::StatusCode;
use actix_web::{
    HttpRequest, Responder,
    web::{Json, Path},
};
use bytes::Bytes;
use tracing::warn;

use crate::option::Mode;
use crate::{
    catalog::{remove_manifest_from_snapshot, validate_retention_date},
    handlers::http::logstream::error::StreamError,
    parseable::{PARSEABLE, StreamNotFound},
    stats,
    utils::get_tenant_id_from_request,
};

pub async fn retention_cleanup(
    req: HttpRequest,
    stream_name: Path<String>,
    Json(date_list): Json<Vec<String>>,
) -> Result<impl Responder, StreamError> {
    for date in &date_list {
        if let Err(msg) = validate_retention_date(date) {
            return Err(StreamError::Custom {
                msg,
                status: StatusCode::BAD_REQUEST,
            });
        }
    }
    let stream_name = stream_name.into_inner();
    let storage = PARSEABLE.storage().get_object_store();
    let tenant_id = get_tenant_id_from_request(&req)?;
    // if the stream not found in memory map,
    //check if it exists in the storage
    //create stream and schema from storage
    if !PARSEABLE.streams.contains(&stream_name, &tenant_id)
        && !PARSEABLE
            .create_stream_and_schema_from_storage(&stream_name, &tenant_id)
            .await
            .unwrap_or(false)
    {
        return Err(StreamNotFound(stream_name.clone()).into());
    }

    if let Err(err) =
        remove_manifest_from_snapshot(&storage, &stream_name, date_list, &tenant_id).await
    {
        return Err(StreamError::Custom {
            msg: format!(
                "failed to update snapshot during retention cleanup for stream {}: {}",
                stream_name, err
            ),
            status: StatusCode::INTERNAL_SERVER_ERROR,
        });
    }

    Ok(actix_web::HttpResponse::NoContent().finish())
}

pub async fn delete(
    req: HttpRequest,
    stream_name: Path<String>,
) -> Result<impl Responder, StreamError> {
    let stream_name = stream_name.into_inner();
    let tenant_id = get_tenant_id_from_request(&req)?;
    // Delete from staging
    let stream_dir = PARSEABLE.get_stream(&stream_name, &tenant_id)?;

    // delete staging only for ingest server or standalone server
    // else skip
    if (PARSEABLE.options.mode == Mode::Ingest || PARSEABLE.options.mode == Mode::All)
        && let Err(err) = fs::remove_dir_all(&stream_dir.data_path)
    {
        warn!(
            "failed to delete local data for stream {} with error {err}. Clean {} manually",
            stream_name,
            stream_dir.data_path.to_string_lossy()
        )
    }

    // Delete from memory
    PARSEABLE.streams.delete(&stream_name, &tenant_id);
    stats::delete_stats(&stream_name, "json", &tenant_id)
        .unwrap_or_else(|e| warn!("failed to delete stats for stream {}: {:?}", stream_name, e));

    Ok((format!("log stream {stream_name} deleted"), StatusCode::OK))
}

pub async fn put_stream(
    req: HttpRequest,
    stream_name: Path<String>,
    body: Bytes,
) -> Result<impl Responder, StreamError> {
    let stream_name = stream_name.into_inner();
    let tenant_id = get_tenant_id_from_request(&req)?;
    PARSEABLE
        .create_update_stream(req.headers(), &body, &stream_name, &tenant_id)
        .await?;

    Ok(("Log stream created", StatusCode::OK))
}

#[cfg(test)]
mod tests {
    use actix_web::{App, http::StatusCode, test as actix_test, web};

    use super::retention_cleanup;
    use crate::handlers::http::cluster::build_retention_cleanup_headers;
    use crate::handlers::http::middleware::{
        CLUSTER_SECRET_HEADER, INTRA_CLUSTER_SERVICE_CALL, INTRA_CLUSTER_SERVICE_HEADER,
        INTRA_CLUSTER_TENANT_HEADER,
    };
    use crate::parseable::DEFAULT_TENANT;

    #[actix_web::test]
    async fn retention_cleanup_rejects_empty_and_malformed_dates_with_400() {
        crate::parseable::install_default_test_parseable();
        let app = actix_test::init_service(App::new().route(
            "/api/v1/logstream/{logstream}/retention/cleanup",
            web::post().to(retention_cleanup),
        ))
        .await;

        for payload in [
            serde_json::json!([""]),
            serde_json::json!(["2025-01-15", ""]),
            serde_json::json!(["date=2025-01-15"]),
            serde_json::json!(["2025-02-30"]),
            serde_json::json!(["2025"]),
        ] {
            let req = actix_test::TestRequest::post()
                .uri("/api/v1/logstream/app/retention/cleanup")
                .set_json(&payload)
                .to_request();
            let status = match actix_test::try_call_service(&app, req).await {
                Ok(resp) => resp.status(),
                Err(err) => err.as_response_error().status_code(),
            };
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "payload={payload} must be rejected with 400"
            );
        }
    }

    #[test]
    fn retention_cleanup_headers_include_intra_cluster_service_headers_when_secret_configured() {
        let headers =
            build_retention_cleanup_headers("Basic dXNlcjpwYXNz", Some("$argon2id$hash")).unwrap();
        assert_eq!(
            headers
                .get(CLUSTER_SECRET_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("$argon2id$hash")
        );
        assert_eq!(
            headers
                .get(INTRA_CLUSTER_TENANT_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some(DEFAULT_TENANT)
        );
        assert_eq!(
            headers
                .get(INTRA_CLUSTER_SERVICE_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some(INTRA_CLUSTER_SERVICE_CALL)
        );
        assert_eq!(
            headers
                .get(reqwest::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok()),
            Some("Basic dXNlcjpwYXNz")
        );

        let no_secret = build_retention_cleanup_headers("Basic dXNlcjpwYXNz", None).unwrap();
        assert!(no_secret.get(CLUSTER_SECRET_HEADER).is_none());
        assert!(no_secret.get(INTRA_CLUSTER_SERVICE_HEADER).is_none());
    }

    #[actix_web::test]
    async fn retention_cleanup_route_requires_intra_cluster_headers() {
        use argon2::{
            Argon2,
            password_hash::{PasswordHasher, SaltString},
        };
        use chrono::{TimeDelta, Utc};
        use ulid::Ulid;

        use crate::handlers::http::{
            base_path, middleware::CLUSTER_SECRET, modal::ingest_server::IngestServer,
        };
        use crate::rbac::map::{
            ROLES, Roles, SESSIONS, SessionKey, Sessions, USER_GROUPS, USERS, UserGroups,
            Users as UserMap, mut_sessions,
        };
        use crate::rbac::role::{RoleBuilder, model::DefaultPrivilege};

        crate::parseable::install_default_test_parseable();
        USERS.get_or_init(|| parking_lot::RwLock::new(UserMap::default()));
        SESSIONS.get_or_init(|| parking_lot::RwLock::new(Sessions::default()));
        USER_GROUPS.get_or_init(|| parking_lot::RwLock::new(UserGroups::default()));
        ROLES.get_or_init(|| parking_lot::RwLock::new(Roles::default()));

        let (_, secret_hash) = CLUSTER_SECRET.get_or_init(|| {
            let secret = "retention-cleanup-test-secret";
            let salt = SaltString::encode_b64(b"retention-cleanup-salt").unwrap();
            let hash = Argon2::default()
                .hash_password(secret.as_bytes(), &salt)
                .unwrap()
                .to_string();
            (secret.to_owned(), hash)
        });

        let session_id = Ulid::new();
        mut_sessions().track_new(
            "retention-admin".to_owned(),
            SessionKey::SessionId(session_id),
            Utc::now() + TimeDelta::minutes(5),
            RoleBuilder::from(&DefaultPrivilege::Admin).build(),
            &None,
        );
        let cookie = format!("session={session_id}");

        let app = actix_test::init_service(
            App::new().service(web::scope(&base_path()).service(IngestServer::logstream_api())),
        )
        .await;

        // Without intra-cluster headers, even an Admin session must be rejected with 401.
        let unguarded_req = actix_test::TestRequest::post()
            .uri("/api/v1/logstream/app/retention/cleanup")
            .insert_header(("cookie", cookie.as_str()))
            .set_json(serde_json::json!(["2025-01-15"]))
            .to_request();
        let status = match actix_test::try_call_service(&app, unguarded_req).await {
            Ok(resp) => resp.status(),
            Err(err) => err.as_response_error().status_code(),
        };
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        // With valid intra-cluster service headers + Admin session, the request passes
        // middleware and hits strict date validation (returning 400 on [""]).
        let req = actix_test::TestRequest::post()
            .uri("/api/v1/logstream/app/retention/cleanup")
            .insert_header(("cookie", cookie.as_str()))
            .insert_header((CLUSTER_SECRET_HEADER, secret_hash.as_str()))
            .insert_header((INTRA_CLUSTER_TENANT_HEADER, DEFAULT_TENANT))
            .insert_header((INTRA_CLUSTER_SERVICE_HEADER, INTRA_CLUSTER_SERVICE_CALL))
            .set_json(serde_json::json!([""]))
            .to_request();
        let status = match actix_test::try_call_service(&app, req).await {
            Ok(resp) => resp.status(),
            Err(err) => err.as_response_error().status_code(),
        };
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
}
