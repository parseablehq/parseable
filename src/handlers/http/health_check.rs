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

use std::sync::atomic::{AtomicBool, Ordering};

use actix_web::HttpRequest;
use actix_web::http::StatusCode;
use actix_web::{
    HttpResponse,
    body::MessageBody,
    dev::{ServiceRequest, ServiceResponse},
    error::Error,
    error::ErrorServiceUnavailable,
    middleware::Next,
};
use tokio::task::JoinSet;
use tracing::{error, info};

use crate::option::Mode;
use crate::sync::shutdown_local_sync_flush_and_convert;
use crate::utils::get_tenant_id_from_request;
use crate::{parseable::PARSEABLE, storage::object_storage::sync_all_streams};

// Create a global lock-free flag to store shutdown signal status.
pub static SIGNAL_RECEIVED: AtomicBool = AtomicBool::new(false);

pub async fn liveness() -> HttpResponse {
    HttpResponse::new(liveness_internal())
}

pub fn liveness_internal() -> StatusCode {
    StatusCode::OK
}

pub async fn check_shutdown_middleware(
    req: ServiceRequest,
    next: Next<impl MessageBody>,
) -> Result<ServiceResponse<impl MessageBody>, Error> {
    // Lock-free check of the shutdown flag on every incoming HTTP request.
    if SIGNAL_RECEIVED.load(Ordering::Acquire) {
        // Return 503 Service Unavailable if the server is shutting down.
        Err(ErrorServiceUnavailable("Server is shutting down"))
    } else {
        // Continue processing the request if the server is not shutting down.
        next.call(req).await
    }
}

// This function is called when the server is shutting down
pub async fn shutdown() {
    // Set shutdown flag to true
    set_shutdown_flag();

    //sleep for 5 secs to allow any ongoing requests to finish
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;

    // Only ingestion-capable nodes own local data that needs flushing.
    if matches!(PARSEABLE.options.mode, Mode::Ingest | Mode::All) {
        perform_sync_operations().await;

        // This is to ensure that all stats data is synced before the server shuts down
        perform_sync_operations().await;
    }
}

fn set_shutdown_flag() {
    SIGNAL_RECEIVED.store(true, Ordering::Release);
}

async fn perform_sync_operations() {
    // Perform local sync
    perform_local_sync().await;
    // Perform object store sync
    perform_object_store_sync().await;
}

async fn perform_local_sync() {
    shutdown_local_sync_flush_and_convert().await;
}

async fn perform_object_store_sync() {
    // Sync object store
    let mut object_store_joinset = JoinSet::new();
    sync_all_streams(&mut object_store_joinset);

    while let Some(res) = object_store_joinset.join_next().await {
        match res {
            Ok(Ok(_)) => info!("Successfully synced all data to S3."),
            Ok(Err(err)) => error!("Failed to sync local data with object store. {err:?}"),
            Err(err) => error!("Failed to join async task: {err}"),
        }
    }
}

pub async fn readiness(req: HttpRequest) -> HttpResponse {
    let tenant_id = match get_tenant_id_from_request(&req) {
        Ok(tenant_id) => tenant_id,
        Err(error) => return HttpResponse::BadRequest().body(error.to_string()),
    };
    HttpResponse::new(readiness_internal(&tenant_id).await)
}

pub async fn readiness_internal(tenant_id: &Option<String>) -> StatusCode {
    // Check the object store connection
    if PARSEABLE.metastore.check_health(tenant_id).await.is_ok() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

#[cfg(test)]
mod header_error_tests {
    use actix_web::{http::header::HeaderValue, test::TestRequest};

    use super::*;
    use crate::handlers::TENANT_ID;

    #[actix_web::test]
    async fn readiness_rejects_malformed_tenant_with_400() {
        let req = TestRequest::default()
            .insert_header((
                TENANT_ID,
                HeaderValue::from_bytes(b"t\xff").expect("obs-text is a valid header value"),
            ))
            .to_http_request();
        assert_eq!(readiness(req).await.status(), StatusCode::BAD_REQUEST);
    }
}
