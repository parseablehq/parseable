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

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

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
use tracing::{error, info, warn};

use crate::option::Mode;
use crate::sync::shutdown_local_sync_flush_and_convert;
use crate::utils::get_tenant_id_from_request;
use crate::{parseable::PARSEABLE, storage::object_storage::sync_all_streams};

// Create a global lock-free flag to store shutdown signal status.
pub static SIGNAL_RECEIVED: AtomicBool = AtomicBool::new(false);

/// Maximum time allowed for in-flight HTTP requests to drain before forcing
/// the HTTP server to stop ahead of the final staging flush and upload.
pub const HTTP_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

pub fn is_shutting_down() -> bool {
    SIGNAL_RECEIVED.load(Ordering::Acquire)
}

pub fn mark_shutting_down() {
    SIGNAL_RECEIVED.store(true, Ordering::Release);
}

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
    if is_shutting_down() {
        // Return 503 Service Unavailable if the server is shutting down.
        Err(ErrorServiceUnavailable("Server is shutting down"))
    } else {
        // Continue processing the request if the server is not shutting down.
        next.call(req).await
    }
}

/// Flips readiness unhealthy, drains in-flight HTTP requests within
/// `drain_timeout` (forcing server stop if the drain budget is exceeded),
/// and only then runs `flush_and_sync`. This guarantees no HTTP request can
/// receive `200 OK` after the final staging flush begins.
pub async fn execute_graceful_shutdown<DrainFut, ForceStop, ForceStopFut, Flush, FlushFut>(
    drain_timeout: Duration,
    drain: DrainFut,
    on_drain_timeout: ForceStop,
    flush_and_sync: Flush,
) -> bool
where
    DrainFut: Future<Output = ()>,
    ForceStop: FnOnce() -> ForceStopFut,
    ForceStopFut: Future<Output = ()>,
    Flush: FnOnce() -> FlushFut,
    FlushFut: Future<Output = ()>,
{
    execute_graceful_shutdown_with_flag(
        &SIGNAL_RECEIVED,
        drain_timeout,
        drain,
        on_drain_timeout,
        flush_and_sync,
    )
    .await
}

async fn execute_graceful_shutdown_with_flag<DrainFut, ForceStop, ForceStopFut, Flush, FlushFut>(
    shutdown_flag: &AtomicBool,
    drain_timeout: Duration,
    drain: DrainFut,
    on_drain_timeout: ForceStop,
    flush_and_sync: Flush,
) -> bool
where
    DrainFut: Future<Output = ()>,
    ForceStop: FnOnce() -> ForceStopFut,
    ForceStopFut: Future<Output = ()>,
    Flush: FnOnce() -> FlushFut,
    FlushFut: Future<Output = ()>,
{
    shutdown_flag.store(true, Ordering::Release);

    let drained_cleanly = tokio::time::timeout(drain_timeout, drain).await.is_ok();
    if !drained_cleanly {
        warn!(
            timeout_secs = drain_timeout.as_secs_f64(),
            "HTTP graceful drain exceeded budget; forcing server stop before final flush"
        );
        on_drain_timeout().await;
    }

    flush_and_sync().await;
    drained_cleanly
}

/// Flushes local staging to Parquet and uploads to object storage after the
/// HTTP server has stopped accepting and serving requests.
pub async fn flush_and_sync_on_shutdown() {
    // Only ingestion-capable nodes own local data that needs flushing.
    if matches!(PARSEABLE.options.mode, Mode::Ingest | Mode::All) {
        perform_sync_operations().await;

        // This is to ensure that all stats data is synced before the server shuts down
        perform_sync_operations().await;
    }
}

// This function is called when the server is shutting down
pub async fn shutdown() {
    mark_shutting_down();
    flush_and_sync_on_shutdown().await;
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
    if is_shutting_down() {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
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

    #[actix_web::test]
    async fn graceful_shutdown_drains_inflight_http_before_final_flush_and_flips_readiness() {
        use actix_web::{App, HttpServer, middleware::from_fn, web};
        use std::sync::{Arc, Mutex};
        use tokio::sync::{Notify, oneshot};

        let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let req_entered = Arc::new(Notify::new());
        let release_req = Arc::new(Notify::new());
        let shutdown_flag = Arc::new(AtomicBool::new(false));

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let entered_clone = Arc::clone(&req_entered);
        let release_clone = Arc::clone(&release_req);
        let events_handler = Arc::clone(&events);
        let flag_middleware = Arc::clone(&shutdown_flag);

        let srv = HttpServer::new(move || {
            let entered = Arc::clone(&entered_clone);
            let release = Arc::clone(&release_clone);
            let events_h = Arc::clone(&events_handler);
            let flag = Arc::clone(&flag_middleware);
            App::new()
                .wrap(from_fn(move |req: ServiceRequest, next: Next<_>| {
                    let flag = Arc::clone(&flag);
                    async move {
                        if flag.load(Ordering::Acquire) {
                            Err(ErrorServiceUnavailable("Server is shutting down"))
                        } else {
                            next.call(req).await
                        }
                    }
                }))
                .route(
                    "/ingest",
                    web::get().to(move || {
                        let entered = Arc::clone(&entered);
                        let release = Arc::clone(&release);
                        let events_h = Arc::clone(&events_h);
                        async move {
                            entered.notify_one();
                            release.notified().await;
                            events_h.lock().unwrap().push("inflight_completed");
                            HttpResponse::Ok().finish()
                        }
                    }),
                )
        })
        .disable_signals()
        .workers(1)
        .shutdown_timeout(5)
        .listen(listener)
        .unwrap()
        .run();

        let srv_handle = srv.handle();
        let server_task = tokio::spawn(srv);

        let client = reqwest::Client::builder()
            .pool_max_idle_per_host(0)
            .build()
            .unwrap();
        let inflight = tokio::spawn({
            let client = client.clone();
            async move {
                client
                    .get(format!("http://{addr}/ingest"))
                    .header(reqwest::header::CONNECTION, "close")
                    .send()
                    .await
                    .unwrap()
                    .status()
            }
        });

        // Wait until the slow request is actively in-flight inside the handler.
        req_entered.notified().await;

        let (flush_started_tx, mut flush_started_rx) = oneshot::channel();
        let events_flush = Arc::clone(&events);
        let flag_shutdown = Arc::clone(&shutdown_flag);
        let force_handle = srv_handle.clone();
        let shutdown_task = tokio::spawn(async move {
            execute_graceful_shutdown_with_flag(
                &flag_shutdown,
                Duration::from_secs(5),
                srv_handle.stop(true),
                move || async move {
                    force_handle.stop(false).await;
                },
                || async move {
                    events_flush.lock().unwrap().push("final_flush");
                    let _ = flush_started_tx.send(());
                },
            )
            .await
        });

        // Wait for shutdown flag to flip unhealthy immediately.
        tokio::time::timeout(Duration::from_secs(2), async {
            while !shutdown_flag.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("shutdown flag must flip immediately");

        // Final flush must NOT start while the in-flight request is still running.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            flush_started_rx.try_recv().is_err(),
            "final flush started before in-flight HTTP request drained"
        );

        // Release the in-flight request; it should complete with 200 OK before final flush runs.
        release_req.notify_one();
        assert_eq!(inflight.await.unwrap(), reqwest::StatusCode::OK);
        assert!(shutdown_task.await.unwrap());
        server_task.await.unwrap().unwrap();

        // In-flight completion MUST strictly precede final flush.
        assert_eq!(
            *events.lock().unwrap(),
            vec!["inflight_completed", "final_flush"]
        );

        // No request can receive 200 OK after final flush.
        let post_flush = client.get(format!("http://{addr}/ingest")).send().await;
        assert!(
            post_flush.is_err()
                || post_flush.unwrap().status() == reqwest::StatusCode::SERVICE_UNAVAILABLE,
            "request after final flush must not succeed"
        );
    }

    #[tokio::test]
    async fn graceful_shutdown_enforces_bounded_drain_budget_and_still_flushes() {
        use std::sync::{Arc, Mutex};

        let flag = AtomicBool::new(false);
        let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let e1 = Arc::clone(&events);
        let e2 = Arc::clone(&events);

        let drained_cleanly = execute_graceful_shutdown_with_flag(
            &flag,
            Duration::from_millis(30),
            std::future::pending::<()>(),
            move || async move {
                e1.lock().unwrap().push("forced_stop");
            },
            move || async move {
                e2.lock().unwrap().push("final_flush");
            },
        )
        .await;

        assert!(flag.load(Ordering::Acquire));
        assert!(!drained_cleanly);
        assert_eq!(*events.lock().unwrap(), vec!["forced_stop", "final_flush"]);
    }
}
