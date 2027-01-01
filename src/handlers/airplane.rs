/*
 * Parseable Server (C) 2022 - 2027 Parseable, Inc.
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

use arrow_flight::PollInfo;
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_schema::ArrowError;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;
use tonic::codec::CompressionEncoding;
use tonic::metadata::MetadataMap;
use tower_http::cors::CorsLayer;
use tracing::{error, info};

use futures_util::{Future, TryFutureExt};

use tonic::transport::{Identity, Server, ServerTlsConfig};
use tonic_web::GrpcWebLayer;

use crate::handlers::http::query::into_query;
use crate::metrics::QUERY_EXECUTE_TIME;
use crate::parseable::{DEFAULT_TENANT, PARSEABLE};
use crate::query::{QUERY_SESSION, QueryAdmissionGuard, execute, resolve_stream_names};
use crate::rbac::map::SessionKey;
use crate::utils::arrow::flight::{DoGetStream, get_query_from_ticket, into_flight_data};
use crate::utils::time::TimeRange;
use crate::utils::{get_tenant_id_from_key, user_auth_for_datasets};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PutResult, SchemaAsIpc, SchemaResult, Ticket,
    flight_service_server::FlightService,
};
use arrow_ipc::writer::IpcWriteOptions;
use futures::{Stream, stream};
use tonic::{Request, Response, Status, Streaming};

use crate::handlers::SESSION_COOKIE_NAME;
use crate::rbac;
use crate::rbac::Users;
use crate::rbac::policy::mandatory_filters_for_session;
use cookie::Cookie;
use http_auth_basic::Credentials;

#[derive(Clone, Debug)]
pub struct AirServiceImpl {}

struct AdmissionGuardedFlightStream<S> {
    inner: S,
    _query_admission: Arc<QueryAdmissionGuard>,
}

impl<S: Stream + Unpin> Stream for AdmissionGuardedFlightStream<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

#[tonic::async_trait]
impl FlightService for AirServiceImpl {
    type HandshakeStream = stream::BoxStream<'static, Result<HandshakeResponse, Status>>;
    type ListFlightsStream = stream::BoxStream<'static, Result<FlightInfo, Status>>;
    type DoGetStream = stream::BoxStream<'static, Result<FlightData, Status>>;
    type DoPutStream = stream::BoxStream<'static, Result<PutResult, Status>>;
    type DoActionStream = stream::BoxStream<'static, Result<arrow_flight::Result, Status>>;
    type ListActionsStream = stream::BoxStream<'static, Result<ActionType, Status>>;
    type DoExchangeStream = stream::BoxStream<'static, Result<FlightData, Status>>;

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented(
            "handshake is disabled in favour of direct authentication and authorization",
        ))
    }

    /// list_flights is an operation that allows a client
    /// to query a Flight server for information
    /// about available datasets or "flights" that the server can provide.
    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("Implement list_flights"))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("Implement poll_flight_info"))
    }

    async fn get_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented("Implement get_flight_info"))
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        let key = extract_session_key(request.metadata())
            .map_err(|e| Status::unauthenticated(e.to_string()))?;
        let table_name = request
            .into_inner()
            .path
            .into_iter()
            .next()
            .ok_or_else(|| Status::invalid_argument("Flight descriptor path must not be empty"))?;

        match Users.authorize(
            key.clone(),
            rbac::role::Action::GetSchema,
            Some(&table_name),
            None,
        ) {
            rbac::Response::Authorized => (),
            rbac::Response::UnAuthorized => {
                return Err(Status::permission_denied(
                    "user is not authorized to access this resource",
                ));
            }
            rbac::Response::ReloadRequired => {
                return Err(Status::unauthenticated("reload required"));
            }
            rbac::Response::Suspended(_) => return Err(Status::permission_denied("Suspended")),
        }
        let session_tenant_id = get_tenant_id_from_key(&key);
        let tenant_id = if PARSEABLE.options.is_multi_tenant() {
            session_tenant_id.clone()
        } else {
            None
        };

        let schema = PARSEABLE
            .get_stream(&table_name, &tenant_id)
            .map_err(|err| Status::failed_precondition(err.to_string()))?
            .get_schema();

        let options = IpcWriteOptions::default();
        let schema_result = SchemaAsIpc::new(&schema, &options)
            .try_into()
            .map_err(|err: ArrowError| Status::internal(err.to_string()))?;

        Ok(Response::new(schema_result))
    }

    async fn do_get(&self, req: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        let key = extract_session_key(req.metadata())
            .map_err(|e| Status::unauthenticated(e.to_string()))?;

        match Users.authorize(key.clone(), rbac::role::Action::Query, None, None) {
            rbac::Response::Authorized => (),
            rbac::Response::UnAuthorized => {
                return Err(Status::permission_denied(
                    "user is not authorized to access this resource",
                ));
            }
            rbac::Response::ReloadRequired => {
                return Err(Status::unauthenticated("reload required"));
            }
            rbac::Response::Suspended(_) => return Err(Status::permission_denied("Suspended")),
        }
        let session_tenant_id = get_tenant_id_from_key(&key);
        let tenant_id = if PARSEABLE.options.is_multi_tenant() {
            session_tenant_id.clone()
        } else {
            None
        };

        let ticket =
            get_query_from_ticket(&req).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let streams = resolve_stream_names(&ticket.query).map_err(|e| {
            error!("Failed to extract table names from SQL: {}", e);
            Status::invalid_argument("Invalid SQL query syntax")
        })?;
        info!("query requested to airplane: {:?}", ticket);

        // get the query session_state
        let mut session_state = QUERY_SESSION.get_ctx().state();
        session_state
            .config_mut()
            .options_mut()
            .catalog
            .default_schema = tenant_id.as_deref().unwrap_or("public").to_owned();

        let time_range = TimeRange::parse_human_time(&ticket.start_time, &ticket.end_time)
            .map_err(|e| Status::internal(e.to_string()))?;
        // create a visitor to extract the table name

        let stream_name = streams
            .first()
            .ok_or_else(|| Status::aborted("Malformed SQL Provided, Table Name Not Found"))?
            .to_owned();

        let permissions = Users.get_permissions(&key);
        user_auth_for_datasets(&permissions, &streams, &tenant_id)
            .await
            .map_err(|_| {
                Status::permission_denied("User Does not have permission to access this")
            })?;
        let mandatory_filters = mandatory_filters_for_session(&key, &session_tenant_id, &streams)
            .map_err(Status::permission_denied)?;

        // map payload to query
        let query = into_query(&ticket, &session_state, time_range, mandatory_filters)
            .await
            .map_err(|_| Status::internal("Failed to parse query"))?;
        let time = Instant::now();

        let (records, _, query_admission) = execute(query, false, &tenant_id)
            .await
            .map_err(|err| Status::internal(err.to_string()))?;

        let records = match records {
            actix_web::Either::Left(rbs) => rbs,
            actix_web::Either::Right(_) => {
                return Err(Status::failed_precondition(
                    "Expected batch results, got stream",
                ));
            }
        };

        /*
        * INFO: No returning the schema with the data.
        * kept it in case it needs to be sent in the future.

        let schemas = results
            .iter()
            .map(|batch| batch.schema())
            .map(|s| s.as_ref().clone())
            .collect::<Vec<_>>();
        let schema = Schema::try_merge(schemas).map_err(|err| Status::internal(err.to_string()))?;
         */
        // Taxi out airplane
        query_admission.stop_memory_pressure_monitor();
        let out = into_flight_data(records).map(|response| {
            response.map(|stream| {
                Box::pin(AdmissionGuardedFlightStream {
                    inner: stream,
                    _query_admission: query_admission,
                }) as DoGetStream
            })
        });

        let time = time.elapsed().as_secs_f64();
        QUERY_EXECUTE_TIME
            .with_label_values(&[
                &format!("flight-query-{stream_name}"),
                session_tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
            ])
            .observe(time);

        // Airplane takes off 🛫
        out.map_err(|e| *e)
    }

    async fn do_put(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        Err(Status::unimplemented(
            "do_put not implemented because we are only using flight for querying",
        ))
    }

    async fn do_action(
        &self,
        _request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented(
            "do_action not implemented because we are only using flight for querying",
        ))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        Err(Status::unimplemented(
            "list_actions not implemented because we are only using flight for querying",
        ))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented(
            "do_exchange not implemented because we are only using flight for querying",
        ))
    }
}

pub fn server() -> impl Future<Output = Result<(), Box<dyn std::error::Error + Send>>> + Send {
    let mut addr: SocketAddr = PARSEABLE
        .options
        .address
        .parse()
        .unwrap_or_else(|err| panic!("{}, failed to parse `{}` as a socket address. Please set the environment variable `P_ADDR` to `<ip address>:<port>` without the scheme (e.g., 192.168.1.1:8000). Please refer to the documentation: https://logg.ing/env for more details.", PARSEABLE.options.address, err));
    addr.set_port(PARSEABLE.options.flight_port);

    let service = AirServiceImpl {};

    let svc = FlightServiceServer::new(service)
        .max_encoding_message_size(usize::MAX)
        .max_decoding_message_size(usize::MAX)
        .send_compressed(CompressionEncoding::Zstd)
        .accept_compressed(CompressionEncoding::Zstd);

    let cors = cross_origin_config();

    let identity = match (
        &PARSEABLE.options.tls_cert_path,
        &PARSEABLE.options.tls_key_path,
    ) {
        (Some(cert), Some(key)) => {
            match (std::fs::read_to_string(cert), std::fs::read_to_string(key)) {
                (Ok(cert_file), Ok(key_file)) => {
                    let identity = Identity::from_pem(cert_file, key_file);
                    Some(identity)
                }
                _ => None,
            }
        }
        (_, _) => None,
    };

    let config = identity.map(|id| ServerTlsConfig::new().identity(id));

    // rust is treating closures as different types
    let err_map_fn = move |err| {
        tracing::error!("Unable to start Flight Server on addr- {:?}", addr);
        Box::new(err) as Box<dyn std::error::Error + Send>
    };

    // match on config to decide if we want to use tls or not
    match config {
        Some(config) => {
            let server = match Server::builder().tls_config(config) {
                Ok(server) => server,
                Err(_) => Server::builder(),
            };

            server
                .initial_stream_window_size(16 * 1024 * 1024)
                .initial_connection_window_size(32 * 1024 * 1024)
                .http2_adaptive_window(Some(true))
                .accept_http1(true)
                .layer(cors)
                .layer(GrpcWebLayer::new())
                .add_service(svc)
                .serve(addr)
                .map_err(err_map_fn)
        }
        None => Server::builder()
            .initial_stream_window_size(16 * 1024 * 1024)
            .initial_connection_window_size(32 * 1024 * 1024)
            .http2_adaptive_window(Some(true))
            .accept_http1(true)
            .layer(cors)
            .layer(GrpcWebLayer::new())
            .add_service(svc)
            .serve(addr)
            .map_err(err_map_fn),
    }
}

#[inline(always)]
pub fn cross_origin_config() -> CorsLayer {
    CorsLayer::very_permissive().allow_credentials(true)
}

pub fn extract_session_key(headers: &MetadataMap) -> Result<SessionKey, Box<Status>> {
    // Extract username and password from the request using basic auth extractor.
    let basic = extract_basic_auth(headers).map(|creds| SessionKey::BasicAuth {
        username: creds.user_id,
        password: creds.password,
    });

    if let Some(basic) = basic {
        return Ok(basic);
    }

    let session = extract_cookie(headers)
        .map(|cookie| ulid::Ulid::from_string(cookie.value()))
        .transpose()
        .map_err(|_| Status::invalid_argument("Cookie is tampered with or invalid"))?;

    if let Some(session) = session {
        return Ok(SessionKey::SessionId(session));
    }

    Err(Box::new(Status::unauthenticated(
        "No authentication method supplied",
    )))
}

fn extract_basic_auth(header: &MetadataMap) -> Option<Credentials> {
    header
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Credentials::from_header(value.to_string()).ok())
}

fn extract_cookie(header: &MetadataMap) -> Option<Cookie<'_>> {
    // extract the cookie from the request
    let cookies = header.get_all("cookie");
    let cookies: Vec<_> = cookies
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(Cookie::split_parse)
        .map(|value| value.expect("cookie is parseable"))
        .collect();

    cookies
        .into_iter()
        .find(|cookie| cookie.name() == SESSION_COOKIE_NAME)
}
