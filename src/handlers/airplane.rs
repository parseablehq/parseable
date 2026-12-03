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

use arrow_array::RecordBatch;
use arrow_flight::PollInfo;
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_schema::ArrowError;
use serde_json::json;
use std::net::SocketAddr;
use std::time::Instant;
use tonic::codec::CompressionEncoding;
use tracing::{error, info};

use futures_util::{Future, TryFutureExt};

use tonic::transport::{Identity, Server, ServerTlsConfig};
use tonic_web::GrpcWebLayer;

use crate::handlers::http::cluster::get_node_info;
use crate::handlers::http::modal::{NodeMetadata, NodeType};
use crate::handlers::http::query::into_query;
use crate::handlers::livetail::cross_origin_config;
use crate::metrics::QUERY_EXECUTE_TIME;
use crate::parseable::{DEFAULT_TENANT, PARSEABLE};
use crate::query::{
    QUERY_SESSION, ReadOnlySql, RequestScopedStaging, execute_with_temporary_staging,
};
use crate::utils::arrow::flight::{
    advertised_flight_schema, get_query_from_ticket, into_flight_data, prepare_temporary_batch,
    run_do_get_rpc, send_to_ingester,
};
use crate::utils::time::TimeRange;
use crate::utils::user_auth_for_datasets;
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PutResult, SchemaAsIpc, SchemaResult, Ticket,
    flight_service_server::FlightService,
};
use arrow_ipc::writer::IpcWriteOptions;
use futures::stream;
use tonic::{Request, Response, Status, Streaming};

use crate::handlers::livetail::{admit_grpc_caller, extract_session_key};
use crate::rbac;

#[derive(Clone, Debug)]
pub struct AirServiceImpl {}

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

        let tenant_id =
            admit_grpc_caller(&key, rbac::role::Action::GetSchema, Some(&table_name))?.tenant_id;

        let schema = PARSEABLE
            .get_stream(&table_name, &tenant_id)
            .map_err(|err| Status::failed_precondition(err.to_string()))?
            .get_schema();

        let options = IpcWriteOptions::default();
        let schema = advertised_flight_schema(&schema);
        let schema_result = SchemaAsIpc::new(&schema, &options)
            .try_into()
            .map_err(|err: ArrowError| Status::internal(err.to_string()))?;

        Ok(Response::new(schema_result))
    }

    async fn do_get(&self, req: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        let key = extract_session_key(req.metadata())
            .map_err(|e| Status::unauthenticated(e.to_string()))?;

        // Admission comes before parsing, planning, the ingestor round trip and
        // the temporary staging write below.
        let caller = admit_grpc_caller(&key, rbac::role::Action::Query, None)?;
        // Everything below runs against the default tenant: the planner
        // context, the ingestor round trip (which authenticates with the node
        // credential) and the temporary staging write are not tenant-aware.
        // A tenant-scoped caller is refused rather than served another
        // tenant's data.
        if caller.tenant_id.is_some() {
            return Err(Status::unimplemented(
                "Flight queries are not available for tenant-scoped sessions",
            ));
        }

        let ticket =
            get_query_from_ticket(&req).map_err(|e| Status::invalid_argument(e.to_string()))?;
        // Parsed once. A statement that is not a read is refused here, before
        // any dataset check, planning, ingestor round trip or staging write,
        // and the statement that was checked is the one that is planned.
        let sql = ReadOnlySql::parse(&ticket.query).map_err(|e| {
            error!("Rejected Flight SQL: {}", e);
            Status::invalid_argument("Invalid SQL query: only one read-only statement is allowed")
        })?;
        let streams = sql.stream_names_for_tenant(&None).map_err(|e| {
            error!("Failed to extract table names from SQL: {}", e);
            Status::invalid_argument("Invalid SQL query syntax")
        })?;
        info!("query requested to airplane: {:?}", ticket);

        user_auth_for_datasets(&caller.permissions, &streams, &None)
            .await
            .map_err(|_| {
                Status::permission_denied("User Does not have permission to access this")
            })?;

        // get the query session_state
        let session_state = QUERY_SESSION.get_ctx().state();

        let time_range = TimeRange::parse_query_time(&ticket.start_time, &ticket.end_time)
            .map_err(|e| Status::internal(e.to_string()))?;
        // create a visitor to extract the table name

        let stream_name = streams
            .first()
            .ok_or_else(|| Status::aborted("Malformed SQL Provided, Table Name Not Found"))?
            .to_owned();

        // map payload to query
        let query = into_query(&ticket, sql, &session_state, time_range)
            .await
            .map_err(|_| Status::internal("Failed to parse query"))?;

        let temporary_staging = if send_to_ingester(
            query.time_range.start.timestamp_millis(),
            query.time_range.end.timestamp_millis(),
        ) {
            let sql = format!("select * from \"{}\"", stream_name);
            let start_time = ticket.start_time.clone();
            let end_time = ticket.end_time.clone();
            let out_ticket = json!({
                "query": sql,
                "startTime": start_time,
                "endTime": end_time
            })
            .to_string();

            let ingester_metadatas: Vec<NodeMetadata> = get_node_info(NodeType::Ingestor, &None)
                .await
                .map_err(|err| Status::failed_precondition(err.to_string()))?;
            let mut minute_result: Vec<RecordBatch> = vec![];

            for im in ingester_metadatas {
                if let Ok(mut batches) = run_do_get_rpc(im, out_ticket.clone()).await {
                    minute_result.append(&mut batches);
                }
            }
            let mr = minute_result.iter().collect::<Vec<_>>();
            let rb = prepare_temporary_batch(&stream_name, mr)?;
            Some(std::sync::Arc::new(RequestScopedStaging::with_batch(
                stream_name.clone(),
                None,
                rb,
            )))
        } else {
            None
        };

        // The ingestor round trip above can take a while. A session that was
        // revoked, expired or re-scoped in the meantime must not get results,
        // so the caller is admitted and its datasets checked again from a
        // fresh snapshot right before execution.
        // Note: `temporary_staging` is request-scoped and cleaned up
        // automatically by RAII on any early return or execution error.
        let caller = match admit_grpc_caller(&key, rbac::role::Action::Query, None) {
            Ok(caller) if caller.tenant_id.is_none() => caller,
            outcome => {
                return Err(outcome
                    .err()
                    .unwrap_or_else(|| Status::unauthenticated("session is no longer valid")));
            }
        };
        if user_auth_for_datasets(&caller.permissions, &streams, &None)
            .await
            .is_err()
        {
            return Err(Status::permission_denied(
                "User Does not have permission to access this",
            ));
        }

        let time = Instant::now();

        let (records, _) = execute_with_temporary_staging(query, false, &None, temporary_staging)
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
        let out = into_flight_data(records);

        let time = time.elapsed().as_secs_f64();
        QUERY_EXECUTE_TIME
            .with_label_values(&[&format!("flight-query-{stream_name}"), DEFAULT_TENANT])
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

#[cfg(test)]
mod flight_auth_tests {
    use super::*;
    use crate::cli::Options;
    use crate::event::format::{LogSource, LogSourceEntry};
    use crate::metadata::LogStreamMetadata;
    use crate::option::Mode;
    use crate::parseable::Stream;
    use crate::rbac::Users;
    use crate::rbac::map::{
        ROLES, Roles, SESSIONS, SessionKey, Sessions, TEST_SERIAL, USER_GROUPS, USERS, UserGroups,
        mut_roles, mut_users,
    };
    use crate::rbac::role::ParseableResourceType;
    use crate::rbac::role::model::{DefaultPrivilege, Role};
    use crate::rbac::user::{Basic, User, UserType};
    use crate::storage::StreamType;
    use chrono::TimeDelta;
    use parking_lot::RwLock;
    use std::collections::HashSet;
    use std::sync::Arc;
    use tonic::Code;
    use tonic::metadata::MetadataValue;
    use ulid::Ulid;

    fn init_auth_maps() {
        crate::parseable::install_default_test_parseable();
        USERS.get_or_init(|| RwLock::new(crate::rbac::map::Users::default()));
        SESSIONS.get_or_init(|| RwLock::new(Sessions::default()));
        USER_GROUPS.get_or_init(|| RwLock::new(UserGroups::default()));
        ROLES.get_or_init(|| RwLock::new(Roles::default()));
    }

    fn session_cookie_request<T>(payload: T, session_id: Ulid) -> Request<T> {
        let mut req = Request::new(payload);
        let cookie = format!("session={session_id}");
        req.metadata_mut()
            .insert("cookie", MetadataValue::try_from(cookie).unwrap());
        req
    }

    fn create_session_with_privilege(tenant: Option<String>, privilege: DefaultPrivilege) -> Ulid {
        create_session_expiring_in(tenant, privilege, TimeDelta::minutes(5))
    }

    fn create_session_expiring_in(
        tenant: Option<String>,
        privilege: DefaultPrivilege,
        expires_in: TimeDelta,
    ) -> Ulid {
        let tenant_key = tenant.as_deref().unwrap_or(DEFAULT_TENANT).to_owned();
        let role_name = format!("flight-role-{}", Ulid::new());
        mut_roles()
            .entry(tenant_key)
            .or_default()
            .insert(role_name.clone(), Role::create_user_role(vec![privilege]));

        let user = User {
            ty: UserType::Native(Basic {
                username: format!("flight-user-{}", Ulid::new()).to_lowercase(),
                password_hash: "unused-in-session-test".to_owned(),
                email: None,
            }),
            roles: HashSet::from([role_name]),
            user_groups: HashSet::new(),
            tenant,
            protected: false,
        };
        mut_users().insert(user.clone());
        let session_id = Ulid::new();
        Users.new_session(&user, SessionKey::SessionId(session_id), expires_in);
        session_id
    }

    #[tokio::test]
    async fn expired_session_is_rejected_as_unauthenticated() {
        let _serial = TEST_SERIAL.lock().await;
        init_auth_maps();

        // An admin session that is still in the session map but past its expiry.
        let expired =
            create_session_expiring_in(None, DefaultPrivilege::Admin, TimeDelta::minutes(-5));
        let req = session_cookie_request(
            FlightDescriptor::new_path(vec!["any-stream".to_owned()]),
            expired,
        );
        let err = AirServiceImpl {}.get_schema(req).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);

        let key = SessionKey::SessionId(expired);
        let err = admit_grpc_caller(&key, rbac::role::Action::Query, None).unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);

        // The same admin with a live session is admitted on the default tenant.
        let live = create_session_with_privilege(None, DefaultPrivilege::Admin);
        let key = SessionKey::SessionId(live);
        let caller = admit_grpc_caller(&key, rbac::role::Action::Query, None).unwrap();
        assert_eq!(caller.tenant_id, None);
        assert!(!caller.permissions.is_empty());
    }

    #[tokio::test]
    async fn do_get_refuses_tenant_scoped_sessions() {
        let _serial = TEST_SERIAL.lock().await;
        init_auth_maps();

        let tenant = format!("flight-tenant-{}", Ulid::new()).to_lowercase();
        let session = create_session_with_privilege(Some(tenant), DefaultPrivilege::Admin);
        let req = session_cookie_request(
            Ticket {
                ticket: json!({
                    "query": "select * from \"any-stream\"",
                    "startTime": "2026-01-01T00:00:00Z",
                    "endTime": "2026-01-01T01:00:00Z"
                })
                .to_string()
                .into_bytes()
                .into(),
            },
            session,
        );
        let err = AirServiceImpl {}
            .do_get(req)
            .await
            .err()
            .expect("tenant-scoped do_get must be refused");
        assert_eq!(err.code(), Code::Unimplemented);
    }

    #[tokio::test]
    async fn do_get_rejects_another_tenants_schema_for_default_callers() {
        let _serial = TEST_SERIAL.lock().await;
        init_auth_maps();

        let session = create_session_with_privilege(None, DefaultPrivilege::Admin);
        let req = session_cookie_request(
            Ticket {
                ticket: json!({
                    "query": "select * from acme.logs",
                    "startTime": "2026-01-01T00:00:00Z",
                    "endTime": "2026-01-01T01:00:00Z"
                })
                .to_string()
                .into_bytes()
                .into(),
            },
            session,
        );
        let err = AirServiceImpl {}
            .do_get(req)
            .await
            .err()
            .expect("a foreign schema reference must be rejected before planning");
        assert_eq!(err.code(), Code::InvalidArgument);
    }

    #[tokio::test]
    async fn do_get_refuses_statements_that_are_not_reads_before_any_load() {
        let _serial = TEST_SERIAL.lock().await;
        init_auth_maps();

        let id = Ulid::new().to_string().to_lowercase();
        let schema = format!("flight{id}");
        let source = format!("flightsrc{id}");
        for sql in [
            format!("create schema \"{schema}\""),
            format!("create view \"{schema}\".v as select * from \"{source}\""),
            format!("explain create view v{id} as select * from \"{source}\""),
            format!("select * into t{id} from \"{source}\""),
            format!("insert into \"{source}\" values (1)"),
            format!("drop table \"{source}\""),
            format!("select * from \"{source}\"; drop table \"{source}\""),
        ] {
            // An admin, so the refusal is the read-only policy and not a grant.
            let session = create_session_with_privilege(None, DefaultPrivilege::Admin);
            let req = session_cookie_request(
                Ticket {
                    ticket: json!({
                        "query": sql,
                        "startTime": "2026-01-01T00:00:00Z",
                        "endTime": "2026-01-01T01:00:00Z"
                    })
                    .to_string()
                    .into_bytes()
                    .into(),
                },
                session,
            );
            let err = AirServiceImpl {}
                .do_get(req)
                .await
                .err()
                .unwrap_or_else(|| panic!("accepted: {sql}"));
            assert_eq!(err.code(), Code::InvalidArgument, "{sql}");
        }
        // Refused before any dataset was loaded and before the catalog changed.
        assert!(!crate::parseable::cold_load_attempted(&source));
        let catalog = QUERY_SESSION
            .get_ctx()
            .catalog("datafusion")
            .expect("default catalog");
        assert!(catalog.schema(&schema).is_none());
        // The same check sees a schema that is created on that session.
        let control = format!("flightcontrol{id}");
        QUERY_SESSION
            .get_ctx()
            .sql(&format!("create schema \"{control}\""))
            .await
            .unwrap();
        assert!(catalog.schema(&control).is_some());
        let _ = catalog.deregister_schema(&control, true);
    }

    #[tokio::test]
    async fn get_schema_rejects_missing_credentials_as_unauthenticated() {
        let _serial = TEST_SERIAL.lock().await;
        init_auth_maps();

        let req = Request::new(FlightDescriptor::new_path(vec!["any-stream".to_owned()]));
        let err = AirServiceImpl {}.get_schema(req).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
    }

    #[tokio::test]
    async fn get_schema_rejects_empty_path_as_invalid_argument() {
        let _serial = TEST_SERIAL.lock().await;
        init_auth_maps();

        let session_id = create_session_with_privilege(None, DefaultPrivilege::Admin);
        let req =
            session_cookie_request(FlightDescriptor::new_path(Vec::<String>::new()), session_id);
        let err = AirServiceImpl {}.get_schema(req).await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
    }

    #[tokio::test]
    async fn get_schema_rejects_untracked_session_as_unauthenticated() {
        let _serial = TEST_SERIAL.lock().await;
        init_auth_maps();

        let req = session_cookie_request(
            FlightDescriptor::new_path(vec!["any-stream".to_owned()]),
            Ulid::new(),
        );
        let err = AirServiceImpl {}.get_schema(req).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
    }

    #[tokio::test]
    async fn get_schema_rejects_caller_without_get_schema_permission() {
        let _serial = TEST_SERIAL.lock().await;
        init_auth_maps();

        let ingestor_session = create_session_with_privilege(
            None,
            DefaultPrivilege::Ingestor {
                resource: Some(ParseableResourceType::All),
            },
        );
        let req = session_cookie_request(
            FlightDescriptor::new_path(vec!["restricted-stream".to_owned()]),
            ingestor_session,
        );
        let err = AirServiceImpl {}.get_schema(req).await.unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);

        let scoped_reader_session = create_session_with_privilege(
            None,
            DefaultPrivilege::Reader {
                resource: Some(ParseableResourceType::Stream("allowed-stream".to_owned())),
            },
        );
        let req = session_cookie_request(
            FlightDescriptor::new_path(vec!["restricted-stream".to_owned()]),
            scoped_reader_session,
        );
        let err = AirServiceImpl {}.get_schema(req).await.unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
    }

    #[tokio::test]
    async fn get_schema_resolves_tenant_from_session_key() {
        let _serial = TEST_SERIAL.lock().await;
        init_auth_maps();

        let tenant = format!("flight-tenant-{}", Ulid::new()).to_lowercase();
        let stream_name = format!("tenant-stream-{}", Ulid::new()).to_lowercase();
        let staging_dir = tempfile::tempdir().unwrap();
        let options = Arc::new(Options {
            local_staging_path: staging_dir.path().to_path_buf(),
            mode: Mode::All,
            ..Options::default()
        });
        let metadata = LogStreamMetadata {
            stream_type: StreamType::UserDefined,
            log_source: vec![LogSourceEntry::new(LogSource::Json, HashSet::new())],
            ..LogStreamMetadata::default()
        };
        let stream = Stream::new(options, &stream_name, metadata, None, &Some(tenant.clone()));
        PARSEABLE
            .streams
            .write()
            .unwrap()
            .entry(tenant.clone())
            .or_default()
            .insert(stream_name.clone(), stream);

        let reader_session = create_session_with_privilege(
            Some(tenant.clone()),
            DefaultPrivilege::Reader {
                resource: Some(ParseableResourceType::Stream(stream_name.clone())),
            },
        );
        let req = session_cookie_request(
            FlightDescriptor::new_path(vec![stream_name.clone()]),
            reader_session,
        );
        let result = AirServiceImpl {}.get_schema(req).await;

        if let Some(tenant_streams) = PARSEABLE.streams.write().unwrap().get_mut(&tenant) {
            tenant_streams.remove(&stream_name);
        }

        assert!(
            result.is_ok(),
            "expected tenant stream schema, got {result:?}"
        );
    }

    #[tokio::test]
    async fn do_get_rejects_unauthenticated_and_unauthorized_callers_before_query() {
        let _serial = TEST_SERIAL.lock().await;
        init_auth_maps();

        let ticket_bytes = json!({
            "query": "select * from \"restricted-stream\"",
            "startTime": "2026-01-01T00:00:00Z",
            "endTime": "2026-01-01T01:00:00Z"
        })
        .to_string()
        .into_bytes();

        let unauth_req = Request::new(Ticket {
            ticket: ticket_bytes.clone().into(),
        });
        let err = AirServiceImpl {}
            .do_get(unauth_req)
            .await
            .err()
            .expect("unauthenticated do_get must fail");
        assert_eq!(err.code(), Code::Unauthenticated);

        let ingestor_session = create_session_with_privilege(
            None,
            DefaultPrivilege::Ingestor {
                resource: Some(ParseableResourceType::All),
            },
        );
        let ingest_req = session_cookie_request(
            Ticket {
                ticket: ticket_bytes.clone().into(),
            },
            ingestor_session,
        );
        let err = AirServiceImpl {}
            .do_get(ingest_req)
            .await
            .err()
            .expect("ingestor do_get must fail");
        assert_eq!(err.code(), Code::PermissionDenied);

        let scoped_reader_session = create_session_with_privilege(
            None,
            DefaultPrivilege::Reader {
                resource: Some(ParseableResourceType::Stream("other-stream".to_owned())),
            },
        );
        let scoped_req = session_cookie_request(
            Ticket {
                ticket: ticket_bytes.into(),
            },
            scoped_reader_session,
        );
        let err = AirServiceImpl {}
            .do_get(scoped_req)
            .await
            .err()
            .expect("scoped reader do_get on forbidden stream must fail");
        assert_eq!(err.code(), Code::PermissionDenied);
    }

    #[tokio::test]
    async fn request_scoped_staging_isolates_concurrent_queries_and_cleans_up_on_drop() {
        use crate::event::DEFAULT_TIMESTAMP_KEY;
        use crate::handlers::http::query::Query as HttpQuery;
        use crate::storage::ObjectStoreFormat;
        use arrow::array::{Int64Array, StringArray, TimestampMillisecondArray};
        use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

        init_auth_maps();
        let stream_name = format!("flight-iso-{}", Ulid::new().to_string().to_lowercase());
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("req_id", DataType::Utf8, false),
            Field::new("val", DataType::Int64, false),
        ]));
        let stream = PARSEABLE.get_or_create_stream(&stream_name, &None);
        {
            let mut meta = stream.metadata.write().unwrap();
            for field in schema.fields() {
                meta.schema_mut()
                    .insert(field.name().clone(), Arc::clone(field));
            }
        }
        PARSEABLE
            .metastore
            .put_schema(schema.as_ref().clone(), &stream_name, &None)
            .await
            .unwrap();
        PARSEABLE
            .metastore
            .put_stream_json(&ObjectStoreFormat::default(), &stream_name, &None)
            .await
            .unwrap();

        let now_ms = chrono::Utc::now().timestamp_millis();
        let make_batch = |req_id: &str, val: i64| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(TimestampMillisecondArray::from(vec![now_ms])),
                    Arc::new(StringArray::from(vec![req_id])),
                    Arc::new(Int64Array::from(vec![val])),
                ],
            )
            .unwrap()
        };

        let start = (chrono::Utc::now() - TimeDelta::minutes(5)).to_rfc3339();
        let end = (chrono::Utc::now() + TimeDelta::minutes(5)).to_rfc3339();
        let make_query = || {
            let payload = HttpQuery {
                query: format!("SELECT req_id, val FROM \"{stream_name}\""),
                start_time: start.clone(),
                end_time: end.clone(),
                send_null: false,
                fields: false,
                streaming: false,
                filter_tags: None,
            };
            let sql = ReadOnlySql::parse(&payload.query).unwrap();
            let range =
                TimeRange::parse_query_time(&payload.start_time, &payload.end_time).unwrap();
            let state = QUERY_SESSION.get_ctx().state();
            async move { into_query(&payload, sql, &state, range).await.unwrap() }
        };

        let (q_a, q_b, q_clean) = tokio::join!(make_query(), make_query(), make_query());
        let staging_a = Arc::new(RequestScopedStaging::with_batch(
            stream_name.clone(),
            None,
            make_batch("req-A", 111),
        ));
        let staging_b = Arc::new(RequestScopedStaging::with_batch(
            stream_name.clone(),
            None,
            make_batch("req-B", 222),
        ));

        // Execute both requests concurrently against the same stream.
        let (res_a, res_b) = tokio::join!(
            execute_with_temporary_staging(q_a, false, &None, Some(staging_a)),
            execute_with_temporary_staging(q_b, false, &None, Some(staging_b)),
        );

        let extract_vals = |batches: Vec<RecordBatch>| -> Vec<i64> {
            batches
                .iter()
                .flat_map(|b| {
                    b.column_by_name("val")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter()
                        .flatten()
                })
                .collect()
        };

        let (actix_web::Either::Left(batches_a), _) = res_a.unwrap() else {
            panic!("expected batch results");
        };
        let (actix_web::Either::Left(batches_b), _) = res_b.unwrap() else {
            panic!("expected batch results");
        };
        assert_eq!(extract_vals(batches_a), vec![111]);
        assert_eq!(extract_vals(batches_b), vec![222]);

        // Global stream staging must remain completely untouched and a subsequent
        // query with no request-scoped staging must see zero leaked rows.
        let (global_capture, ()) = stream.capture_staging_sources(&schema, |_| ()).unwrap();
        assert!(global_capture.memory.is_empty());
        assert!(global_capture.disk.is_empty());
        let (actix_web::Either::Left(batches_clean), _) =
            execute_with_temporary_staging(q_clean, false, &None, None)
                .await
                .unwrap()
        else {
            panic!("expected batch results");
        };
        assert!(extract_vals(batches_clean).is_empty());

        PARSEABLE.streams.delete(&stream_name, &None);
    }
}
