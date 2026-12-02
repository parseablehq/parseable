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

pub mod actix;
pub mod allocator;
pub mod arrow;
pub mod cpu_pool;
pub mod disk;
pub mod error;
pub mod header_parsing;
pub mod human_size;
pub mod json;
pub mod keyed_lock;
pub mod time;
pub mod uid;
pub mod update;

use crate::handlers::TENANT_ID;
use crate::handlers::http::middleware::{CLUSTER_SECRET, CLUSTER_SECRET_HEADER};
use crate::handlers::http::rbac::RBACError;
use crate::parseable::{DEFAULT_TENANT, PARSEABLE};
use crate::query::resolve_stream_names_for_tenant;
use crate::rbac::Users;
use crate::rbac::map::{SessionKey, sessions};
use crate::rbac::role::{Action, ParseableResourceType, Permission};
use crate::utils::header_parsing::{
    HeaderBuildError, ParseHeaderError, generated_text_reqwest_header_value, optional_header_str,
};
use actix::extract_session_key_from_req;
use actix_web::dev::ServiceRequest;
use actix_web::http::header::{HeaderMap, HeaderName, HeaderValue};
use actix_web::{FromRequest, HttpMessage, HttpRequest};
use actix_web_httpauth::extractors::basic::BasicAuth;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime, Utc};
use once_cell::sync::Lazy;
use regex::Regex;

/// Compiled once at startup; reused for every `extract_datetime` call.
/// Recompiling per call was the hot-path bottleneck for hot-tier work-list
/// construction (~50μs per call * 100k+ files per tick).
static PARTITION_DATETIME_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"date=(\d{4}-\d{2}-\d{2})/hour=(\d{2})/minute=(\d{2})")
        .expect("partition datetime regex is valid")
});
use sha2::{Digest, Sha256};

pub fn get_node_id() -> String {
    let now = Utc::now().to_rfc3339();
    get_hash(&now).to_string().split_at(15).0.to_string()
}

pub fn extract_datetime(path: &str) -> Option<NaiveDateTime> {
    if let Some(caps) = PARTITION_DATETIME_RE.captures(path) {
        let date_str = caps.get(1)?.as_str();
        let hour_str = caps.get(2)?.as_str();
        let minute_str = caps.get(3)?.as_str();

        let date = NaiveDate::parse_from_str(date_str, "%Y-%m-%d").ok()?;
        let time = NaiveTime::parse_from_str(&format!("{hour_str}:{minute_str}"), "%H:%M").ok()?;
        Some(NaiveDateTime::new(date, time))
    } else {
        None
    }
}

pub fn mutate_request_with_tenant(req: &mut ServiceRequest) {
    let ext_session = req.extensions().get::<SessionKey>().cloned();
    if let Some(session) = ext_session {
        match &session {
            SessionKey::Ephemeral(ephemeral) => {
                if let Ok(header_val) = HeaderValue::from_str(&ephemeral.tenant) {
                    req.headers_mut()
                        .insert(HeaderName::from_static(TENANT_ID), header_val);
                }
            }
            _ => sessions().mutate_request_with_tenant(&session, req),
        }
        return;
    }

    let creds = BasicAuth::extract(req.request()).into_inner();

    if let Ok(basic) = &creds {
        Users.mutate_request_with_basic_user(basic.user_id(), basic.password().unwrap_or(""), req);
    } else if let Some(cookie) = req.cookie("session")
        && let Ok(ulid) = ulid::Ulid::from_string(cookie.value())
    {
        let key = SessionKey::SessionId(ulid);
        sessions().mutate_request_with_tenant(&key, req);
    };
}

pub fn get_user_from_request(req: &HttpRequest) -> Result<String, RBACError> {
    let session_key = extract_session_key_from_req(req).map_err(|_| RBACError::UserDoesNotExist)?;
    let (user_id, _) = Users
        .get_userid_from_session(&session_key)
        .ok_or(RBACError::UserDoesNotExist)?;
    Ok(user_id)
}

pub fn get_user_and_tenant_from_request(
    req: &HttpRequest,
) -> Result<(String, Option<String>), RBACError> {
    let session_key = extract_session_key_from_req(req).map_err(|_| RBACError::UserDoesNotExist)?;
    match session_key {
        SessionKey::BasicAuth { username, password } => {
            if let Some(tenant) = Users.get_user_tenant_from_basic(&username, &password) {
                Ok((username.clone(), Some(tenant)))
            } else {
                Ok((username.clone(), None))
            }
        }
        session @ (SessionKey::SessionId(_) | SessionKey::Ephemeral(_)) => {
            let Some((user_id, tenant_id)) = Users.get_userid_from_session(&session) else {
                return Err(RBACError::UserDoesNotExist);
            };
            let tenant_id = if tenant_id.eq(DEFAULT_TENANT) {
                None
            } else {
                Some(tenant_id)
            };
            Ok((user_id, tenant_id))
        }
    }
}

/// Returns the tenant id from the `x-p-tenant` request header.
///
/// A missing header is `Ok(None)`. A header that is present but not visible
/// ASCII is rejected with `ParseHeaderError::InvalidTenantId` (400) instead of
/// silently falling back to the default tenant.
pub fn get_tenant_id_from_request(req: &HttpRequest) -> Result<Option<String>, ParseHeaderError> {
    tenant_id_from_headers(req.headers())
}

fn tenant_id_from_headers(headers: &HeaderMap) -> Result<Option<String>, ParseHeaderError> {
    optional_header_str(headers, TENANT_ID)
        .map(|tenant| tenant.map(str::to_owned))
        .map_err(|_| ParseHeaderError::InvalidTenantId)
}

pub fn get_tenant_id_from_key(key: &SessionKey) -> Option<String> {
    if let Some((_, tenant_id)) = Users.get_userid_from_session(key)
        && tenant_id.ne(DEFAULT_TENANT)
    {
        Some(tenant_id.clone())
    } else {
        None
    }
}

pub fn get_hash(key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(key);
    let result = format!("{:x}", hasher.finalize());
    result
}

pub async fn user_auth_for_query(
    session_key: &SessionKey,
    query: &str,
) -> Result<(), actix_web::error::Error> {
    let tenant_id = get_tenant_id_from_key(session_key);
    let tables = resolve_stream_names_for_tenant(query, &tenant_id).map_err(|e| {
        actix_web::error::ErrorBadRequest(format!("Failed to extract table names: {e}"))
    })?;
    let permissions = Users.get_permissions(session_key);
    user_auth_for_datasets(&permissions, &tables, &tenant_id).await
}

pub async fn user_auth_for_datasets(
    permissions: &[Permission],
    tables: &[String],
    tenant_id: &Option<String>,
) -> Result<(), actix_web::error::Error> {
    authorize_datasets(permissions, tables, tenant_id, &ServerStreams).await
}

/// How a caller's grants cover one dataset, decided from the grants alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DatasetGrant {
    /// A grant on every dataset: `All`, or `Query` on no particular resource.
    Broad,
    /// A stream-scoped `Query` grant naming this dataset, or the wildcard.
    Stream,
    /// Stream-scoped `Query` grants, none of them for this dataset. Such a
    /// reader may still query internal streams.
    OtherStreams,
    /// No query grant at all.
    None,
}

fn dataset_grant(permissions: &[Permission], table_name: &str) -> DatasetGrant {
    let mut grant = DatasetGrant::None;
    for permission in permissions {
        match permission {
            Permission::Resource(Action::All, _)
            | Permission::Resource(Action::Query, None)
            | Permission::Resource(Action::Query, Some(ParseableResourceType::All)) => {
                return DatasetGrant::Broad;
            }
            // `stream` is the role's resource selector and may be the wildcard `*`
            Permission::Resource(Action::Query, Some(ParseableResourceType::Stream(stream))) => {
                if stream == table_name || stream == "*" {
                    grant = DatasetGrant::Stream;
                } else if grant == DatasetGrant::None {
                    grant = DatasetGrant::OtherStreams;
                }
            }
            _ => (),
        }
    }
    grant
}

/// The stream state the dataset check consults. It is a trait so that the
/// order of the grant decision, the read-only lookup and the load can be
/// tested without a query node and its storage.
trait DatasetStreams {
    /// The type of a stream that is already in memory.
    fn resident_stream_type(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Option<crate::storage::StreamType>;

    /// Whether a stream that is not in memory is an internal one, found out
    /// by reading its metadata only: nothing is written and nothing is loaded.
    async fn cold_stream_is_internal(&self, stream_name: &str, tenant_id: &Option<String>) -> bool;

    /// Whether the stream is in memory, loading it from storage first if it
    /// is not. Only called for a caller already authorized.
    async fn check_or_load(&self, stream_name: &str, tenant_id: &Option<String>) -> bool;
}

struct ServerStreams;

impl DatasetStreams for ServerStreams {
    fn resident_stream_type(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Option<crate::storage::StreamType> {
        PARSEABLE
            .get_stream(stream_name, tenant_id)
            .ok()
            .map(|stream| stream.get_stream_type())
    }

    async fn cold_stream_is_internal(&self, stream_name: &str, tenant_id: &Option<String>) -> bool {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let now = std::time::Instant::now();
        if NOT_INTERNAL_COLD_STREAMS.contains(tenant, stream_name, now) {
            return false;
        }
        let is_internal =
            probe_cold_stream_is_internal(PARSEABLE.metastore.as_ref(), stream_name, tenant_id)
                .await;
        // Only a lookup that succeeded and said "not internal" is remembered.
        // A failed lookup must not deny the next request too, and "internal"
        // must come from the store every time it lets a stream be loaded.
        if is_internal == Some(false) {
            NOT_INTERNAL_COLD_STREAMS.insert(tenant, stream_name, now);
        }
        is_internal.unwrap_or(false)
    }

    async fn check_or_load(&self, stream_name: &str, tenant_id: &Option<String>) -> bool {
        if PARSEABLE.streams.contains(stream_name, tenant_id) {
            return true;
        }
        // In every mode, as the query paths did before the grant was checked
        // first: a stream that is in storage but not in memory is loaded for
        // a caller who may query it. (`check_or_load_stream` only does this on
        // query and Prism nodes.)
        PARSEABLE
            .create_stream_and_schema_from_storage(stream_name, tenant_id)
            .await
            .unwrap_or_default()
    }
}

/// Whether a stream that is not in memory is an internal one, from the record
/// the load itself takes the stream type from (the first ingestor stream
/// JSON). One metastore listing, plus the stream JSONs when the stream
/// exists; nothing is written and nothing is installed in memory.
///
/// `None` when the store could not be read or the record could not be
/// understood: the caller is refused this time, and nothing is remembered.
///
/// The answer is only used to decide whether to load the stream:
/// `authorize_datasets` checks the type of what was actually loaded.
async fn probe_cold_stream_is_internal(
    metastore: &dyn crate::metastore::metastore_traits::Metastore,
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Option<bool> {
    let stream_jsons = metastore
        .get_all_stream_jsons(
            stream_name,
            Some(crate::option::Mode::Ingest),
            tenant_id,
            false,
        )
        .await
        .ok()?;
    let Some(stream_json) = stream_jsons.first() else {
        // No ingestor has written this stream: the load would not make it
        // an internal one either.
        return Some(false);
    };
    serde_json::from_slice::<crate::storage::ObjectStoreFormat>(stream_json)
        .ok()
        .map(|metadata| metadata.stream_type == crate::storage::StreamType::Internal)
}

/// Streams that are not in memory and that the store last said are not
/// internal, so that a reader who keeps naming a stream it may not query
/// (every listing of its saved filters does) costs one metastore lookup per
/// stream, not one per request.
///
/// Only that one answer is kept. "Internal" is never remembered: it is the
/// answer that lets a stream be loaded, so it is read from the store each
/// time (and once loaded the stream is in memory and no longer looked up).
/// A failed lookup is not remembered either.
///
/// An entry is trusted for [`NOT_INTERNAL_TTL`]. A stale one only delays a
/// scoped reader's access to an internal stream created in the meantime, for
/// at most that long. The map is bounded: at capacity it is cleared, so it
/// cannot grow with the names callers send.
struct NotInternalStreams {
    entries: dashmap::DashMap<(String, String), std::time::Instant>,
    ttl: std::time::Duration,
    capacity: usize,
}

const NOT_INTERNAL_TTL: std::time::Duration = std::time::Duration::from_secs(30);
const NOT_INTERNAL_CAPACITY: usize = 4096;

static NOT_INTERNAL_COLD_STREAMS: once_cell::sync::Lazy<NotInternalStreams> =
    once_cell::sync::Lazy::new(|| NotInternalStreams::new(NOT_INTERNAL_TTL, NOT_INTERNAL_CAPACITY));

impl NotInternalStreams {
    fn new(ttl: std::time::Duration, capacity: usize) -> Self {
        Self {
            entries: dashmap::DashMap::new(),
            ttl,
            capacity,
        }
    }

    fn contains(&self, tenant: &str, stream_name: &str, now: std::time::Instant) -> bool {
        let key = (tenant.to_owned(), stream_name.to_owned());
        self.entries
            .get(&key)
            .is_some_and(|looked_up| now.saturating_duration_since(*looked_up) < self.ttl)
    }

    fn insert(&self, tenant: &str, stream_name: &str, now: std::time::Instant) {
        if self.entries.len() >= self.capacity {
            self.entries.clear();
        }
        self.entries
            .insert((tenant.to_owned(), stream_name.to_owned()), now);
    }
}

/// One refusal for every dataset a caller may not query, whether or not it
/// exists.
fn denied(table_name: &str) -> actix_web::error::Error {
    actix_web::error::ErrorUnauthorized(format!(
        "User does not have access to stream- {table_name}"
    ))
}

/// The grant is decided before a stream is loaded: a caller who is not
/// allowed to query a dataset cannot make this node load it from storage.
///
/// - A broad grant authorizes without looking at the stream at all.
/// - A stream-scoped grant for the dataset (or the wildcard) authorizes, and
///   the stream is then loaded as it always was for such a reader.
/// - A reader scoped to other streams may query internal streams. Whether the
///   dataset is one is read from memory, or for a stream this node has not
///   loaded from its stored metadata, without loading it; only when it is
///   internal is it loaded, and the loaded stream's type is checked again.
/// - Everyone else gets the same refusal whether or not the dataset exists.
async fn authorize_datasets<S: DatasetStreams>(
    permissions: &[Permission],
    tables: &[String],
    tenant_id: &Option<String>,
    streams: &S,
) -> Result<(), actix_web::error::Error> {
    for table_name in tables {
        let grant = dataset_grant(permissions, table_name);
        let authorized = match grant {
            DatasetGrant::Broad => continue,
            DatasetGrant::Stream => true,
            DatasetGrant::OtherStreams => {
                match streams.resident_stream_type(table_name, tenant_id) {
                    Some(stream_type) => stream_type == crate::storage::StreamType::Internal,
                    None => streams.cold_stream_is_internal(table_name, tenant_id).await,
                }
            }
            DatasetGrant::None => false,
        };
        if !authorized {
            return Err(denied(table_name));
        }
        if !streams.check_or_load(table_name, tenant_id).await {
            return Err(actix_web::error::ErrorUnauthorized(format!(
                "Stream not found: {table_name}"
            )));
        }
        // The internal-stream exception was decided on stored metadata. It
        // holds only if what is now in memory really is an internal stream.
        if grant == DatasetGrant::OtherStreams
            && streams.resident_stream_type(table_name, tenant_id)
                != Some(crate::storage::StreamType::Internal)
        {
            return Err(denied(table_name));
        }
    }

    Ok(())
}

#[cfg(test)]
mod dataset_authorization_tests {
    use super::user_auth_for_datasets;
    use crate::rbac::role::{
        Action, ParseableResourceType, Permission, RoleBuilder, model::DefaultPrivilege,
    };

    #[tokio::test]
    async fn all_datasets_ingestion_permission_does_not_grant_query_access() {
        let permissions = [Permission::Resource(
            Action::Ingest,
            Some(ParseableResourceType::All),
        )];

        let result =
            user_auth_for_datasets(&permissions, &["unrelated-stream".to_owned()], &None).await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn all_datasets_ingestor_role_cannot_query() {
        let permissions = RoleBuilder::from(&DefaultPrivilege::Ingestor {
            resource: Some(ParseableResourceType::All),
        })
        .build();

        let result = user_auth_for_datasets(&permissions, &["any-stream".to_owned()], &None).await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn all_datasets_query_permission_grants_query_access() {
        let permissions = [Permission::Resource(
            Action::Query,
            Some(ParseableResourceType::All),
        )];

        let result = user_auth_for_datasets(&permissions, &["any-stream".to_owned()], &None).await;

        assert!(result.is_ok());
    }

    use super::{DatasetGrant, DatasetStreams, authorize_datasets, dataset_grant};
    use crate::storage::StreamType;
    use std::sync::Mutex;

    fn query_on(stream: &str) -> Permission {
        Permission::Resource(
            Action::Query,
            Some(ParseableResourceType::Stream(stream.to_owned())),
        )
    }

    /// A node's stream state: what is in memory, what is only in storage,
    /// and a record of every lookup and load the check performed.
    #[derive(Default)]
    struct FakeNode {
        resident: Vec<(&'static str, StreamType)>,
        cold: Vec<(&'static str, StreamType)>,
        /// Cold streams the lookup wrongly reports as internal (a stale answer).
        stale_internal: Vec<&'static str>,
        loaded: Mutex<Vec<String>>,
        calls: Mutex<Vec<String>>,
    }

    impl FakeNode {
        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl DatasetStreams for FakeNode {
        fn resident_stream_type(&self, name: &str, _: &Option<String>) -> Option<StreamType> {
            let loaded = self.loaded.lock().unwrap();
            self.resident
                .iter()
                .chain(
                    self.cold
                        .iter()
                        .filter(|(stream, _)| loaded.iter().any(|loaded| loaded == stream)),
                )
                .find(|(stream, _)| *stream == name)
                .map(|(_, stream_type)| *stream_type)
        }

        async fn cold_stream_is_internal(&self, name: &str, _: &Option<String>) -> bool {
            self.calls.lock().unwrap().push(format!("probe {name}"));
            self.stale_internal.contains(&name)
                || self.cold.iter().any(|(stream, stream_type)| {
                    *stream == name && *stream_type == StreamType::Internal
                })
        }

        async fn check_or_load(&self, name: &str, _: &Option<String>) -> bool {
            self.calls.lock().unwrap().push(format!("load {name}"));
            if self.resident.iter().any(|(stream, _)| *stream == name) {
                return true;
            }
            let exists = self.cold.iter().any(|(stream, _)| *stream == name);
            if exists {
                self.loaded.lock().unwrap().push(name.to_owned());
            }
            exists
        }
    }

    /// A query node that has just started: every stream is still in storage.
    fn fresh_node() -> FakeNode {
        FakeNode {
            cold: vec![
                ("app", StreamType::UserDefined),
                ("secret", StreamType::UserDefined),
                ("pstats", StreamType::Internal),
                ("custom-internal", StreamType::Internal),
            ],
            ..Default::default()
        }
    }

    #[test]
    fn grants_are_classified_without_stream_state() {
        let scoped = [query_on("app")];
        assert_eq!(dataset_grant(&scoped, "app"), DatasetGrant::Stream);
        assert_eq!(dataset_grant(&scoped, "secret"), DatasetGrant::OtherStreams);
        assert_eq!(
            dataset_grant(&[query_on("*")], "secret"),
            DatasetGrant::Stream
        );
        assert_eq!(dataset_grant(&[], "app"), DatasetGrant::None);
        // A stream-scoped ingest grant is not a query grant of any kind.
        let ingest = [Permission::Resource(
            Action::Ingest,
            Some(ParseableResourceType::Stream("app".to_owned())),
        )];
        assert_eq!(dataset_grant(&ingest, "app"), DatasetGrant::None);
        for broad in [
            Permission::Resource(Action::All, Some(ParseableResourceType::All)),
            Permission::Resource(Action::Query, None),
            Permission::Resource(Action::Query, Some(ParseableResourceType::All)),
        ] {
            // Broad wins wherever it sits among stream-scoped grants.
            for permissions in [
                vec![broad.clone(), query_on("app")],
                vec![query_on("app"), broad.clone()],
            ] {
                assert_eq!(dataset_grant(&permissions, "secret"), DatasetGrant::Broad);
            }
        }
    }

    #[tokio::test]
    async fn denied_reader_never_loads_a_cold_stream() {
        let node = fresh_node();
        let error = authorize_datasets(&[query_on("app")], &["secret".to_owned()], &None, &node)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("does not have access"));
        // The stored metadata was read to rule out an internal stream; the
        // stream itself was never loaded.
        assert_eq!(node.calls(), vec!["probe secret"]);

        // A dataset that does not exist is refused the same way.
        let node = fresh_node();
        let missing = authorize_datasets(&[query_on("app")], &["nope".to_owned()], &None, &node)
            .await
            .unwrap_err();
        assert_eq!(
            missing.to_string().replace("nope", "secret"),
            error.to_string()
        );
        assert_eq!(node.calls(), vec!["probe nope"]);

        // Without any query grant nothing is looked up at all.
        let node = fresh_node();
        assert!(
            authorize_datasets(&[], &["secret".to_owned()], &None, &node)
                .await
                .is_err()
        );
        assert!(node.calls().is_empty());
    }

    #[tokio::test]
    async fn scoped_reader_on_a_fresh_node_keeps_its_streams_and_internal_streams() {
        // Its own stream: authorized by the grant, then loaded as before.
        let node = fresh_node();
        authorize_datasets(&[query_on("app")], &["app".to_owned()], &None, &node)
            .await
            .unwrap();
        assert_eq!(node.calls(), vec!["load app"]);

        // Internal streams that are still cold, whatever they are called:
        // recognized from stored metadata, and only then loaded.
        for internal in ["pstats", "custom-internal"] {
            let node = fresh_node();
            authorize_datasets(&[query_on("app")], &[internal.to_owned()], &None, &node)
                .await
                .unwrap();
            assert_eq!(
                node.calls(),
                vec![format!("probe {internal}"), format!("load {internal}")]
            );
        }

        // A wildcard reader gets every stream, and a missing one is reported
        // as missing, as before.
        let node = fresh_node();
        authorize_datasets(&[query_on("*")], &["secret".to_owned()], &None, &node)
            .await
            .unwrap();
        let missing = authorize_datasets(&[query_on("*")], &["nope".to_owned()], &None, &node)
            .await
            .unwrap_err();
        assert!(missing.to_string().contains("Stream not found: nope"));

        // A query that mixes an allowed and a forbidden stream stops at the
        // forbidden one without loading it.
        let node = fresh_node();
        assert!(
            authorize_datasets(
                &[query_on("app")],
                &["app".to_owned(), "secret".to_owned()],
                &None,
                &node
            )
            .await
            .is_err()
        );
        assert_eq!(node.calls(), vec!["load app", "probe secret"]);
    }

    #[tokio::test]
    async fn resident_streams_are_classified_from_memory() {
        let node = FakeNode {
            resident: vec![
                ("pmeta", StreamType::Internal),
                ("secret", StreamType::UserDefined),
            ],
            ..Default::default()
        };
        authorize_datasets(&[query_on("app")], &["pmeta".to_owned()], &None, &node)
            .await
            .unwrap();
        assert!(
            authorize_datasets(&[query_on("app")], &["secret".to_owned()], &None, &node)
                .await
                .is_err()
        );
        // No storage lookup for either; only the authorized one is "loaded".
        assert_eq!(node.calls(), vec!["load pmeta"]);

        // A broad grant never consults stream state.
        let node = fresh_node();
        authorize_datasets(
            &[Permission::Resource(Action::Query, None)],
            &["secret".to_owned(), "nope".to_owned()],
            &None,
            &node,
        )
        .await
        .unwrap();
        assert!(node.calls().is_empty());
    }

    #[tokio::test]
    async fn internal_stream_exception_is_rechecked_on_the_loaded_stream() {
        // The lookup (or a remembered answer) says `secret` is internal, but
        // what gets loaded is an ordinary stream: the reader is refused.
        let node = FakeNode {
            stale_internal: vec!["secret"],
            ..fresh_node()
        };
        let error = authorize_datasets(&[query_on("app")], &["secret".to_owned()], &None, &node)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("does not have access"));
        assert_eq!(node.calls(), vec!["probe secret", "load secret"]);
    }

    #[test]
    fn not_internal_answers_are_remembered_briefly_and_bounded() {
        use super::NotInternalStreams;
        use std::time::{Duration, Instant};

        let cache = NotInternalStreams::new(Duration::from_secs(30), 3);
        let start = Instant::now();
        assert!(!cache.contains("acme", "secret", start));
        cache.insert("acme", "secret", start);
        // Remembered per tenant, and only for the lifetime.
        assert!(cache.contains("acme", "secret", start + Duration::from_secs(29)));
        assert!(!cache.contains("globex", "secret", start));
        assert!(!cache.contains("acme", "secret", start + Duration::from_secs(30)));
        // A caller cannot grow the map by sending names: at capacity it is
        // emptied before the next answer is stored.
        for name in ["a", "b", "c", "d", "e"] {
            cache.insert("acme", name, start);
            assert!(cache.entries.len() <= 3);
        }
        assert!(cache.contains("acme", "e", start));
    }

    /// The lookup against a real store: the type comes from the first
    /// ingestor stream JSON, and a stream without one is not internal.
    #[tokio::test]
    async fn cold_stream_type_is_read_from_stored_ingestor_metadata() {
        use super::{NOT_INTERNAL_COLD_STREAMS, ServerStreams, probe_cold_stream_is_internal};
        use crate::parseable::{DEFAULT_TENANT, PARSEABLE};
        use crate::storage::{ObjectStoreFormat, STREAM_ROOT_DIRECTORY};
        use relative_path::RelativePathBuf;

        crate::parseable::install_default_test_parseable();
        let store = PARSEABLE.storage().get_object_store();
        let id = ulid::Ulid::new().to_string().to_lowercase();
        let internal = format!("internal-{id}");
        let ordinary = format!("ordinary-{id}");
        let missing = format!("missing-{id}");
        for (stream, stream_type) in [
            (&internal, StreamType::Internal),
            (&ordinary, StreamType::UserDefined),
        ] {
            let metadata = ObjectStoreFormat {
                stream_type,
                ..Default::default()
            };
            let path = RelativePathBuf::from_iter([
                stream.as_str(),
                STREAM_ROOT_DIRECTORY,
                ".ingestor.node1.stream.json",
            ]);
            store
                .put_object(&path, serde_json::to_vec(&metadata).unwrap().into(), &None)
                .await
                .unwrap();
        }

        // A record that cannot be understood is no answer at all.
        let corrupt = format!("corrupt-{id}");
        let path = RelativePathBuf::from_iter([
            corrupt.as_str(),
            STREAM_ROOT_DIRECTORY,
            ".ingestor.node1.stream.json",
        ]);
        store
            .put_object(&path, bytes::Bytes::from_static(b"not json"), &None)
            .await
            .unwrap();

        let metastore = PARSEABLE.metastore.as_ref();
        assert_eq!(
            probe_cold_stream_is_internal(metastore, &internal, &None).await,
            Some(true)
        );
        assert_eq!(
            probe_cold_stream_is_internal(metastore, &ordinary, &None).await,
            Some(false)
        );
        assert_eq!(
            probe_cold_stream_is_internal(metastore, &corrupt, &None).await,
            None
        );
        // A stream with no stored record: "not internal", or no answer when
        // the store reports the missing directory as an error. Never "internal".
        assert_ne!(
            probe_cold_stream_is_internal(metastore, &missing, &None).await,
            Some(true)
        );

        // Through the server's own lookup: only "not internal" is remembered.
        let now = std::time::Instant::now();
        assert!(
            ServerStreams
                .cold_stream_is_internal(&internal, &None)
                .await
        );
        assert!(
            !ServerStreams
                .cold_stream_is_internal(&ordinary, &None)
                .await
        );
        assert!(!ServerStreams.cold_stream_is_internal(&corrupt, &None).await);
        let remembered =
            |stream: &str| NOT_INTERNAL_COLD_STREAMS.contains(DEFAULT_TENANT, stream, now);
        assert!(remembered(&ordinary));
        assert!(!remembered(&internal));
        assert!(!remembered(&corrupt));
        // Reading the type loaded nothing.
        for stream in [&internal, &ordinary, &missing, &corrupt] {
            assert!(!PARSEABLE.streams.contains(stream, &None));
            assert!(!crate::parseable::cold_load_attempted(stream));
        }
    }

    /// The real check against the server's own stream map: a reader scoped to
    /// another stream is refused before any load is attempted.
    #[tokio::test]
    async fn denied_reader_does_not_reach_the_server_stream_loader() {
        crate::parseable::install_default_test_parseable();
        let forbidden = format!("forbidden-{}", ulid::Ulid::new()).to_lowercase();
        let granted = format!("granted-{}", ulid::Ulid::new()).to_lowercase();

        let result = user_auth_for_datasets(
            &[query_on(&granted)],
            std::slice::from_ref(&forbidden),
            &None,
        )
        .await;
        assert!(result.is_err());
        assert!(!crate::parseable::cold_load_attempted(&forbidden));

        // The reader's own stream still goes through the loader.
        let _ =
            user_auth_for_datasets(&[query_on(&granted)], std::slice::from_ref(&granted), &None)
                .await;
        assert!(crate::parseable::cold_load_attempted(&granted));
    }
}

pub fn is_admin(req: &HttpRequest) -> Result<bool, anyhow::Error> {
    let session_key =
        extract_session_key_from_req(req).map_err(|e| anyhow::Error::msg(e.to_string()))?;

    Ok(is_admin_for_session(&session_key))
}

pub fn is_admin_for_session(session_key: &SessionKey) -> bool {
    let permissions = Users.get_permissions(session_key);

    // Check if user has admin permissions (Action::All on All resources)
    for permission in permissions.iter() {
        match permission {
            Permission::Resource(Action::All, Some(ParseableResourceType::All)) => {
                return true;
            }
            _ => continue,
        }
    }

    false
}

/// Builds the auth headers used to forward a request to another node.
///
/// With a cluster secret the peer authenticates the caller by `userid`.
/// Without one, the caller's `Authorization` header is forwarded if present;
/// otherwise the request authenticates as this node with `node_token`. A
/// session cookie is never forwarded, since sessions live only on the node
/// that issued them and the peer would reject it.
///
/// A malformed tenant header on the incoming request is a client error
/// (`HeaderBuildError::Input`, 400). Values the server stored or generated
/// itself (cluster secret hash, user id, node token) failing to encode is a
/// server error (`HeaderBuildError::Internal`, 500). Header values are never
/// included in the error.
pub fn create_intracluster_auth_headermap(
    req: &HeaderMap,
    node_token: &str,
    userid: &str,
) -> Result<reqwest::header::HeaderMap, HeaderBuildError> {
    build_intracluster_auth_headermap(
        req,
        node_token,
        userid,
        CLUSTER_SECRET.get().map(|(_, hash)| hash.as_str()),
    )
}

fn copied_header_value(
    value: &actix_web::http::header::HeaderValue,
) -> Result<reqwest::header::HeaderValue, HeaderBuildError> {
    reqwest::header::HeaderValue::from_bytes(value.as_bytes())
        .map_err(|_| HeaderBuildError::Input(ParseHeaderError::InvalidValue))
}

fn build_intracluster_auth_headermap(
    req: &HeaderMap,
    node_token: &str,
    userid: &str,
    cluster_secret_hash: Option<&str>,
) -> Result<reqwest::header::HeaderMap, HeaderBuildError> {
    let mut map = reqwest::header::HeaderMap::new();
    // reject a malformed client-supplied tenant regardless of the auth branch
    let tenant_id = tenant_id_from_headers(req)?;
    if let Some(hash) = cluster_secret_hash {
        let tenant_value =
            reqwest::header::HeaderValue::from_str(tenant_id.as_deref().unwrap_or(DEFAULT_TENANT))
                .map_err(|_| HeaderBuildError::Input(ParseHeaderError::InvalidTenantId))?;
        // also insert server secret along with other required headers for query forwarding
        map.insert(
            reqwest::header::HeaderName::from_static(CLUSTER_SECRET_HEADER),
            generated_text_reqwest_header_value(hash, "cluster secret hash")?,
        );
        map.insert(
            reqwest::header::HeaderName::from_static("intra-cluster-tenant"),
            tenant_value,
        );
        map.insert(
            reqwest::header::HeaderName::from_static("intra-cluster-userid"),
            generated_text_reqwest_header_value(userid, "user id")?,
        );
    } else if let Some(auth) = req.get(actix_web::http::header::AUTHORIZATION) {
        map.insert(reqwest::header::AUTHORIZATION, copied_header_value(auth)?);
    } else {
        map.insert(
            reqwest::header::AUTHORIZATION,
            generated_text_reqwest_header_value(node_token, "node token")?,
        );
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::http::header::{HeaderName, HeaderValue};
    use actix_web::test::TestRequest;

    fn invalid_tenant_value() -> HeaderValue {
        HeaderValue::from_bytes(b"tenant\xff").expect("obs-text is a valid header value")
    }

    fn headers(pairs: &[(&'static str, HeaderValue)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.append(HeaderName::from_static(name), value.clone());
        }
        map
    }

    #[test]
    fn tenant_id_missing_is_none() {
        let req = TestRequest::default().to_http_request();
        assert!(matches!(get_tenant_id_from_request(&req), Ok(None)));
    }

    #[test]
    fn tenant_id_valid_is_some() {
        let req = TestRequest::default()
            .insert_header((TENANT_ID, "acme"))
            .to_http_request();
        assert_eq!(
            get_tenant_id_from_request(&req).unwrap().as_deref(),
            Some("acme")
        );
    }

    #[test]
    fn tenant_id_invalid_bytes_is_rejected() {
        let req = TestRequest::default()
            .insert_header((TENANT_ID, invalid_tenant_value()))
            .to_http_request();
        assert!(matches!(
            get_tenant_id_from_request(&req),
            Err(ParseHeaderError::InvalidTenantId)
        ));
    }

    #[test]
    fn forwarding_with_cluster_secret_sets_intracluster_headers() {
        let req = headers(&[(TENANT_ID, HeaderValue::from_static("acme"))]);
        let map = build_intracluster_auth_headermap(&req, "Basic token", "alice", Some("hash"))
            .expect("valid inputs build headers");
        assert_eq!(map.get(CLUSTER_SECRET_HEADER).unwrap(), "hash");
        assert_eq!(map.get("intra-cluster-tenant").unwrap(), "acme");
        assert_eq!(map.get("intra-cluster-userid").unwrap(), "alice");
        assert!(map.get(reqwest::header::AUTHORIZATION).is_none());
    }

    #[test]
    fn forwarding_with_cluster_secret_defaults_missing_tenant() {
        let map = build_intracluster_auth_headermap(&HeaderMap::new(), "t", "alice", Some("hash"))
            .expect("valid inputs build headers");
        assert_eq!(map.get("intra-cluster-tenant").unwrap(), DEFAULT_TENANT);
    }

    #[test]
    fn forwarding_rejects_malformed_tenant_as_input_error() {
        let req = headers(&[(TENANT_ID, invalid_tenant_value())]);
        for secret in [Some("hash"), None] {
            let err = build_intracluster_auth_headermap(&req, "t", "alice", secret).unwrap_err();
            assert!(matches!(
                err,
                HeaderBuildError::Input(ParseHeaderError::InvalidTenantId)
            ));
            assert_eq!(
                actix_web::ResponseError::status_code(&err),
                actix_web::http::StatusCode::BAD_REQUEST
            );
        }
    }

    #[test]
    fn forwarding_rejects_invalid_secret_hash_as_internal_without_leaking() {
        let err = build_intracluster_auth_headermap(
            &HeaderMap::new(),
            "t",
            "alice",
            Some("secret\nvalue"),
        )
        .unwrap_err();
        assert!(matches!(
            err,
            HeaderBuildError::Internal("cluster secret hash")
        ));
        assert_eq!(
            actix_web::ResponseError::status_code(&err),
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
        );
        assert!(!err.to_string().contains("secret\nvalue"));
        assert!(!format!("{err:?}").contains("secret\nvalue"));
    }

    #[test]
    fn forwarding_rejects_invalid_userid_as_internal() {
        let err =
            build_intracluster_auth_headermap(&HeaderMap::new(), "t", "al\u{7f}ice", Some("hash"))
                .unwrap_err();
        assert!(matches!(err, HeaderBuildError::Internal("user id")));
    }

    #[test]
    fn forwarding_copies_authorization_header() {
        let req = headers(&[(
            "authorization",
            HeaderValue::from_static("Basic dXNlcjpwYXNz"),
        )]);
        let map = build_intracluster_auth_headermap(&req, "node", "alice", None).unwrap();
        assert_eq!(
            map.get(reqwest::header::AUTHORIZATION).unwrap(),
            "Basic dXNlcjpwYXNz"
        );
        assert!(map.get(reqwest::header::COOKIE).is_none());
    }

    #[test]
    fn forwarding_replaces_session_cookie_with_node_token() {
        let req = headers(&[(
            "cookie",
            HeaderValue::from_static("session=01M6ARA6TCK200TXKYC6CWRN5D; username=admin"),
        )]);
        let map = build_intracluster_auth_headermap(&req, "Basic node", "alice", None).unwrap();
        assert!(map.get(reqwest::header::COOKIE).is_none());
        assert_eq!(
            map.get(reqwest::header::AUTHORIZATION).unwrap(),
            "Basic node"
        );
    }

    #[test]
    fn forwarding_never_copies_cookie() {
        let req = headers(&[("cookie", HeaderValue::from_static("session=abc"))]);
        for (req, secret) in [
            (req.clone(), Some("hash")),
            (
                headers(&[
                    ("cookie", HeaderValue::from_static("session=abc")),
                    (
                        "authorization",
                        HeaderValue::from_static("Basic dXNlcjpwYXNz"),
                    ),
                ]),
                None,
            ),
        ] {
            let map = build_intracluster_auth_headermap(&req, "node", "alice", secret).unwrap();
            assert!(map.get(reqwest::header::COOKIE).is_none());
        }
    }

    #[test]
    fn forwarding_copies_non_ascii_authorization_bytes() {
        // obs-text is valid in both http versions and must not be rejected
        let req = headers(&[(
            "authorization",
            HeaderValue::from_bytes(b"Basic \xe9").unwrap(),
        )]);
        let map = build_intracluster_auth_headermap(&req, "node", "alice", None).unwrap();
        assert_eq!(
            map.get(reqwest::header::AUTHORIZATION).unwrap().as_bytes(),
            b"Basic \xe9"
        );
    }

    #[test]
    fn forwarding_falls_back_to_node_token() {
        let map = build_intracluster_auth_headermap(&HeaderMap::new(), "Basic node", "alice", None)
            .unwrap();
        assert_eq!(
            map.get(reqwest::header::AUTHORIZATION).unwrap(),
            "Basic node"
        );
    }

    #[test]
    fn forwarding_rejects_invalid_node_token_as_internal_without_leaking() {
        let err = build_intracluster_auth_headermap(&HeaderMap::new(), "tok\r\nen", "alice", None)
            .unwrap_err();
        assert!(matches!(err, HeaderBuildError::Internal("node token")));
        assert!(!err.to_string().contains("tok"));
    }

    // text the receiving node can't read with `to_str`; `from_str` accepts the non-ASCII ones
    const UNREADABLE_TEXT: [&str; 3] = ["josé", "用户", "ctl\u{1}"];

    fn assert_internal_without_leaking(err: HeaderBuildError, field: &str, value: &str) {
        assert!(matches!(err, HeaderBuildError::Internal(f) if f == field));
        assert_eq!(
            actix_web::ResponseError::status_code(&err),
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
        );
        assert!(!err.to_string().contains(value));
        assert!(!format!("{err:?}").contains(value));
    }

    #[test]
    fn forwarding_rejects_unreadable_generated_text_as_internal() {
        for value in UNREADABLE_TEXT {
            let err =
                build_intracluster_auth_headermap(&HeaderMap::new(), "t", "alice", Some(value))
                    .unwrap_err();
            assert_internal_without_leaking(err, "cluster secret hash", value);

            let err =
                build_intracluster_auth_headermap(&HeaderMap::new(), "t", value, Some("hash"))
                    .unwrap_err();
            assert_internal_without_leaking(err, "user id", value);

            let token = format!("Basic {value}");
            let err = build_intracluster_auth_headermap(&HeaderMap::new(), &token, "alice", None)
                .unwrap_err();
            assert_internal_without_leaking(err, "node token", value);
        }
    }

    #[test]
    fn forwarding_ignores_unused_generated_text() {
        // a copied credential wins over the node token, so a bad token is never encoded
        let req = headers(&[(
            "authorization",
            HeaderValue::from_bytes(b"Basic caf\xc3\xa9").unwrap(),
        )]);
        let map = build_intracluster_auth_headermap(&req, "Basic josé", "josé", None).unwrap();
        assert_eq!(
            map.get(reqwest::header::AUTHORIZATION).unwrap().as_bytes(),
            b"Basic caf\xc3\xa9"
        );
        assert!(map.get("intra-cluster-userid").is_none());
    }
}
