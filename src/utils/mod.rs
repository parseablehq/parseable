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
pub mod arrow;
pub mod disk;
pub mod error;
pub mod header_parsing;
pub mod human_size;
pub mod json;
pub mod time;
pub mod uid;
pub mod update;

use std::fmt::{self, Display};

use crate::handlers::TENANT_ID;
use crate::handlers::http::middleware::{CLUSTER_SECRET, CLUSTER_SECRET_HEADER};
use crate::handlers::http::rbac::RBACError;
use crate::parseable::{DEFAULT_TENANT, PARSEABLE};
use crate::query::resolve_stream_names;
use crate::rbac::Users;
use crate::rbac::map::{SessionKey, sessions};
use crate::rbac::role::{Action, ParseableResourceType, Permission};
use actix::extract_session_key_from_req;
use actix_web::dev::ServiceRequest;
use actix_web::http::header::HeaderMap;
use actix_web::{FromRequest, HttpRequest};
use actix_web_httpauth::extractors::basic::BasicAuth;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime, Utc};
use derive_more::derive::FromStr;
use once_cell::sync::Lazy;
use regex::Regex;

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone, Copy, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub enum LogicalOperator {
    And,
    Or,
}

impl Display for LogicalOperator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LogicalOperator::And => write!(f, "AND"),
            LogicalOperator::Or => write!(f, "OR"),
        }
    }
}

#[derive(
    Debug, serde::Serialize, serde::Deserialize, Clone, Copy, FromStr, PartialEq, Eq, Hash,
)]
#[serde(rename_all = "camelCase")]
pub enum WhereConfigOperator {
    #[serde(rename = "=")]
    Equal,
    #[serde(rename = "!=")]
    NotEqual,
    #[serde(rename = "<")]
    LessThan,
    #[serde(rename = ">")]
    GreaterThan,
    #[serde(rename = "<=")]
    LessThanOrEqual,
    #[serde(rename = ">=")]
    GreaterThanOrEqual,
    #[serde(rename = "is null")]
    IsNull,
    #[serde(rename = "is not null")]
    IsNotNull,
    #[serde(rename = "ilike")]
    ILike,
    #[serde(rename = "contains")]
    Contains,
    #[serde(rename = "begins with")]
    BeginsWith,
    #[serde(rename = "ends with")]
    EndsWith,
    #[serde(rename = "does not contain")]
    DoesNotContain,
    #[serde(rename = "does not begin with")]
    DoesNotBeginWith,
    #[serde(rename = "does not end with")]
    DoesNotEndWith,
    #[serde(rename = "matches pattern")]
    MatchesPattern,
}

impl WhereConfigOperator {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "!=",
            Self::LessThan => "<",
            Self::GreaterThan => ">",
            Self::LessThanOrEqual => "<=",
            Self::GreaterThanOrEqual => ">=",
            Self::IsNull => "is null",
            Self::IsNotNull => "is not null",
            Self::ILike => "ilike",
            Self::Contains => "contains",
            Self::BeginsWith => "begins with",
            Self::EndsWith => "ends with",
            Self::DoesNotContain => "does not contain",
            Self::DoesNotBeginWith => "does not begin with",
            Self::DoesNotEndWith => "does not end with",
            Self::MatchesPattern => "matches pattern",
        }
    }
}

impl Display for WhereConfigOperator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone, PartialEq, Eq, Hash)]
pub struct ConditionConfig {
    pub column: String,
    pub operator: WhereConfigOperator,
    pub value: Option<String>,
    #[serde(rename = "type", default)]
    pub column_type: Option<String>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub struct Conditions {
    pub operator: Option<LogicalOperator>,
    #[serde(default)]
    pub condition_config: Vec<ConditionConfig>,
    /// Nested condition groups for complex logic like (A OR B) AND (C OR D).
    pub groups: Option<Vec<Conditions>>,
}

impl Conditions {
    fn format_condition(condition: &ConditionConfig) -> String {
        match condition.value.as_ref().filter(|value| !value.is_empty()) {
            Some(value) => format!("{} {} {}", condition.column, condition.operator, value),
            None => format!("{} {}", condition.column, condition.operator),
        }
    }

    pub fn generate_filter_message(&self) -> String {
        let operator = self.operator.as_ref().unwrap_or(&LogicalOperator::And);
        let separator = format!(" {operator} ");
        let condition_parts = self
            .condition_config
            .iter()
            .map(Self::format_condition)
            .collect::<Vec<_>>();
        let group_parts = self
            .groups
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(Conditions::generate_filter_message)
            .filter(|message| !message.is_empty())
            .map(|message| format!("({message})"))
            .collect::<Vec<_>>();
        let all_parts = condition_parts
            .iter()
            .chain(group_parts.iter())
            .map(String::as_str)
            .collect::<Vec<_>>();

        match all_parts.as_slice() {
            [] => String::default(),
            [only] => (*only).to_string(),
            _ => format!("[{}]", all_parts.join(&separator)),
        }
    }
}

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
    let creds = BasicAuth::extract(req.request()).into_inner();

    if let Ok(basic) = &creds {
        Users.mutate_request_with_basic_user(basic.user_id(), basic.password().unwrap(), req);
    } else if let Some(cookie) = req.cookie("session")
        && let Ok(ulid) = ulid::Ulid::from_string(cookie.value())
    {
        let key = SessionKey::SessionId(ulid);
        sessions().mutate_request_with_tenant(&key, req);
    };
}

pub fn get_user_from_request(req: &HttpRequest) -> Result<String, RBACError> {
    let session_key = extract_session_key_from_req(req).map_err(|_| RBACError::UserDoesNotExist)?;
    let user_id = Users.get_userid_from_session(&session_key);
    if user_id.is_none() {
        return Err(RBACError::UserDoesNotExist);
    }
    let (user_id, _) = user_id.unwrap();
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
        session @ SessionKey::SessionId(_) => {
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

pub fn get_tenant_id_from_request(req: &HttpRequest) -> Option<String> {
    req.headers()
        .get(TENANT_ID)
        .and_then(|tenant_value| tenant_value.to_str().ok())
        .map(str::to_owned)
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
    let tables = resolve_stream_names(query).map_err(|e| {
        actix_web::error::ErrorBadRequest(format!("Failed to extract table names: {e}"))
    })?;
    let tenant_id = get_tenant_id_from_key(session_key);
    let permissions = Users.get_permissions(session_key);
    user_auth_for_datasets(&permissions, &tables, &tenant_id).await
}

pub async fn user_auth_for_datasets(
    permissions: &[Permission],
    tables: &[String],
    tenant_id: &Option<String>,
) -> Result<(), actix_web::error::Error> {
    for table_name in tables {
        let mut authorized = false;

        // in permission check if user can run query on the stream.
        // also while iterating add any filter tags for this stream
        for permission in permissions.iter() {
            match permission {
                Permission::Resource(Action::All, _) => {
                    authorized = true;
                    break;
                }
                Permission::Resource(
                    Action::Query,
                    Some(ParseableResourceType::Stream(stream)),
                ) => {
                    // `stream` is the role's resource selector and may be the
                    // wildcard `*`; load the dataset being authorized instead.
                    if !PARSEABLE.check_or_load_stream(table_name, tenant_id).await {
                        return Err(actix_web::error::ErrorUnauthorized(format!(
                            "Stream not found: {table_name}"
                        )));
                    }
                    let is_internal =
                        PARSEABLE
                            .get_stream(table_name, tenant_id)
                            .is_ok_and(|stream| {
                                stream
                                    .get_stream_type()
                                    .eq(&crate::storage::StreamType::Internal)
                            });

                    if stream == table_name || stream == "*" || is_internal {
                        authorized = true;
                    }
                }
                // global query role
                Permission::Resource(Action::Query, None) => {
                    authorized = true;
                }
                Permission::Resource(Action::Query, Some(ParseableResourceType::All)) => {
                    authorized = true;
                }
                _ => (),
            }
        }

        if !authorized {
            return Err(actix_web::error::ErrorUnauthorized(format!(
                "User does not have access to stream- {table_name}"
            )));
        }
    }

    Ok(())
}

#[cfg(test)]
mod dataset_authorization_tests {
    use super::user_auth_for_datasets;
    use crate::rbac::role::{Action, ParseableResourceType, Permission};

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
    async fn all_datasets_query_permission_grants_query_access() {
        let permissions = [Permission::Resource(
            Action::Query,
            Some(ParseableResourceType::All),
        )];

        let result = user_auth_for_datasets(&permissions, &["any-stream".to_owned()], &None).await;

        assert!(result.is_ok());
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

pub fn create_intracluster_auth_headermap(
    req: &HeaderMap,
    node_token: &str,
    userid: &str,
) -> reqwest::header::HeaderMap {
    let mut map = reqwest::header::HeaderMap::new();
    let tenant_id = req
        .get(TENANT_ID)
        .and_then(|tenant_value| tenant_value.to_str().ok())
        .map(str::to_owned);
    if let Some((_, hash)) = CLUSTER_SECRET.get() {
        // also insert server secret along with other required headers for query forwarding
        map.insert(
            reqwest::header::HeaderName::from_static(CLUSTER_SECRET_HEADER),
            reqwest::header::HeaderValue::from_str(hash).unwrap(),
        );
        map.insert(
            reqwest::header::HeaderName::from_static("intra-cluster-tenant"),
            reqwest::header::HeaderValue::from_str(tenant_id.as_deref().unwrap_or(DEFAULT_TENANT))
                .unwrap(),
        );
        map.insert(
            reqwest::header::HeaderName::from_static("intra-cluster-userid"),
            reqwest::header::HeaderValue::from_str(userid).unwrap(),
        );
    } else if let Some(auth) = req.get(actix_web::http::header::AUTHORIZATION) {
        map.insert(
            reqwest::header::AUTHORIZATION,
            reqwest::header::HeaderValue::from_bytes(auth.as_bytes()).unwrap(),
        );
    } else if req.contains_key(actix_web::http::header::COOKIE) {
        // multiple cookies
        for cookie in req.get_all(actix_web::http::header::COOKIE) {
            map.insert(
                reqwest::header::COOKIE,
                reqwest::header::HeaderValue::from_bytes(cookie.as_bytes()).unwrap(),
            );
        }
    } else {
        map.insert(
            reqwest::header::AUTHORIZATION,
            reqwest::header::HeaderValue::from_str(node_token).unwrap(),
        );
    }
    map
}
