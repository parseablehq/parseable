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

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use base64::Engine;
use chrono::Utc;
use http::header::AUTHORIZATION;
use itertools::Itertools;
use once_cell::sync::Lazy;
use serde_json::{Value, json};
use tokio::sync::RwLock;
use tracing::{error, trace, warn};
use ulid::Ulid;
use url::Url;

use super::{
    ALERTS,
    outbound_http_policy::{self, AlertTargetKind},
};
use crate::{
    alerts::{AlertError, AlertState, Context, alert_traits::CallableTarget},
    metastore::{MetastoreError, metastore_traits::MetastoreObject},
    parseable::{DEFAULT_TENANT, PARSEABLE},
    storage::{ObjectStorageError, object_storage::target_json_path},
    utils::keyed_lock::{KeyedGuard, KeyedLocks},
};

const MAX_RUNTIME_ERROR_CHARS: usize = 1024;
const REDACTED_URL_ERROR: &str = "Request failed (URL details redacted)";
const INVALID_TARGET_CONFIGURATION: &str = "invalid alert target configuration";
pub const DEFAULT_SIGNING_HEADER: &str = "X-Signature";

/// Computes RFC 2104 HMAC-SHA256(key, message).
pub fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let digest = Sha256::digest(key);
        key_block[..digest.len()].copy_from_slice(&digest);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(message);
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_digest);
    outer.finalize().into()
}

/// Bound diagnostics and remove URL-bearing details before storage or API output.
/// Historic reqwest messages can include credentials in paths, query strings or userinfo.
pub fn safe_runtime_error(error: &str) -> String {
    if contains_http_url(error) {
        return REDACTED_URL_ERROR.into();
    }
    error.chars().take(MAX_RUNTIME_ERROR_CHARS).collect()
}

/// Whether `safe_runtime_error` would change `error`, so clean diagnostics are not reallocated.
pub(super) fn runtime_error_needs_redaction(error: &str) -> bool {
    contains_http_url(error)
        || (error.len() > MAX_RUNTIME_ERROR_CHARS
            && error.chars().nth(MAX_RUNTIME_ERROR_CHARS).is_some())
}

// Case-insensitive `http://` or `https://` marker, without allocating a lowercase copy.
fn contains_http_url(error: &str) -> bool {
    let bytes = error.as_bytes();
    error.match_indices("://").any(|(index, _)| {
        let ends_with = |scheme: &[u8]| {
            index >= scheme.len() && bytes[index - scheme.len()..index].eq_ignore_ascii_case(scheme)
        };
        ends_with(b"http") || ends_with(b"https")
    })
}

fn safe_delivery_error(error: reqwest::Error) -> String {
    safe_runtime_error(&error.without_url().to_string())
}

pub static TARGETS: Lazy<TargetConfigs> = Lazy::new(|| TargetConfigs {
    target_configs: RwLock::new(HashMap::new()),
    mutation_locks: KeyedLocks::default(),
});

#[derive(Debug)]
pub struct TargetConfigs {
    pub target_configs: RwLock<HashMap<String, HashMap<Ulid, Target>>>,
    /// One lock per tenant. `create`, `update` and `delete` hold their
    /// tenant's lock from the moment they look at the tenant's targets until
    /// the change is in storage and in `target_configs`, so on this node none
    /// of them acts on what another is about to change. Another tenant's
    /// requests do not wait, and neither do readers.
    ///
    /// It does not order writers on other nodes: two nodes can still store
    /// the same ID or name, and a node does not see targets another node
    /// stored after it loaded.
    mutation_locks: KeyedLocks<String>,
}

impl TargetConfigs {
    /// Loads alerts from disk, blocks
    pub async fn load(&self) -> anyhow::Result<()> {
        let targets = PARSEABLE.metastore.get_targets().await?;
        let mut map = self.target_configs.write().await;
        for (tenant_id, targets) in targets {
            let inner = targets
                .into_iter()
                .map(|mut t| {
                    t.tenant = Some(tenant_id.clone());
                    (t.id, t)
                })
                .collect();
            map.insert(tenant_id, inner);
        }

        Ok(())
    }

    async fn lock_tenant(&self, tenant_id: &Option<String>) -> KeyedGuard<'_, String> {
        self.mutation_locks
            .lock(tenant_id.as_deref().unwrap_or(DEFAULT_TENANT).to_owned())
            .await
    }

    /// Stores a new target. `Conflict` when its tenant already has a target
    /// with this ID or this name: a create never replaces a target. Another
    /// tenant's targets are not looked at.
    pub async fn create(&self, target: Target) -> Result<(), AlertError> {
        let _mutation = self.lock_tenant(&target.tenant).await;
        let tenant_id = target.tenant.as_deref().unwrap_or(DEFAULT_TENANT);
        if let Some(targets) = self.target_configs.read().await.get(tenant_id) {
            if targets.contains_key(&target.id) {
                return Err(AlertError::Conflict(format!(
                    "Target ID {} already exists",
                    target.id
                )));
            }
            if targets
                .values()
                .any(|existing| existing.name == target.name)
            {
                return Err(AlertError::Conflict(format!(
                    "Target name {:?} already exists",
                    target.name
                )));
            }
        }
        self.store(target).await
    }

    /// Replaces a target the tenant has, under the same name. The target is
    /// looked up again here, under the tenant's lock: the caller's own lookup
    /// may be older than a delete of this target, or than a delete and a
    /// create that reused its ID.
    pub async fn update(&self, target: Target) -> Result<(), AlertError> {
        let _mutation = self.lock_tenant(&target.tenant).await;
        let tenant_id = target.tenant.as_deref().unwrap_or(DEFAULT_TENANT);
        match self
            .target_configs
            .read()
            .await
            .get(tenant_id)
            .and_then(|targets| targets.get(&target.id))
        {
            None => return Err(AlertError::InvalidTargetID(target.id.to_string())),
            Some(existing) if existing.name != target.name => {
                return Err(AlertError::InvalidTargetModification(
                    "Can't modify target name".to_string(),
                ));
            }
            Some(_) => {}
        }
        self.store(target).await
    }

    /// Writes the target to storage, then to memory. Callers hold the
    /// tenant's mutation lock.
    async fn store(&self, target: Target) -> Result<(), AlertError> {
        PARSEABLE
            .metastore
            .put_target(&target, &target.tenant)
            .await?;
        let mut map = self.target_configs.write().await;
        let tenant_id = target.tenant.as_deref().unwrap_or(DEFAULT_TENANT);
        map.entry(tenant_id.to_owned())
            .or_default()
            .insert(target.id, target);
        Ok(())
    }

    pub async fn delete_tenant(&self, tenant_id: &str) {
        let tenant = if tenant_id.is_empty() {
            DEFAULT_TENANT
        } else {
            tenant_id
        };
        let _mutation = self.lock_tenant(&Some(tenant.to_owned())).await;
        self.target_configs.write().await.remove(tenant);
    }

    pub async fn list(&self, tenant_id: &Option<String>) -> Result<Vec<Target>, AlertError> {
        let tenant_id = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let targets = if let Some(targets) = self.target_configs.read().await.get(tenant_id) {
            targets.values().cloned().collect_vec()
        } else {
            vec![]
        };
        Ok(targets)
    }

    pub async fn get_target_by_id(
        &self,
        target_id: &Ulid,
        tenant_id: &Option<String>,
    ) -> Result<Target, AlertError> {
        let tenant_id = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let target = if let Some(targets) = self.target_configs.read().await.get(tenant_id) {
            targets
                .get(target_id)
                .ok_or(AlertError::InvalidTargetID(target_id.to_string()))
                .cloned()?
        } else {
            return Err(AlertError::InvalidTargetID(target_id.to_string()));
        };

        Ok(target)
    }

    pub async fn delete(
        &self,
        target_id: &Ulid,
        tenant_id: &Option<String>,
    ) -> Result<Target, AlertError> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let _mutation = self.lock_tenant(tenant_id).await;
        // ensure that the target is not being used by any alert
        let guard = ALERTS.read().await;
        let alerts = if let Some(alerts) = guard.as_ref() {
            alerts
        } else {
            return Err(AlertError::CustomError("No AlertManager set".into()));
        };

        for alert in alerts.get_all_alerts(tenant_id).await.values() {
            if alert.get_targets().contains(target_id) {
                return Err(AlertError::TargetInUse);
            }
        }
        let target = self
            .target_configs
            .read()
            .await
            .get(tenant)
            .and_then(|targets| targets.get(target_id))
            .cloned()
            .ok_or(AlertError::InvalidTargetID(target_id.to_string()))?;
        // Storage first, memory after, both under the tenant's lock. A target
        // that storage still has stays listed, and no create can reuse the ID
        // while this delete of the stored object is still on its way.
        match PARSEABLE.metastore.delete_target(&target, tenant_id).await {
            Ok(()) => {}
            // Storage no longer has it: an earlier delete got that far and
            // did not get to finish here (its answer was lost, or the request
            // was dropped). There is nothing left to delete but this entry.
            Err(MetastoreError::ObjectStorageError(err)) if stored_object_is_missing(&err) => {}
            Err(err) => return Err(err.into()),
        }
        if let Some(targets) = self.target_configs.write().await.get_mut(tenant) {
            targets.remove(target_id);
        }
        Ok(target)
    }
}

/// Whether a storage error says the object is not there, as opposed to the
/// call having failed.
fn stored_object_is_missing(err: &ObjectStorageError) -> bool {
    match err {
        ObjectStorageError::NoSuchKey(_) => true,
        ObjectStorageError::IoError(err) => err.kind() == std::io::ErrorKind::NotFound,
        _ => false,
    }
}

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[serde(untagged)]
pub enum Retry {
    Infinite,
    Finite(usize),
}

impl Default for Retry {
    fn default() -> Self {
        Retry::Finite(1)
    }
}

/// Serialized in full so stored targets keep their credentials. Deserialization goes
/// through `TargetVerifier`, see the `Deserialize` impl below.
#[derive(Debug, serde::Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct Target {
    pub name: String,
    #[serde(flatten)]
    pub target: TargetType,
    #[serde(default = "Ulid::new")]
    pub id: Ulid,
    #[serde(rename = "tenantId")]
    pub tenant: Option<String>,
}

impl Target {
    pub async fn validate_outbound_policy(&self) -> Result<(), AlertError> {
        let tenant_id = &self.tenant;
        match &self.target {
            TargetType::Slack(target) => {
                outbound_http_policy::prepare_alert_target(
                    tenant_id,
                    &target.endpoint,
                    AlertTargetKind::Slack,
                    false,
                    None,
                )
                .await?;
            }
            TargetType::Other(target) => {
                let prepared = outbound_http_policy::prepare_alert_target(
                    tenant_id,
                    &target.endpoint,
                    AlertTargetKind::Webhook,
                    target.skip_tls_check,
                    Some(&target.headers),
                )
                .await?;
                if let Some(signing_header) = target.effective_signing_header() {
                    outbound_http_policy::validate_signing_header(
                        signing_header,
                        prepared.authorization_allowed,
                    )?;
                }
            }
            TargetType::AlertManager(target) => {
                let prepared = outbound_http_policy::prepare_alert_target(
                    tenant_id,
                    &target.endpoint,
                    AlertTargetKind::AlertManager,
                    target.skip_tls_check,
                    None,
                )
                .await?;
                if target.auth.is_some() && !prepared.authorization_allowed {
                    return Err(outbound_http_policy::OutboundPolicyError::DeniedHeader(
                        AUTHORIZATION.as_str().to_string(),
                    )
                    .into());
                }
            }
        }

        Ok(())
    }
    pub fn mask(self) -> Value {
        match self.target {
            TargetType::Slack(slack_web_hook) => {
                json!({
                   "name":self.name,
                   "type":"slack",
                   "endpoint":format!("{}://********", slack_web_hook.endpoint.scheme()),
                   "id":self.id
                })
            }
            TargetType::Other(other_web_hook) => {
                let safe_headers: HashMap<String, String> = other_web_hook
                    .headers
                    .keys()
                    .map(|k| (k.clone(), "********".to_string()))
                    .collect();
                let mut masked = json!({
                    "name":self.name,
                    "type":"webhook",
                    "endpoint": format!("{}://********", other_web_hook.endpoint.scheme()),
                    "headers":safe_headers,
                    "skipTlsCheck":other_web_hook.skip_tls_check,
                    "id":self.id
                });
                if let Some(signing_header) = other_web_hook.effective_signing_header() {
                    let map = masked.as_object_mut().expect("masked target is an object");
                    map.insert("signingSecret".to_string(), json!("********"));
                    map.insert("signingHeader".to_string(), json!(signing_header));
                }
                masked
            }
            TargetType::AlertManager(alert_manager) => {
                let endpoint = format!("{}://********", alert_manager.endpoint.scheme());
                if alert_manager.auth.is_some() {
                    json!({
                        "name":self.name,
                        "type":"webhook",
                        "endpoint":endpoint,
                        "username":"********",
                        "password":"********",
                        "skipTlsCheck":alert_manager.skip_tls_check,
                        "id":self.id
                    })
                } else {
                    json!({
                        "name":self.name,
                        "type":"webhook",
                        "endpoint":endpoint,
                        "username":Value::Null,
                        "password":Value::Null,
                        "skipTlsCheck":alert_manager.skip_tls_check,
                        "id":self.id
                    })
                }
            }
        }
    }

    pub fn alertmanager(&self) -> Option<&AlertManager> {
        match &self.target {
            TargetType::AlertManager(target) => Some(target),
            _ => None,
        }
    }

    /// Delivery with an observable result for the persisted PromQL notification outbox.
    /// Alertmanager receives `alerts`, which keep the series labels; Slack and
    /// webhook targets receive `message`.
    pub async fn deliver_promql(
        &self,
        tenant: &Option<String>,
        message: &str,
        alerts: &[Value],
    ) -> Result<(), String> {
        let request = match &self.target {
            TargetType::Slack(target) => {
                let prepared = outbound_http_policy::prepare_alert_target(
                    tenant,
                    &target.endpoint,
                    AlertTargetKind::Slack,
                    false,
                    None,
                )
                .await
                .map_err(|e| e.sanitized_message().to_string())?;
                prepared
                    .client
                    .post(target.endpoint.clone())
                    .json(&serde_json::json!({"text": message}))
            }
            TargetType::Other(target) => {
                let mut prepared = outbound_http_policy::prepare_alert_target(
                    tenant,
                    &target.endpoint,
                    AlertTargetKind::Webhook,
                    target.skip_tls_check,
                    Some(&target.headers),
                )
                .await
                .map_err(|e| e.sanitized_message().to_string())?;
                target
                    .sign_request(&mut prepared, message.as_bytes())
                    .map_err(|e| e.sanitized_message().to_string())?;
                prepared
                    .client
                    .post(target.endpoint.clone())
                    .headers(prepared.headers)
                    .body(message.to_owned())
            }
            TargetType::AlertManager(target) => return target.post_promql(tenant, alerts).await,
        };
        request
            .send()
            .await
            .map_err(safe_delivery_error)?
            .error_for_status()
            .map_err(safe_delivery_error)?;
        Ok(())
    }

    pub fn call(&self, context: Context) {
        trace!("target.call context- {context:?}");
        let timeout = context.notification_config.clone();
        let target_state = timeout.state_for_target(self.id);
        let resolves = context.alert_info.alert_state;
        let mut state = target_state.lock().unwrap();
        trace!("target.call state- {state:?}");
        state.alert_state = resolves;

        match resolves {
            AlertState::Triggered => {
                if !state.timed_out {
                    // call once and then start sleeping
                    // reduce repeats by 1
                    call_target(self.target.clone(), self.tenant.clone(), context.clone());
                    // set state
                    state.timed_out = true;
                    state.awaiting_resolve = true;
                    drop(state);
                    self.spawn_timeout_task(&timeout, target_state, context.clone());
                }
            }
            alert_state @ AlertState::NotTriggered => {
                state.alert_state = alert_state;
                if state.timed_out {
                    // if in timeout and resolve came in, only process if it's the first one ( awaiting resolve )
                    if state.awaiting_resolve {
                        state.awaiting_resolve = false;
                    } else {
                        // no further resolve will be considered in timeout period
                        return;
                    }
                }

                call_target(self.target.clone(), self.tenant.clone(), context);
            }
            // do not send out any notifs
            // (an eval should not have run!)
            AlertState::Disabled => {}
        }
    }

    fn spawn_timeout_task(
        &self,
        target_timeout: &NotificationConfig,
        state: Arc<Mutex<TimeoutState>>,
        alert_context: Context,
    ) {
        trace!("repeat-\n{target_timeout:?}");
        let retry = target_timeout.times;
        let timeout = target_timeout.interval;
        let target = self.target.clone();
        let alert_id = alert_context.alert_info.alert_id;
        let tenant_id = self.tenant.clone();

        let sleep_and_check_if_call =
            move |timeout_state: Arc<Mutex<TimeoutState>>, current_state: AlertState| async move {
                tokio::time::sleep(Duration::from_secs(timeout * 60)).await;

                let mut state = timeout_state.lock().unwrap();

                if current_state == AlertState::Triggered {
                    state.awaiting_resolve = true;
                    true
                } else {
                    state.timed_out = false;
                    false
                }
            };

        trace!("Spawning retry task");
        tokio::spawn(async move {
            // Get alerts manager reference once at the start
            let alerts = {
                let guard = ALERTS.read().await;
                if let Some(alerts) = guard.as_ref() {
                    alerts.clone()
                } else {
                    error!("No AlertManager set for alert_id: {alert_id}, stopping timeout task");
                    *state.lock().unwrap() = TimeoutState::default();
                    return;
                }
            }; // Lock released immediately

            match retry {
                Retry::Infinite => loop {
                    let current_state = if let Ok(state) =
                        alerts.get_state(alert_id, &tenant_id).await
                    {
                        state
                    } else {
                        *state.lock().unwrap() = TimeoutState::default();
                        warn!(
                            "Unable to fetch state for given alert_id- {alert_id}, stopping target notifs"
                        );
                        return;
                    };

                    let should_call =
                        sleep_and_check_if_call(Arc::clone(&state), current_state).await;
                    if should_call {
                        call_target(target.clone(), tenant_id.clone(), alert_context.clone())
                    }
                },
                Retry::Finite(times) => {
                    for _ in 0..times.saturating_sub(1) {
                        let current_state = if let Ok(state) =
                            alerts.get_state(alert_id, &tenant_id).await
                        {
                            state
                        } else {
                            *state.lock().unwrap() = TimeoutState::default();
                            warn!(
                                "Unable to fetch state for given alert_id- {alert_id}, stopping target notifs"
                            );
                            return;
                        };

                        let should_call =
                            sleep_and_check_if_call(Arc::clone(&state), current_state).await;
                        if should_call {
                            call_target(target.clone(), tenant_id.clone(), alert_context.clone())
                        }
                    }
                }
            }
            *state.lock().unwrap() = TimeoutState::default();
        });
    }
}

impl MetastoreObject for Target {
    fn get_object_path(&self) -> String {
        target_json_path(&self.id, &self.tenant).to_string()
    }

    fn get_object_id(&self) -> String {
        self.id.to_string()
    }
}

fn call_target(target: TargetType, tenant_id: Option<String>, context: Context) {
    trace!("Calling target with context- {context:?}");
    tokio::spawn(async move { target.call(&tenant_id, &context).await });
}

#[derive(Debug, serde::Deserialize)]
pub struct NotificationConfigVerifier {
    interval: Option<u64>,
    times: Option<usize>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TargetVerifier {
    pub name: String,
    #[serde(flatten)]
    pub target: TargetType,
    #[serde(default)]
    pub notification_config: Option<NotificationConfigVerifier>,
    #[serde(default = "Ulid::new")]
    pub id: Ulid,
    #[serde(alias = "tenant")]
    pub tenant_id: Option<String>,
}

impl TryFrom<TargetVerifier> for Target {
    type Error = String;

    fn try_from(mut value: TargetVerifier) -> Result<Self, Self::Error> {
        let mut timeout = NotificationConfig::default();

        // Default is Infinite in case of alertmanager
        if matches!(value.target, TargetType::AlertManager(_)) {
            timeout.times = Retry::Infinite
        }

        if let TargetType::Other(ref mut hook) = value.target {
            if let Some(ref secret) = hook.signing_secret
                && secret.is_empty()
            {
                return Err("signingSecret must not be empty".to_string());
            }
            hook.signing_header = hook
                .signing_header
                .take()
                .map(|header| header.trim().to_owned())
                .filter(|header| !header.is_empty());
            if hook.signing_header.is_some() && hook.signing_secret.is_none() {
                return Err("signingHeader requires signingSecret".to_string());
            }
        }

        if let Some(notification_config) = value.notification_config {
            let interval = notification_config.interval.map(|ref interval| *interval);

            if let Some(interval) = interval {
                timeout.interval = interval
            }

            if let Some(times) = notification_config.times {
                timeout.times = Retry::Finite(times)
            }
        }

        Ok(Target {
            name: value.name,
            target: value.target,
            id: value.id,
            tenant: value.tenant_id,
        })
    }
}

// Serde errors echo rejected values (for example an endpoint string or a header value),
// which may be secrets. Report one generic error to HTTP, tool and stored-target callers.
impl<'de> serde::Deserialize<'de> for Target {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let verifier = <TargetVerifier as serde::Deserialize>::deserialize(deserializer)
            .map_err(|_| <D::Error as serde::de::Error>::custom(INVALID_TARGET_CONFIGURATION))?;
        Target::try_from(verifier)
            .map_err(|_| <D::Error as serde::de::Error>::custom(INVALID_TARGET_CONFIGURATION))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[serde(tag = "type")]
#[serde(deny_unknown_fields)]
pub enum TargetType {
    #[serde(rename = "slack")]
    Slack(SlackWebHook),
    #[serde(rename = "webhook")]
    Other(OtherWebHook),
    #[serde(rename = "alertManager")]
    AlertManager(AlertManager),
}

impl TargetType {
    pub async fn call(&self, tenant_id: &Option<String>, payload: &Context) {
        match self {
            TargetType::Slack(target) => target.call(tenant_id, payload).await,
            TargetType::Other(target) => target.call(tenant_id, payload).await,
            TargetType::AlertManager(target) => target.call(tenant_id, payload).await,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SlackWebHook {
    endpoint: Url,
}

#[async_trait]
impl CallableTarget for SlackWebHook {
    async fn call(&self, tenant_id: &Option<String>, payload: &Context) {
        let alert = match payload.alert_info.alert_state {
            AlertState::Triggered => {
                serde_json::json!({ "text": payload.message })
            }
            AlertState::NotTriggered => {
                serde_json::json!({ "text": payload.default_resolved_string() })
            }
            AlertState::Disabled => {
                serde_json::json!({ "text": payload.default_disabled_string() })
            }
        };
        // Revalidate immediately before delivery because stored targets and DNS can change.
        let prepared = match outbound_http_policy::prepare_alert_target(
            tenant_id,
            &self.endpoint,
            AlertTargetKind::Slack,
            false,
            None,
        )
        .await
        {
            Ok(prepared) => prepared,
            Err(err) => {
                error!(
                    "Slack alert target rejected by outbound policy:{}",
                    err.sanitized_message()
                );
                return;
            }
        };
        if let Err(e) = prepared
            .client
            .post(self.endpoint.clone())
            .json(&alert)
            .send()
            .await
        {
            error!(
                "Couldn't make call to webhook, error:{}",
                safe_delivery_error(e)
            )
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OtherWebHook {
    endpoint: Url,
    #[serde(default)]
    headers: HashMap<String, String>,
    #[serde(default)]
    skip_tls_check: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    signing_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    signing_header: Option<String>,
}

impl OtherWebHook {
    pub fn effective_signing_header(&self) -> Option<&str> {
        self.signing_secret.as_ref().map(|_| {
            self.signing_header
                .as_deref()
                .unwrap_or(DEFAULT_SIGNING_HEADER)
        })
    }

    fn sign_request(
        &self,
        prepared: &mut outbound_http_policy::PreparedAlertTarget,
        body: &[u8],
    ) -> Result<(), outbound_http_policy::OutboundPolicyError> {
        let Some(secret) = self.signing_secret.as_deref() else {
            return Ok(());
        };
        let header = self
            .signing_header
            .as_deref()
            .unwrap_or(DEFAULT_SIGNING_HEADER);
        let header_name =
            outbound_http_policy::validate_signing_header(header, prepared.authorization_allowed)?;
        let signature = format!(
            "sha256={}",
            hex::encode(hmac_sha256(secret.as_bytes(), body))
        );
        let header_value = http::HeaderValue::from_str(&signature).map_err(|_| {
            outbound_http_policy::OutboundPolicyError::InvalidHeaderValue(header.to_owned())
        })?;
        prepared.headers.insert(header_name, header_value);
        Ok(())
    }
}

#[async_trait]
impl CallableTarget for OtherWebHook {
    async fn call(&self, tenant_id: &Option<String>, payload: &Context) {
        let alert = match payload.alert_info.alert_state {
            AlertState::Triggered => payload.message.clone(),
            AlertState::NotTriggered => payload.default_resolved_string(),
            AlertState::Disabled => payload.default_disabled_string(),
        };
        let mut prepared = match outbound_http_policy::prepare_alert_target(
            tenant_id,
            &self.endpoint,
            AlertTargetKind::Webhook,
            self.skip_tls_check,
            Some(&self.headers),
        )
        .await
        {
            Ok(prepared) => prepared,
            Err(err) => {
                error!(
                    "Webhook alert target rejected by outbound policy:{}",
                    err.sanitized_message()
                );
                return;
            }
        };
        if let Err(err) = self.sign_request(&mut prepared, alert.as_bytes()) {
            error!(
                "Webhook alert target rejected by outbound policy:{}",
                err.sanitized_message()
            );
            return;
        }
        let request = prepared
            .client
            .post(self.endpoint.clone())
            .headers(prepared.headers);
        if let Err(e) = request.body(alert).send().await {
            error!(
                "Couldn't make call to webhook, error:{}",
                safe_delivery_error(e)
            )
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertManager {
    endpoint: Url,
    #[serde(default)]
    skip_tls_check: bool,
    #[serde(flatten)]
    auth: Option<Auth>,
}

impl AlertManager {
    /// Post a batch of PromQL alerts, each already carrying its labels and `endsAt`.
    pub async fn post_promql(
        &self,
        tenant: &Option<String>,
        alerts: &[Value],
    ) -> Result<(), String> {
        let prepared = outbound_http_policy::prepare_alert_target(
            tenant,
            &self.endpoint,
            AlertTargetKind::AlertManager,
            self.skip_tls_check,
            None,
        )
        .await
        .map_err(|e| e.sanitized_message().to_string())?;
        let mut request = prepared.client.post(self.endpoint.clone()).json(alerts);
        if let Some(auth) = &self.auth {
            if !prepared.authorization_allowed {
                return Err("Target credentials blocked by outbound policy".into());
            }
            request = request.basic_auth(&auth.username, Some(&auth.password));
        }
        request
            .send()
            .await
            .map_err(safe_delivery_error)?
            .error_for_status()
            .map_err(safe_delivery_error)?;
        Ok(())
    }
}

#[async_trait]
impl CallableTarget for AlertManager {
    async fn call(&self, tenant_id: &Option<String>, payload: &Context) {
        let mut alerts = serde_json::json!([{
          "labels": {
            "alertname": payload.alert_info.alert_name,
            // "stream": payload.stream,
            "deployment_instance": payload.deployment_info.deployment_instance,
            "deployment_id": payload.deployment_info.deployment_id,
            "deployment_mode": payload.deployment_info.deployment_mode
            },
          "annotations": {
            "message": "MESSAGE",
            "reason": "REASON"
          }
        }]);

        let alert = &mut alerts[0];

        // fill in status label accordingly
        match payload.alert_info.alert_state {
            AlertState::Triggered => alert["labels"]["status"] = "triggered".into(),
            AlertState::NotTriggered => {
                alert["labels"]["status"] = "not-triggered".into();
                alert["annotations"]["reason"] =
                    serde_json::Value::String(payload.default_resolved_string());
                alert["endsAt"] = Utc::now()
                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
                    .into();
            }
            AlertState::Disabled => alert["labels"]["status"] = "disabled".into(),
        };

        let prepared = match outbound_http_policy::prepare_alert_target(
            tenant_id,
            &self.endpoint,
            AlertTargetKind::AlertManager,
            self.skip_tls_check,
            None,
        )
        .await
        {
            Ok(prepared) => prepared,
            Err(err) => {
                error!(
                    "Alertmanager target rejected by outbound policy:{}",
                    err.sanitized_message()
                );
                return;
            }
        };

        let mut request = prepared.client.post(self.endpoint.clone()).json(&alerts);
        if let Some(Auth { username, password }) = &self.auth {
            // Credentials are only safe when the destination itself is explicitly allowlisted.
            if !prepared.authorization_allowed {
                error!(
                    "Alertmanager credentials blocked by outbound policy: destination is not explicitly allowlisted"
                );
                return;
            }
            let basic_auth_value = "Basic ".to_string()
                + &base64::prelude::BASE64_STANDARD.encode(format!("{username}:{password}"));
            request = request.header(AUTHORIZATION, basic_auth_value);
        }
        if let Err(e) = request.send().await {
            error!(
                "Couldn't make call to alertmanager, error:{}",
                safe_delivery_error(e)
            )
        }
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
pub struct NotificationConfig {
    pub interval: u64,
    #[serde(skip)]
    pub times: Retry,
    #[serde(skip)]
    pub target_states: Arc<Mutex<HashMap<Ulid, Arc<Mutex<TimeoutState>>>>>,
}

impl NotificationConfig {
    /// Returns the independent `TimeoutState` for a specific alert target so
    /// notifying target #1 never puts targets #2..N into timeout.
    pub fn state_for_target(&self, target_id: Ulid) -> Arc<Mutex<TimeoutState>> {
        let mut states = self.target_states.lock().unwrap();
        Arc::clone(states.entry(target_id).or_default())
    }
}

impl Default for NotificationConfig {
    fn default() -> Self {
        Self {
            interval: 1,
            times: Retry::default(),
            target_states: Arc::default(),
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct TimeoutState {
    pub alert_state: AlertState,
    pub timed_out: bool,
    pub awaiting_resolve: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Auth {
    username: String,
    password: String,
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        thread::JoinHandle,
    };

    use super::*;
    use crate::alerts::{
        AlertInfo, DeploymentInfo, NotificationState,
        outbound_http_policy::{ALERT_TARGET_POLICY, AlertTargetPolicyConfig},
    };

    fn conflict_target(name: &str, id: Ulid, tenant: &str) -> Target {
        Target {
            name: name.to_owned(),
            id,
            tenant: Some(tenant.to_owned()),
            target: TargetType::Other(OtherWebHook {
                endpoint: "https://example.com/hook".parse().unwrap(),
                headers: HashMap::new(),
                skip_tls_check: false,
                signing_secret: None,
                signing_header: None,
            }),
        }
    }

    fn empty_configs() -> TargetConfigs {
        TargetConfigs {
            target_configs: RwLock::new(HashMap::new()),
            mutation_locks: KeyedLocks::default(),
        }
    }

    async fn insert_stored(configs: &TargetConfigs, target: &Target) {
        configs
            .target_configs
            .write()
            .await
            .entry(target.tenant.clone().unwrap())
            .or_default()
            .insert(target.id, target.clone());
    }

    async fn assert_only(configs: &TargetConfigs, original: &Target) {
        let targets = configs.list(&original.tenant).await.unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].id, original.id);
        assert_eq!(targets[0].name, original.name);
        assert_eq!(targets[0].target, original.target);
    }

    #[tokio::test]
    async fn create_rejects_duplicate_id_without_changing_original() {
        use actix_web::ResponseError;
        let configs = empty_configs();
        let original = conflict_target("original", Ulid::new(), "target-conflict-test");
        insert_stored(&configs, &original).await;

        let error = configs
            .create(conflict_target(
                "different",
                original.id,
                "target-conflict-test",
            ))
            .await
            .unwrap_err();

        assert_eq!(error.status_code(), actix_web::http::StatusCode::CONFLICT);
        assert_eq!(
            error.to_string(),
            format!("Target ID {} already exists", original.id)
        );
        assert_only(&configs, &original).await;
    }

    #[tokio::test]
    async fn create_rejects_duplicate_name_without_changing_original() {
        use actix_web::ResponseError;
        let configs = empty_configs();
        let original = conflict_target("original", Ulid::new(), "target-conflict-test");
        insert_stored(&configs, &original).await;

        let error = configs
            .create(conflict_target(
                "original",
                Ulid::new(),
                "target-conflict-test",
            ))
            .await
            .unwrap_err();

        assert_eq!(error.status_code(), actix_web::http::StatusCode::CONFLICT);
        assert_eq!(error.to_string(), "Target name \"original\" already exists");
        assert_only(&configs, &original).await;
    }

    /// Both creates wait for the mutation in progress and then see what it
    /// stored: the check is not made before the lock is held.
    #[tokio::test]
    async fn concurrent_creates_recheck_after_a_target_is_saved() {
        use actix_web::ResponseError;
        let configs = Arc::new(empty_configs());
        let original = conflict_target("original", Ulid::new(), "target-conflict-test");
        let guard = configs
            .lock_tenant(&Some("target-conflict-test".to_owned()))
            .await;

        let same_id = {
            let (configs, id) = (Arc::clone(&configs), original.id);
            tokio::spawn(async move {
                // The error itself cannot leave the task: it is not `Send`
                configs
                    .create(conflict_target("different", id, "target-conflict-test"))
                    .await
                    .map_err(|error| error.status_code())
            })
        };
        let same_name = {
            let configs = Arc::clone(&configs);
            tokio::spawn(async move {
                configs
                    .create(conflict_target(
                        "original",
                        Ulid::new(),
                        "target-conflict-test",
                    ))
                    .await
                    .map_err(|error| error.status_code())
            })
        };
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(!same_id.is_finished() && !same_name.is_finished());

        insert_stored(&configs, &original).await;
        drop(guard);

        for create in [same_id, same_name] {
            assert_eq!(
                create.await.unwrap(),
                Err(actix_web::http::StatusCode::CONFLICT)
            );
        }
        assert_only(&configs, &original).await;
    }

    #[tokio::test]
    async fn create_stores_a_new_target_and_keeps_tenants_apart() {
        crate::parseable::install_default_test_parseable();
        let configs = empty_configs();
        let (acme, globex) = (unique_tenant(), unique_tenant());
        let original = conflict_target("pager", Ulid::new(), &acme);

        configs.create(original.clone()).await.unwrap();
        assert_only(&configs, &original).await;

        // The same ID and name in another tenant is another target
        let other = conflict_target("pager", original.id, &globex);
        configs.create(other.clone()).await.unwrap();
        assert_only(&configs, &other).await;
        assert_only(&configs, &original).await;

        // A different ID and name in the first tenant is accepted too
        configs
            .create(conflict_target("email", Ulid::new(), &acme))
            .await
            .unwrap();
        assert_eq!(configs.list(&original.tenant).await.unwrap().len(), 2);

        for target in configs
            .list(&original.tenant)
            .await
            .unwrap()
            .into_iter()
            .chain([other])
        {
            let _ = PARSEABLE
                .metastore
                .delete_target(&target, &target.tenant)
                .await;
        }
    }

    /// One tenant's mutation in progress makes that tenant's creates wait,
    /// not another tenant's.
    #[tokio::test]
    async fn a_mutation_in_progress_only_delays_its_own_tenant() {
        crate::parseable::install_default_test_parseable();
        let configs = empty_configs();
        let (acme, globex) = (unique_tenant(), unique_tenant());
        let in_progress = configs.lock_tenant(&Some(acme.clone())).await;

        let other_tenant = conflict_target("pager", Ulid::new(), &globex);
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            configs.create(other_tenant.clone()),
        )
        .await
        .expect("another tenant's create does not wait")
        .unwrap();
        assert_only(&configs, &other_tenant).await;

        let same_tenant = conflict_target("pager", Ulid::new(), &acme);
        let waiting = configs.create(same_tenant.clone());
        tokio::pin!(waiting);
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        assert!(configs.list(&same_tenant.tenant).await.unwrap().is_empty());
        drop(in_progress);
        waiting.await.unwrap();
        assert_only(&configs, &same_tenant).await;

        // No tenant's lock is kept once nothing uses it
        assert_eq!(configs.mutation_locks.keys_in_use(), 0);
        for target in [other_tenant, same_tenant] {
            let _ = PARSEABLE
                .metastore
                .delete_target(&target, &target.tenant)
                .await;
        }
    }

    /// Update and delete take the tenant's lock too: neither acts while
    /// another mutation of the tenant's targets is in progress.
    #[tokio::test]
    async fn update_and_delete_wait_for_a_mutation_in_progress() {
        crate::parseable::install_default_test_parseable();
        crate::alerts::get_alert_manager().await;
        let configs = empty_configs();
        let tenant = unique_tenant();
        let original = conflict_target("pager", Ulid::new(), &tenant);
        configs.create(original.clone()).await.unwrap();
        let in_progress = configs.lock_tenant(&original.tenant).await;

        let update = configs.update(original.clone());
        let delete = configs.delete(&original.id, &original.tenant);
        tokio::pin!(update, delete);
        assert!(futures::poll!(update.as_mut()).is_pending());
        assert!(futures::poll!(delete.as_mut()).is_pending());
        assert_only(&configs, &original).await;

        drop(in_progress);
        // In the order they asked for the lock
        update.await.unwrap();
        assert_eq!(delete.await.unwrap().id, original.id);
        assert!(configs.list(&original.tenant).await.unwrap().is_empty());
    }

    /// A delete in progress and a create that reuses its ID: the create waits,
    /// so the delete cannot remove the new target's stored object.
    #[tokio::test]
    async fn create_reusing_the_id_of_a_delete_in_progress_stays_stored() {
        crate::parseable::install_default_test_parseable();
        crate::alerts::get_alert_manager().await;
        let configs = empty_configs();
        let tenant = unique_tenant();
        let original = conflict_target("pager", Ulid::new(), &tenant);
        let replacement = conflict_target("pager-again", original.id, &tenant);
        configs.create(original.clone()).await.unwrap();

        let (deleted, created) = tokio::join!(
            configs.delete(&original.id, &original.tenant),
            configs.create(replacement.clone()),
        );

        assert_eq!(deleted.unwrap().name, "pager");
        created.unwrap();
        assert_only(&configs, &replacement).await;
        // Deleting a stored object that is not there fails, so this shows the
        // replacement is in storage as well as in memory
        PARSEABLE
            .metastore
            .delete_target(&replacement, &replacement.tenant)
            .await
            .expect("the new target is stored");
    }

    #[tokio::test]
    async fn delete_keeps_a_target_that_storage_failed_to_delete() {
        crate::parseable::install_default_test_parseable();
        crate::alerts::get_alert_manager().await;
        let configs = empty_configs();
        // A tenant whose objects the store refuses to touch (the path leaves
        // its root): the storage call fails without saying the object is gone
        let original = conflict_target("pager", Ulid::new(), "..");
        insert_stored(&configs, &original).await;

        configs
            .delete(&original.id, &original.tenant)
            .await
            .expect_err("the store refused the delete");

        assert_only(&configs, &original).await;
    }

    /// A delete whose stored object is already gone (an earlier attempt
    /// deleted it and never got to finish) completes instead of failing for
    /// ever and leaving the target listed.
    #[tokio::test]
    async fn delete_finishes_when_storage_no_longer_has_the_target() {
        crate::parseable::install_default_test_parseable();
        crate::alerts::get_alert_manager().await;
        let configs = empty_configs();
        // Listed, but with no stored object
        let original = conflict_target("pager", Ulid::new(), &unique_tenant());
        insert_stored(&configs, &original).await;

        let deleted = configs
            .delete(&original.id, &original.tenant)
            .await
            .unwrap();

        assert_eq!(deleted.id, original.id);
        assert!(configs.list(&original.tenant).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn update_refuses_a_target_that_is_gone_or_was_renamed() {
        use actix_web::ResponseError;
        let configs = empty_configs();
        let tenant = unique_tenant();
        let original = conflict_target("pager", Ulid::new(), &tenant);

        // Deleted since the caller looked it up
        let error = configs.update(original.clone()).await.unwrap_err();
        assert!(matches!(error, AlertError::InvalidTargetID(_)), "{error}");
        assert!(configs.list(&original.tenant).await.unwrap().is_empty());

        // Deleted, and its ID reused by a target with another name
        let reused = conflict_target("email", original.id, &tenant);
        insert_stored(&configs, &reused).await;
        let error = configs.update(original.clone()).await.unwrap_err();
        assert!(
            matches!(error, AlertError::InvalidTargetModification(_)),
            "{error}"
        );
        assert_eq!(
            error.status_code(),
            actix_web::http::StatusCode::BAD_REQUEST
        );
        assert_only(&configs, &reused).await;
    }

    const SECRETS: [&str; 7] = [
        "SECRET-USERINFO",
        "SECRET-PATH-TOKEN",
        "SECRET-QUERY-TOKEN",
        "SECRET-FRAGMENT",
        "SECRET-HEADER-VALUE",
        "SECRET-AM-USER",
        "SECRET-AM-PASSWORD",
    ];

    fn secret_url(host: &str) -> Url {
        format!(
            "http://url-user:SECRET-USERINFO@{host}/hooks/SECRET-PATH-TOKEN?token=SECRET-QUERY-TOKEN#SECRET-FRAGMENT"
        )
        .parse()
        .unwrap()
    }

    fn named(target: TargetType, tenant: &str) -> Target {
        Target {
            name: "redaction-target".into(),
            target,
            id: Ulid::new(),
            tenant: Some(tenant.to_owned()),
        }
    }

    fn webhook(endpoint: Url) -> TargetType {
        TargetType::Other(OtherWebHook {
            endpoint,
            headers: HashMap::from([("X-Api-Key".into(), "SECRET-HEADER-VALUE".into())]),
            skip_tls_check: false,
            signing_secret: None,
            signing_header: None,
        })
    }

    fn alertmanager(endpoint: Url, with_auth: bool) -> TargetType {
        TargetType::AlertManager(AlertManager {
            endpoint,
            skip_tls_check: false,
            auth: with_auth.then(|| Auth {
                username: "SECRET-AM-USER".into(),
                password: "SECRET-AM-PASSWORD".into(),
            }),
        })
    }

    fn context() -> Context {
        Context::new(
            AlertInfo::new(
                Ulid::new(),
                "Redaction alert".into(),
                AlertState::Triggered,
                NotificationState::Notify,
                "high".into(),
            ),
            DeploymentInfo::new("instance".into(), Ulid::new(), "standalone".into()),
            NotificationConfig::default(),
            "alert message".into(),
        )
    }

    fn unique_tenant() -> String {
        format!("target-redaction-{}", Ulid::new())
    }

    /// Allow loopback delivery for one tenant only, as an operator allowlist would.
    async fn allow_loopback(tenant: &str) {
        ALERT_TARGET_POLICY.write().await.insert(
            tenant.to_owned(),
            AlertTargetPolicyConfig {
                allow_private: true,
                allowed_cidrs: vec!["127.0.0.1/32".into()],
                ..Default::default()
            },
        );
    }

    async fn remove_policy(tenant: &str) {
        ALERT_TARGET_POLICY.write().await.remove(tenant);
    }

    fn assert_redacted(text: &str, port: Option<u16>) {
        for secret in SECRETS {
            assert!(!text.contains(secret), "{secret} leaked in: {text}");
        }
        assert!(!text.contains("127.0.0.1"), "host leaked in: {text}");
        assert!(!text.contains("203.0.113.10"), "host leaked in: {text}");
        assert!(!text.contains("url-user"), "userinfo leaked in: {text}");
        if let Some(port) = port {
            assert!(
                !text.contains(&format!(":{port}")),
                "port leaked in: {text}"
            );
        }
    }

    /// Serve one request with `status` from a local loopback listener and
    /// return the raw request so callers can check what was delivered.
    fn serve_once(status: &'static str) -> (u16, JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let request = read_request(&mut stream);
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            request
        });
        (port, handle)
    }

    fn read_request(stream: &mut TcpStream) -> String {
        let mut data = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            let read = stream.read(&mut buf).unwrap_or(0);
            if read == 0 {
                break;
            }
            data.extend_from_slice(&buf[..read]);
            let Some(end) = data.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let head = String::from_utf8_lossy(&data[..end]).to_ascii_lowercase();
            let body_len = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .and_then(|len| len.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if data.len() >= end + 4 + body_len {
                break;
            }
        }
        String::from_utf8_lossy(&data).into_owned()
    }

    /// A loopback port with nothing listening, so connecting fails locally.
    fn refused_port() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    }

    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

    impl Write for CapturedLogs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Run `future` with a thread-local subscriber that records this crate's
    /// alert logs, so the actual formatted log lines can be checked.
    async fn capture_alert_logs(future: impl std::future::Future<Output = ()>) -> String {
        let logs = CapturedLogs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new(
                "parseable::alerts=trace",
            ))
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        future.await;
        String::from_utf8(logs.0.lock().unwrap().clone()).unwrap()
    }

    #[test]
    fn diagnostics_redact_url_secrets_and_bound_non_url_errors() {
        for error in [
            "request failed for https://user:secret@host/path",
            "HTTP://host/private-token",
            "hTtPs://host/path?token=secret#fragment",
            "error sending request for url (http://10.0.0.1:9093/api/v2/alerts)",
            "échec: https://hôte.example/路径?jeton=秘密",
            "first http://a.example/one then HTTPS://b.example/two",
            "prefixhttps://glued.example/token",
        ] {
            assert_eq!(safe_runtime_error(error), REDACTED_URL_ERROR, "{error}");
        }
        // A URL beyond the length cap is still redacted rather than truncated away.
        let late_url = format!("{}https://host/late-token", "x".repeat(3000));
        assert_eq!(safe_runtime_error(&late_url), REDACTED_URL_ERROR);

        for clean in [
            "Notification delivery timed out",
            "HTTP status server error (500 Internal Server Error)",
            "error sending request",
            "ftp://not-an-http-target",
            "Alert owner's dataset permission has been revoked",
        ] {
            assert_eq!(safe_runtime_error(clean), clean);
        }

        assert_eq!(safe_runtime_error(&"x".repeat(5000)).len(), 1024);
        let unicode = safe_runtime_error(&"é".repeat(5000));
        assert_eq!(unicode.chars().count(), 1024);
        assert_eq!(unicode.len(), 2048);
        assert_eq!(safe_runtime_error(&"x".repeat(1024)).len(), 1024);
    }

    #[test]
    fn diagnostics_redaction_is_idempotent_and_detects_needed_changes() {
        let long = "é".repeat(1500);
        let at_cap = "x".repeat(1024);
        let multibyte_at_cap = "é".repeat(1024);
        for error in [
            "https://user:secret@host/path",
            "Notification delivery timed out",
            long.as_str(),
            at_cap.as_str(),
            multibyte_at_cap.as_str(),
            "",
        ] {
            let once = safe_runtime_error(error);
            assert_eq!(safe_runtime_error(&once), once);
            assert!(!runtime_error_needs_redaction(&once));
            assert_eq!(
                runtime_error_needs_redaction(error),
                once != error,
                "{error}"
            );
        }
    }

    #[test]
    fn masked_targets_hide_urls_headers_and_credentials() {
        let tenant = unique_tenant();
        let slack = named(
            TargetType::Slack(SlackWebHook {
                endpoint: "https://hooks.slack.com/services/SECRET-PATH-TOKEN"
                    .parse()
                    .unwrap(),
            }),
            &tenant,
        );
        let id = slack.id;
        assert_eq!(
            slack.mask(),
            json!({"name":"redaction-target","type":"slack","endpoint":"https://********","id":id})
        );

        let other = named(webhook(secret_url("127.0.0.1:8080")), &tenant);
        let id = other.id;
        assert_eq!(
            other.mask(),
            json!({
                "name":"redaction-target","type":"webhook","endpoint":"http://********",
                "headers":{"X-Api-Key":"********"},"skipTlsCheck":false,"id":id
            })
        );

        let with_auth = named(alertmanager(secret_url("127.0.0.1:9093"), true), &tenant);
        let id = with_auth.id;
        assert_eq!(
            with_auth.mask(),
            json!({
                "name":"redaction-target","type":"webhook","endpoint":"http://********",
                "username":"********","password":"********","skipTlsCheck":false,"id":id
            })
        );

        let without_auth = named(alertmanager(secret_url("127.0.0.1:9093"), false), &tenant);
        let id = without_auth.id;
        assert_eq!(
            without_auth.mask(),
            json!({
                "name":"redaction-target","type":"webhook","endpoint":"http://********",
                "username":null,"password":null,"skipTlsCheck":false,"id":id
            })
        );
    }

    #[test]
    fn storage_serialization_keeps_credentials_and_round_trips() {
        let tenant = unique_tenant();
        for target in [
            named(
                TargetType::Slack(SlackWebHook {
                    endpoint: "https://hooks.slack.com/services/SECRET-PATH-TOKEN"
                        .parse()
                        .unwrap(),
                }),
                &tenant,
            ),
            named(webhook(secret_url("127.0.0.1:8080")), &tenant),
            named(alertmanager(secret_url("127.0.0.1:9093"), true), &tenant),
            named(alertmanager(secret_url("127.0.0.1:9093"), false), &tenant),
        ] {
            let stored = serde_json::to_string(&target).unwrap();
            assert!(stored.contains("SECRET-PATH-TOKEN"));
            if matches!(target.target, TargetType::Other(_)) {
                assert!(stored.contains("SECRET-HEADER-VALUE"));
            }
            if target.alertmanager().is_some_and(|am| am.auth.is_some()) {
                assert!(stored.contains("SECRET-AM-USER"));
                assert!(stored.contains("SECRET-AM-PASSWORD"));
            }
            let restored: Target = serde_json::from_str(&stored).unwrap();
            assert_eq!(restored.name, target.name);
            assert_eq!(restored.id, target.id);
            assert_eq!(restored.target, target.target);
        }
    }

    #[test]
    fn valid_target_requests_still_deserialize_through_the_verifier() {
        let id = Ulid::new();
        let target: Target = serde_json::from_value(json!({
            "name":"am","type":"alertManager","endpoint":"https://am.example/api/v2/alerts",
            "username":"user","password":"pass","skipTlsCheck":true,
            "notificationConfig":{"interval":5,"times":2},"id":id,"tenantId":"tenant-a"
        }))
        .unwrap();
        assert_eq!(target.id, id);
        assert_eq!(target.tenant.as_deref(), Some("tenant-a"));
        let am = target.alertmanager().unwrap();
        assert!(am.skip_tls_check);
        assert_eq!(
            am.auth,
            Some(Auth {
                username: "user".into(),
                password: "pass".into()
            })
        );

        let generated: Target = serde_json::from_value(json!({
            "name":"hook","type":"webhook","endpoint":"https://hook.example/x"
        }))
        .unwrap();
        assert!(matches!(generated.target, TargetType::Other(ref hook) if hook.headers.is_empty()));
    }

    #[test]
    fn invalid_secret_bearing_targets_report_generic_errors() {
        let cases = [
            json!({"name":"t","type":"webhook","endpoint":"not a url SECRET-ENDPOINT-VALUE"}),
            json!({"name":"t","type":"webhook","endpoint":"https://h.example","headers":{"X-Api-Key":424242}}),
            json!({"name":"t","type":"webhook","endpoint":"https://h.example","skipTlsCheck":"SECRET-BOOL-VALUE"}),
            json!({"name":"t","type":"alertManager","endpoint":"https://h.example","username":"SECRET-AUTH-USER","password":"SECRET-AUTH-PASSWORD","notificationConfig":{"interval":"SECRET-AUTH-INTERVAL"}}),
            json!({"name":"t","type":"SECRET-TYPE-VALUE","endpoint":"https://h.example"}),
            json!({"name":"t","type":"slack","endpoint":"https://hooks.slack.com/x","id":"SECRET-ID-VALUE"}),
        ];
        for case in cases {
            for error in [
                serde_json::from_value::<Target>(case.clone())
                    .unwrap_err()
                    .to_string(),
                serde_json::from_str::<Target>(&case.to_string())
                    .unwrap_err()
                    .to_string(),
            ] {
                assert!(error.starts_with(INVALID_TARGET_CONFIGURATION), "{error}");
                for secret in [
                    "SECRET-ENDPOINT-VALUE",
                    "424242",
                    "SECRET-BOOL-VALUE",
                    "SECRET-AUTH-USER",
                    "SECRET-AUTH-PASSWORD",
                    "SECRET-AUTH-INTERVAL",
                    "SECRET-TYPE-VALUE",
                    "SECRET-ID-VALUE",
                ] {
                    assert!(!error.contains(secret), "{secret} leaked in: {error}");
                }
            }
        }
    }

    #[tokio::test]
    async fn webhook_delivery_status_and_transport_errors_hide_urls() {
        let tenant = unique_tenant();
        allow_loopback(&tenant).await;

        let (port, server) = serve_once("500 Internal Server Error");
        let target = named(webhook(secret_url(&format!("127.0.0.1:{port}"))), &tenant);
        let status = target
            .deliver_promql(&target.tenant, "message", &[])
            .await
            .unwrap_err();
        let request = server.join().unwrap().to_ascii_lowercase();
        assert!(request.contains("x-api-key: secret-header-value"));
        assert!(status.contains("500"), "{status}");
        assert_redacted(&status, Some(port));

        let port = refused_port();
        let target = named(webhook(secret_url(&format!("127.0.0.1:{port}"))), &tenant);
        let transport = target
            .deliver_promql(&target.tenant, "message", &[])
            .await
            .unwrap_err();
        assert!(transport.contains("error sending request"), "{transport}");
        assert_redacted(&transport, Some(port));

        remove_policy(&tenant).await;
    }

    #[tokio::test]
    async fn alertmanager_delivery_status_and_transport_errors_hide_urls() {
        let tenant = unique_tenant();
        allow_loopback(&tenant).await;
        let alerts = [json!({"labels":{"alertname":"x"}})];

        let (port, server) = serve_once("503 Service Unavailable");
        let target = named(
            alertmanager(secret_url(&format!("127.0.0.1:{port}")), true),
            &tenant,
        );
        let status = target
            .deliver_promql(&target.tenant, "message", &alerts)
            .await
            .unwrap_err();
        let request = server.join().unwrap().to_ascii_lowercase();
        let credentials =
            base64::prelude::BASE64_STANDARD.encode("SECRET-AM-USER:SECRET-AM-PASSWORD");
        assert!(
            request.contains(&format!("authorization: basic {credentials}").to_ascii_lowercase())
        );
        assert!(status.contains("503"), "{status}");
        assert_redacted(&status, Some(port));

        let port = refused_port();
        let target = named(
            alertmanager(secret_url(&format!("127.0.0.1:{port}")), true),
            &tenant,
        );
        let transport = target
            .alertmanager()
            .unwrap()
            .post_promql(&target.tenant, &alerts)
            .await
            .unwrap_err();
        assert!(transport.contains("error sending request"), "{transport}");
        assert_redacted(&transport, Some(port));

        remove_policy(&tenant).await;
    }

    #[tokio::test]
    async fn delivery_policy_errors_use_sanitized_messages() {
        let tenant = unique_tenant();
        ALERT_TARGET_POLICY.write().await.insert(
            tenant.clone(),
            AlertTargetPolicyConfig {
                denied_domains: vec!["secret-denied.example".into()],
                ..Default::default()
            },
        );
        let denied = named(webhook(secret_url("secret-denied.example")), &tenant);
        let error = denied
            .deliver_promql(&denied.tenant, "message", &[])
            .await
            .unwrap_err();
        assert_eq!(error, "Target domain is denied by outbound policy");

        // Slack hosts are pinned before any DNS lookup, so this makes no request.
        let slack = named(
            TargetType::Slack(SlackWebHook {
                endpoint: "https://secret-slack-host.example/services/SECRET-PATH-TOKEN"
                    .parse()
                    .unwrap(),
            }),
            &tenant,
        );
        let error = slack
            .deliver_promql(&slack.tenant, "message", &[])
            .await
            .unwrap_err();
        assert_eq!(error, "Slack target host is invalid");

        // A public, non-allowlisted address may receive alerts but not credentials.
        let blocked = named(alertmanager(secret_url("203.0.113.10"), true), &tenant);
        let error = blocked
            .deliver_promql(&blocked.tenant, "message", &[])
            .await
            .unwrap_err();
        assert_eq!(error, "Target credentials blocked by outbound policy");

        remove_policy(&tenant).await;
    }

    #[tokio::test]
    async fn legacy_delivery_logs_hide_urls_and_credentials() {
        let tenant = unique_tenant();
        allow_loopback(&tenant).await;
        let tenant_id = Some(tenant.clone());
        let webhook_port = refused_port();
        let alertmanager_port = refused_port();

        let logs = capture_alert_logs(async {
            webhook(secret_url(&format!("127.0.0.1:{webhook_port}")))
                .call(&tenant_id, &context())
                .await;
            alertmanager(secret_url(&format!("127.0.0.1:{alertmanager_port}")), true)
                .call(&tenant_id, &context())
                .await;
            // No request is sent: credentials are blocked before delivery.
            alertmanager(secret_url("203.0.113.10"), true)
                .call(&tenant_id, &context())
                .await;
            TargetType::Slack(SlackWebHook {
                endpoint: "https://secret-slack-host.example/services/SECRET-PATH-TOKEN"
                    .parse()
                    .unwrap(),
            })
            .call(&tenant_id, &context())
            .await;
        })
        .await;

        assert!(logs.contains("Couldn't make call to webhook"), "{logs}");
        assert!(
            logs.contains("Couldn't make call to alertmanager"),
            "{logs}"
        );
        assert!(
            logs.contains("Alertmanager credentials blocked by outbound policy"),
            "{logs}"
        );
        assert!(logs.contains("Slack target host is invalid"), "{logs}");
        assert!(!logs.contains("secret-slack-host"), "{logs}");
        assert_redacted(&logs, Some(webhook_port));
        assert_redacted(&logs, Some(alertmanager_port));

        remove_policy(&tenant).await;
    }

    #[test]
    fn test_masked_target_hides_secrets() {
        let target = Target {
            name: "test-target".into(),
            id: Ulid::new(),
            tenant: None,
            target: TargetType::AlertManager(AlertManager {
                endpoint: "https://internal.corp/api".parse().unwrap(),
                auth: Some(Auth {
                    username: "admin".into(),
                    password: "SuperSecretPassword123".into(),
                }),
                skip_tls_check: false,
            }),
        };

        let masked = target.mask();

        let masked_str = serde_json::to_string(&masked).unwrap();

        // These assertions MUST pass, or the build fails
        assert!(
            !masked_str.contains("SuperSecretPassword123"),
            "Password leaked in masked response!"
        );
        assert!(
            masked_str.contains("********"),
            "Expected redaction marker not found!"
        );
    }

    #[test]
    fn hmac_sha256_matches_rfc_4231_vectors() {
        // RFC 4231 Test Case 2: key = "Jefe", data = "what do ya want for nothing?"
        assert_eq!(
            hex::encode(hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        // RFC 4231 Test Case 1: key = 20 bytes of 0x0b, data = "Hi There"
        assert_eq!(
            hex::encode(hmac_sha256(&[0x0b; 20], b"Hi There")),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
        // RFC 4231 Test Case 6: key > block size (131 bytes of 0xaa)
        assert_eq!(
            hex::encode(hmac_sha256(
                &[0xaa; 131],
                b"Test Using Larger Than Block-Size Key - Hash Key First"
            )),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }

    #[test]
    fn signed_webhook_masking_round_trip_and_validation() {
        let tenant = unique_tenant();
        let target: Target = serde_json::from_value(json!({
            "name": "botyard-hook",
            "type": "webhook",
            "endpoint": "https://botyard.example/hooks/abc",
            "signingSecret": "SUPER-SIGNING-SECRET",
            "tenantId": tenant
        }))
        .unwrap();

        let masked = target.clone().mask();
        let masked_str = serde_json::to_string(&masked).unwrap();
        assert!(!masked_str.contains("SUPER-SIGNING-SECRET"));
        assert_eq!(masked["signingSecret"], "********");
        assert_eq!(masked["signingHeader"], DEFAULT_SIGNING_HEADER);

        let stored = serde_json::to_string(&target).unwrap();
        assert!(stored.contains("SUPER-SIGNING-SECRET"));
        let restored: Target = serde_json::from_str(&stored).unwrap();
        assert_eq!(restored.target, target.target);

        for invalid in [
            json!({"name":"t","type":"webhook","endpoint":"https://h.example","signingSecret":""}),
            json!({"name":"t","type":"webhook","endpoint":"https://h.example","signingHeader":"X-Custom-Sig"}),
            json!({"name":"t","type":"webhook","endpoint":"https://h.example","signingSecret":12345}),
        ] {
            let err = serde_json::from_value::<Target>(invalid)
                .unwrap_err()
                .to_string();
            assert!(err.starts_with(INVALID_TARGET_CONFIGURATION), "{err}");
            assert!(!err.contains("12345"), "{err}");
        }
    }

    #[tokio::test]
    async fn signed_webhook_delivers_hmac_signature_and_enforces_header_policy() {
        let tenant = unique_tenant();
        allow_loopback(&tenant).await;

        let secret = "botyard-test-secret";
        let (port, server) = serve_once("202 Accepted");
        let target = named(
            TargetType::Other(OtherWebHook {
                endpoint: format!("http://127.0.0.1:{port}/hooks/test")
                    .parse()
                    .unwrap(),
                headers: HashMap::from([("x-signature".into(), "stale-static-value".into())]),
                skip_tls_check: false,
                signing_secret: Some(secret.into()),
                signing_header: None,
            }),
            &tenant,
        );
        let body = "PromQL alert firing";
        target
            .deliver_promql(&target.tenant, body, &[])
            .await
            .unwrap();
        let request = server.join().unwrap();
        let expected = format!(
            "x-signature: sha256={}",
            hex::encode(hmac_sha256(secret.as_bytes(), body.as_bytes()))
        );
        assert!(
            request.to_ascii_lowercase().contains(&expected),
            "missing signature {expected} in:\n{request}"
        );
        assert!(!request.contains("stale-static-value"));

        // Also test CallableTarget::call with a custom signing header.
        let (port, server) = serve_once("202 Accepted");
        let hook = OtherWebHook {
            endpoint: format!("http://127.0.0.1:{port}/hooks/github")
                .parse()
                .unwrap(),
            headers: HashMap::new(),
            skip_tls_check: false,
            signing_secret: Some(secret.into()),
            signing_header: Some("X-Hub-Signature-256".into()),
        };
        let ctx = context();
        hook.call(&Some(tenant.clone()), &ctx).await;
        let request = server.join().unwrap();
        let expected = format!(
            "x-hub-signature-256: sha256={}",
            hex::encode(hmac_sha256(secret.as_bytes(), ctx.message.as_bytes()))
        );
        assert!(
            request.to_ascii_lowercase().contains(&expected),
            "missing custom signature {expected} in:\n{request}"
        );

        // Denied and invalid signing headers are rejected by outbound policy.
        for bad_header in ["Cookie", "Host", "bad header name"] {
            let bad = named(
                TargetType::Other(OtherWebHook {
                    endpoint: format!("http://127.0.0.1:{port}/hooks/bad")
                        .parse()
                        .unwrap(),
                    headers: HashMap::new(),
                    skip_tls_check: false,
                    signing_secret: Some(secret.into()),
                    signing_header: Some(bad_header.into()),
                }),
                &tenant,
            );
            assert!(
                bad.validate_outbound_policy().await.is_err(),
                "expected {bad_header} to be rejected"
            );
        }

        remove_policy(&tenant).await;
    }

    #[tokio::test]
    async fn multiple_targets_have_independent_timeout_state_on_trigger_and_resolve() {
        let tenant = unique_tenant();
        allow_loopback(&tenant).await;

        let (port_a_trig, srv_a_trig) = serve_once("200 OK");
        let (port_b_trig, srv_b_trig) = serve_once("200 OK");

        let make_hook = |port: u16, name: &str| Target {
            id: Ulid::new(),
            name: name.to_owned(),
            target: TargetType::Other(OtherWebHook {
                endpoint: format!("http://127.0.0.1:{port}/hook").parse().unwrap(),
                headers: HashMap::new(),
                skip_tls_check: false,
                signing_secret: None,
                signing_header: None,
            }),
            tenant: Some(tenant.clone()),
        };

        let target_a = make_hook(port_a_trig, "target-a");
        let target_b = make_hook(port_b_trig, "target-b");

        let mut ctx = context();
        ctx.alert_info.alert_state = AlertState::Triggered;
        ctx.notification_config = NotificationConfig {
            interval: 60,
            times: Retry::Finite(2),
            target_states: Arc::default(),
        };

        // Calling target A first must mark ONLY target A timed out and must NOT
        // put target B into timeout.
        target_a.call(ctx.clone());
        assert!(
            ctx.notification_config
                .state_for_target(target_a.id)
                .lock()
                .unwrap()
                .timed_out,
            "target A must enter timeout after firing"
        );
        assert!(
            !ctx.notification_config
                .state_for_target(target_b.id)
                .lock()
                .unwrap()
                .timed_out,
            "target B must remain unaffected by target A's timeout state"
        );

        target_b.call(ctx.clone());
        assert!(
            ctx.notification_config
                .state_for_target(target_b.id)
                .lock()
                .unwrap()
                .timed_out,
            "target B must independently enter timeout after firing"
        );

        let req_a = tokio::task::spawn_blocking(move || srv_a_trig.join().unwrap())
            .await
            .unwrap();
        let req_b = tokio::task::spawn_blocking(move || srv_b_trig.join().unwrap())
            .await
            .unwrap();
        assert!(
            req_a.contains("alert message"),
            "target A must fire on trigger"
        );
        assert!(
            req_b.contains("alert message"),
            "target B must also fire on trigger"
        );

        // Ensure both targets are actively in timeout + awaiting_resolve, then
        // resolve: target A clearing its own `awaiting_resolve` must NOT suppress
        // target B's resolve notification.
        for id in [target_a.id, target_b.id] {
            let state = ctx.notification_config.state_for_target(id);
            let mut guard = state.lock().unwrap();
            guard.timed_out = true;
            guard.awaiting_resolve = true;
        }
        let (port_a_res, srv_a_res) = serve_once("200 OK");
        let (port_b_res, srv_b_res) = serve_once("200 OK");
        let target_a_res = Target {
            id: target_a.id,
            name: target_a.name.clone(),
            target: TargetType::Other(OtherWebHook {
                endpoint: format!("http://127.0.0.1:{port_a_res}/hook")
                    .parse()
                    .unwrap(),
                headers: HashMap::new(),
                skip_tls_check: false,
                signing_secret: None,
                signing_header: None,
            }),
            tenant: Some(tenant.clone()),
        };
        let target_b_res = Target {
            id: target_b.id,
            name: target_b.name.clone(),
            target: TargetType::Other(OtherWebHook {
                endpoint: format!("http://127.0.0.1:{port_b_res}/hook")
                    .parse()
                    .unwrap(),
                headers: HashMap::new(),
                skip_tls_check: false,
                signing_secret: None,
                signing_header: None,
            }),
            tenant: Some(tenant.clone()),
        };

        let mut resolve_ctx = ctx.clone();
        resolve_ctx.alert_info.alert_state = AlertState::NotTriggered;
        target_a_res.call(resolve_ctx.clone());
        assert!(
            !resolve_ctx
                .notification_config
                .state_for_target(target_a.id)
                .lock()
                .unwrap()
                .awaiting_resolve
        );
        assert!(
            resolve_ctx
                .notification_config
                .state_for_target(target_b.id)
                .lock()
                .unwrap()
                .awaiting_resolve,
            "target A resolving must not clear target B's awaiting_resolve"
        );
        target_b_res.call(resolve_ctx.clone());

        let res_a = tokio::task::spawn_blocking(move || srv_a_res.join().unwrap())
            .await
            .unwrap();
        let res_b = tokio::task::spawn_blocking(move || srv_b_res.join().unwrap())
            .await
            .unwrap();
        let expected_resolved = resolve_ctx.default_resolved_string();
        assert!(
            res_a.contains(&expected_resolved),
            "target A must receive resolve, got: {res_a}"
        );
        assert!(
            res_b.contains(&expected_resolved),
            "target B must also receive resolve, got: {res_b}"
        );

        remove_policy(&tenant).await;
    }
}
