//! Holds the OIDC client and discovers the provider without holding up startup.
//!
//! Startup used to await discovery and exit when it failed, so an identity
//! provider that was down, or simply started after Parseable, kept the whole
//! server down, including ingestion, queries and Basic or API-key auth that
//! never contact the provider. Discovery is now tried once before the server
//! listens and, if that fails for any reason, retried in the background. Only
//! an issuer that is not an http(s) URL fails startup: that is decided from the
//! configuration alone, before any request.
//!
//! Until it succeeds the slot is [`OidcState::Pending`]. Readers get the state
//! as an enum rather than an `Option`, so "configured but not connected yet"
//! cannot be mistaken for "OIDC is not configured".

use std::{
    fmt,
    future::Future,
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures::FutureExt;
use once_cell::sync::OnceCell;
use tokio::{
    sync::RwLock,
    task::{AbortHandle, JoinHandle},
    time::Instant,
};
use tracing::{error, warn};
use url::Url;

use crate::{
    oauth::{OAuthProvider, connect_oidc},
    oidc::OpenidConfig,
};

pub type SharedOAuthProvider = Arc<RwLock<Box<dyn OAuthProvider>>>;

/// What a request may assume about OIDC right now.
#[derive(Clone, Copy)]
pub enum OidcState<'a> {
    /// No OIDC provider is configured on this node.
    NotConfigured,
    /// A provider is configured but has not been discovered yet.
    Pending,
    Ready(&'a SharedOAuthProvider),
}

/// The process-wide OIDC client. It is installed at most once and never
/// removed: a provider outage after discovery surfaces as request errors from
/// the client, as before, not as a return to `Pending`.
pub struct OidcSlot {
    pending: AtomicBool,
    client: OnceCell<SharedOAuthProvider>,
}

impl Default for OidcSlot {
    fn default() -> Self {
        Self::new()
    }
}

impl OidcSlot {
    pub const fn new() -> Self {
        Self {
            pending: AtomicBool::new(false),
            client: OnceCell::new(),
        }
    }

    pub fn state(&self) -> OidcState<'_> {
        // `install` sets the client before it clears the flag, and the flag is
        // read first here, so a request racing with a successful discovery sees
        // `Pending` or `Ready`, never a false `NotConfigured`.
        let pending = self.pending.load(Ordering::Acquire);
        match self.client.get() {
            Some(client) => OidcState::Ready(client),
            None if pending => OidcState::Pending,
            None => OidcState::NotConfigured,
        }
    }

    pub(crate) fn mark_pending(&self) {
        self.pending.store(true, Ordering::Release);
    }

    pub(crate) fn install(&self, provider: Box<dyn OAuthProvider>) {
        self.client.get_or_init(|| Arc::new(RwLock::new(provider)));
        self.pending.store(false, Ordering::Release);
    }
}

/// The configured issuer can never be used for discovery, whatever the
/// provider does. The message names the scheme only: an issuer URL can carry
/// credentials.
#[derive(Debug, thiserror::Error)]
#[error("invalid OIDC configuration: the issuer must be an http or https URL, not `{scheme}:`")]
pub struct InvalidIssuer {
    scheme: String,
}

/// Decided from the configured URL alone, before any request is made. A bad
/// URL in the provider's own discovery document is the provider's problem and
/// is retried like any other failed attempt.
pub fn validate_issuer(issuer: &Url) -> Result<(), InvalidIssuer> {
    match issuer.scheme() {
        "http" | "https" => Ok(()),
        scheme => Err(InvalidIssuer {
            scheme: scheme.to_owned(),
        }),
    }
}

/// Host and explicit port of the issuer: enough to tell which provider a log
/// line is about, without the user info, path or query a URL can carry.
pub fn issuer_host(issuer: &Url) -> String {
    match (issuer.host_str(), issuer.port()) {
        (Some(host), Some(port)) => format!("{host}:{port}"),
        (Some(host), None) => host.to_owned(),
        (None, _) => "(no host)".to_owned(),
    }
}

/// The stable kind of a failed attempt. Log throttling keys on this alone:
/// the detail that goes with it (a status code, the position of a JSON
/// error, the text of a cause) can change from attempt to attempt while the
/// provider is failing in the same way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureCategory {
    Timeout,
    Dns,
    Tls,
    Connect,
    /// The request failed after the connection was made.
    Request,
    HttpStatus,
    /// The answer broke off or could not be read.
    Body,
    InvalidDocument,
    UnusableUrl,
    Redirect,
    /// The provider answered with an OAuth error object.
    OAuthError,
    Panic,
    /// Nothing a provider is known to cause.
    Other,
}

impl FailureCategory {
    fn label(self) -> &'static str {
        match self {
            Self::Timeout => "timed out",
            Self::Dns => "DNS lookup failed",
            Self::Tls => "TLS handshake failed",
            Self::Connect => "connection failed",
            Self::Request => "request failed",
            Self::HttpStatus => "HTTP error status",
            Self::Body => "the answer could not be read",
            Self::InvalidDocument => "not a valid document",
            Self::UnusableUrl => "its URL cannot be requested",
            Self::Redirect => "redirected too many times",
            Self::OAuthError => "OAuth error",
            Self::Panic => "the attempt panicked",
            Self::Other => "unexpected error",
        }
    }

    /// Not a failure a provider is expected to cause: reported as an error
    /// rather than a warning.
    fn is_unexpected(self) -> bool {
        matches!(self, Self::Panic | Self::Other)
    }
}

/// What the failed request was part of. Discovery knows which of its two
/// requests a URL belongs to; a session refresh does not.
#[derive(Clone, Copy)]
enum Exchange {
    Discovery,
    Session,
}

/// Why a request to the provider failed, in a form that is safe to log.
///
/// It is built from the kind of the error, never from its message: `reqwest`
/// prints the request URL, which may be the provider's `jwks_uri` with a
/// signature in its query, and a JSON error can quote the document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryFailure {
    category: FailureCategory,
    target: Option<&'static str>,
    detail: Option<String>,
}

impl fmt::Display for DiscoveryFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(target) = self.target {
            write!(f, "{target}: ")?;
        }
        f.write_str(self.category.label())?;
        if let Some(detail) = &self.detail {
            write!(f, " ({detail})")?;
        }
        Ok(())
    }
}

const DISCOVERY_DOCUMENT_PATH: &str = "/.well-known/openid-configuration";

impl From<openid::error::Error> for DiscoveryFailure {
    fn from(error: openid::error::Error) -> Self {
        Self::of(&error, Exchange::Discovery)
    }
}

impl DiscoveryFailure {
    fn new(category: FailureCategory, detail: Option<String>) -> Self {
        Self {
            category,
            target: None,
            detail,
        }
    }

    pub fn category(&self) -> FailureCategory {
        self.category
    }

    /// For the log line of a failed session refresh, which can rediscover the
    /// provider (key rotation) and so meet the same URLs as discovery.
    pub fn of_session_error(error: &anyhow::Error) -> Self {
        if let Some(error) = error.downcast_ref::<openid::error::Error>() {
            Self::of(error, Exchange::Session)
        } else if let Some(error) = error.downcast_ref::<openid::error::ClientError>() {
            Self::of_client(error, Exchange::Session)
        } else {
            Self::new(FailureCategory::Other, None)
        }
    }

    fn of(error: &openid::error::Error, exchange: Exchange) -> Self {
        use openid::error::Error;
        match error {
            Error::Http(http) => Self::of_http(http, exchange),
            Error::Json(json) => {
                Self::new(FailureCategory::InvalidDocument, Some(json_problem(json)))
            }
            Error::ClientError(client) => Self::of_client(client, exchange),
            // Nothing discovery or a refresh is known to return. The variant
            // is named; its message, which can hold a URL, is not printed.
            other => {
                let variant = match other {
                    Error::Jose(_) => "Jose",
                    Error::Decode(_) => "Decode",
                    Error::Validation(_) => "Validation",
                    Error::Userinfo(_) => "Userinfo",
                    Error::Introspection(_) => "Introspection",
                    Error::Insecure(_) => "Insecure",
                    Error::MissingOpenidScope => "MissingOpenidScope",
                    Error::CannotBeABase => "CannotBeABase",
                    _ => "unlisted",
                };
                Self::new(FailureCategory::Other, Some(variant.to_owned()))
            }
        }
    }

    fn of_client(error: &openid::error::ClientError, exchange: Exchange) -> Self {
        use openid::error::ClientError;
        match error {
            ClientError::Reqwest(http) => Self::of_http(http, exchange),
            ClientError::Json(json) => {
                Self::new(FailureCategory::InvalidDocument, Some(json_problem(json)))
            }
            ClientError::OAuth2(oauth) => {
                Self::new(FailureCategory::OAuthError, Some(oauth_code(&oauth.error)))
            }
            _ => Self::new(FailureCategory::Other, None),
        }
    }

    /// The category comes from what `reqwest` and the TLS library expose as
    /// types and predicates. Text is matched only where neither does: Hyper
    /// marks a failed lookup with the words "dns error" and nothing else.
    fn of_http(error: &openid::error::Http, exchange: Exchange) -> Self {
        let target = match (exchange, error.url()) {
            (Exchange::Discovery, Some(url)) if url.path().ends_with(DISCOVERY_DOCUMENT_PATH) => {
                Some("discovery document")
            }
            // The key set, unless the request for the document was redirected.
            (Exchange::Discovery, Some(_)) => Some("key set or redirect target"),
            _ => None,
        };
        let json = causes(error).find_map(|cause| cause.downcast_ref::<serde_json::Error>());
        let cause_texts: Vec<String> = causes(error)
            .map(|cause| cause.to_string().to_ascii_lowercase())
            .collect();
        let mentions = |words: &[&str]| {
            cause_texts
                .iter()
                .any(|text| words.iter().any(|word| text.contains(word)))
        };
        let (category, detail) = if let Some(status) = error.status() {
            (
                FailureCategory::HttpStatus,
                Some(status.as_u16().to_string()),
            )
        } else if error.is_timeout() {
            (FailureCategory::Timeout, None)
        } else if error.is_builder() {
            (FailureCategory::UnusableUrl, None)
        } else if error.is_redirect() {
            (FailureCategory::Redirect, None)
        } else if causes(error).any(is_tls_error) {
            (FailureCategory::Tls, innermost_cause(error))
        } else if mentions(&["dns error", "lookup address"]) {
            (FailureCategory::Dns, innermost_cause(error))
        } else if error.is_connect() {
            // A TLS failure the type check above did not recognise.
            let category = if mentions(&["certificate", "tls", "handshake"]) {
                FailureCategory::Tls
            } else {
                FailureCategory::Connect
            };
            (category, innermost_cause(error))
        } else if let (true, Some(json)) = (error.is_decode(), json) {
            (FailureCategory::InvalidDocument, Some(json_problem(json)))
        } else if error.is_decode() || error.is_body() {
            // `reqwest` reports a body that broke off as a decode error too.
            (FailureCategory::Body, innermost_cause(error))
        } else if error.is_request() {
            (FailureCategory::Request, innermost_cause(error))
        } else {
            (FailureCategory::Other, None)
        };
        Self {
            category,
            target,
            detail,
        }
    }
}

/// Where the JSON stopped making sense, without the text that did not.
fn json_problem(error: &serde_json::Error) -> String {
    format!(
        "JSON {:?} error at line {} column {}",
        error.classify(),
        error.line(),
        error.column()
    )
}

/// The code of an OAuth error answer. An unregistered code is the provider's
/// own text, so it is printed only if it looks like a code.
fn oauth_code(code: &openid::OAuth2ErrorCode) -> String {
    match code {
        openid::OAuth2ErrorCode::Unrecognized(text) => {
            let code_like =
                text.len() <= 40 && text.chars().all(|c| c.is_ascii_lowercase() || c == '_');
            if code_like {
                text.clone()
            } else {
                "unrecognized".to_owned()
            }
        }
        registered => format!("{registered:?}"),
    }
}

fn causes<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> impl Iterator<Item = &'a (dyn std::error::Error + 'static)> {
    std::iter::successors(error.source(), |cause| cause.source())
}

/// A `rustls` error, bare or inside the I/O errors the TLS stream and the
/// connector each wrap it in. Those have to be opened one by one: the
/// `source()` of an I/O error skips the error it holds.
fn is_tls_error(cause: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = cause;
    loop {
        if current.is::<rustls::Error>() {
            return true;
        }
        let held = current
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref);
        match held {
            Some(held) => current = held,
            None => return false,
        }
    }
}

/// The message of the innermost cause below `reqwest`'s own error: the
/// resolver's, the socket's or the TLS library's, which do not quote the
/// URL. It is dropped if it looks as if it does anyway.
fn innermost_cause(error: &openid::error::Http) -> Option<String> {
    causes(error)
        .last()
        .map(|cause| cause.to_string())
        .filter(|text| text.len() <= 200 && !text.contains(['@', '?', '/']))
}

#[derive(Debug, Clone, Copy)]
pub struct DiscoveryPolicy {
    /// Bound on the attempt made before the server starts listening. The HTTP
    /// client used for discovery has no timeout of its own.
    pub startup_timeout: Duration,
    /// Bound on each background attempt.
    pub retry_timeout: Duration,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    /// An unchanged failure is logged again only this often.
    pub log_interval: Duration,
}

impl Default for DiscoveryPolicy {
    fn default() -> Self {
        Self {
            startup_timeout: Duration::from_secs(10),
            retry_timeout: Duration::from_secs(60),
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            log_interval: Duration::from_secs(600),
        }
    }
}

/// Doubles from the initial delay up to the cap and stays there.
#[derive(Debug)]
struct Backoff {
    next: Duration,
    max: Duration,
}

impl Backoff {
    fn new(policy: &DiscoveryPolicy) -> Self {
        Self {
            next: policy.initial_backoff.min(policy.max_backoff),
            max: policy.max_backoff,
        }
    }

    fn next_delay(&mut self) -> Duration {
        let delay = self.next;
        self.next = self.next.saturating_mul(2).min(self.max);
        delay
    }
}

/// Decides which failed attempts are worth a log line: a changed category
/// always, an unchanged one once per interval. Retrying never stops, so
/// logging every attempt would add a line a minute for as long as the
/// provider stays away.
struct FailureLog {
    category: FailureCategory,
    logged_at: Instant,
}

impl FailureLog {
    fn new(category: FailureCategory, now: Instant) -> Self {
        Self {
            category,
            logged_at: now,
        }
    }

    fn should_log(&mut self, category: FailureCategory, now: Instant, interval: Duration) -> bool {
        if category == self.category && now.duration_since(self.logged_at) < interval {
            return false;
        }
        self.category = category;
        self.logged_at = now;
        true
    }
}

/// Up to a fifth shorter, so nodes started together do not retry in step.
/// Never longer, so the cap holds.
fn jittered(delay: Duration) -> Duration {
    delay.mul_f64(1.0 - 0.2 * rand::random::<f64>())
}

async fn attempt<Fut>(
    discovery: Fut,
    limit: Duration,
) -> Result<Box<dyn OAuthProvider>, DiscoveryFailure>
where
    Fut: Future<Output = Result<Box<dyn OAuthProvider>, DiscoveryFailure>>,
{
    match tokio::time::timeout(limit, discovery).await {
        Ok(result) => result,
        Err(_) => Err(DiscoveryFailure::new(
            FailureCategory::Timeout,
            Some(format!("no answer within {limit:?}")),
        )),
    }
}

/// The background discovery, if the first attempt failed. Dropping it stops
/// the retries, so they cannot outlive the server they belong to.
#[must_use = "dropping this stops the background discovery"]
pub struct DiscoveryTask(Option<JoinHandle<()>>);

impl DiscoveryTask {
    /// A handle for stopping the retries from another task, such as the one
    /// that waits for the shutdown signal.
    pub fn stopper(&self) -> DiscoveryStopper {
        DiscoveryStopper(self.0.as_ref().map(JoinHandle::abort_handle))
    }
}

impl Drop for DiscoveryTask {
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

pub struct DiscoveryStopper(Option<AbortHandle>);

impl DiscoveryStopper {
    /// Ends the retries, an attempt in flight included. Does nothing if
    /// they have ended already.
    pub fn stop(&self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

/// Connects `slot` to the configured provider. Fails only for an issuer no
/// provider could be discovered at; the slot is then left untouched. Otherwise
/// see [`discover_or_retry`].
pub async fn start_discovery(
    slot: &'static OidcSlot,
    config: OpenidConfig,
    policy: DiscoveryPolicy,
) -> Result<DiscoveryTask, InvalidIssuer> {
    validate_issuer(&config.issuer)?;
    let host = issuer_host(&config.issuer);
    let connect = move || {
        let config = config.clone();
        async move {
            connect_oidc(config)
                .await
                .map(|client| Box::new(client) as Box<dyn OAuthProvider>)
                .map_err(DiscoveryFailure::from)
        }
    };
    Ok(discover_or_retry(slot, host, policy, connect).await)
}

/// Tries discovery once. On success the client is installed before this
/// returns. On any failure the slot stays `Pending`, this returns so startup
/// continues, and discovery is retried in the background until it succeeds or
/// the returned task is stopped or dropped.
pub async fn discover_or_retry<C, Fut>(
    slot: &'static OidcSlot,
    issuer_host: String,
    policy: DiscoveryPolicy,
    mut connect: C,
) -> DiscoveryTask
where
    C: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = Result<Box<dyn OAuthProvider>, DiscoveryFailure>> + Send + 'static,
{
    // Before the first attempt: from here on the slot is never `NotConfigured`.
    slot.mark_pending();
    match attempt(connect(), policy.startup_timeout).await {
        Ok(provider) => {
            slot.install(provider);
            DiscoveryTask(None)
        }
        Err(failure) => {
            let outlook = "Starting without OIDC login; it answers 503 until the provider is \
                           discovered. Retrying in the background.";
            if failure.category.is_unexpected() {
                error!(issuer_host, "OIDC discovery failed: {failure}. {outlook}");
            } else {
                warn!(issuer_host, "OIDC discovery failed: {failure}. {outlook}");
            }
            let retries =
                retry_discovery(slot, issuer_host.clone(), policy, connect, failure.category);
            // The loop ends only by installing a client or by being stopped.
            // Should it ever end by a panic of its own, that is said once
            // instead of leaving OIDC pending without a trace.
            let supervised = async move {
                if AssertUnwindSafe(retries).catch_unwind().await.is_err() {
                    error!(
                        issuer_host,
                        "OIDC discovery stopped unexpectedly; SSO stays unavailable until \
                         Parseable is restarted"
                    );
                }
            };
            DiscoveryTask(Some(tokio::spawn(supervised)))
        }
    }
}

/// Retries for as long as the server runs: a provider that comes back after
/// hours must not need a restart of Parseable. The delay between attempts is
/// capped by the policy. A failed attempt of any kind, a panic included, is
/// reported and followed by the next one.
async fn retry_discovery<C, Fut>(
    slot: &OidcSlot,
    issuer_host: String,
    policy: DiscoveryPolicy,
    mut connect: C,
    first_failure: FailureCategory,
) where
    C: FnMut() -> Fut,
    Fut: Future<Output = Result<Box<dyn OAuthProvider>, DiscoveryFailure>>,
{
    let started = Instant::now();
    let mut backoff = Backoff::new(&policy);
    let mut log = FailureLog::new(first_failure, started);
    let mut attempts: u64 = 1;
    loop {
        tokio::time::sleep(jittered(backoff.next_delay())).await;
        attempts += 1;
        // `connect` is called inside the guarded future, so a panic while
        // building the request is caught like one while awaiting it.
        let guarded = AssertUnwindSafe(async { attempt(connect(), policy.retry_timeout).await });
        let failure = match guarded.catch_unwind().await {
            Ok(Ok(provider)) => {
                slot.install(provider);
                // A warning, not info: release builds log from WARN up by
                // default, and this line ends the warnings above.
                warn!(
                    issuer_host,
                    attempts, "OIDC provider discovered; SSO is now available"
                );
                return;
            }
            Ok(Err(failure)) => failure,
            // The panic message is left to the panic hook: it is not known to
            // be free of URLs.
            Err(_) => DiscoveryFailure::new(FailureCategory::Panic, None),
        };
        if log.should_log(failure.category, Instant::now(), policy.log_interval) {
            let failing_for_secs = started.elapsed().as_secs();
            if failure.category.is_unexpected() {
                error!(
                    issuer_host,
                    attempts, failing_for_secs, "OIDC discovery is still failing: {failure}"
                );
            } else {
                warn!(
                    issuer_host,
                    attempts, failing_for_secs, "OIDC discovery is still failing: {failure}"
                );
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    use actix_web::http::header::HeaderMap;
    use async_trait::async_trait;
    use openid::Bearer;
    use url::Url;

    use super::*;
    use crate::{oauth::OAuthSession, rbac::user::OAuth};

    /// A provider that can only build URLs; every exchange is refused.
    pub(crate) struct FakeProvider;

    #[async_trait]
    impl OAuthProvider for FakeProvider {
        fn auth_url(&self, _scope: &str, state: Option<String>) -> Url {
            let mut url = Url::parse("https://idp.example/authorize").unwrap();
            if let Some(state) = state {
                url.query_pairs_mut().append_pair("state", &state);
            }
            url
        }

        async fn exchange_code(&self, _code: &str) -> Result<OAuthSession, anyhow::Error> {
            Err(anyhow::anyhow!("fake provider"))
        }

        async fn refresh_token(
            &self,
            _oauth: &OAuth,
            _scope: Option<&str>,
            _headers: HeaderMap,
        ) -> Result<Bearer, anyhow::Error> {
            Err(anyhow::anyhow!("fake provider"))
        }

        fn logout_url(&self) -> Option<Url> {
            Some(Url::parse("https://idp.example/logout").unwrap())
        }
    }

    pub(crate) fn pending_slot() -> &'static OidcSlot {
        let slot = leaked_slot();
        slot.mark_pending();
        slot
    }

    pub(crate) fn ready_slot() -> &'static OidcSlot {
        let slot = leaked_slot();
        slot.install(Box::new(FakeProvider));
        slot
    }

    fn leaked_slot() -> &'static OidcSlot {
        Box::leak(Box::new(OidcSlot::new()))
    }

    fn fast_policy() -> DiscoveryPolicy {
        DiscoveryPolicy {
            startup_timeout: Duration::from_millis(200),
            retry_timeout: Duration::from_millis(200),
            initial_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(20),
            log_interval: Duration::from_secs(600),
        }
    }

    /// Timeouts generous enough for the real client against a local socket.
    fn local_provider_policy() -> DiscoveryPolicy {
        DiscoveryPolicy {
            startup_timeout: Duration::from_secs(20),
            retry_timeout: Duration::from_secs(20),
            ..fast_policy()
        }
    }

    fn refused() -> DiscoveryFailure {
        DiscoveryFailure::new(FailureCategory::Connect, None)
    }

    fn fake_provider() -> Result<Box<dyn OAuthProvider>, DiscoveryFailure> {
        Ok(Box::new(FakeProvider))
    }

    async fn wait_until_ready(slot: &OidcSlot) {
        tokio::time::timeout(Duration::from_secs(60), async {
            while !matches!(slot.state(), OidcState::Ready(_)) {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("discovery should eventually install the client");
    }

    fn config(issuer: &str) -> OpenidConfig {
        OpenidConfig {
            id: "client".to_owned(),
            secret: "client-secret".to_owned(),
            issuer: Url::parse(issuer).unwrap(),
            origin: crate::oidc::Origin::Local {
                socket_addr: "127.0.0.1:8000".to_owned(),
                https: false,
            },
        }
    }

    /// A discovery document for the provider at `base_url`.
    fn discovery_document(base_url: &str, jwks_uri: &str) -> String {
        serde_json::json!({
            "issuer": base_url,
            "authorization_endpoint": format!("{base_url}authorize"),
            "token_endpoint": format!("{base_url}token"),
            "jwks_uri": jwks_uri,
            "response_types_supported": ["code"],
            "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["RS256"],
        })
        .to_string()
    }

    /// A port nothing listens on: bind one, note it, release it.
    fn closed_port() -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    }

    #[test]
    fn slot_distinguishes_unconfigured_pending_and_ready() {
        let slot = OidcSlot::new();
        assert!(matches!(slot.state(), OidcState::NotConfigured));
        slot.mark_pending();
        assert!(matches!(slot.state(), OidcState::Pending));
        slot.install(Box::new(FakeProvider));
        assert!(matches!(slot.state(), OidcState::Ready(_)));
    }

    #[test]
    fn backoff_doubles_and_never_exceeds_the_cap() {
        let policy = DiscoveryPolicy::default();
        let mut backoff = Backoff::new(&policy);
        let delays: Vec<u64> = (0..1000).map(|_| backoff.next_delay().as_secs()).collect();
        assert_eq!(delays[..8], [1, 2, 4, 8, 16, 32, 60, 60]);
        assert!(delays.iter().all(|delay| (1..=60).contains(delay)));

        // An initial delay above the cap is clamped rather than honoured.
        let mut backoff = Backoff::new(&DiscoveryPolicy {
            initial_backoff: Duration::from_secs(300),
            ..policy
        });
        assert_eq!(backoff.next_delay(), policy.max_backoff);
    }

    #[test]
    fn an_unchanged_failure_is_logged_once_per_interval() {
        let interval = Duration::from_secs(600);
        let start = Instant::now();
        let mut log = FailureLog::new(FailureCategory::Connect, start);
        // A day of attempts one minute apart, all failing the same way.
        let logged = (1..=1440u64)
            .filter(|minute| {
                let now = start + Duration::from_secs(minute * 60);
                log.should_log(FailureCategory::Connect, now, interval)
            })
            .count();
        assert_eq!(logged, 144);

        // A different kind of failure is reported at once, then throttled
        // like any other.
        let now = start + Duration::from_secs(1441 * 60);
        assert!(log.should_log(FailureCategory::HttpStatus, now, interval));
        let later = now + Duration::from_secs(60);
        assert!(!log.should_log(FailureCategory::HttpStatus, later, interval));
    }

    // A provider that flaps between 502, 503 and 404, or whose broken document
    // changes length, is failing in one way: the detail differs, the category
    // does not, and only the category decides whether a line is logged.
    #[test]
    fn throttling_ignores_the_detail_of_a_failure() {
        let status = |code: u16| DiscoveryFailure {
            category: FailureCategory::HttpStatus,
            target: Some("discovery document"),
            detail: Some(code.to_string()),
        };
        assert_eq!(
            status(502).to_string(),
            "discovery document: HTTP error status (502)"
        );
        assert_ne!(status(502), status(503));
        assert_eq!(status(502).category(), status(503).category());

        let start = Instant::now();
        let mut log = FailureLog::new(status(502).category(), start);
        let logged = [503, 404, 502, 503]
            .into_iter()
            .zip(1u64..)
            .filter(|(code, minute)| {
                let now = start + Duration::from_secs(minute * 60);
                log.should_log(status(*code).category(), now, Duration::from_secs(600))
            })
            .count();
        assert_eq!(logged, 0);
    }

    #[test]
    fn only_failures_no_provider_is_known_to_cause_are_errors() {
        use FailureCategory::*;
        for category in [
            Timeout,
            Dns,
            Tls,
            Connect,
            Request,
            HttpStatus,
            Body,
            InvalidDocument,
            UnusableUrl,
            Redirect,
            OAuthError,
        ] {
            assert!(!category.is_unexpected(), "{category:?}");
        }
        assert!(Panic.is_unexpected());
        assert!(Other.is_unexpected());

        // An error class discovery is not known to return is "other": named
        // by its variant, without its message.
        let insecure = Url::parse("http://user:hunter2@idp.example/keys?signature=abc").unwrap();
        let failure = DiscoveryFailure::from(openid::error::Error::Insecure(insecure));
        assert_eq!(failure.category(), Other);
        assert_eq!(failure.to_string(), "unexpected error (Insecure)");
    }

    #[test]
    fn only_an_issuer_that_is_not_http_is_invalid_configuration() {
        for issuer in ["https://idp.example/realms/main", "http://127.0.0.1:8080/"] {
            assert!(validate_issuer(&Url::parse(issuer).unwrap()).is_ok());
        }
        for issuer in ["mailto:idp@example.com", "ftp://user:hunter2@idp.example/"] {
            let error = validate_issuer(&Url::parse(issuer).unwrap()).unwrap_err();
            let message = error.to_string();
            assert!(
                message.contains("must be an http or https URL"),
                "{message}"
            );
            assert!(!message.contains("example"), "{message}");
            assert!(!message.contains("hunter2"), "{message}");
        }
    }

    #[test]
    fn logs_name_the_issuer_by_host_only() {
        let host = |issuer: &str| issuer_host(&Url::parse(issuer).unwrap());
        assert_eq!(
            host("https://user:hunter2@idp.example/realms/main?key=abc"),
            "idp.example"
        );
        assert_eq!(host("http://127.0.0.1:8080/"), "127.0.0.1:8080");
    }

    #[tokio::test]
    async fn startup_proceeds_when_discovery_fails_and_a_later_success_installs_the_client() {
        let slot = leaked_slot();
        let policy = fast_policy();
        let attempts = Arc::new(Mutex::new(Vec::<std::time::Instant>::new()));
        let seen = attempts.clone();
        let _task = discover_or_retry(slot, "idp.example".to_owned(), policy, move || {
            let attempt = {
                let mut seen = seen.lock().unwrap();
                seen.push(std::time::Instant::now());
                seen.len()
            };
            async move {
                if attempt <= 4 {
                    Err(refused())
                } else {
                    fake_provider()
                }
            }
        })
        .await;

        // Startup continues with OIDC pending after a single attempt.
        assert!(matches!(slot.state(), OidcState::Pending));
        assert_eq!(attempts.lock().unwrap().len(), 1);

        wait_until_ready(slot).await;
        let attempts = attempts.lock().unwrap().clone();
        assert_eq!(attempts.len(), 5);
        // The backoff is 5, 10, 20 and then the 20ms cap; jitter may shorten
        // each wait by up to a fifth, never more.
        let shortest = [4, 8, 16, 16].map(Duration::from_millis);
        for (pair, minimum) in attempts.windows(2).zip(shortest) {
            assert!(pair[1].duration_since(pair[0]) >= minimum);
        }
    }

    #[test]
    fn jitter_only_shortens_a_delay_and_by_at_most_a_fifth() {
        let delay = Duration::from_secs(60);
        for _ in 0..1000 {
            let wait = jittered(delay);
            assert!(wait <= delay && wait >= Duration::from_secs(48));
        }
    }

    #[tokio::test]
    async fn a_successful_first_attempt_installs_the_client_before_startup_continues() {
        let slot = leaked_slot();
        let task = discover_or_retry(slot, "idp.example".to_owned(), fast_policy(), || async {
            fake_provider()
        })
        .await;
        assert!(matches!(slot.state(), OidcState::Ready(_)));
        // Nothing is left running.
        assert!(task.0.is_none());
    }

    #[tokio::test]
    async fn a_provider_that_never_answers_does_not_block_startup() {
        let slot = leaked_slot();
        let policy = DiscoveryPolicy {
            startup_timeout: Duration::from_millis(50),
            // Later attempts hang as well; only the first one matters here.
            max_backoff: Duration::from_secs(3600),
            initial_backoff: Duration::from_secs(3600),
            ..fast_policy()
        };
        let started = std::time::Instant::now();
        let _task = tokio::time::timeout(
            Duration::from_secs(30),
            discover_or_retry(slot, "idp.example".to_owned(), policy, || {
                std::future::pending::<Result<Box<dyn OAuthProvider>, DiscoveryFailure>>()
            }),
        )
        .await
        .expect("startup must not wait for the provider");
        assert!(started.elapsed() >= policy.startup_timeout);
        assert!(matches!(slot.state(), OidcState::Pending));
    }

    #[tokio::test]
    async fn a_panicking_attempt_does_not_end_the_retries() {
        let slot = leaked_slot();
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        let _task = discover_or_retry(slot, "idp.example".to_owned(), fast_policy(), move || {
            let attempt = seen.fetch_add(1, Ordering::SeqCst) + 1;
            // Once while the request is being built, once while it is awaited.
            assert!(attempt != 2, "panic outside the future");
            async move {
                match attempt {
                    1 => Err(refused()),
                    3 => panic!("panic inside the future"),
                    _ => fake_provider(),
                }
            }
        })
        .await;
        wait_until_ready(slot).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn dropping_the_task_stops_the_retries() {
        let slot = leaked_slot();
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        let task = discover_or_retry(slot, "idp.example".to_owned(), fast_policy(), move || {
            seen.fetch_add(1, Ordering::SeqCst);
            async { Err::<Box<dyn OAuthProvider>, _>(refused()) }
        })
        .await;
        // Let it retry a few times, as it would until the server stops.
        while attempts.load(Ordering::SeqCst) < 3 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        drop(task);
        // An aborted task is gone at its next await; give it one to be sure.
        tokio::time::sleep(Duration::from_millis(5)).await;
        let stopped_at = attempts.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), stopped_at);
        assert!(matches!(slot.state(), OidcState::Pending));
    }

    // The cases below run the real discovery client, as startup does.

    #[tokio::test]
    async fn an_invalid_issuer_fails_startup_and_leaves_the_slot_untouched() {
        let slot = leaked_slot();
        for issuer in ["mailto:idp@example.com", "ftp://idp.example/"] {
            let result = start_discovery(slot, config(issuer), fast_policy()).await;
            assert!(result.is_err(), "{issuer}");
            assert!(matches!(slot.state(), OidcState::NotConfigured));
        }
    }

    #[tokio::test]
    async fn an_unreachable_provider_starts_pending_and_is_reported_without_its_url() {
        let issuer = format!("http://user:hunter2@127.0.0.1:{}/realm", closed_port());
        let failure = DiscoveryFailure::from(
            connect_oidc(config(&issuer))
                .await
                .expect_err("nothing is listening"),
        );
        assert_eq!(failure.category(), FailureCategory::Connect);
        let reason = failure.to_string();
        assert!(
            reason.starts_with("discovery document: connection failed"),
            "{reason}"
        );
        for secret in ["hunter2", "127.0.0.1", "realm", "http"] {
            assert!(!reason.contains(secret), "{reason}");
        }

        let slot = leaked_slot();
        let task = start_discovery(slot, config(&issuer), fast_policy()).await;
        assert!(task.is_ok());
        assert!(matches!(slot.state(), OidcState::Pending));
    }

    #[tokio::test]
    async fn failures_are_classified_by_kind_and_never_quote_the_provider() {
        // 404 for the document, as a provider that is still starting answers.
        let missing =
            crate::test_http::serve(|_| Some((404, "no realm?key=hunter2".to_owned()))).await;
        // Something that answers, but not with a discovery document.
        let html =
            crate::test_http::serve(|_| Some((200, "<html>hunter2</html>".to_owned()))).await;
        // A document whose key set cannot be fetched: another HTTP error.
        let no_keys = crate::test_http::serve_with_base(|base_url, path| {
            if path.ends_with(DISCOVERY_DOCUMENT_PATH) {
                let jwks_uri = format!("{base_url}keys?signature=hunter2");
                Some((200, discovery_document(base_url, &jwks_uri)))
            } else {
                Some((403, "denied".to_owned()))
            }
        })
        .await;
        // An answer that breaks off: 100 bytes announced, a few sent.
        let truncated = crate::test_http::serve_raw(
            "HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n{\"issuer\": \"hunter2",
        )
        .await;
        use FailureCategory::*;
        for (provider, category, expected) in [
            (
                &missing,
                HttpStatus,
                "discovery document: HTTP error status (404)",
            ),
            (
                &html,
                InvalidDocument,
                // A parse error does not say which request it belongs to.
                "not a valid document (JSON Syntax error at line 1 column 1)",
            ),
            (
                &no_keys,
                HttpStatus,
                "key set or redirect target: HTTP error status (403)",
            ),
            (&truncated, Body, "the answer could not be read"),
        ] {
            let error = connect_oidc(config(&provider.base_url))
                .await
                .expect_err("discovery cannot succeed");
            let failure = DiscoveryFailure::from(error);
            assert_eq!(failure.category(), category);
            let reason = failure.to_string();
            assert!(reason.starts_with(expected), "{reason}");
            for leak in ["hunter2", "127.0.0.1", "http:"] {
                assert!(!reason.contains(leak), "{reason}");
            }
        }
    }

    // A TLS failure is recognised by its type. This one has none of the words
    // the text match looks for: the server answers a TLS hello in plain HTTP.
    #[tokio::test]
    async fn a_tls_failure_is_classified_by_the_type_of_its_cause() {
        let plain = crate::test_http::serve_raw("HTTP/1.1 400 Bad Request\r\n\r\n").await;
        let issuer = plain.base_url.replacen("http://", "https://", 1);
        let error = connect_oidc(config(&issuer))
            .await
            .expect_err("the server does not speak TLS");
        let failure = DiscoveryFailure::from(error);
        assert_eq!(failure.category(), FailureCategory::Tls, "{failure}");
        let reason = failure.to_string();
        assert!(
            reason.starts_with("discovery document: TLS handshake failed"),
            "{reason}"
        );
        assert!(!reason.contains("127.0.0.1"), "{reason}");
    }

    // A session refresh can rediscover the provider to rotate its keys, and
    // its failure is logged by the middleware. The same error that discovery
    // would meet must not put the signed key-set URL in that line.
    #[tokio::test]
    async fn a_session_refresh_failure_is_described_without_the_providers_urls() {
        let no_keys = crate::test_http::serve_with_base(|base_url, path| {
            if path.ends_with(DISCOVERY_DOCUMENT_PATH) {
                let jwks_uri = format!("{base_url}keys?signature=hunter2");
                Some((200, discovery_document(base_url, &jwks_uri)))
            } else {
                Some((403, "denied".to_owned()))
            }
        })
        .await;
        let error = connect_oidc(config(&no_keys.base_url))
            .await
            .expect_err("the key set is refused");
        // What the refresh path hands to its log line.
        let error = anyhow::Error::from(error);
        assert!(error.to_string().contains("signature=hunter2"));
        let failure = DiscoveryFailure::of_session_error(&error);
        assert_eq!(failure.to_string(), "HTTP error status (403)");

        let refused = openid::error::ClientError::OAuth2(openid::OAuth2Error {
            error: openid::OAuth2ErrorCode::from("temporarily_unavailable"),
            error_description: Some("see https://idp.example/?token=hunter2".to_owned()),
            error_uri: None,
        });
        let failure = DiscoveryFailure::of_session_error(&anyhow::Error::from(refused));
        assert_eq!(failure.to_string(), "OAuth error (temporarily_unavailable)");
        let unknown = DiscoveryFailure::of_session_error(&anyhow::anyhow!("https://x/?k=hunter2"));
        assert_eq!(unknown.to_string(), "unexpected error");
    }

    // What the server does when shutdown begins, and when it stops for any
    // other reason: the retries end at once, an attempt in flight included.
    #[tokio::test]
    async fn stopping_the_task_cancels_an_attempt_in_flight() {
        struct SetOnDrop(Arc<AtomicBool>);
        impl Drop for SetOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        async fn wait_for(flag: &AtomicBool) {
            tokio::time::timeout(Duration::from_secs(30), async {
                while !flag.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .expect("the flag should be set");
        }

        for stop_by_drop in [false, true] {
            let slot = leaked_slot();
            let attempts = Arc::new(AtomicUsize::new(0));
            let in_flight = Arc::new(AtomicBool::new(false));
            let cancelled = Arc::new(AtomicBool::new(false));
            let policy = DiscoveryPolicy {
                retry_timeout: Duration::from_secs(3600),
                ..fast_policy()
            };
            let task = {
                let (attempts, in_flight, cancelled) =
                    (attempts.clone(), in_flight.clone(), cancelled.clone());
                discover_or_retry(slot, "idp.example".to_owned(), policy, move || {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    let (in_flight, cancelled) = (in_flight.clone(), cancelled.clone());
                    async move {
                        if attempt == 1 {
                            return Err(refused());
                        }
                        // The second attempt never answers.
                        let _cancelled = SetOnDrop(cancelled);
                        in_flight.store(true, Ordering::SeqCst);
                        std::future::pending::<Result<Box<dyn OAuthProvider>, DiscoveryFailure>>()
                            .await
                    }
                })
                .await
            };
            wait_for(&in_flight).await;
            assert!(!cancelled.load(Ordering::SeqCst));
            if stop_by_drop {
                drop(task);
            } else {
                task.stopper().stop();
            }
            wait_for(&cancelled).await;
            assert_eq!(attempts.load(Ordering::SeqCst), 2);
            assert!(matches!(slot.state(), OidcState::Pending));
        }
    }

    // A bad endpoint in the provider's own document used to count as invalid
    // local configuration and fail startup. It is the provider's to fix, and
    // fixing it must be enough.
    #[tokio::test]
    async fn a_bad_url_in_the_providers_document_is_retried_until_the_provider_fixes_it() {
        let fixed = Arc::new(AtomicBool::new(false));
        let provider = {
            let fixed = fixed.clone();
            crate::test_http::serve_with_base(move |base_url, path| {
                let jwks_uri = if fixed.load(Ordering::SeqCst) {
                    format!("{base_url}keys")
                } else {
                    "ftp://keys.example/jwks?signature=hunter2".to_owned()
                };
                if path.ends_with(DISCOVERY_DOCUMENT_PATH) {
                    Some((200, discovery_document(base_url, &jwks_uri)))
                } else {
                    Some((200, r#"{"keys":[]}"#.to_owned()))
                }
            })
            .await
        };
        let error = connect_oidc(config(&provider.base_url))
            .await
            .expect_err("the key set URL cannot be requested");
        let reason = DiscoveryFailure::from(error).to_string();
        assert_eq!(
            reason,
            "key set or redirect target: its URL cannot be requested"
        );

        let slot = leaked_slot();
        let _task = start_discovery(slot, config(&provider.base_url), local_provider_policy())
            .await
            .expect("the configured issuer is valid");
        assert!(matches!(slot.state(), OidcState::Pending));

        fixed.store(true, Ordering::SeqCst);
        wait_until_ready(slot).await;
    }
}
