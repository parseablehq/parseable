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
use tokio::{sync::RwLock, task::JoinHandle, time::Instant};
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

/// Why a discovery attempt failed, as text that is safe to log and identical
/// from one attempt to the next while the cause stays the same.
///
/// It is built from the kind of the error, never from its message: `reqwest`
/// prints the request URL, which may be the provider's `jwks_uri` with a
/// signature in its query, and a JSON error can quote the document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryFailure(String);

impl fmt::Display for DiscoveryFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

const DISCOVERY_DOCUMENT_PATH: &str = "/.well-known/openid-configuration";

impl From<openid::error::Error> for DiscoveryFailure {
    fn from(error: openid::error::Error) -> Self {
        use openid::error::Error;
        Self(match &error {
            Error::Http(http) => {
                // Discovery makes two requests: the issuer's document, then the
                // key set the document points to.
                let target = match http.url() {
                    Some(url) if url.path().ends_with(DISCOVERY_DOCUMENT_PATH) => {
                        "discovery document"
                    }
                    Some(_) => "key set (jwks_uri)",
                    None => "provider",
                };
                format!("{target}: {}", http_problem(http))
            }
            Error::Json(json) => format!("provider: not a valid document ({})", json_problem(json)),
            Error::Jose(_) => "key set (jwks_uri): the keys cannot be used".to_owned(),
            Error::Insecure(_) => "provider: an advertised endpoint is not https".to_owned(),
            _ => "provider: unexpected discovery error".to_owned(),
        })
    }
}

fn http_problem(error: &openid::error::Http) -> String {
    if let Some(status) = error.status() {
        format!("HTTP {}", status.as_u16())
    } else if error.is_timeout() {
        "timed out".to_owned()
    } else if error.is_decode() {
        let json = causes(error).find_map(|cause| cause.downcast_ref::<serde_json::Error>());
        match json {
            Some(json) => format!("not a valid document ({})", json_problem(json)),
            None => "not a valid document".to_owned(),
        }
    } else if error.is_builder() {
        "its URL cannot be requested".to_owned()
    } else if error.is_redirect() {
        "redirected too many times".to_owned()
    } else {
        transport_problem(error)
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

fn causes<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> impl Iterator<Item = &'a (dyn std::error::Error + 'static)> {
    std::iter::successors(error.source(), |cause| cause.source())
}

/// Tells DNS, TLS and other connection failures apart. The class comes from
/// the causes below `reqwest`'s own error, the detail is the innermost one:
/// the resolver's, the socket's or the TLS library's message, none of which
/// quotes the URL. The detail is dropped if it looks like it does anyway.
fn transport_problem(error: &openid::error::Http) -> String {
    let mut class = "connection failed";
    let mut detail = None;
    for cause in causes(error) {
        let text = cause.to_string();
        let lower = text.to_ascii_lowercase();
        if class == "connection failed" {
            if lower.contains("dns") || lower.contains("lookup address") {
                class = "DNS lookup failed";
            } else if ["certificate", "tls", "handshake"]
                .iter()
                .any(|word| lower.contains(word))
            {
                class = "TLS handshake failed";
            }
        }
        detail = Some(text);
    }
    let plain = |text: &String| text.len() <= 200 && !text.contains(['@', '?', '/']);
    match detail.filter(plain) {
        Some(detail) => format!("{class} ({detail})"),
        None => class.to_owned(),
    }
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

/// Decides which failed attempts are worth a log line: a changed reason
/// always, an unchanged one once per interval. Retrying never stops, so
/// logging every attempt would add a line a minute for as long as the
/// provider stays away.
struct FailureLog {
    reason: String,
    logged_at: Instant,
}

impl FailureLog {
    fn new(reason: String, now: Instant) -> Self {
        Self {
            reason,
            logged_at: now,
        }
    }

    fn should_log(&mut self, reason: &str, now: Instant, interval: Duration) -> bool {
        if reason == self.reason && now.duration_since(self.logged_at) < interval {
            return false;
        }
        self.reason = reason.to_owned();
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
        Err(_) => Err(DiscoveryFailure(format!("no answer within {limit:?}"))),
    }
}

/// The background discovery, if the first attempt failed. Dropping it stops
/// the retries, so they end with the server instead of outliving it.
#[must_use = "dropping this stops the background discovery"]
pub struct DiscoveryTask(Option<JoinHandle<()>>);

impl Drop for DiscoveryTask {
    fn drop(&mut self) {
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
/// the returned task is dropped.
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
            let reason = failure.to_string();
            warn!(
                issuer_host,
                "OIDC discovery failed: {reason}. Starting without OIDC login; it answers 503 \
                 until the provider is discovered. Retrying in the background."
            );
            let retries = retry_discovery(slot, issuer_host, policy, connect, reason);
            DiscoveryTask(Some(tokio::spawn(retries)))
        }
    }
}

/// Retries for as long as the server runs: a provider that comes back after
/// hours must not need a restart of Parseable. The delay between attempts is
/// capped by the policy. The loop ends only by installing a client or by
/// being stopped; a failed attempt of any kind, a panic included, is logged
/// and followed by the next one.
async fn retry_discovery<C, Fut>(
    slot: &OidcSlot,
    issuer_host: String,
    policy: DiscoveryPolicy,
    mut connect: C,
    first_failure: String,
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
        let (reason, panicked) = match guarded.catch_unwind().await {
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
            Ok(Err(failure)) => (failure.to_string(), false),
            // The panic message is left to the panic hook: it is not known to
            // be free of URLs.
            Err(_) => ("the discovery attempt panicked".to_owned(), true),
        };
        if log.should_log(&reason, Instant::now(), policy.log_interval) {
            let failing_for_secs = started.elapsed().as_secs();
            if panicked {
                error!(
                    issuer_host,
                    attempts, failing_for_secs, "OIDC discovery is still failing: {reason}"
                );
            } else {
                warn!(
                    issuer_host,
                    attempts, failing_for_secs, "OIDC discovery is still failing: {reason}"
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
        DiscoveryFailure("discovery document: connection failed".to_owned())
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
        let mut log = FailureLog::new("refused".to_owned(), start);
        // A day of attempts one minute apart, all failing the same way.
        let logged = (1..=1440u64)
            .filter(|minute| {
                let now = start + Duration::from_secs(minute * 60);
                log.should_log("refused", now, interval)
            })
            .count();
        assert_eq!(logged, 144);

        // A different reason is reported at once, then throttled like any other.
        let now = start + Duration::from_secs(1441 * 60);
        assert!(log.should_log("404 Not Found", now, interval));
        assert!(!log.should_log("404 Not Found", now + Duration::from_secs(60), interval));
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
        for (provider, expected) in [
            (&missing, "discovery document: HTTP 404"),
            (
                &html,
                // A response that cannot be parsed no longer says which request it answered.
                "provider: not a valid document (JSON Syntax error at line 1 column 1)",
            ),
            (&no_keys, "key set (jwks_uri): HTTP 403"),
        ] {
            let error = connect_oidc(config(&provider.base_url))
                .await
                .expect_err("discovery cannot succeed");
            assert_eq!(DiscoveryFailure::from(error).to_string(), expected);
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
        assert_eq!(reason, "key set (jwks_uri): its URL cannot be requested");

        let slot = leaked_slot();
        let _task = start_discovery(slot, config(&provider.base_url), local_provider_policy())
            .await
            .expect("the configured issuer is valid");
        assert!(matches!(slot.state(), OidcState::Pending));

        fixed.store(true, Ordering::SeqCst);
        wait_until_ready(slot).await;
    }
}
