//! Holds the OIDC client and discovers the provider without holding up startup.
//!
//! Startup used to await discovery and exit when it failed, so an identity
//! provider that was down, or simply started after Parseable, kept the whole
//! server down, including ingestion, queries and Basic or API-key auth that
//! never contact the provider. Discovery is now tried once before the server
//! listens and, if the provider does not answer, retried in the background.
//!
//! Until it succeeds the slot is [`OidcState::Pending`]. Readers get the state
//! as an enum rather than an `Option`, so "configured but not connected yet"
//! cannot be mistaken for "OIDC is not configured".

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use once_cell::sync::OnceCell;
use tokio::{sync::RwLock, time::Instant};
use tracing::{info, warn};

use crate::oauth::OAuthProvider;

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

#[derive(Debug, thiserror::Error)]
pub enum DiscoveryError {
    /// The configuration is rejected before any request reaches the provider,
    /// so no amount of waiting can make it work.
    #[error("invalid OIDC configuration: {0}")]
    InvalidConfig(String),
    /// The provider did not answer, or not with a usable discovery document.
    #[error("{0}")]
    Unavailable(String),
}

impl From<openid::error::Error> for DiscoveryError {
    fn from(error: openid::error::Error) -> Self {
        use openid::error::Error;
        let rejected_locally = match &error {
            Error::CannotBeABase => true,
            // The request could not be built, e.g. an issuer that is not http(s).
            Error::Http(http) => http.is_builder(),
            _ => false,
        };
        let reason = error_chain(&error);
        if rejected_locally {
            Self::InvalidConfig(reason)
        } else {
            Self::Unavailable(reason)
        }
    }
}

/// `reqwest` reports only "error sending request" at the top level; the cause
/// (refused, DNS, TLS) is what an operator needs.
fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.contains(&cause_text) {
            text.push_str(": ");
            text.push_str(&cause_text);
        }
        source = cause.source();
    }
    text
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

async fn attempt<Fut>(
    discovery: Fut,
    limit: Duration,
) -> Result<Box<dyn OAuthProvider>, DiscoveryError>
where
    Fut: Future<Output = Result<Box<dyn OAuthProvider>, DiscoveryError>>,
{
    match tokio::time::timeout(limit, discovery).await {
        Ok(result) => result,
        Err(_) => Err(DiscoveryError::Unavailable(format!(
            "no answer within {limit:?}"
        ))),
    }
}

/// Tries discovery once. On success the client is installed before this
/// returns. If the provider is unavailable the slot stays `Pending`, this
/// returns `Ok` so startup continues, and discovery is retried in the
/// background until it succeeds. Only [`DiscoveryError::InvalidConfig`] is
/// returned as an error.
pub async fn discover_or_retry<C, Fut>(
    slot: &'static OidcSlot,
    issuer: String,
    policy: DiscoveryPolicy,
    mut connect: C,
) -> Result<(), DiscoveryError>
where
    C: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = Result<Box<dyn OAuthProvider>, DiscoveryError>> + Send + 'static,
{
    // Before the first attempt: from here on the slot is never `NotConfigured`.
    slot.mark_pending();
    match attempt(connect(), policy.startup_timeout).await {
        Ok(provider) => {
            slot.install(provider);
            Ok(())
        }
        Err(error @ DiscoveryError::InvalidConfig(_)) => Err(error),
        Err(DiscoveryError::Unavailable(reason)) => {
            warn!(
                issuer,
                "OIDC discovery failed: {reason}. Starting without OIDC login; it answers 503 \
                 until the provider is discovered. Retrying in the background."
            );
            tokio::spawn(retry_discovery(slot, issuer, policy, connect, reason));
            Ok(())
        }
    }
}

/// Retries for as long as the process runs: a provider that comes back after
/// hours must not need a restart of Parseable. The delay between attempts is
/// capped by the policy.
async fn retry_discovery<C, Fut>(
    slot: &OidcSlot,
    issuer: String,
    policy: DiscoveryPolicy,
    mut connect: C,
    first_failure: String,
) where
    C: FnMut() -> Fut,
    Fut: Future<Output = Result<Box<dyn OAuthProvider>, DiscoveryError>>,
{
    let started = Instant::now();
    let mut backoff = Backoff::new(&policy);
    let mut log = FailureLog::new(first_failure, started);
    let mut attempts: u64 = 1;
    loop {
        tokio::time::sleep(backoff.next_delay()).await;
        attempts += 1;
        match attempt(connect(), policy.retry_timeout).await {
            Ok(provider) => {
                slot.install(provider);
                info!(
                    issuer,
                    attempts, "OIDC provider discovered; OIDC login is enabled"
                );
                return;
            }
            // Whatever the reason, the startup attempt already accepted this
            // configuration, so keep trying.
            Err(error) => {
                let reason = error.to_string();
                if log.should_log(&reason, Instant::now(), policy.log_interval) {
                    warn!(
                        issuer,
                        attempts,
                        failing_for_secs = started.elapsed().as_secs(),
                        "OIDC discovery is still failing: {reason}"
                    );
                }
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
    use crate::{oauth::OAuthSession, oidc::OpenidConfig, rbac::user::OAuth};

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

    fn unavailable() -> DiscoveryError {
        DiscoveryError::Unavailable("connection refused".to_owned())
    }

    async fn wait_until_ready(slot: &OidcSlot) {
        tokio::time::timeout(Duration::from_secs(30), async {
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
            secret: "secret".to_owned(),
            issuer: Url::parse(issuer).unwrap(),
            origin: crate::oidc::Origin::Local {
                socket_addr: "127.0.0.1:8000".to_owned(),
                https: false,
            },
        }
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

    #[tokio::test]
    async fn startup_proceeds_when_discovery_fails_and_a_later_success_installs_the_client() {
        let slot = leaked_slot();
        let policy = fast_policy();
        let attempts = Arc::new(Mutex::new(Vec::<std::time::Instant>::new()));
        let seen = attempts.clone();
        let result =
            discover_or_retry(slot, "https://idp.example/".to_owned(), policy, move || {
                let attempt = {
                    let mut seen = seen.lock().unwrap();
                    seen.push(std::time::Instant::now());
                    seen.len()
                };
                async move {
                    if attempt <= 4 {
                        Err(unavailable())
                    } else {
                        Ok(Box::new(FakeProvider) as Box<dyn OAuthProvider>)
                    }
                }
            })
            .await;

        // Startup continues with OIDC pending after a single attempt.
        assert!(result.is_ok());
        assert!(matches!(slot.state(), OidcState::Pending));
        assert_eq!(attempts.lock().unwrap().len(), 1);

        wait_until_ready(slot).await;
        let attempts = attempts.lock().unwrap().clone();
        assert_eq!(attempts.len(), 5);
        // Each retry waits at least its backoff: 5, 10, 20 and then the 20ms cap.
        let expected = [5, 10, 20, 20].map(Duration::from_millis);
        for (pair, minimum) in attempts.windows(2).zip(expected) {
            assert!(pair[1].duration_since(pair[0]) >= minimum);
        }
    }

    #[tokio::test]
    async fn a_successful_first_attempt_installs_the_client_before_startup_continues() {
        let slot = leaked_slot();
        let result = discover_or_retry(
            slot,
            "https://idp.example/".to_owned(),
            fast_policy(),
            || async { Ok::<_, DiscoveryError>(Box::new(FakeProvider) as Box<dyn OAuthProvider>) },
        )
        .await;
        assert!(result.is_ok());
        assert!(matches!(slot.state(), OidcState::Ready(_)));
    }

    #[tokio::test]
    async fn invalid_configuration_fails_startup_and_is_not_retried() {
        let slot = leaked_slot();
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        let result = discover_or_retry(
            slot,
            "mailto:idp@example.com".to_owned(),
            fast_policy(),
            move || {
                seen.fetch_add(1, Ordering::SeqCst);
                async {
                    Err::<Box<dyn OAuthProvider>, _>(DiscoveryError::InvalidConfig(
                        "cannot be a base".to_owned(),
                    ))
                }
            },
        )
        .await;
        assert!(matches!(result, Err(DiscoveryError::InvalidConfig(_))));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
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
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            discover_or_retry(slot, "https://idp.example/".to_owned(), policy, || {
                std::future::pending::<Result<Box<dyn OAuthProvider>, DiscoveryError>>()
            }),
        )
        .await
        .expect("startup must not wait for the provider");
        assert!(result.is_ok());
        assert!(started.elapsed() >= policy.startup_timeout);
        assert!(matches!(slot.state(), OidcState::Pending));
    }

    // The two cases below run the real discovery client.

    #[tokio::test]
    async fn an_unreachable_provider_is_retried_rather_than_fatal() {
        // A port nothing listens on: bind one, note it, release it.
        let port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let error = crate::oauth::connect_oidc(config(&format!("http://127.0.0.1:{port}/")))
            .await
            .expect_err("nothing is listening");
        assert!(matches!(
            DiscoveryError::from(error),
            DiscoveryError::Unavailable(_)
        ));
    }

    #[tokio::test]
    async fn an_issuer_no_request_can_be_built_for_is_a_configuration_error() {
        for issuer in ["mailto:idp@example.com", "ftp://idp.example/"] {
            let error = crate::oauth::connect_oidc(config(issuer))
                .await
                .expect_err("not an http(s) issuer");
            assert!(
                matches!(
                    DiscoveryError::from(error),
                    DiscoveryError::InvalidConfig(_)
                ),
                "{issuer}"
            );
        }
    }
}
