//! neeko HTTP API — the axum router for `docs/SPEC.md` §5: jobs (§5.3), the worker
//! protocol (§5.4), schedules (§5.5), listeners (§5.6) and operations (§5.7), plus
//! the background tasks that run next to it (reaper, scheduler, deliverer).
//! Every request gets a request id and is timed ([`request`]); [`metrics`] is what
//! `/metrics` serves.
//!
//! The API is a thin layer: it authenticates, parses and validates, calls the
//! [`JobStore`], and maps typed errors to the error shape of §5.1.

#![forbid(unsafe_code)]

pub mod auth;
pub mod deliverer;
pub mod error;
mod extract;
mod jobs;
pub mod metrics;
mod ops;
pub mod reaper;
pub mod request;
pub mod scheduler;
mod schedules;
mod subscriptions;
mod worker;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use axum::Router;
use neeko_core::{Clock, JobDefaults, SecretsKey};
use neeko_store::Store;

pub use auth::Role;
pub use error::ApiError;

/// Room for everything in a request body that is not the payload (name, queue, key,
/// options, JSON punctuation). The raw body may be `PAYLOAD_LIMIT_BYTES` plus this.
pub const BODY_ENVELOPE_BYTES: usize = 4096;

/// Settings of the HTTP layer (`docs/SPEC.md` §8).
#[derive(Debug, Clone)]
pub struct ApiConfig {
    /// Static tokens from `BOOTSTRAP_TOKENS`, for local development. Managed tokens
    /// live in the database.
    pub tokens: HashMap<String, Role>,
    /// Defaults for fields a producer omits, and the payload limit.
    pub defaults: JobDefaults,
    /// `DEFAULT_LEASE_SECONDS` — lease when claim or heartbeat names none.
    pub default_lease_seconds: i32,
    /// `CLAIM_MAX_WAIT_SECONDS` — longest long-poll; larger `wait_seconds` are capped.
    pub claim_max_wait: Duration,
    /// How often a waiting claim re-checks even without a notification (1 s).
    pub claim_poll_interval: Duration,
    /// `SECRETS_KEY` — encrypts subscription secrets at rest. Without it,
    /// subscriptions cannot be created.
    pub secrets_key: Option<SecretsKey>,
    /// How long a verified token is trusted before the database is asked again
    /// ([`auth::AUTH_CACHE_TTL`]).
    pub auth_cache_ttl: Duration,
    /// `METRICS_AUTH=token`: `/metrics` needs a valid token (of any role).
    pub metrics_need_token: bool,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            tokens: HashMap::new(),
            defaults: JobDefaults::default(),
            default_lease_seconds: 60,
            claim_max_wait: Duration::from_secs(30),
            claim_poll_interval: Duration::from_secs(1),
            secrets_key: None,
            auth_cache_ttl: auth::AUTH_CACHE_TTL,
            metrics_need_token: false,
        }
    }
}

impl ApiConfig {
    /// Largest raw request body accepted, checked before any JSON is parsed.
    pub fn body_limit(&self) -> usize {
        self.defaults.payload_limit_bytes + BODY_ENVELOPE_BYTES
    }
}

/// Shared application state handed to every handler.
#[derive(Clone)]
pub struct AppState {
    /// The store.
    pub store: Arc<dyn Store>,
    /// Source of "now" for request defaults.
    pub clock: Arc<dyn Clock>,
    /// HTTP-layer settings.
    pub config: Arc<ApiConfig>,
    /// Token → role, with its cache.
    pub auth: Arc<auth::Authenticator>,
    /// What `/metrics` reports.
    pub metrics: Arc<metrics::Metrics>,
}

impl AppState {
    /// The state for a server on `store` with `config`.
    pub fn new(store: Arc<dyn Store>, clock: Arc<dyn Clock>, config: ApiConfig) -> Self {
        let auth = Arc::new(auth::Authenticator::new(
            &config.tokens,
            config.auth_cache_ttl,
        ));
        Self {
            store,
            clock,
            config: Arc::new(config),
            auth,
            metrics: Arc::default(),
        }
    }

    /// Count into `metrics` (the same instance the store reports to).
    #[must_use]
    pub fn with_metrics(self, metrics: Arc<metrics::Metrics>) -> Self {
        Self { metrics, ..self }
    }
}

/// Build the router. Add it to a listener with `axum::serve`.
pub fn router(state: AppState) -> Router {
    let body_limit = state.config.body_limit();
    Router::new()
        .route("/healthz", get(ops::healthz))
        .route("/readyz", get(ops::readyz))
        .route("/metrics", get(ops::metrics))
        .route("/v1/stats", get(ops::stats))
        .route("/v1/jobs", post(jobs::enqueue).get(jobs::list))
        .route("/v1/jobs/{id}", get(jobs::show).delete(jobs::delete))
        .route("/v1/jobs/{id}/cancel", post(jobs::cancel))
        .route("/v1/jobs/{id}/retry", post(jobs::retry))
        .route("/v1/jobs/{id}/heartbeat", post(worker::heartbeat))
        .route("/v1/jobs/{id}/ack", post(worker::ack))
        .route("/v1/jobs/{id}/fail", post(worker::fail))
        .route("/v1/queues/{queue}/claim", post(worker::claim))
        .route(
            "/v1/schedules",
            post(schedules::create).get(schedules::list),
        )
        .route(
            "/v1/schedules/{id}",
            get(schedules::show).delete(schedules::delete),
        )
        .route("/v1/schedules/{id}/pause", post(schedules::pause))
        .route("/v1/schedules/{id}/resume", post(schedules::resume))
        .route("/v1/schedules/{id}/run-now", post(schedules::run_now))
        .route(
            "/v1/subscriptions",
            post(subscriptions::create).get(subscriptions::list),
        )
        .route(
            "/v1/subscriptions/{id}",
            get(subscriptions::show).delete(subscriptions::delete),
        )
        .route("/v1/subscriptions/{id}/pause", post(subscriptions::pause))
        .route("/v1/subscriptions/{id}/resume", post(subscriptions::resume))
        .route(
            "/v1/subscriptions/{id}/deliveries",
            get(subscriptions::deliveries),
        )
        .route(
            "/v1/deliveries/{id}/redeliver",
            post(subscriptions::redeliver),
        )
        .fallback(ops::not_found)
        // The extractor enforces the same limit with the spec's error shape; this
        // layer makes axum stop reading the socket at that size.
        .layer(DefaultBodyLimit::max(body_limit))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            request::track,
        ))
        .with_state(state)
}
