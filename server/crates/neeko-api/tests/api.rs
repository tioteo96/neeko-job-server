//! The HTTP API over a real socket against a real PostgreSQL: each test starts the
//! router on an ephemeral port with its own freshly migrated database and a
//! `ManualClock`, and talks to it with an HTTP client only.

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeDelta, Utc};
use neeko_api::auth::parse_tokens;
use neeko_api::deliverer::Deliverer;
use neeko_api::metrics::Metrics;
use neeko_api::reaper::Reaper;
use neeko_api::scheduler::Scheduler;
use neeko_api::{ApiConfig, AppState};
use neeko_core::{webhook, Clock, JobDefaults, ManualClock, Role, SecretsKey};
use neeko_store::{JobStore, PgJobStore, ScheduleStore, Store, TokenStore};
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;

const PRODUCER: &str = "producer-token";
const WORKER: &str = "worker-token";
const ADMIN: &str = "admin-token";
/// The test servers' `SECRETS_KEY`.
const SECRETS_KEY: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";
/// The secret the tests' subscriptions sign with.
const WEBHOOK_SECRET: &str = "whsec_0123456789abcdef";

struct Server {
    base: String,
    http: reqwest::Client,
    clock: Arc<ManualClock>,
    store: Arc<PgJobStore>,
    pool: PgPool,
    metrics: Arc<Metrics>,
}

/// What a test may change about the server.
struct Options {
    payload_limit_bytes: usize,
    claim_poll_interval: Duration,
    listener: bool,
    secrets_key: bool,
    metrics_need_token: bool,
    auth_cache_ttl: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            payload_limit_bytes: 65_536,
            claim_poll_interval: Duration::from_secs(1),
            listener: true,
            secrets_key: true,
            metrics_need_token: false,
            auth_cache_ttl: Duration::from_secs(30),
        }
    }
}

impl Server {
    async fn start(db: PgConnectOptions) -> Self {
        Self::start_with(db, Options::default()).await
    }

    /// `#[sqlx::test]` hands out pools that all draw on one small shared budget of
    /// connections; a server holds a few (the listener, waiting requests), so each
    /// test server gets a pool of its own on the test's database instead.
    async fn start_with(db: PgConnectOptions, options: Options) -> Self {
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect_with(db)
            .await
            .expect("connect");
        let clock = Arc::new(ManualClock::starting_now());
        let metrics = Arc::new(Metrics::default());
        let store =
            Arc::new(PgJobStore::new(pool.clone(), clock.clone()).with_observer(metrics.clone()));
        if options.listener {
            store.start_listener().await.expect("listen");
        }
        let config = ApiConfig {
            tokens: parse_tokens(&format!(
                "producer:{PRODUCER},worker:{WORKER},admin:{ADMIN}"
            ))
            .unwrap(),
            defaults: JobDefaults {
                payload_limit_bytes: options.payload_limit_bytes,
                ..JobDefaults::default()
            },
            claim_poll_interval: options.claim_poll_interval,
            secrets_key: options
                .secrets_key
                .then(|| SecretsKey::from_base64(SECRETS_KEY).unwrap()),
            metrics_need_token: options.metrics_need_token,
            auth_cache_ttl: options.auth_cache_ttl,
            ..ApiConfig::default()
        };
        let state = AppState::new(store.clone(), clock.clone(), config);
        let app = neeko_api::router(state.with_metrics(metrics.clone()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            base,
            http: reqwest::Client::new(),
            clock,
            store,
            pool,
            metrics,
        }
    }

    /// Send a request; returns the status and the JSON body (`Null` when empty).
    async fn call(
        &self,
        method: Method,
        path: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut request = self.http.request(method, format!("{}{path}", self.base));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.expect("request");
        let status = response.status();
        let text = response.text().await.expect("body");
        let json = if text.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&text).unwrap_or_else(|_| panic!("not JSON: {text}"))
        };
        (status, json)
    }

    /// A request without a body whose answer need not be JSON; returns it as text.
    async fn raw(&self, method: Method, path: &str, token: Option<&str>) -> (StatusCode, String) {
        let mut request = self.http.request(method, format!("{}{path}", self.base));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.expect("request");
        (response.status(), response.text().await.expect("body"))
    }

    async fn post(&self, path: &str, token: &str, body: Value) -> (StatusCode, Value) {
        self.call(Method::POST, path, Some(token), Some(body)).await
    }

    async fn get(&self, path: &str, token: &str) -> (StatusCode, Value) {
        self.call(Method::GET, path, Some(token), None).await
    }

    async fn enqueue(&self, body: Value) -> Value {
        let (status, body) = self.post("/v1/jobs", PRODUCER, body).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        body["job"].clone()
    }

    /// Claim one job from `default` as `worker`; panics unless exactly one comes back.
    async fn claim(&self, worker: &str) -> Value {
        let (status, body) = self
            .post(
                "/v1/queues/default/claim",
                WORKER,
                json!({"worker_id": worker}),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["jobs"].as_array().unwrap().len(), 1);
        body["jobs"][0].clone()
    }

    async fn job_row(&self, id: &str) -> (String, i32, Option<String>, Option<DateTime<Utc>>) {
        sqlx::query_as(
            "SELECT status, attempt, worker_id, lease_expires_at FROM jobs WHERE id = $1::uuid",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }

    async fn attempt_rows(&self, id: &str) -> Vec<(i32, String, Option<String>, bool)> {
        sqlx::query_as(
            "SELECT attempt, worker_id, outcome, finished_at IS NOT NULL FROM job_attempts
              WHERE job_id = $1::uuid ORDER BY attempt",
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await
        .unwrap()
    }
}

fn error_type(body: &Value) -> &str {
    body["error"]["type"].as_str().unwrap_or("<no error type>")
}

// ---------------------------------------------------------------- operations & auth

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn operations_endpoints(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    let (status, body) = server.call(Method::GET, "/healthz", None, None).await;
    assert_eq!(
        (status, &body["status"], &body["protocol"]),
        (StatusCode::OK, &json!("ok"), &json!("v1"))
    );
    let (status, body) = server.call(Method::GET, "/readyz", None, None).await;
    assert_eq!((status, &body["status"]), (StatusCode::OK, &json!("ready")));

    let (status, body) = server
        .call(Method::GET, "/v1/nope", Some(ADMIN), None)
        .await;
    assert_eq!(
        (status, error_type(&body)),
        (StatusCode::NOT_FOUND, "not_found")
    );

    server.enqueue(json!({"name": "a"})).await;
    server.enqueue(json!({"name": "a"})).await;
    server.claim("w").await;
    let (status, body) = server.get("/v1/stats", ADMIN).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["stats"],
        json!([{"queue": "default", "name": "a", "queued": 1, "running": 1, "dead": 0,
                "oldest_queued_age_seconds": 0.0}])
    );
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn readyz_reports_pending_migrations(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    sqlx::query("DELETE FROM _sqlx_migrations")
        .execute(&server.pool)
        .await
        .unwrap();
    let (status, body) = server.call(Method::GET, "/readyz", None, None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["status"], "migrations_pending");
}

/// Every route of the server, for the role matrix.
#[derive(Debug, Clone, Copy)]
enum Route {
    Enqueue,
    ShowJob,
    ListJobs,
    CancelJob,
    RetryJob,
    DeleteJob,
    Claim,
    Heartbeat,
    Ack,
    Fail,
    CreateSchedule,
    ListSchedules,
    ShowSchedule,
    PauseSchedule,
    ResumeSchedule,
    RunScheduleNow,
    DeleteSchedule,
    CreateSubscription,
    ListSubscriptions,
    ShowSubscription,
    PauseSubscription,
    ResumeSubscription,
    DeleteSubscription,
    ListDeliveries,
    Redeliver,
    Stats,
}

/// **The authoritative role matrix** (`docs/SPEC.md` §9.1): which role, besides
/// admin, may use each route. An admin token may use all of them.
const MATRIX: [(Route, &str, Option<Role>); 26] = [
    (Route::Enqueue, "POST /v1/jobs", Some(Role::Producer)),
    (Route::ShowJob, "GET /v1/jobs/{id}", Some(Role::Producer)),
    (Route::ListJobs, "GET /v1/jobs", None),
    (
        Route::CancelJob,
        "POST /v1/jobs/{id}/cancel",
        Some(Role::Producer),
    ),
    (Route::RetryJob, "POST /v1/jobs/{id}/retry", None),
    (Route::DeleteJob, "DELETE /v1/jobs/{id}", None),
    (
        Route::Claim,
        "POST /v1/queues/{queue}/claim",
        Some(Role::Worker),
    ),
    (
        Route::Heartbeat,
        "POST /v1/jobs/{id}/heartbeat",
        Some(Role::Worker),
    ),
    (Route::Ack, "POST /v1/jobs/{id}/ack", Some(Role::Worker)),
    (Route::Fail, "POST /v1/jobs/{id}/fail", Some(Role::Worker)),
    (Route::CreateSchedule, "POST /v1/schedules", None),
    (Route::ListSchedules, "GET /v1/schedules", None),
    (Route::ShowSchedule, "GET /v1/schedules/{id}", None),
    (Route::PauseSchedule, "POST /v1/schedules/{id}/pause", None),
    (
        Route::ResumeSchedule,
        "POST /v1/schedules/{id}/resume",
        None,
    ),
    (
        Route::RunScheduleNow,
        "POST /v1/schedules/{id}/run-now",
        None,
    ),
    (Route::DeleteSchedule, "DELETE /v1/schedules/{id}", None),
    (Route::CreateSubscription, "POST /v1/subscriptions", None),
    (Route::ListSubscriptions, "GET /v1/subscriptions", None),
    (Route::ShowSubscription, "GET /v1/subscriptions/{id}", None),
    (
        Route::PauseSubscription,
        "POST /v1/subscriptions/{id}/pause",
        None,
    ),
    (
        Route::ResumeSubscription,
        "POST /v1/subscriptions/{id}/resume",
        None,
    ),
    (
        Route::DeleteSubscription,
        "DELETE /v1/subscriptions/{id}",
        None,
    ),
    (
        Route::ListDeliveries,
        "GET /v1/subscriptions/{id}/deliveries",
        None,
    ),
    (Route::Redeliver, "POST /v1/deliveries/{id}/redeliver", None),
    (Route::Stats, "GET /v1/stats", None),
];

impl Server {
    /// A request for `route` that succeeds for a caller who is allowed to make it:
    /// whatever the route needs (a running job, a dead job, a delivery…) is created
    /// first, fresh for every call.
    #[allow(clippy::too_many_lines)] // one arm per route, deliberately in one place
    async fn request_for(&self, route: Route, serial: usize) -> (Method, String, Option<Value>) {
        let queue = format!("matrix-{serial}");
        let job = || async {
            let job = self.enqueue(json!({"name": "m", "queue": queue})).await;
            job["id"].as_str().unwrap().to_owned()
        };
        let running = || async {
            let id = job().await;
            let claim = json!({"worker_id": "matrix"});
            let (status, _) = self
                .post(&format!("/v1/queues/{queue}/claim"), ADMIN, claim)
                .await;
            assert_eq!(status, StatusCode::OK);
            id
        };
        let schedule_spec = json!({"name": format!("matrix-{serial}"), "cron": "@daily",
                                   "timezone": "UTC", "job": {"name": "m", "queue": queue}});
        let schedule = || async {
            let (_, body) = self
                .post("/v1/schedules", ADMIN, schedule_spec.clone())
                .await;
            format!("/v1/schedules/{}", body["schedule"]["id"].as_str().unwrap())
        };
        let subscription_spec = json!({"events": ["job.cancelled"], "names": ["m"],
                                       "url": "http://127.0.0.1:9/hook", "secret": WEBHOOK_SECRET});
        let subscription = || async {
            let (_, body) = self
                .post("/v1/subscriptions", ADMIN, subscription_spec.clone())
                .await;
            body["subscription"]["id"].as_str().unwrap().to_owned()
        };
        let attempt = json!({"attempt": 1});
        let failure = json!({"attempt": 1, "retry": false, "error": {"type": "E", "message": "m"}});
        match route {
            Route::Enqueue => (
                Method::POST,
                "/v1/jobs".into(),
                Some(json!({"name": "m", "queue": queue})),
            ),
            Route::ShowJob => (Method::GET, format!("/v1/jobs/{}", job().await), None),
            Route::ListJobs => (Method::GET, "/v1/jobs?limit=1".into(), None),
            Route::CancelJob => (
                Method::POST,
                format!("/v1/jobs/{}/cancel", job().await),
                None,
            ),
            Route::RetryJob => {
                let id = running().await;
                self.post(&format!("/v1/jobs/{id}/fail"), ADMIN, failure)
                    .await;
                (Method::POST, format!("/v1/jobs/{id}/retry"), None)
            }
            Route::DeleteJob => {
                let id = job().await;
                self.post(&format!("/v1/jobs/{id}/cancel"), ADMIN, Value::Null)
                    .await;
                (Method::DELETE, format!("/v1/jobs/{id}"), None)
            }
            Route::Claim => (
                Method::POST,
                format!("/v1/queues/{queue}/claim"),
                Some(json!({"worker_id": "matrix"})),
            ),
            Route::Heartbeat => (
                Method::POST,
                format!("/v1/jobs/{}/heartbeat", running().await),
                Some(attempt),
            ),
            Route::Ack => (
                Method::POST,
                format!("/v1/jobs/{}/ack", running().await),
                Some(attempt),
            ),
            Route::Fail => (
                Method::POST,
                format!("/v1/jobs/{}/fail", running().await),
                Some(failure),
            ),
            Route::CreateSchedule => (Method::POST, "/v1/schedules".into(), Some(schedule_spec)),
            Route::ListSchedules => (Method::GET, "/v1/schedules".into(), None),
            Route::ShowSchedule => (Method::GET, schedule().await, None),
            Route::PauseSchedule => (Method::POST, format!("{}/pause", schedule().await), None),
            Route::ResumeSchedule => (Method::POST, format!("{}/resume", schedule().await), None),
            Route::RunScheduleNow => (Method::POST, format!("{}/run-now", schedule().await), None),
            Route::DeleteSchedule => (Method::DELETE, schedule().await, None),
            Route::CreateSubscription => (
                Method::POST,
                "/v1/subscriptions".into(),
                Some(subscription_spec),
            ),
            Route::ListSubscriptions => (Method::GET, "/v1/subscriptions".into(), None),
            Route::ShowSubscription => (
                Method::GET,
                format!("/v1/subscriptions/{}", subscription().await),
                None,
            ),
            Route::PauseSubscription => (
                Method::POST,
                format!("/v1/subscriptions/{}/pause", subscription().await),
                None,
            ),
            Route::ResumeSubscription => (
                Method::POST,
                format!("/v1/subscriptions/{}/resume", subscription().await),
                None,
            ),
            Route::DeleteSubscription => (
                Method::DELETE,
                format!("/v1/subscriptions/{}", subscription().await),
                None,
            ),
            Route::ListDeliveries => (
                Method::GET,
                format!("/v1/subscriptions/{}/deliveries", subscription().await),
                None,
            ),
            Route::Redeliver => {
                let subscription = subscription().await;
                let id = job().await;
                self.post(&format!("/v1/jobs/{id}/cancel"), ADMIN, Value::Null)
                    .await; // an event
                let delivery = self.deliveries(&subscription).await.remove(0);
                (
                    Method::POST,
                    format!(
                        "/v1/deliveries/{}/redeliver",
                        delivery["id"].as_str().unwrap()
                    ),
                    None,
                )
            }
            Route::Stats => (Method::GET, "/v1/stats".into(), None),
        }
    }

    /// A managed token (in `api_tokens`) with `role`.
    async fn managed_token(&self, name: &str, role: Role) -> (String, uuid::Uuid) {
        let token = neeko_core::token::generate_token();
        let stored = self
            .store
            .create_token(name, role, &neeko_core::token::hash_token(&token))
            .await
            .unwrap();
        (token, stored.id)
    }
}

/// Walks every route with every role, using managed tokens: an allowed caller gets a
/// success (2xx), any other role gets 403, and no or an unknown token gets 401.
#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn the_role_matrix(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    let mut tokens = Vec::new();
    for role in Role::ALL {
        tokens.push((role, server.managed_token(role.as_str(), role).await.0));
    }
    let mut serial = 0;
    let mut next = || {
        serial += 1;
        serial
    };

    for (route, label, allowed_role) in MATRIX {
        for (role, token) in &tokens {
            let (method, path, body) = server.request_for(route, next()).await;
            let (status, answer) = server.call(method, &path, Some(token), body).await;
            let allowed = *role == Role::Admin || Some(*role) == allowed_role;
            if allowed {
                assert!(status.is_success(), "{label} as {role}: {status} {answer}");
            } else {
                assert_eq!(
                    (status, error_type(&answer)),
                    (StatusCode::FORBIDDEN, "forbidden"),
                    "{label} as {role}"
                );
            }
        }
        for (who, token) in [
            ("nobody", None),
            ("an unknown token", Some("no-such-token")),
        ] {
            let (method, path, body) = server.request_for(route, next()).await;
            let (status, answer) = server.call(method, &path, token, body).await;
            assert_eq!(
                (status, error_type(&answer)),
                (StatusCode::UNAUTHORIZED, "unauthorized"),
                "{label} as {who}"
            );
        }
    }

    // The matrix covers every route the server has: adding a route without a row
    // here must fail this test.
    let source = include_str!("../src/lib.rs");
    let methods = ["get(", "post(", "delete("]
        .iter()
        .map(|method| source.matches(method).count())
        .sum::<usize>();
    let open = 3; // /healthz, /readyz, /metrics
    assert_eq!(
        methods - open,
        MATRIX.len(),
        "a route was added or removed: update MATRIX and SPEC §9.1"
    );

    // The operations endpoints need no token.
    for path in ["/healthz", "/readyz", "/metrics"] {
        let (status, _) = server.raw(Method::GET, path, None).await;
        assert_eq!(status, StatusCode::OK, "{path}");
    }
    // /readyz reveals nothing but a status word
    let (_, body) = server.call(Method::GET, "/readyz", None, None).await;
    assert_eq!(body, json!({"status": "ready"}));
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn managed_tokens_are_cached_briefly_and_revocation_takes_effect(
    _shared: PgPoolOptions,
    db: PgConnectOptions,
) {
    let options = Options {
        auth_cache_ttl: Duration::from_millis(300),
        ..Options::default()
    };
    let server = Server::start_with(db, options).await;
    let (token, id) = server.managed_token("ci-pipeline", Role::Producer).await;
    let listed = |id: uuid::Uuid| {
        let store = server.store.clone();
        async move {
            store
                .list_tokens()
                .await
                .unwrap()
                .into_iter()
                .find(|t| t.id == id)
                .unwrap()
        }
    };
    assert_eq!(listed(id).await.last_used_at, None);

    // the first request looks the token up (and records its use); the next ones are
    // answered from the cache, without touching the database
    let (status, _) = server.post("/v1/jobs", &token, json!({"name": "a"})).await;
    assert_eq!(status, StatusCode::CREATED);
    let first_use = listed(id).await.last_used_at.expect("recorded on lookup");
    server.clock.advance(TimeDelta::seconds(5));
    for _ in 0..3 {
        let (status, _) = server.post("/v1/jobs", &token, json!({"name": "a"})).await;
        assert_eq!(status, StatusCode::CREATED);
    }
    assert_eq!(
        listed(id).await.last_used_at,
        Some(first_use),
        "served from the cache"
    );

    // only the hash is stored
    let hashes: Vec<Vec<u8>> = sqlx::query_scalar("SELECT token_hash FROM api_tokens")
        .fetch_all(&server.pool)
        .await
        .unwrap();
    assert_eq!(hashes, [neeko_core::token::hash_token(&token).to_vec()]);

    // revoked: still accepted until the cache entry expires, then refused
    server.store.revoke_token(id).await.unwrap();
    let (status, _) = server.post("/v1/jobs", &token, json!({"name": "a"})).await;
    assert_eq!(status, StatusCode::CREATED, "within the cache period");
    tokio::time::sleep(Duration::from_millis(350)).await;
    let (status, body) = server.post("/v1/jobs", &token, json!({"name": "a"})).await;
    assert_eq!(
        (status, error_type(&body)),
        (StatusCode::UNAUTHORIZED, "unauthorized")
    );
    assert_eq!(body["error"]["message"], "unknown or revoked token");

    // a token created after a failed attempt with it becomes valid once the
    // (shorter) negative cache has expired
    let unknown = neeko_core::token::generate_token();
    let (status, _) = server.get("/v1/stats", &unknown).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    server
        .store
        .create_token(
            "late",
            Role::Admin,
            &neeko_core::token::hash_token(&unknown),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    let (status, _) = server.get("/v1/stats", &unknown).await;
    assert_eq!(status, StatusCode::OK);

    // the development list still works next to managed tokens
    let (status, _) = server.get("/v1/stats", ADMIN).await;
    assert_eq!(status, StatusCode::OK);
}

// ---------------------------------------------------------------- observability

fn metric(text: &str, line_start: &str) -> f64 {
    text.lines()
        .find(|line| line.starts_with(line_start))
        .unwrap_or_else(|| panic!("no metric starting with {line_start:?} in\n{text}"))
        .rsplit(' ')
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn metrics_report_what_happened(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    let receiver = Receiver::start().await;
    server
        .subscribe(&receiver, json!({"events": ["job.succeeded"]}))
        .await;
    let deliverer = server.deliverer(10);

    // one job succeeds after 2 s, one fails for good, one lease expires, two stay queued
    server.succeed("send_email").await; // enqueue, claim, ack in the "events" queue
    for name in ["send_email", "resize", "resize", "resize"] {
        server.enqueue(json!({"name": name})).await;
    }
    let failing = server.claim("w").await["job"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    server.clock.advance(TimeDelta::seconds(2));
    let failure = json!({"attempt": 1, "retry": false, "error": {"type": "E", "message": "m"}});
    server
        .post(&format!("/v1/jobs/{failing}/fail"), WORKER, failure)
        .await;
    server.claim("w").await;
    server.clock.advance(TimeDelta::seconds(61));
    assert_eq!(server.store.reap(server.clock.now()).await.unwrap(), 1);
    let (status, _) = server
        .post("/v1/queues/idle/claim", WORKER, json!({"worker_id": "w"}))
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    server
        .post("/v1/schedules", ADMIN, json!({"name": "tick", "cron": "* * * * *", "timezone": "UTC", "job": {"name": "tick"}}))
        .await;
    server.clock.advance(TimeDelta::seconds(60));
    server
        .store
        .run_due_schedules(server.clock.now())
        .await
        .unwrap();
    receiver.wait_for(1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let response = server
        .http
        .get(format!("{}/metrics", server.base))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let text = response.text().await.unwrap();

    // gauges, from the database
    assert_eq!(
        metric(&text, r#"jobs_queued{queue="default",name="resize"}"#),
        3.0
    );
    assert_eq!(
        metric(&text, r#"jobs_dead{queue="default",name="send_email"}"#),
        1.0
    );
    assert_eq!(
        metric(&text, r#"jobs_running{queue="default",name="resize"}"#),
        0.0
    );
    assert_eq!(
        metric(&text, r#"jobs_queued{queue="default",name="tick"}"#),
        1.0
    );
    assert!(metric(&text, r#"oldest_queued_age_seconds{queue="default"}"#) >= 121.0);
    // counters, from this process
    assert_eq!(
        metric(
            &text,
            r#"job_attempts_total{name="send_email",outcome="succeeded"}"#
        ),
        1.0
    );
    assert_eq!(
        metric(
            &text,
            r#"job_attempts_total{name="send_email",outcome="failed"}"#
        ),
        1.0
    );
    assert_eq!(
        metric(
            &text,
            r#"job_attempts_total{name="resize",outcome="lease_expired"}"#
        ),
        1.0
    );
    assert_eq!(metric(&text, "reaper_expired_total"), 1.0);
    assert_eq!(
        metric(&text, r#"claims_total{queue="default",result="job"}"#),
        2.0
    );
    assert_eq!(
        metric(&text, r#"claims_total{queue="idle",result="empty"}"#),
        1.0
    );
    assert_eq!(metric(&text, r#"schedule_ticks_total{name="tick"}"#), 1.0);
    assert_eq!(
        metric(
            &text,
            r#"deliveries_total{event="job.succeeded",result="delivered"}"#
        ),
        1.0
    );
    // histograms: the failed attempt ran 2 s
    assert_eq!(
        metric(
            &text,
            r#"job_attempt_duration_seconds_bucket{name="send_email",le="1"}"#
        ),
        1.0
    );
    assert_eq!(
        metric(
            &text,
            r#"job_attempt_duration_seconds_bucket{name="send_email",le="2.5"}"#
        ),
        2.0
    );
    assert_eq!(
        metric(
            &text,
            r#"job_attempt_duration_seconds_count{name="send_email"}"#
        ),
        2.0
    );
    // requests are labelled by route pattern, never by path
    assert!(
        metric(
            &text,
            r#"http_request_duration_seconds_count{route="/v1/jobs",method="POST",status="201"}"#
        ) >= 5.0
    );
    assert_eq!(
        metric(
            &text,
            r#"http_request_duration_seconds_count{route="/v1/jobs/{id}/fail",method="POST",status="200"}"#
        ),
        1.0
    );
    assert!(!text.contains(&failing), "a job id leaked into a label");
    for family in [
        "jobs_queued gauge",
        "jobs_running gauge",
        "jobs_dead gauge",
        "oldest_queued_age_seconds gauge",
        "job_attempts_total counter",
        "job_attempt_duration_seconds histogram",
        "claims_total counter",
        "reaper_expired_total counter",
        "schedule_ticks_total counter",
        "deliveries_total counter",
        "http_request_duration_seconds histogram",
    ] {
        assert!(text.contains(&format!("# TYPE {family}\n")), "{family}");
    }
    deliverer.stop();
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn metrics_can_require_a_token(_shared: PgPoolOptions, db: PgConnectOptions) {
    let options = Options {
        metrics_need_token: true,
        ..Options::default()
    };
    let server = Server::start_with(db, options).await;
    let (status, body) = server.call(Method::GET, "/metrics", None, None).await;
    assert_eq!(
        (status, error_type(&body)),
        (StatusCode::UNAUTHORIZED, "unauthorized")
    );
    for token in [PRODUCER, WORKER, ADMIN] {
        let (status, _) = server.raw(Method::GET, "/metrics", Some(token)).await;
        assert_eq!(status, StatusCode::OK, "any valid token may scrape");
    }
    // the health endpoints stay open
    let (status, _) = server.raw(Method::GET, "/healthz", None).await;
    assert_eq!(status, StatusCode::OK);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn every_response_carries_a_request_id(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    let send = |id: Option<&'static str>| {
        let mut request = server.http.get(format!("{}/healthz", server.base));
        if let Some(id) = id {
            request = request.header("X-Request-Id", id);
        }
        async move {
            request.send().await.unwrap().headers()["x-request-id"]
                .to_str()
                .unwrap()
                .to_owned()
        }
    };
    // generated when the caller sends none: a UUIDv7, different every time
    let generated = send(None).await;
    assert_eq!(
        generated.parse::<uuid::Uuid>().unwrap().get_version_num(),
        7
    );
    assert_ne!(generated, send(None).await);
    // a caller's own id is kept, so a trace can follow a request through a proxy
    assert_eq!(send(Some("checkout-7f3a.1")).await, "checkout-7f3a.1");
    // …unless it is not something to put in a log line
    let replaced = send(Some("has spaces and \"quotes\"")).await;
    assert!(replaced.parse::<uuid::Uuid>().is_ok(), "{replaced}");
    // errors carry one too
    let response = server
        .http
        .get(format!("{}/v1/stats", server.base))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert!(response.headers().contains_key("x-request-id"));
}

// ---------------------------------------------------------------- producer side

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn enqueue_returns_201_then_200_deduplicated(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    let body = json!({"name": "sync", "key": "user:1", "payload": {"n": 1}});
    let (status, first) = server.post("/v1/jobs", PRODUCER, body.clone()).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(first["deduplicated"], false);
    let job = &first["job"];
    assert_eq!(job["status"], "queued");
    assert_eq!(job["queue"], "default");
    assert_eq!(job["payload"], json!({"n": 1}));
    assert_eq!(
        job["backoff"],
        json!({"base_seconds": 5, "cap_seconds": 600})
    );
    assert_eq!(
        (&job["attempt"], &job["max_attempts"], &job["priority"]),
        (&json!(0), &json!(5), &json!(0))
    );
    for null in [
        "started_at",
        "finished_at",
        "lease_expires_at",
        "worker_id",
        "last_error",
        "result",
    ] {
        assert!(job[null].is_null(), "{null} is present and null");
    }
    assert!(
        job.get("attempts").is_none(),
        "attempts only on GET /v1/jobs/{{id}}"
    );

    let (status, second) = server.post("/v1/jobs", PRODUCER, body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(second["deduplicated"], true);
    assert_eq!(second["job"]["id"], job["id"]);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn malformed_and_invalid_requests(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    // 400: not JSON, unknown field, wrong type, missing required field
    let raw = server
        .http
        .post(format!("{}/v1/jobs", server.base))
        .bearer_auth(PRODUCER)
        .body("{not json")
        .send()
        .await
        .unwrap();
    assert_eq!(raw.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        error_type(&raw.json::<Value>().await.unwrap()),
        "bad_request"
    );
    for bad in [
        json!({"name": "a", "colour": 1}),
        json!({"name": 5}),
        json!({}),
    ] {
        let (status, body) = server.post("/v1/jobs", PRODUCER, bad.clone()).await;
        assert_eq!(
            (status, error_type(&body)),
            (StatusCode::BAD_REQUEST, "bad_request"),
            "{bad}"
        );
    }
    // 422: field constraints, all reported
    let (status, body) = server
        .post(
            "/v1/jobs",
            PRODUCER,
            json!({"name": "", "priority": 5000, "payload": [1]}),
        )
        .await;
    assert_eq!(
        (status, error_type(&body)),
        (StatusCode::UNPROCESSABLE_ENTITY, "validation")
    );
    let fields: Vec<&str> = body["error"]["details"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["field"].as_str().unwrap())
        .collect();
    assert_eq!(fields, ["payload", "name", "priority"]);

    let (status, body) = server
        .post(
            "/v1/queues/default/claim",
            WORKER,
            json!({"worker_id": "w", "max": 0, "lease_seconds": 1}),
        )
        .await;
    assert_eq!(
        (status, error_type(&body)),
        (StatusCode::UNPROCESSABLE_ENTITY, "validation")
    );
    let (status, _) = server
        .post(
            "/v1/queues/bad%20queue/claim",
            WORKER,
            json!({"worker_id": "w"}),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _) = server
        .post("/v1/queues/default/claim", WORKER, json!({"worker": "w"}))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // unknown and malformed ids name no job
    for id in ["0193a5b8-0000-7000-8000-000000000000", "not-a-uuid"] {
        let (status, body) = server.get(&format!("/v1/jobs/{id}"), PRODUCER).await;
        assert_eq!(
            (status, error_type(&body)),
            (StatusCode::NOT_FOUND, "not_found"),
            "{id}"
        );
        let (status, _) = server
            .post(&format!("/v1/jobs/{id}/ack"), WORKER, json!({"attempt": 1}))
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{id}");
    }
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn oversized_payloads_are_413(_shared: PgPoolOptions, db: PgConnectOptions) {
    let options = Options {
        payload_limit_bytes: 1024,
        ..Options::default()
    };
    let server = Server::start_with(db.clone(), options).await;
    let payload = |bytes: usize| json!({"blob": "x".repeat(bytes - r#"{"blob":""}"#.len())});

    // exactly at the limit: accepted
    let (status, body) = server
        .post(
            "/v1/jobs",
            PRODUCER,
            json!({"name": "a", "payload": payload(1024)}),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // one byte over, body still within the envelope allowance: the payload check
    let (status, body) = server
        .post(
            "/v1/jobs",
            PRODUCER,
            json!({"name": "a", "payload": payload(1025)}),
        )
        .await;
    assert_eq!(
        (status, error_type(&body)),
        (StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large")
    );
    assert_eq!(
        body["error"]["details"],
        json!({"limit": 1024, "actual": 1025})
    );

    // far over: rejected on the raw body, before any JSON parsing — it is not even JSON
    let raw = server
        .http
        .post(format!("{}/v1/jobs", server.base))
        .bearer_auth(PRODUCER)
        .body("{".repeat(1024 + 4096 + 1))
        .send()
        .await
        .unwrap();
    assert_eq!(raw.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let body: Value = raw.json().await.unwrap();
    assert_eq!(error_type(&body), "payload_too_large");
    assert_eq!(body["error"]["details"]["limit"], 1024 + 4096);

    // the same without a Content-Length (chunked)
    let chunks: Vec<Result<Vec<u8>, std::io::Error>> =
        (0..8).map(|_| Ok(vec![b'x'; 1024])).collect();
    let raw = server
        .http
        .post(format!("{}/v1/jobs", server.base))
        .bearer_auth(PRODUCER)
        .body(reqwest::Body::wrap_stream(futures_stream(chunks)))
        .send()
        .await
        .unwrap();
    assert_eq!(raw.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // an ack result over 16 KiB
    let server = Server::start(db).await;
    server.enqueue(json!({"name": "a"})).await;
    let id = server.claim("w").await["job"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (status, body) = server
        .post(
            &format!("/v1/jobs/{id}/ack"),
            WORKER,
            json!({"attempt": 1, "result": {"blob": "x".repeat(16 * 1024)}}),
        )
        .await;
    assert_eq!(
        (status, error_type(&body)),
        (StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large")
    );
    assert_eq!(server.job_row(&id).await.0, "running", "nothing changed");

    let total: i64 = sqlx::query_scalar("SELECT count(*) FROM jobs")
        .fetch_one(&server.pool)
        .await
        .unwrap();
    assert_eq!(total, 2, "no rejected request stored anything");
}

/// A body stream without a known length, so the client sends it chunked.
fn futures_stream(
    chunks: Vec<Result<Vec<u8>, std::io::Error>>,
) -> impl tokio_stream::Stream<Item = Result<Vec<u8>, std::io::Error>> {
    tokio_stream::iter(chunks)
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn show_list_cancel_retry_delete(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    let mut ids = Vec::new();
    for i in 0..5 {
        let job = server
            .enqueue(json!({"name": format!("n{}", i % 2), "key": format!("k{i}")}))
            .await;
        ids.push(job["id"].as_str().unwrap().to_owned());
    }

    // list: newest first, filters, paging
    let (status, page) = server
        .get("/v1/jobs?limit=2&status=queued&name=", ADMIN)
        .await;
    assert_eq!(status, StatusCode::OK);
    let listed: Vec<&str> = page["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|j| j["id"].as_str().unwrap())
        .collect();
    assert_eq!(listed, [&ids[4], &ids[3]]);
    assert_eq!(page["next_cursor"], json!(ids[3]));
    let (_, page) = server
        .get(&format!("/v1/jobs?limit=10&cursor={}", ids[3]), ADMIN)
        .await;
    assert_eq!(page["jobs"].as_array().unwrap().len(), 3);
    assert!(page["next_cursor"].is_null());
    let (_, page) = server.get("/v1/jobs?name=n1&queue=default", ADMIN).await;
    assert_eq!(page["jobs"].as_array().unwrap().len(), 2);
    let (_, page) = server.get("/v1/jobs?key=k2", ADMIN).await;
    assert_eq!(page["jobs"][0]["id"], json!(ids[2]));
    for (query, expected) in [
        ("status=done", StatusCode::UNPROCESSABLE_ENTITY),
        ("limit=0", StatusCode::UNPROCESSABLE_ENTITY),
        ("limit=1001", StatusCode::UNPROCESSABLE_ENTITY),
        ("cursor=xyz", StatusCode::UNPROCESSABLE_ENTITY),
        ("colour=red", StatusCode::BAD_REQUEST),
    ] {
        let (status, _) = server.get(&format!("/v1/jobs?{query}"), ADMIN).await;
        assert_eq!(status, expected, "{query}");
    }

    // cancel: queued only
    let id = &ids[0];
    let (status, body) = server
        .post(&format!("/v1/jobs/{id}/cancel"), PRODUCER, Value::Null)
        .await;
    assert_eq!(
        (status, &body["job"]["status"]),
        (StatusCode::OK, &json!("cancelled"))
    );
    let (status, body) = server
        .post(&format!("/v1/jobs/{id}/cancel"), PRODUCER, Value::Null)
        .await;
    assert_eq!(
        (status, error_type(&body)),
        (StatusCode::CONFLICT, "conflict")
    );
    assert_eq!(
        body["error"]["message"],
        "cannot cancel a job that is cancelled"
    );

    // retry: dead only
    let (status, _) = server
        .post(&format!("/v1/jobs/{id}/retry"), ADMIN, Value::Null)
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let claimed = server.claim("w").await; // ids[1], the oldest queued
    let dead_id = claimed["job"]["id"].as_str().unwrap();
    assert_eq!(dead_id, ids[1]);
    let (_, body) = server
        .post(
            &format!("/v1/jobs/{dead_id}/fail"),
            WORKER,
            json!({"attempt": 1, "retry": false, "error": {"type": "E", "message": "m"}}),
        )
        .await;
    assert_eq!(body["job"]["status"], "dead");
    let (status, body) = server
        .post(&format!("/v1/jobs/{dead_id}/retry"), ADMIN, Value::Null)
        .await;
    assert_eq!(
        (status, &body["job"]["status"]),
        (StatusCode::OK, &json!("queued"))
    );

    // show: the job with its attempts
    let (status, body) = server.get(&format!("/v1/jobs/{dead_id}"), PRODUCER).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["job"]["id"], dead_id);
    assert_eq!(
        body["job"]["last_error"],
        json!({"type": "E", "message": "m"})
    );
    let attempts = body["job"]["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(
        (
            &attempts[0]["attempt"],
            &attempts[0]["outcome"],
            &attempts[0]["worker_id"]
        ),
        (&json!(1), &json!("failed"), &json!("w"))
    );

    // delete: terminal only
    let (status, _) = server
        .call(
            Method::DELETE,
            &format!("/v1/jobs/{dead_id}"),
            Some(ADMIN),
            None,
        )
        .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "queued again, so not deletable"
    );
    let (status, body) = server
        .call(Method::DELETE, &format!("/v1/jobs/{id}"), Some(ADMIN), None)
        .await;
    assert_eq!((status, body), (StatusCode::NO_CONTENT, Value::Null));
    let (status, _) = server.get(&format!("/v1/jobs/{id}"), ADMIN).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// ---------------------------------------------------------------- worker protocol

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn stale_attempts_get_409(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    let id = server.enqueue(json!({"name": "a"})).await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let path = |action: &str| format!("/v1/jobs/{id}/{action}");
    let error = json!({"type": "E", "message": "m"});

    // worker A claims, stalls past its lease; the reaper returns the job; worker B claims
    server.claim("worker-a").await;
    server.clock.advance(TimeDelta::seconds(61));
    assert_eq!(server.store.reap(server.clock.now()).await.unwrap(), 1);
    server.clock.advance(TimeDelta::seconds(5)); // past the backoff of attempt 1
    let second = server.claim("worker-b").await;
    assert_eq!(second["attempt"], 2);

    // worker A wakes up and reports on attempt 1
    for (action, body) in [
        ("heartbeat", json!({"attempt": 1})),
        ("ack", json!({"attempt": 1})),
        ("fail", json!({"attempt": 1, "error": error})),
    ] {
        let (status, body) = server.post(&path(action), WORKER, body).await;
        assert_eq!(
            (status, error_type(&body)),
            (StatusCode::CONFLICT, "conflict"),
            "{action}"
        );
        assert_eq!(
            body["error"]["message"], "attempt 1 is not live (current: 2)",
            "{action}"
        );
        assert_eq!(
            body["error"]["details"],
            json!({"attempt": 1, "current_attempt": 2, "status": "running"})
        );
    }
    // …and could not disturb worker B's attempt
    let (status, worker, ..) = {
        let row = server.job_row(&id).await;
        (row.0, row.2)
    };
    assert_eq!(
        (status.as_str(), worker.as_deref()),
        ("running", Some("worker-b"))
    );

    let (status, body) = server
        .post(
            &path("ack"),
            WORKER,
            json!({"attempt": 2, "result": {"ok": true}}),
        )
        .await;
    assert_eq!(
        (status, &body["job"]["status"], &body["job"]["result"]),
        (StatusCode::OK, &json!("succeeded"), &json!({"ok": true}))
    );
    // an ack repeated after success is stale too
    let (status, body) = server
        .post(&path("ack"), WORKER, json!({"attempt": 2}))
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body["error"]["message"],
        "attempt 2 is not live (job is succeeded, last attempt: 2)"
    );
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn claim_takes_a_batch_filters_names_and_returns_204_when_empty(
    _shared: PgPoolOptions,
    db: PgConnectOptions,
) {
    let server = Server::start(db).await;
    let (status, body) = server
        .post(
            "/v1/queues/default/claim",
            WORKER,
            json!({"worker_id": "w"}),
        )
        .await;
    assert_eq!((status, body), (StatusCode::NO_CONTENT, Value::Null));

    for name in ["a", "b", "a", "c"] {
        server.enqueue(json!({"name": name})).await;
    }
    let (status, body) = server
        .post(
            "/v1/queues/default/claim",
            WORKER,
            json!({"worker_id": "w", "names": ["a", "c"], "max": 2, "lease_seconds": 30}),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let jobs = body["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 2);
    for claimed in jobs {
        assert_eq!(claimed["job"]["name"], "a");
        assert_eq!(claimed["attempt"], 1);
        assert_eq!(claimed["job"]["status"], "running");
        assert_eq!(
            claimed["lease_expires_at"],
            claimed["job"]["lease_expires_at"]
        );
        let lease: DateTime<Utc> = claimed["lease_expires_at"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(lease, server.clock.now() + TimeDelta::seconds(30));
    }
    let (_, body) = server
        .post(
            "/v1/queues/default/claim",
            WORKER,
            json!({"worker_id": "w", "max": 100}),
        )
        .await;
    let names: Vec<&str> = body["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|j| j["job"]["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["b", "c"]);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn long_poll_returns_promptly_after_a_concurrent_enqueue(
    _shared: PgPoolOptions,
    db: PgConnectOptions,
) {
    // A fallback poll of 20 s proves the wake-up came from the notification.
    let options = Options {
        claim_poll_interval: Duration::from_secs(20),
        ..Options::default()
    };
    let server = Arc::new(Server::start_with(db, options).await);

    let waiting = {
        let server = Arc::clone(&server);
        tokio::spawn(async move {
            let started = Instant::now();
            let response = server
                .post(
                    "/v1/queues/default/claim",
                    WORKER,
                    json!({"worker_id": "w", "wait_seconds": 15}),
                )
                .await;
            (response, started.elapsed())
        })
    };
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!waiting.is_finished(), "the claim is being held");

    // a job in another queue does not end the wait
    server
        .enqueue(json!({"name": "elsewhere", "queue": "other"}))
        .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!waiting.is_finished());

    let enqueued_at = Instant::now();
    let job = server.enqueue(json!({"name": "a"})).await;
    let ((status, body), _) = waiting.await.unwrap();
    let latency = enqueued_at.elapsed();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["jobs"][0]["job"]["id"], job["id"]);
    assert!(
        latency < Duration::from_secs(2),
        "woken {latency:?} after the enqueue"
    );
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn long_poll_times_out_with_204_and_caps_the_wait(
    _shared: PgPoolOptions,
    db: PgConnectOptions,
) {
    let server = Arc::new(Server::start(db).await);
    // More waiters than the pool has connections: waiting must not hold one.
    let mut waiters = tokio::task::JoinSet::new();
    for i in 0..12 {
        let server = Arc::clone(&server);
        waiters.spawn(async move {
            let body = json!({"worker_id": format!("w{i}"), "wait_seconds": 2});
            server
                .post("/v1/queues/default/claim", WORKER, body)
                .await
                .0
        });
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (status, _) = server.get("/v1/stats", ADMIN).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "the pool still serves other requests"
    );
    assert_eq!(waiters.join_all().await, [StatusCode::NO_CONTENT; 12]);

    let started = Instant::now();
    let (status, body) = server
        .post(
            "/v1/queues/default/claim",
            WORKER,
            json!({"worker_id": "w", "wait_seconds": 1}),
        )
        .await;
    let waited = started.elapsed();
    assert_eq!((status, body), (StatusCode::NO_CONTENT, Value::Null));
    assert!(
        waited >= Duration::from_secs(1) && waited < Duration::from_secs(3),
        "{waited:?}"
    );
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn long_poll_falls_back_to_polling_when_notifications_are_missed(
    _shared: PgPoolOptions,
    db: PgConnectOptions,
) {
    // No LISTEN connection at all: only the fallback poll can find the job. The job
    // is also one that never notifies — it becomes due by the passage of time.
    let options = Options {
        claim_poll_interval: Duration::from_millis(100),
        listener: false,
        ..Options::default()
    };
    let server = Arc::new(Server::start_with(db, options).await);
    let due = (server.clock.now() + TimeDelta::seconds(30)).to_rfc3339();
    let job = server
        .enqueue(json!({"name": "later", "run_at": due}))
        .await;

    let waiting = {
        let server = Arc::clone(&server);
        tokio::spawn(async move {
            server
                .post(
                    "/v1/queues/default/claim",
                    WORKER,
                    json!({"worker_id": "w", "wait_seconds": 15}),
                )
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(!waiting.is_finished(), "not due yet");
    server.clock.advance(TimeDelta::seconds(30));
    let (status, body) = tokio::time::timeout(Duration::from_secs(3), waiting)
        .await
        .expect("the fallback poll finds the job")
        .unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["jobs"][0]["job"]["id"], job["id"]);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn the_reaper_task_expires_leases_and_counts_them(
    _shared: PgPoolOptions,
    db: PgConnectOptions,
) {
    let server = Server::start(db).await;
    let id = server.enqueue(json!({"name": "a"})).await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    server.claim("w").await;
    let store: Arc<dyn Store> = server.store.clone();
    let clock: Arc<dyn Clock> = server.clock.clone();
    let reaper = Reaper::spawn(store, clock, Duration::from_millis(50));

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(reaper.expired_total(), 0, "the lease is still good");
    server.clock.advance(TimeDelta::seconds(61));
    let deadline = Instant::now() + Duration::from_secs(5);
    while reaper.expired_total() == 0 {
        assert!(Instant::now() < deadline, "the reaper never ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(reaper.expired_total(), 1);
    assert_eq!(server.job_row(&id).await.0, "queued");
    reaper.stop();
}

// ---------------------------------------------------------------- end to end

/// Producer and worker over HTTP: enqueue → claim → heartbeat → fail → advance the
/// clock → claim again → ack, checking the `jobs` and `job_attempts` rows at each
/// stage.
#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn end_to_end_job_lifecycle(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    let t0 = server.clock.now();

    // producer: enqueue
    let job = server
        .enqueue(
            json!({"name": "send_email", "payload": {"to": "a@example.com"}, "key": "email:42",
                        "backoff": {"base_seconds": 10, "cap_seconds": 10}}),
        )
        .await;
    let id = job["id"].as_str().unwrap().to_owned();
    assert_eq!(server.job_row(&id).await, ("queued".into(), 0, None, None));
    assert_eq!(server.attempt_rows(&id).await, []);

    // worker 1: claim
    server.clock.advance(TimeDelta::seconds(1));
    let claimed = server.claim("worker-1").await;
    assert_eq!(claimed["job"]["id"], id.as_str());
    assert_eq!(claimed["job"]["payload"], json!({"to": "a@example.com"}));
    assert_eq!(claimed["attempt"], 1);
    let lease = t0 + TimeDelta::seconds(61);
    assert_eq!(
        server.job_row(&id).await,
        ("running".into(), 1, Some("worker-1".into()), Some(lease))
    );
    assert_eq!(
        server.attempt_rows(&id).await,
        [(1, "worker-1".into(), None, false)]
    );

    // worker 1: heartbeat
    server.clock.advance(TimeDelta::seconds(30));
    let (status, body) = server
        .post(
            &format!("/v1/jobs/{id}/heartbeat"),
            WORKER,
            json!({"attempt": 1, "lease_seconds": 120}),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let lease = t0 + TimeDelta::seconds(31 + 120);
    assert_eq!(
        body["lease_expires_at"]
            .as_str()
            .unwrap()
            .parse::<DateTime<Utc>>()
            .unwrap(),
        lease
    );
    assert_eq!(
        server.job_row(&id).await,
        ("running".into(), 1, Some("worker-1".into()), Some(lease))
    );
    assert_eq!(
        server.attempt_rows(&id).await,
        [(1, "worker-1".into(), None, false)]
    );

    // worker 1: fail, retry allowed
    server.clock.advance(TimeDelta::seconds(2));
    let error =
        json!({"type": "SMTPError", "message": "connection refused", "traceback": "Traceback…"});
    let (status, body) = server
        .post(
            &format!("/v1/jobs/{id}/fail"),
            WORKER,
            json!({"attempt": 1, "error": error}),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let failed = &body["job"];
    assert_eq!(
        failed["status"], "queued",
        "attempts are left, so it is re-queued"
    );
    assert_eq!(failed["last_error"], error);
    let run_at: DateTime<Utc> = failed["run_at"].as_str().unwrap().parse().unwrap();
    let backoff = run_at - server.clock.now();
    assert!(
        backoff >= TimeDelta::zero() && backoff < TimeDelta::seconds(10),
        "{backoff}"
    );
    assert_eq!(
        server.job_row(&id).await,
        ("queued".into(), 1, Some("worker-1".into()), None)
    );
    assert_eq!(
        server.attempt_rows(&id).await,
        [(1, "worker-1".into(), Some("failed".into()), true)]
    );

    // not claimable during the backoff…
    if backoff > TimeDelta::zero() {
        let (status, _) = server
            .post(
                "/v1/queues/default/claim",
                WORKER,
                json!({"worker_id": "worker-2"}),
            )
            .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }
    // …advance the clock past it; worker 2: claim again
    server.clock.advance(TimeDelta::seconds(10));
    let claimed = server.claim("worker-2").await;
    assert_eq!(
        (&claimed["job"]["id"], &claimed["attempt"]),
        (&json!(id), &json!(2))
    );
    assert_eq!(
        claimed["job"]["last_error"], error,
        "the worker can see why attempt 1 failed"
    );
    let lease = server.clock.now() + TimeDelta::seconds(60);
    assert_eq!(
        server.job_row(&id).await,
        ("running".into(), 2, Some("worker-2".into()), Some(lease))
    );
    assert_eq!(
        server.attempt_rows(&id).await,
        [
            (1, "worker-1".into(), Some("failed".into()), true),
            (2, "worker-2".into(), None, false)
        ]
    );

    // worker 2: ack
    server.clock.advance(TimeDelta::seconds(3));
    let (status, body) = server
        .post(
            &format!("/v1/jobs/{id}/ack"),
            WORKER,
            json!({"attempt": 2, "result": {"message_id": "m-1"}}),
        )
        .await;
    assert_eq!(
        (status, &body["job"]["status"]),
        (StatusCode::OK, &json!("succeeded"))
    );
    assert_eq!(
        server.job_row(&id).await,
        ("succeeded".into(), 2, Some("worker-2".into()), None)
    );
    assert_eq!(
        server.attempt_rows(&id).await,
        [
            (1, "worker-1".into(), Some("failed".into()), true),
            (2, "worker-2".into(), Some("succeeded".into()), true)
        ]
    );

    // producer: read the outcome
    let (status, body) = server.get(&format!("/v1/jobs/{id}"), PRODUCER).await;
    assert_eq!(status, StatusCode::OK);
    let job = &body["job"];
    assert_eq!(
        (&job["status"], &job["attempt"], &job["result"]),
        (
            &json!("succeeded"),
            &json!(2),
            &json!({"message_id": "m-1"})
        )
    );
    assert_eq!(
        job["finished_at"]
            .as_str()
            .unwrap()
            .parse::<DateTime<Utc>>()
            .unwrap(),
        server.clock.now()
    );
    let outcomes: Vec<&str> = job["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["outcome"].as_str().unwrap())
        .collect();
    assert_eq!(outcomes, ["failed", "succeeded"]);
    assert_eq!(job["attempts"][0]["error"], error);
}

// ---------------------------------------------------------------- schedules

fn fire_times(schedule: &Value) -> Vec<&str> {
    schedule["next_fire_times"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t.as_str().unwrap())
        .collect()
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn schedules_api(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    server.clock.set("2026-03-27T12:00:00Z".parse().unwrap());
    let nightly = json!({"name": "nightly-report", "cron": "0 9 * * *", "timezone": "Europe/Berlin",
                         "job": {"name": "build_report", "payload": {"kind": "daily"}, "queue": "reports"}});

    let (status, body) = server.post("/v1/schedules", ADMIN, nightly.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let schedule = &body["schedule"];
    let id = schedule["id"].as_str().unwrap().to_owned();
    assert_eq!(
        (&schedule["name"], &schedule["cron"], &schedule["timezone"]),
        (
            &json!("nightly-report"),
            &json!("0 9 * * *"),
            &json!("Europe/Berlin")
        )
    );
    assert_eq!(
        (&schedule["enabled"], &schedule["skip_missed"]),
        (&json!(true), &json!(false))
    );
    assert!(schedule["last_enqueued_at"].is_null());
    assert_eq!(schedule["next_run_at"], "2026-03-28T08:00:00Z");
    // the next five fire times, in UTC, across the change to summer time on the 29th
    assert_eq!(
        fire_times(schedule),
        [
            "2026-03-28T08:00:00Z",
            "2026-03-29T07:00:00Z",
            "2026-03-30T07:00:00Z",
            "2026-03-31T07:00:00Z",
            "2026-04-01T07:00:00Z"
        ]
    );
    // the template, with every default resolved
    assert_eq!(
        schedule["job"],
        json!({"name": "build_report", "payload": {"kind": "daily"}, "queue": "reports", "key": null,
               "priority": 0, "max_attempts": 5, "backoff": {"base_seconds": 5, "cap_seconds": 600}})
    );

    // validation: every problem at once; a taken name is a conflict
    let (status, body) = server
        .post(
            "/v1/schedules",
            ADMIN,
            json!({"name": "x y", "cron": "61 * * * *", "timezone": "Berlin", "job": {"name": ""}}),
        )
        .await;
    assert_eq!(
        (status, error_type(&body)),
        (StatusCode::UNPROCESSABLE_ENTITY, "validation")
    );
    let fields: Vec<&str> = body["error"]["details"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["field"].as_str().unwrap())
        .collect();
    assert_eq!(fields, ["name", "timezone", "cron", "name"]);
    let (status, body) = server.post("/v1/schedules", ADMIN, nightly).await;
    assert_eq!(
        (status, error_type(&body)),
        (StatusCode::CONFLICT, "conflict")
    );
    assert_eq!(body["error"]["details"], json!({"name": "nightly-report"}));
    let (status, _) = server
        .post(
            "/v1/schedules",
            ADMIN,
            json!({"name": "s", "cron": "@daily"}),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "timezone and job are required"
    );

    // list and show
    server.post("/v1/schedules", ADMIN, json!({"name": "a-first", "cron": "@hourly", "timezone": "UTC", "job": {"name": "tick"}})).await;
    let (status, body) = server.get("/v1/schedules", ADMIN).await;
    assert_eq!(status, StatusCode::OK);
    let names: Vec<&str> = body["schedules"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["a-first", "nightly-report"]);
    assert_eq!(fire_times(&body["schedules"][0])[0], "2026-03-27T13:00:00Z");
    let (status, body) = server.get(&format!("/v1/schedules/{id}"), ADMIN).await;
    assert_eq!(
        (status, &body["schedule"]["id"]),
        (StatusCode::OK, &json!(id))
    );

    // run-now: answers like an enqueue; the cadence does not move
    let (status, body) = server
        .post(&format!("/v1/schedules/{id}/run-now"), ADMIN, Value::Null)
        .await;
    assert_eq!(
        (status, &body["deduplicated"]),
        (StatusCode::CREATED, &json!(false))
    );
    assert_eq!(
        (
            &body["job"]["name"],
            &body["job"]["key"],
            &body["job"]["queue"]
        ),
        (
            &json!("build_report"),
            &json!("schedule:nightly-report"),
            &json!("reports")
        )
    );
    let (status, again) = server
        .post(&format!("/v1/schedules/{id}/run-now"), ADMIN, Value::Null)
        .await;
    assert_eq!(
        (status, &again["deduplicated"], &again["job"]["id"]),
        (StatusCode::OK, &json!(true), &body["job"]["id"])
    );
    let (_, shown) = server.get(&format!("/v1/schedules/{id}"), ADMIN).await;
    assert_eq!(shown["schedule"]["next_run_at"], "2026-03-28T08:00:00Z");
    assert_eq!(
        shown["schedule"]["last_enqueued_at"],
        "2026-03-27T12:00:00Z"
    );

    // pause, resume
    let (status, body) = server
        .post(&format!("/v1/schedules/{id}/pause"), ADMIN, Value::Null)
        .await;
    assert_eq!(
        (status, &body["schedule"]["enabled"]),
        (StatusCode::OK, &json!(false))
    );
    server.clock.set("2026-04-10T12:00:00Z".parse().unwrap());
    let (status, body) = server
        .post(&format!("/v1/schedules/{id}/resume"), ADMIN, Value::Null)
        .await;
    assert_eq!(
        (status, &body["schedule"]["enabled"]),
        (StatusCode::OK, &json!(true))
    );
    assert_eq!(
        body["schedule"]["next_run_at"], "2026-04-11T07:00:00Z",
        "from now, not from when it was paused"
    );

    // delete
    let (status, body) = server
        .call(
            Method::DELETE,
            &format!("/v1/schedules/{id}"),
            Some(ADMIN),
            None,
        )
        .await;
    assert_eq!((status, body), (StatusCode::NO_CONTENT, Value::Null));
    for (method, path) in [
        (Method::GET, format!("/v1/schedules/{id}")),
        (Method::DELETE, format!("/v1/schedules/{id}")),
        (Method::POST, format!("/v1/schedules/{id}/pause")),
        (Method::POST, format!("/v1/schedules/{id}/run-now")),
        (Method::GET, "/v1/schedules/not-a-uuid".to_owned()),
    ] {
        let (status, body) = server.call(method, &path, Some(ADMIN), None).await;
        assert_eq!(
            (status, error_type(&body)),
            (StatusCode::NOT_FOUND, "not_found"),
            "{path}"
        );
        assert_eq!(body["error"]["message"], "schedule not found");
    }
}

// ---------------------------------------------------------------- listeners

/// A webhook receiver for tests: records every request and answers from a script
/// (200 once the script is used up).
struct Receiver {
    url: String,
    hits: Arc<std::sync::Mutex<Vec<Hit>>>,
    script: Arc<std::sync::Mutex<std::collections::VecDeque<(u16, Duration)>>>,
}

#[derive(Clone)]
struct Hit {
    headers: reqwest::header::HeaderMap,
    body: Vec<u8>,
}

impl Hit {
    fn header(&self, name: &str) -> &str {
        self.headers
            .get(name)
            .unwrap_or_else(|| panic!("no {name} header"))
            .to_str()
            .unwrap()
    }

    fn event(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }

    /// Does the signature verify with `secret`, the way a receiver would check it?
    fn is_signed_with(&self, secret: &str) -> bool {
        let timestamp: i64 = self.header(webhook::HEADER_TIMESTAMP).parse().unwrap();
        webhook::verify(
            secret.as_bytes(),
            timestamp,
            &self.body,
            self.header(webhook::HEADER_SIGNATURE),
        )
    }
}

impl Receiver {
    async fn start() -> Self {
        type Shared = (
            Arc<std::sync::Mutex<Vec<Hit>>>,
            Arc<std::sync::Mutex<std::collections::VecDeque<(u16, Duration)>>>,
        );
        async fn hook(
            axum::extract::State((hits, script)): axum::extract::State<Shared>,
            headers: reqwest::header::HeaderMap,
            body: axum::body::Bytes,
        ) -> (StatusCode, String) {
            hits.lock().unwrap().push(Hit {
                headers,
                body: body.to_vec(),
            });
            let (status, delay) = script
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or((200, Duration::ZERO));
            tokio::time::sleep(delay).await;
            let status = StatusCode::from_u16(status).unwrap();
            (status, format!("receiver says {}", status.as_u16()))
        }
        let state: Shared = Default::default();
        let app = axum::Router::new()
            .route("/hook", axum::routing::post(hook))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/hook", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            url,
            hits: state.0,
            script: state.1,
        }
    }

    /// The next requests get these statuses, in order.
    fn answer(&self, statuses: &[u16]) {
        self.script
            .lock()
            .unwrap()
            .extend(statuses.iter().map(|s| (*s, Duration::ZERO)));
    }

    fn hits(&self) -> Vec<Hit> {
        self.hits.lock().unwrap().clone()
    }

    async fn wait_for(&self, count: usize) -> Vec<Hit> {
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.hits().len() < count {
            assert!(
                Instant::now() < deadline,
                "only {} of {count} webhooks arrived",
                self.hits().len()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.hits()
    }
}

impl Server {
    /// Start delivering, with at most `per_subscription` in flight per subscription.
    fn deliverer(&self, per_subscription: i32) -> Deliverer {
        let store: Arc<dyn Store> = self.store.clone();
        let clock: Arc<dyn Clock> = self.clock.clone();
        let key = SecretsKey::from_base64(SECRETS_KEY).unwrap();
        Deliverer::spawn(
            store,
            clock,
            key,
            per_subscription,
            Duration::from_millis(20),
            self.metrics.clone(),
        )
    }

    async fn subscribe(&self, receiver: &Receiver, mut spec: Value) -> String {
        spec["url"] = json!(receiver.url);
        spec["secret"] = json!(WEBHOOK_SECRET);
        let (status, body) = self.post("/v1/subscriptions", ADMIN, spec).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        body["subscription"]["id"].as_str().unwrap().to_owned()
    }

    async fn deliveries(&self, subscription: &str) -> Vec<Value> {
        let (status, body) = self
            .get(
                &format!("/v1/subscriptions/{subscription}/deliveries"),
                ADMIN,
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let mut all = body["deliveries"].as_array().unwrap().clone();
        all.reverse(); // order of occurrence
        all
    }

    /// Wait until the subscription's `index`-th delivery (in order of occurrence)
    /// has `status`, and return it.
    async fn delivery_in_status(&self, subscription: &str, index: usize, status: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let all = self.deliveries(subscription).await;
            if all.get(index).is_some_and(|d| d["status"] == status) {
                return all[index].clone();
            }
            assert!(
                Instant::now() < deadline,
                "delivery {index} never became {status}: {all:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Enqueue a job named `name`, claim it and ack it: one job.succeeded event.
    async fn succeed(&self, name: &str) -> String {
        let job = self.enqueue(json!({"name": name, "queue": "events"})).await;
        let id = job["id"].as_str().unwrap().to_owned();
        let (status, body) = self
            .post("/v1/queues/events/claim", WORKER, json!({"worker_id": "w"}))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) = self
            .post(&format!("/v1/jobs/{id}/ack"), WORKER, json!({"attempt": 1}))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        id
    }
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn subscriptions_api_never_returns_the_secret(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db.clone()).await;
    let spec = json!({"events": ["job.succeeded", "job.dead"], "names": ["send_email"],
                      "url": "https://example.com/hooks/neeko", "secret": WEBHOOK_SECRET,
                      "timeout_seconds": 5, "max_attempts": 3});
    let (status, body) = server.post("/v1/subscriptions", ADMIN, spec).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let subscription = body["subscription"].clone();
    let id = subscription["id"].as_str().unwrap();
    let mut keys: Vec<&str> = subscription
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "created_at",
            "enabled",
            "events",
            "id",
            "max_attempts",
            "names",
            "timeout_seconds",
            "updated_at",
            "url"
        ]
    );
    assert_eq!(subscription["events"], json!(["job.dead", "job.succeeded"]));
    assert_eq!(
        (
            &subscription["enabled"],
            &subscription["timeout_seconds"],
            &subscription["max_attempts"]
        ),
        (&json!(true), &json!(5), &json!(3))
    );

    // not in any response, and not in the database in the clear
    let (_, shown) = server.get(&format!("/v1/subscriptions/{id}"), ADMIN).await;
    let (_, listed) = server.get("/v1/subscriptions", ADMIN).await;
    assert_eq!(shown["subscription"], subscription);
    assert_eq!(listed["subscriptions"], json!([subscription]));
    for response in [&body, &shown, &listed] {
        assert!(!response.to_string().contains(WEBHOOK_SECRET));
    }
    let stored: Vec<u8> = sqlx::query_scalar("SELECT secret_ciphertext FROM subscriptions")
        .fetch_one(&server.pool)
        .await
        .unwrap();
    assert!(!stored
        .windows(WEBHOOK_SECRET.len())
        .any(|w| w == WEBHOOK_SECRET.as_bytes()));
    // …but recoverable with the server's key, and only for this subscription
    let key = SecretsKey::from_base64(SECRETS_KEY).unwrap();
    let uuid: uuid::Uuid = id.parse().unwrap();
    assert_eq!(
        key.open(&stored, uuid.as_bytes()).unwrap(),
        WEBHOOK_SECRET.as_bytes()
    );
    assert!(key.open(&stored, uuid::Uuid::nil().as_bytes()).is_err());

    // validation
    let (status, body) = server
        .post(
            "/v1/subscriptions",
            ADMIN,
            json!({"events": ["job.started"], "url": "nope", "secret": "short"}),
        )
        .await;
    assert_eq!(
        (status, error_type(&body)),
        (StatusCode::UNPROCESSABLE_ENTITY, "validation")
    );
    let (status, _) = server
        .post(
            "/v1/subscriptions",
            ADMIN,
            json!({"events": ["job.dead"], "url": "http://h/x"}),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "the secret is required");

    // deliveries: empty, filters checked
    let (status, body) = server
        .get(
            &format!("/v1/subscriptions/{id}/deliveries?status=dead&limit=5"),
            ADMIN,
        )
        .await;
    assert_eq!((status, body), (StatusCode::OK, json!({"deliveries": []})));
    for query in ["status=sent", "limit=0"] {
        let (status, _) = server
            .get(&format!("/v1/subscriptions/{id}/deliveries?{query}"), ADMIN)
            .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{query}");
    }

    // delete
    let (status, _) = server
        .call(
            Method::DELETE,
            &format!("/v1/subscriptions/{id}"),
            Some(ADMIN),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    for path in [
        format!("/v1/subscriptions/{id}"),
        format!("/v1/subscriptions/{id}/deliveries"),
    ] {
        let (status, body) = server.get(&path, ADMIN).await;
        assert_eq!(
            (status, &body["error"]["message"]),
            (StatusCode::NOT_FOUND, &json!("subscription not found"))
        );
    }
    let (status, body) = server
        .post(
            "/v1/deliveries/00000000-0000-7000-8000-000000000000/redeliver",
            ADMIN,
            Value::Null,
        )
        .await;
    assert_eq!(
        (status, &body["error"]["message"]),
        (StatusCode::NOT_FOUND, &json!("delivery not found"))
    );

    // a server without SECRETS_KEY cannot keep secrets, and says so
    let keyless = Server::start_with(
        db,
        Options {
            secrets_key: false,
            ..Options::default()
        },
    )
    .await;
    let (status, body) = keyless
        .post(
            "/v1/subscriptions",
            ADMIN,
            json!({"events": ["job.dead"], "url": "http://h/x", "secret": WEBHOOK_SECRET}),
        )
        .await;
    assert_eq!(
        (status, error_type(&body)),
        (StatusCode::UNPROCESSABLE_ENTITY, "validation")
    );
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("SECRETS_KEY"));
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn events_are_delivered_as_signed_webhooks(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    let receiver = Receiver::start().await;
    let all = server
        .subscribe(
            &receiver,
            json!({"events": ["job.succeeded", "job.failed", "job.dead", "job.cancelled"]}),
        )
        .await;
    let other_receiver = Receiver::start().await;
    let only_reports = server
        .subscribe(
            &other_receiver,
            json!({"events": ["job.succeeded"], "names": ["build_report"]}),
        )
        .await;
    let deliverer = server.deliverer(10);

    let job_id = server.succeed("send_email").await;
    let hit = receiver.wait_for(1).await.remove(0);

    // headers
    assert_eq!(hit.header("content-type"), "application/json");
    assert_eq!(hit.header(webhook::HEADER_EVENT), "job.succeeded");
    assert_eq!(
        hit.header(webhook::HEADER_TIMESTAMP),
        server.clock.now().timestamp().to_string()
    );
    assert!(hit.header("user-agent").starts_with("neeko/"));
    // signature: verifies with the subscription's secret, over exactly the bytes sent
    assert!(hit.is_signed_with(WEBHOOK_SECRET));
    assert!(!hit.is_signed_with("some other secret"));
    let signature = hit.header(webhook::HEADER_SIGNATURE);
    assert!(
        signature.starts_with("v1=") && signature.len() == 67,
        "{signature}"
    );

    // body
    let event = hit.event();
    assert_eq!(event["type"], "job.succeeded");
    assert_eq!(
        (
            &event["job"]["id"],
            &event["job"]["name"],
            &event["job"]["status"]
        ),
        (&json!(job_id), &json!("send_email"), &json!("succeeded"))
    );
    assert_eq!(event["retry"], json!({"will_retry": false}));

    // the delivery, as the API shows it
    let delivery = server.delivery_in_status(&all, 0, "delivered").await;
    assert_eq!(
        hit.header(webhook::HEADER_DELIVERY),
        delivery["id"].as_str().unwrap()
    );
    assert_eq!(
        (
            &delivery["event"],
            &delivery["job_id"],
            &delivery["attempt"]
        ),
        (&json!("job.succeeded"), &json!(job_id), &json!(1))
    );
    assert_eq!(delivery["event_id"], event["id"]);
    assert_eq!(delivery["payload"], event);
    assert_eq!(
        delivery["last_response"],
        json!({"status": 200, "body": "receiver says 200"})
    );
    assert_eq!(delivery["subscription_id"], all.as_str());

    // name filtering: the other subscription saw nothing, until a job of its name
    assert_eq!(server.deliveries(&only_reports).await, Vec::<Value>::new());
    server.succeed("build_report").await;
    let report = other_receiver.wait_for(1).await.remove(0);
    assert_eq!(report.event()["job"]["name"], "build_report");
    // both subscribers of that event get the same event id under different delivery ids
    let twin = receiver.wait_for(2).await.remove(1);
    assert_eq!(twin.event()["id"], report.event()["id"]);
    assert_ne!(
        twin.header(webhook::HEADER_DELIVERY),
        report.header(webhook::HEADER_DELIVERY)
    );
    assert_eq!(other_receiver.hits().len(), 1);

    // a delivered event is not sent again by itself
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(receiver.hits().len(), 2);
    assert_eq!(deliverer.delivered_total(), 3);
    assert_eq!(deliverer.failed_total(), 0);
    deliverer.stop();
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn failed_deliveries_are_retried_with_backoff_then_die_and_can_be_resent(
    _shared: PgPoolOptions,
    db: PgConnectOptions,
) {
    let server = Server::start(db).await;
    let receiver = Receiver::start().await;
    let subscription = server
        .subscribe(
            &receiver,
            json!({"events": ["job.succeeded"], "max_attempts": 3}),
        )
        .await;
    let deliverer = server.deliverer(10);
    receiver.answer(&[500, 302, 503]); // a redirect is not followed: it is a failure

    server.succeed("send_email").await;
    let mut next_attempt_at = server.clock.now();
    for (attempt, status) in [(1_usize, 500), (2, 302)] {
        receiver.wait_for(attempt).await;
        let failed = server.delivery_in_status(&subscription, 0, "failed").await;
        assert_eq!(failed["attempt"], attempt);
        assert_eq!(
            failed["last_response"],
            json!({"status": status, "body": format!("receiver says {status}")})
        );
        // not retried until the backoff has passed (time only moves when the test says so)
        let due: DateTime<Utc> = failed["next_attempt_at"].as_str().unwrap().parse().unwrap();
        let ceiling = TimeDelta::seconds([5, 10][attempt - 1]);
        assert!(
            due >= next_attempt_at && due - server.clock.now() < ceiling,
            "{due}"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(receiver.hits().len(), attempt, "retried before its time");
        server.clock.set(due);
        next_attempt_at = due;
    }
    // the third attempt is the last: dead, with what the receiver said
    receiver.wait_for(3).await;
    let dead = server.delivery_in_status(&subscription, 0, "dead").await;
    assert_eq!(
        (&dead["attempt"], &dead["last_response"]["status"]),
        (&json!(3), &json!(503))
    );
    server.clock.advance(TimeDelta::days(1));
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(receiver.hits().len(), 3, "a dead delivery is left alone");
    let (_, body) = server
        .get(
            &format!("/v1/subscriptions/{subscription}/deliveries?status=dead"),
            ADMIN,
        )
        .await;
    assert_eq!(body["deliveries"].as_array().unwrap().len(), 1);

    // every attempt carried the same delivery id and event id, and its own signature
    let hits = receiver.hits();
    let delivery_id = dead["id"].as_str().unwrap();
    for hit in &hits {
        assert_eq!(hit.header(webhook::HEADER_DELIVERY), delivery_id);
        assert_eq!(hit.event()["id"], dead["event_id"]);
        assert!(hit.is_signed_with(WEBHOOK_SECRET));
    }
    assert_ne!(
        hits[0].header(webhook::HEADER_TIMESTAMP),
        hits[2].header(webhook::HEADER_TIMESTAMP)
    );
    assert_ne!(
        hits[0].header(webhook::HEADER_SIGNATURE),
        hits[2].header(webhook::HEADER_SIGNATURE)
    );

    // redeliver: the receiver is healthy again
    let (status, body) = server
        .post(
            &format!("/v1/deliveries/{delivery_id}/redeliver"),
            ADMIN,
            Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (&body["delivery"]["status"], &body["delivery"]["attempt"]),
        (&json!("pending"), &json!(0))
    );
    let resent = receiver.wait_for(4).await.remove(3);
    assert_eq!(
        resent.header(webhook::HEADER_DELIVERY),
        delivery_id,
        "a duplicate by design: same ids"
    );
    assert_eq!(resent.body, hits[0].body);
    let delivered = server
        .delivery_in_status(&subscription, 0, "delivered")
        .await;
    assert_eq!(delivered["attempt"], 1);
    assert_eq!(
        (deliverer.delivered_total(), deliverer.failed_total()),
        (1, 3)
    );
    deliverer.stop();
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn deliveries_leave_in_order_of_occurrence_and_a_slow_receiver_stalls_only_itself(
    _shared: PgPoolOptions,
    db: PgConnectOptions,
) {
    let server = Server::start(db).await;
    let ordered = Receiver::start().await;
    let slow = Receiver::start().await;
    let fast = Receiver::start().await;
    let in_order = server
        .subscribe(&ordered, json!({"events": ["job.succeeded"]}))
        .await;
    let timing_out = server
        .subscribe(
            &slow,
            json!({"events": ["job.succeeded"], "timeout_seconds": 1, "max_attempts": 1}),
        )
        .await;
    server
        .subscribe(&fast, json!({"events": ["job.succeeded"]}))
        .await;
    // the slow receiver holds its first request for longer than its timeout
    slow.script
        .lock()
        .unwrap()
        .push_back((200, Duration::from_secs(4)));

    let mut jobs = Vec::new();
    for _ in 0..6 {
        jobs.push(server.succeed("send_email").await);
    }
    // One in flight per subscription: each receiver gets its events strictly in order.
    let deliverer = server.deliverer(1);
    let started = Instant::now();
    let received: Vec<Value> = ordered
        .wait_for(6)
        .await
        .iter()
        .map(|hit| hit.event()["job"]["id"].clone())
        .collect();
    assert_eq!(
        received,
        jobs.iter().map(|id| json!(id)).collect::<Vec<_>>()
    );
    fast.wait_for(6).await;
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the slow receiver delayed the others: {:?}",
        started.elapsed()
    );
    assert!(server
        .deliveries(&in_order)
        .await
        .iter()
        .all(|d| d["attempt"] == 1));

    // the slow one: a timeout is a failed attempt, here the only one allowed
    let dead = server.delivery_in_status(&timing_out, 0, "dead").await;
    assert_eq!(
        dead["last_response"],
        json!({"error": "no answer within 1 s"})
    );
    // and its queue moves on behind it
    slow.wait_for(6).await;
    assert_eq!(deliverer.failed_total(), 1);
    deliverer.stop();
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn a_paused_subscription_gets_nothing_until_it_is_resumed(
    _shared: PgPoolOptions,
    db: PgConnectOptions,
) {
    let server = Server::start(db).await;
    let receiver = Receiver::start().await;
    let subscription = server
        .subscribe(&receiver, json!({"events": ["job.succeeded"]}))
        .await;
    let deliverer = server.deliverer(10);
    server.succeed("send_email").await;
    receiver.wait_for(1).await;

    // pause
    let path = format!("/v1/subscriptions/{subscription}");
    let (status, body) = server
        .post(&format!("{path}/pause"), ADMIN, Value::Null)
        .await;
    assert_eq!(
        (status, &body["subscription"]["enabled"]),
        (StatusCode::OK, &json!(false))
    );
    let (_, shown) = server.get(&path, ADMIN).await;
    assert_eq!(shown["subscription"]["enabled"], false);
    for _ in 0..3 {
        server.succeed("send_email").await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(receiver.hits().len(), 1, "nothing is sent while paused");
    assert_eq!(
        server.deliveries(&subscription).await.len(),
        1,
        "and nothing is recorded"
    );

    // resume: no backlog arrives; events from now on do
    let (status, body) = server
        .post(&format!("{path}/resume"), ADMIN, Value::Null)
        .await;
    assert_eq!(
        (status, &body["subscription"]["enabled"]),
        (StatusCode::OK, &json!(true))
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        receiver.hits().len(),
        1,
        "events from the pause are not delivered later"
    );
    let job = server.succeed("send_email").await;
    let hit = receiver.wait_for(2).await.remove(1);
    assert_eq!(hit.event()["job"]["id"], json!(job));
    assert!(hit.is_signed_with(WEBHOOK_SECRET));

    for action in ["pause", "resume"] {
        let missing = format!("/v1/subscriptions/00000000-0000-7000-8000-000000000000/{action}");
        let (status, _) = server.post(&missing, ADMIN, Value::Null).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
    deliverer.stop();
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn schedule_to_job_to_webhook(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    server.clock.set("2026-03-01T10:02:00Z".parse().unwrap());
    let receiver = Receiver::start().await;
    server
        .subscribe(
            &receiver,
            json!({"events": ["job.succeeded"], "names": ["sweep"]}),
        )
        .await;
    let store: Arc<dyn Store> = server.store.clone();
    let clock: Arc<dyn Clock> = server.clock.clone();
    let scheduler = Scheduler::spawn(store, clock, Duration::from_millis(20));
    let deliverer = server.deliverer(10);
    let (status, body) = server
        .post("/v1/schedules", ADMIN, json!({"name": "sweep", "cron": "*/5 * * * *", "timezone": "UTC", "job": {"name": "sweep"}}))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // a worker is already waiting; nothing happens until the schedule fires
    let waiting = {
        let request = server
            .http
            .post(format!("{}/v1/queues/default/claim", server.base))
            .bearer_auth(WORKER);
        tokio::spawn(
            request
                .json(&json!({"worker_id": "w", "wait_seconds": 20}))
                .send(),
        )
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!waiting.is_finished());
    assert_eq!(scheduler.enqueued_total(), 0);

    // 10:05 — the scheduler enqueues, the waiting claim is woken, the worker acks,
    // the deliverer tells the receiver.
    server.clock.set("2026-03-01T10:05:01Z".parse().unwrap());
    let response = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("woken by the schedule")
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let claimed: Value = response.json().await.unwrap();
    let job = &claimed["jobs"][0]["job"];
    assert_eq!(
        (&job["name"], &job["key"]),
        (&json!("sweep"), &json!("schedule:sweep"))
    );
    let id = job["id"].as_str().unwrap();
    assert_eq!(scheduler.enqueued_total(), 1);
    assert!(receiver.hits().is_empty());

    let (status, _) = server
        .post(
            &format!("/v1/jobs/{id}/ack"),
            WORKER,
            json!({"attempt": 1, "result": {"swept": 3}}),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let hit = receiver.wait_for(1).await.remove(0);
    assert!(hit.is_signed_with(WEBHOOK_SECRET));
    let event = hit.event();
    assert_eq!(
        (&event["type"], &event["job"]["id"], &event["job"]["result"]),
        (&json!("job.succeeded"), &json!(id), &json!({"swept": 3}))
    );
    scheduler.stop();
    deliverer.stop();
}

// ---------------------------------------------------------------- fixture contract

/// The contract between this server and every SDK: one JSON file per response shape
/// under `fixtures/v1/` at the repository root. This test replays a fixed scenario
/// and checks that each response still has exactly the fixture's shape (same keys,
/// same JSON types, same values wherever they are deterministic); the Python SDK's
/// tests parse the same files. Neither side depends on the other's code.
///
/// After an intended change to a response, regenerate the files with
/// `UPDATE_FIXTURES=1 cargo test -p neeko-api --test api fixtures` (`make fixtures`).
#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn responses_match_the_shared_fixtures(_shared: PgPoolOptions, db: PgConnectOptions) {
    let server = Server::start(db).await;
    server.clock.set("2026-01-01T00:00:00Z".parse().unwrap());
    let mut seen = Vec::new();
    let mut check = |name: &'static str, status: StatusCode, expected: u16, body: &Value| {
        assert_eq!(status.as_u16(), expected, "{name}: {body}");
        fixture(name, body);
        seen.push(name);
    };

    // a keyed job: enqueue, deduplicate, claim, heartbeat, fail (re-queued), claim, ack
    let email = json!({"name": "send_email", "payload": {"to": "ada@example.com"}, "key": "email:42",
                       "backoff": {"base_seconds": 10, "cap_seconds": 10}});
    let (status, body) = server.post("/v1/jobs", PRODUCER, email.clone()).await;
    check("enqueue_created", status, 201, &body);
    let id = body["job"]["id"].as_str().unwrap().to_owned();
    let (status, body) = server.post("/v1/jobs", PRODUCER, email).await;
    check("enqueue_deduplicated", status, 200, &body);

    server.clock.advance(TimeDelta::seconds(1));
    let claim =
        json!({"worker_id": "worker-1", "names": ["send_email"], "max": 1, "lease_seconds": 60});
    let (status, body) = server
        .post("/v1/queues/default/claim", WORKER, claim.clone())
        .await;
    check("claim", status, 200, &body);
    server.clock.advance(TimeDelta::seconds(20));
    let (status, body) = server
        .post(
            &format!("/v1/jobs/{id}/heartbeat"),
            WORKER,
            json!({"attempt": 1, "lease_seconds": 60}),
        )
        .await;
    check("heartbeat", status, 200, &body);
    let error = json!({"type": "SMTPError", "message": "connection refused",
                       "traceback": "Traceback (most recent call last): …"});
    let (status, body) = server
        .post(
            &format!("/v1/jobs/{id}/fail"),
            WORKER,
            json!({"attempt": 1, "error": error}),
        )
        .await;
    check("fail_requeued", status, 200, &body);
    server.clock.advance(TimeDelta::seconds(10));
    let (status, _) = server.post("/v1/queues/default/claim", WORKER, claim).await;
    assert_eq!(status, StatusCode::OK);
    server.clock.advance(TimeDelta::seconds(2));
    let (status, body) = server
        .post(
            &format!("/v1/jobs/{id}/ack"),
            WORKER,
            json!({"attempt": 2, "result": {"message_id": "m-1"}}),
        )
        .await;
    check("ack", status, 200, &body);
    let (status, body) = server.get(&format!("/v1/jobs/{id}"), PRODUCER).await;
    check("job_detail", status, 200, &body);

    // a job that dies, one that is cancelled, one left queued
    let dead = server
        .enqueue(json!({"name": "resize_image", "payload": {"image_id": 7}}))
        .await;
    let dead_id = dead["id"].as_str().unwrap();
    server.claim("worker-1").await;
    let (status, body) = server
        .post(
            &format!("/v1/jobs/{dead_id}/fail"),
            WORKER,
            json!({"attempt": 1, "retry": false, "error": {"type": "Discard", "message": "not an image"}}),
        )
        .await;
    check("fail_dead", status, 200, &body);
    let cancelled = server
        .enqueue(json!({"name": "resize_image", "queue": "media"}))
        .await;
    let cancelled_id = cancelled["id"].as_str().unwrap();
    let (status, body) = server
        .post(
            &format!("/v1/jobs/{cancelled_id}/cancel"),
            PRODUCER,
            Value::Null,
        )
        .await;
    check("cancel", status, 200, &body);
    server
        .enqueue(json!({"name": "resize_image", "queue": "media", "priority": 5}))
        .await;
    server.clock.advance(TimeDelta::seconds(3));

    let (status, body) = server.get("/v1/jobs?limit=2", ADMIN).await;
    check("job_list", status, 200, &body);
    let (status, body) = server.get("/v1/stats", ADMIN).await;
    check("stats", status, 200, &body);

    // every error type a client can receive
    let (status, body) = server
        .post("/v1/jobs", PRODUCER, json!({"name": "a", "colour": 1}))
        .await;
    check("error_bad_request", status, 400, &body);
    let (status, body) = server.call(Method::GET, "/v1/stats", None, None).await;
    check("error_unauthorized", status, 401, &body);
    let (status, body) = server.post("/v1/jobs", WORKER, json!({"name": "a"})).await;
    check("error_forbidden", status, 403, &body);
    let (status, body) = server
        .get("/v1/jobs/00000000-0000-7000-8000-000000000000", PRODUCER)
        .await;
    check("error_not_found", status, 404, &body);
    let (status, body) = server
        .post(&format!("/v1/jobs/{id}/ack"), WORKER, json!({"attempt": 1}))
        .await;
    check("error_conflict_stale_attempt", status, 409, &body);
    let (status, body) = server
        .post(
            &format!("/v1/jobs/{cancelled_id}/cancel"),
            PRODUCER,
            Value::Null,
        )
        .await;
    check("error_conflict_illegal_transition", status, 409, &body);
    let big = json!({"name": "a", "payload": {"blob": "x".repeat(66_000)}});
    let (status, body) = server.post("/v1/jobs", PRODUCER, big).await;
    check("error_payload_too_large", status, 413, &body);
    let (status, body) = server
        .post("/v1/jobs", PRODUCER, json!({"name": "", "priority": 5000}))
        .await;
    check("error_validation", status, 422, &body);

    // schedules
    let (status, body) = server
        .post(
            "/v1/schedules",
            ADMIN,
            json!({"name": "nightly-report", "cron": "0 3 * * *", "timezone": "Europe/Berlin",
                   "job": {"name": "build_report", "payload": {"kind": "daily"}, "queue": "reports"}}),
        )
        .await;
    check("schedule", status, 201, &body);
    let (status, body) = server.get("/v1/schedules", ADMIN).await;
    check("schedule_list", status, 200, &body);

    // listeners: a subscription created now sees the events from here on
    let receiver = Receiver::start().await;
    let (status, body) = server
        .post(
            "/v1/subscriptions",
            ADMIN,
            json!({"events": ["job.succeeded", "job.failed", "job.dead", "job.cancelled"],
                   "names": ["send_email"], "url": receiver.url, "secret": WEBHOOK_SECRET}),
        )
        .await;
    check("subscription", status, 201, &body);
    let subscription = body["subscription"]["id"].as_str().unwrap().to_owned();
    let (status, body) = server.get("/v1/subscriptions", ADMIN).await;
    check("subscription_list", status, 200, &body);

    let email = json!({"name": "send_email", "payload": {"to": "ada@example.com"}, "key": "email:43",
                       "max_attempts": 2, "backoff": {"base_seconds": 10, "cap_seconds": 10}});
    let job = server.enqueue(email.clone()).await;
    let id = job["id"].as_str().unwrap();
    let failure =
        json!({"attempt": 1, "error": {"type": "SMTPError", "message": "connection refused"}});
    server.claim("worker-1").await;
    server.clock.advance(TimeDelta::seconds(2));
    server
        .post(&format!("/v1/jobs/{id}/fail"), WORKER, failure)
        .await; // job.failed
    server.clock.advance(TimeDelta::seconds(10));
    server.claim("worker-1").await;
    let failure =
        json!({"attempt": 2, "error": {"type": "SMTPError", "message": "connection refused"}});
    server
        .post(&format!("/v1/jobs/{id}/fail"), WORKER, failure)
        .await; // job.dead
    let job = server.enqueue(email.clone()).await;
    server.claim("worker-1").await;
    server.clock.advance(TimeDelta::seconds(2));
    let ack = json!({"attempt": 1, "result": {"message_id": "m-2"}});
    server
        .post(
            &format!("/v1/jobs/{}/ack", job["id"].as_str().unwrap()),
            WORKER,
            ack,
        )
        .await; // job.succeeded
    let job = server.enqueue(email).await;
    server
        .post(
            &format!("/v1/jobs/{}/cancel", job["id"].as_str().unwrap()),
            PRODUCER,
            Value::Null,
        )
        .await; // job.cancelled

    // the event bodies, exactly as a receiver gets them
    let deliverer = server.deliverer(1);
    let hits = receiver.wait_for(4).await;
    for (hit, name) in hits.iter().zip([
        "event_job_failed",
        "event_job_dead",
        "event_job_succeeded",
        "event_job_cancelled",
    ]) {
        assert!(hit.is_signed_with(WEBHOOK_SECRET));
        check(name, StatusCode::OK, 200, &hit.event());
    }
    server
        .delivery_in_status(&subscription, 3, "delivered")
        .await;
    deliverer.stop();
    let (status, body) = server
        .get(
            &format!("/v1/subscriptions/{subscription}/deliveries?limit=2"),
            ADMIN,
        )
        .await;
    check("delivery_list", status, 200, &body);
    let delivery = body["deliveries"][0]["id"].as_str().unwrap();
    let (status, body) = server
        .post(
            &format!("/v1/deliveries/{delivery}/redeliver"),
            ADMIN,
            Value::Null,
        )
        .await;
    check("delivery", status, 200, &body);

    // the signature test vector is checked by neeko-core's own tests
    seen.push("webhook_signature");

    // no fixture file without a check, so a stale file cannot linger
    let mut on_disk: Vec<String> = std::fs::read_dir(fixture_dir())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter_map(|file| file.strip_suffix(".json").map(str::to_owned))
        .collect();
    on_disk.sort();
    seen.sort_unstable();
    assert_eq!(on_disk, seen);
}

fn fixture_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../fixtures/v1")
}

/// Compare `actual` with the fixture `name`, or write it when `UPDATE_FIXTURES` is set.
fn fixture(name: &str, actual: &Value) {
    let path = fixture_dir().join(format!("{name}.json"));
    if std::env::var_os("UPDATE_FIXTURES").is_some() {
        std::fs::create_dir_all(fixture_dir()).unwrap();
        let mut text = serde_json::to_string_pretty(actual).unwrap();
        text.push('\n');
        std::fs::write(&path, text).unwrap();
        return;
    }
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{}: {e} (run `make fixtures`)", path.display()));
    let expected: Value = serde_json::from_str(&text).unwrap();
    if let Err(difference) = same_shape(&expected, actual, "$") {
        panic!("fixture {name}: {difference}\n(if the change is intended, run `make fixtures`)");
    }
}

/// Values that legitimately differ between runs: generated ids and anything derived
/// from the random backoff jitter.
fn is_volatile(key: &str) -> bool {
    matches!(
        key,
        "id" | "next_cursor"
            | "run_at"
            | "next_run_at"
            | "event_id"
            | "job_id"
            | "subscription_id"
            | "url"
    )
}

fn same_shape(expected: &Value, actual: &Value, path: &str) -> Result<(), String> {
    match (expected, actual) {
        (Value::Object(e), Value::Object(a)) => {
            let (e_keys, a_keys): (Vec<_>, Vec<_>) = (e.keys().collect(), a.keys().collect());
            if e_keys != a_keys {
                return Err(format!("{path}: keys {a_keys:?}, fixture has {e_keys:?}"));
            }
            for (key, e_value) in e {
                let at = format!("{path}.{key}");
                if is_volatile(key) {
                    if std::mem::discriminant(e_value) != std::mem::discriminant(&a[key]) {
                        return Err(format!("{at}: {}, fixture has {e_value}", a[key]));
                    }
                } else {
                    same_shape(e_value, &a[key], &at)?;
                }
            }
            Ok(())
        }
        (Value::Array(e), Value::Array(a)) => {
            if e.len() != a.len() {
                return Err(format!(
                    "{path}: {} elements, fixture has {}",
                    a.len(),
                    e.len()
                ));
            }
            e.iter()
                .zip(a)
                .enumerate()
                .try_for_each(|(i, (e, a))| same_shape(e, a, &format!("{path}[{i}]")))
        }
        _ if expected == actual => Ok(()),
        _ => Err(format!("{path}: {actual}, fixture has {expected}")),
    }
}
