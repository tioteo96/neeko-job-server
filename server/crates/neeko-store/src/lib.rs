//! neeko persistence — PostgreSQL behind the [`JobStore`] trait (ADR-003).
//!
//! [`PgJobStore`] implements every job operation as **one transaction**, and every
//! hot-path operation (enqueue, claim, heartbeat, ack, fail) as **one statement** —
//! one network round trip — using data-modifying CTEs. Queries are checked against
//! the schema at compile time (`sqlx::query!`); the offline cache lives in
//! `server/.sqlx` (`make sqlx-prepare` regenerates it).
//!
//! Time comes from a [`neeko_core::Clock`], never from the database's `now()`, so
//! tests move time instead of sleeping.
//!
//! Migrations live in `server/migrations/` and are embedded at compile time, so the
//! binary can migrate without the source tree (`neeko migrate`).

#![forbid(unsafe_code)]

mod listeners;
mod maintenance;
mod postgres;
mod schedules;
mod tokens;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use neeko_core::token::{ApiToken, Role, TokenHash};
use neeko_core::{
    ClaimRequest, Delivery, DeliveryStatus, DueDelivery, Job, JobAttempt, JobPage, ListFilter,
    NewJob, NewSchedule, NewSubscription, QueueStats, Schedule, Subscription,
};
use serde_json::Value;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use tokio::sync::broadcast;
use uuid::Uuid;

pub use listeners::{DELIVERER_LOCK_KEY, DELIVERY_LEASE_MARGIN_SECONDS};
pub use maintenance::Purged;
pub use postgres::{PgJobStore, NOTIFY_COALESCE, QUEUE_CHANNEL, REAPER_LOCK_KEY, REAP_BATCH};
pub use schedules::SCHEDULER_LOCK_KEY;

/// All SQL migrations, embedded. `0001_schema.sql` is the full v0 data model.
pub static MIGRATOR: Migrator = sqlx::migrate!("../../migrations");

/// A store operation failed.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// The domain refused the request (not found, conflict, …).
    #[error(transparent)]
    Job(#[from] neeko_core::Error),
    /// The database failed.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// An operation kept losing a race and gave up; safe to retry.
    #[error("gave up after repeated contention: {0}")]
    Contention(&'static str),
}

impl From<neeko_core::Conflict> for StoreError {
    fn from(conflict: neeko_core::Conflict) -> Self {
        Self::Job(conflict.into())
    }
}

/// Result of a store operation.
pub type Result<T> = std::result::Result<T, StoreError>;

/// Everything the server does to jobs. One implementation exists ([`PgJobStore`]);
/// the trait is the seam ADR-003 keeps open for a faster store later.
///
/// Every method is one transaction. Transitions follow `docs/SPEC.md` §4.1.
#[async_trait]
pub trait JobStore: Send + Sync + 'static {
    /// Store a new job, or return the queued job that already holds its key (P3a).
    /// The flag is `true` when a row was created.
    async fn enqueue(&self, job: NewJob) -> Result<(Job, bool)>;

    /// `queued → running` for up to `max` due jobs, in claim order, skipping keyed
    /// jobs whose key is running (P3b). Each returned job carries its new `attempt`
    /// and `lease_expires_at`.
    async fn claim(&self, request: &ClaimRequest) -> Result<Vec<Job>>;

    /// Extend the lease of a live attempt; returns the new `lease_expires_at`.
    async fn heartbeat(&self, id: Uuid, attempt: i32, lease_seconds: i32) -> Result<DateTime<Utc>>;

    /// `running → succeeded`; closes the attempt row.
    async fn ack(&self, id: Uuid, attempt: i32, result: Option<Value>) -> Result<Job>;

    /// `running → queued` (with backoff) or `→ dead`; closes the attempt row.
    /// `error` must be a JSON object.
    async fn fail(&self, id: Uuid, attempt: i32, error: Value, retry: bool) -> Result<Job>;

    /// `queued → cancelled`.
    async fn cancel(&self, id: Uuid) -> Result<Job>;

    /// `dead → queued`, due now, with room for one more attempt.
    async fn retry(&self, id: Uuid) -> Result<Job>;

    /// Remove a terminal job and its attempts.
    async fn delete(&self, id: Uuid) -> Result<()>;

    /// Treat every `running` job whose lease ended before `now` as a failed attempt
    /// (`lease_expired`). Returns how many were moved; `0` when another replica holds
    /// the reaper lock.
    async fn reap(&self, now: DateTime<Utc>) -> Result<usize>;

    /// One job.
    async fn get(&self, id: Uuid) -> Result<Job>;

    /// A job's attempt history, oldest first (empty for an unknown id).
    async fn attempts(&self, id: Uuid) -> Result<Vec<JobAttempt>>;

    /// Jobs matching `filter`, newest first.
    async fn list(&self, filter: &ListFilter) -> Result<JobPage>;

    /// Counts per `(queue, name)`.
    async fn stats(&self) -> Result<Vec<QueueStats>>;

    /// A stream of queue names in which a job may just have become claimable.
    /// Subscribe *before* a claim attempt so no wake-up falls between the attempt and
    /// the wait. Best effort: pair it with a fallback poll.
    fn wakeups(&self) -> broadcast::Receiver<Arc<str>>;

    /// `true` when the database answers and every migration is applied.
    async fn is_ready(&self) -> Result<bool>;
}

/// Schedules (`docs/SPEC.md` §11).
#[async_trait]
pub trait ScheduleStore: Send + Sync + 'static {
    /// Store a new schedule. `Conflict` when the name is taken.
    async fn create_schedule(&self, schedule: NewSchedule) -> Result<Schedule>;

    /// One schedule.
    async fn get_schedule(&self, id: Uuid) -> Result<Schedule>;

    /// Every schedule, by name.
    async fn list_schedules(&self) -> Result<Vec<Schedule>>;

    /// Remove a schedule. Jobs it already enqueued are untouched.
    async fn delete_schedule(&self, id: Uuid) -> Result<()>;

    /// Pause (`false`) or resume (`true`). Resuming moves the schedule to its next
    /// fire time after now: nothing is caught up for the time it was paused.
    async fn set_schedule_enabled(&self, id: Uuid, enabled: bool) -> Result<Schedule>;

    /// Enqueue the schedule's job now, without moving its cadence. Works on a paused
    /// schedule too. The flag is `false` when a queued job already held the key.
    async fn run_schedule_now(&self, id: Uuid) -> Result<(Job, bool)>;

    /// One scheduler tick: for every enabled schedule whose fire time has passed,
    /// enqueue at most one run and move it to the next fire time after `now`.
    /// Returns how many jobs were created; `0` when another replica holds the lock.
    async fn run_due_schedules(&self, now: DateTime<Utc>) -> Result<usize>;
}

/// Subscriptions and deliveries (`docs/SPEC.md` §12). Events are written by the
/// [`JobStore`] transitions themselves, in the same transaction.
#[async_trait]
pub trait ListenerStore: Send + Sync + 'static {
    /// Store a subscription under `id` with its secret already encrypted.
    async fn create_subscription(
        &self,
        id: Uuid,
        subscription: &NewSubscription,
        secret_ciphertext: &[u8],
    ) -> Result<Subscription>;

    /// One subscription.
    async fn get_subscription(&self, id: Uuid) -> Result<Subscription>;

    /// Every subscription, oldest first.
    async fn list_subscriptions(&self) -> Result<Vec<Subscription>>;

    /// Remove a subscription and its deliveries.
    async fn delete_subscription(&self, id: Uuid) -> Result<()>;

    /// Pause (`false`) or resume (`true`) a subscription. While it is paused, events
    /// are **not recorded** for it (they are never delivered to it), and deliveries
    /// that were already waiting stay where they are; on resume those go out and new
    /// events are recorded again.
    async fn set_subscription_enabled(&self, id: Uuid, enabled: bool) -> Result<Subscription>;

    /// A subscription's deliveries, newest first.
    async fn list_deliveries(
        &self,
        subscription_id: Uuid,
        status: Option<DeliveryStatus>,
        limit: i64,
    ) -> Result<Vec<Delivery>>;

    /// Send a delivery again from scratch: `pending`, due now, attempts reset.
    async fn redeliver(&self, delivery_id: Uuid) -> Result<Delivery>;

    /// Lease the deliveries that are due at `now`, oldest first per subscription and
    /// at most `per_subscription` in flight for any one subscription. Each returned
    /// delivery has its attempt counted already. Empty when another replica holds
    /// the deliverer lock.
    async fn lease_due_deliveries(
        &self,
        now: DateTime<Utc>,
        per_subscription: i32,
    ) -> Result<Vec<DueDelivery>>;

    /// Record how attempt `attempt` of a delivery ended. `response` is kept as
    /// `last_response`. Returns the delivery's new status, or `None` when that
    /// attempt is no longer the current one (its lease ran out and it was re-sent).
    async fn record_delivery(
        &self,
        due: &DueDelivery,
        delivered: bool,
        response: Value,
    ) -> Result<Option<DeliveryStatus>>;
}

/// API tokens (`docs/SPEC.md` §9).
#[async_trait]
pub trait TokenStore: Send + Sync + 'static {
    /// Store a new token under its hash.
    async fn create_token(&self, name: &str, role: Role, hash: &TokenHash) -> Result<ApiToken>;

    /// Every token, oldest first, revoked ones included.
    async fn list_tokens(&self) -> Result<Vec<ApiToken>>;

    /// Revoke a token. Revoking it again changes nothing.
    async fn revoke_token(&self, id: Uuid) -> Result<ApiToken>;

    /// The id and role of the valid (not revoked) token with this hash, if any; also
    /// records that it was used now. Callers cache the answer, so this runs — and
    /// writes — at most once per token per cache period, not once per request.
    async fn authenticate(&self, hash: &TokenHash) -> Result<Option<(Uuid, Role)>>;
}

/// Everything the server needs from its store.
pub trait Store: JobStore + ScheduleStore + ListenerStore + TokenStore {}

impl<T: JobStore + ScheduleStore + ListenerStore + TokenStore> Store for T {}

/// Told about what the store does, for metrics. Every method has an empty default.
pub trait Observer: Send + Sync + 'static {
    /// An attempt of the job named `name` ended; `duration` is how long it ran.
    fn attempt_finished(
        &self,
        _name: &str,
        _outcome: neeko_core::AttemptOutcome,
        _duration: Option<Duration>,
    ) {
    }

    /// A due fire time of the schedule named `name` was handled.
    fn schedule_tick(&self, _name: &str) {}
}

/// An [`Observer`] that ignores everything.
pub struct NoObserver;

impl Observer for NoObserver {}

/// Connection pool settings (`docs/SPEC.md` §8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolConfig {
    /// `DATABASE_POOL_SIZE` — most connections the pool opens. Default 16. One of
    /// them is held by the `LISTEN` connection while the server runs; long-poll
    /// claims hold a connection only while a claim statement executes, never while
    /// waiting.
    pub max_connections: u32,
    /// `DATABASE_STATEMENT_CACHE` — prepared statements kept per connection.
    /// Default 100; the server uses about 20 distinct statements, so every one stays
    /// prepared after first use.
    pub statement_cache_capacity: usize,
    /// `DATABASE_ACQUIRE_TIMEOUT_SECONDS` — how long a request waits for a free
    /// connection before failing with `500`. Default 5 s.
    pub acquire_timeout: Duration,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_connections: 16,
            statement_cache_capacity: 100,
            acquire_timeout: Duration::from_secs(5),
        }
    }
}

/// Open a connection pool to `database_url`.
pub async fn connect(
    database_url: &str,
    config: &PoolConfig,
) -> std::result::Result<PgPool, sqlx::Error> {
    let options: PgConnectOptions = database_url.parse()?;
    // Sessions run in UTC so timestamps the database formats itself (event bodies)
    // never depend on the database's configured time zone.
    let options = options
        .statement_cache_capacity(config.statement_cache_capacity)
        .options([("TimeZone", "UTC")]);
    PgPoolOptions::new()
        .max_connections(config.max_connections)
        .acquire_timeout(config.acquire_timeout)
        .connect_with(options)
        .await
}

/// Apply every migration not yet applied. Safe to run on every start.
pub async fn migrate(pool: &PgPool) -> std::result::Result<(), sqlx::migrate::MigrateError> {
    MIGRATOR.run(pool).await
}

/// `true` when the database has every migration this binary embeds (what `/readyz`
/// checks, so a replica never serves a schema older than it needs). A schema that
/// is *newer* is fine: migrations never break the previous server version, which is
/// what lets old replicas keep serving while a rollout is under way.
pub async fn schema_is_current(pool: &PgPool) -> std::result::Result<bool, sqlx::Error> {
    let Some(latest) = MIGRATOR.iter().map(|m| m.version).max() else {
        return Ok(true);
    };
    let applied: Option<i64> =
        sqlx::query_scalar("SELECT max(version) FROM _sqlx_migrations WHERE success")
            .fetch_one(pool)
            .await?;
    Ok(applied.is_some_and(|applied| applied >= latest))
}
