//! The PostgreSQL [`JobStore`].
//!
//! Statement shape: `WITH j AS (<the transition> RETURNING jobs.*), <side effects>
//! SELECT <columns> FROM j`. The side effect — opening or closing the `job_attempts`
//! row — is a CTE of the same statement, so a transition and its bookkeeping commit
//! together in one round trip. Wake-ups for long-poll claims are sent after the
//! commit, outside the transaction (see `PgJobStore::wake`). A transition that matches no row is explained
//! afterwards (not found / stale attempt / illegal transition) by a second query on
//! the error path only.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use neeko_core::transition::{after_failure, check_attempt_live, check_transition};
use neeko_core::{
    backoff_delay, Action, AttemptOutcome, Backoff, ClaimRequest, Clock, Conflict, Error, Job,
    JobAttempt, JobPage, JobStatus, ListFilter, NewJob, QueueStats,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::value::RawValue;
use serde_json::{json, Value};
use sqlx::postgres::PgListener;
use sqlx::types::Json;
use sqlx::PgPool;
use tokio::sync::{broadcast, Notify};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::{JobStore, Result, StoreError};

/// The one NOTIFY channel. The payload is `<sender instance> <queue name>`. (A
/// channel per queue is not possible: channel names are identifiers of at most 63
/// bytes and queue names may be 100.)
pub const QUEUE_CHANNEL: &str = "neeko_queue";

/// How long wake-ups for other replicas are collected before one `pg_notify` per
/// queue is sent. Waiters in this process are woken immediately, without it.
pub const NOTIFY_COALESCE: Duration = Duration::from_millis(10);

/// Advisory-lock key the reaper takes for the duration of a reap transaction, so
/// replicas never reap the same rows twice. ASCII `neeko` followed by task number 1.
pub const REAPER_LOCK_KEY: i64 = 0x6e65_656b_6f00_0001;

/// Most jobs one reap transaction moves; `reap` loops until a batch comes back short.
pub const REAP_BATCH: i64 = 500;

/// How often an operation that lost a race on the per-key unique index is retried.
const KEY_RACE_RETRIES: usize = 8;

const KEY_QUEUED_INDEX: &str = "jobs_key_queued_uidx";

/// The PostgreSQL implementation of [`JobStore`].
pub struct PgJobStore {
    pub(crate) pool: PgPool,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) rng: Mutex<StdRng>,
    /// Backoff between attempts of a webhook delivery: the server's job defaults.
    pub(crate) delivery_backoff: Backoff,
    pub(crate) observer: Arc<dyn crate::Observer>,
    /// Identifies this store in NOTIFY payloads, so it can ignore its own echo.
    instance: String,
    wakeups: broadcast::Sender<Arc<str>>,
    /// Queues with a wake-up not yet sent to other replicas.
    outbox: Arc<Outbox>,
}

#[derive(Default)]
struct Outbox {
    queues: Mutex<HashSet<Arc<str>>>,
    pending: Notify,
}

/// The reaper's decisions for one batch of expired jobs, as parallel arrays (the form
/// PostgreSQL's `unnest` takes).
#[derive(Default)]
struct Expiries {
    ids: Vec<Uuid>,
    statuses: Vec<String>,
    run_ats: Vec<DateTime<Utc>>,
    errors: Vec<Value>,
    event_ids: Vec<Uuid>,
}

/// `jobs` exactly as stored; converted to [`Job`] after every query.
struct JobRow {
    id: Uuid,
    name: String,
    queue: String,
    key: Option<String>,
    payload: Json<Box<RawValue>>,
    priority: i32,
    status: String,
    attempt: i32,
    max_attempts: i32,
    backoff_base_seconds: i32,
    backoff_cap_seconds: i32,
    run_at: DateTime<Utc>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    started_at: Option<DateTime<Utc>>,
    finished_at: Option<DateTime<Utc>>,
    lease_expires_at: Option<DateTime<Utc>>,
    worker_id: Option<String>,
    last_error: Option<Value>,
    result: Option<Value>,
}

impl TryFrom<JobRow> for Job {
    type Error = sqlx::Error;

    fn try_from(row: JobRow) -> std::result::Result<Self, sqlx::Error> {
        Ok(Self {
            id: row.id,
            name: row.name,
            queue: row.queue,
            key: row.key,
            payload: row.payload.0,
            priority: row.priority,
            status: row
                .status
                .parse()
                .map_err(|e| sqlx::Error::Decode(Box::new(e)))?,
            attempt: row.attempt,
            max_attempts: row.max_attempts,
            backoff: Backoff {
                base_seconds: row.backoff_base_seconds,
                cap_seconds: row.backoff_cap_seconds,
            },
            run_at: row.run_at,
            created_at: row.created_at,
            updated_at: row.updated_at,
            started_at: row.started_at,
            finished_at: row.finished_at,
            lease_expires_at: row.lease_expires_at,
            worker_id: row.worker_id,
            last_error: row.last_error,
            result: row.result,
        })
    }
}

/// `sqlx::query_as!` for statements that return job rows: `$head`, then the column
/// list, then `$tail` (the relation to select from and anything after it). Keeps the
/// column list, with its nullability and type overrides, in one place.
macro_rules! job_query {
    (@sql ($($head:tt)+), $tail:tt $(, $arg:expr)*) => {
        sqlx::query_as!(
            JobRow,
            $($head)+
                + r#"SELECT id AS "id!", name AS "name!", queue AS "queue!", key AS "key?",
                     payload AS "payload!: Json<Box<RawValue>>", priority AS "priority!",
                     status AS "status!", attempt AS "attempt!", max_attempts AS "max_attempts!",
                     backoff_base_seconds AS "backoff_base_seconds!",
                     backoff_cap_seconds AS "backoff_cap_seconds!",
                     run_at AS "run_at!", created_at AS "created_at!", updated_at AS "updated_at!",
                     started_at AS "started_at?", finished_at AS "finished_at?",
                     lease_expires_at AS "lease_expires_at?", worker_id AS "worker_id?",
                     last_error AS "last_error?", result AS "result?"
                     FROM "#
                + $tail
            $(, $arg)*
        )
    };
    // A transition that is also an event (SPEC §12): after the CTE `j`, one more CTE
    // inserts a delivery row for every enabled subscription that wants the event —
    // in the same statement, so the transition and its event commit or fail together.
    // `$event` and `$now` are the placeholders ("$5") of the event id and the time.
    (events($event:tt, $now:tt), $head:tt, $tail:tt $(, $arg:expr)* $(,)?) => {
        job_query!(
            @sql (
                $head
                    + ", ev AS (
                        INSERT INTO deliveries (id, subscription_id, event_id, event, job_id, payload,
                                                next_attempt_at, created_at, updated_at)
                        SELECT gen_random_uuid(), s.id, "
                    + $event
                    + "::uuid, neeko_event_type(j.status), j.id,
                               neeko_job_event("
                    + $event
                    + "::uuid, "
                    + $now
                    + "::timestamptz, to_jsonb(j)), "
                    + $now
                    + ", "
                    + $now
                    + ", "
                    + $now
                    + "
                          FROM j
                          JOIN subscriptions s
                            ON s.enabled AND neeko_event_type(j.status) = ANY(s.events)
                           AND (s.names IS NULL OR j.name = ANY(s.names))
                      ) "
            ),
            $tail
            $(, $arg)*
        )
    };
    ($head:tt, $tail:tt $(, $arg:expr)* $(,)?) => {
        job_query!(@sql ($head), $tail $(, $arg)*)
    };
}

impl PgJobStore {
    /// A store on `pool` that reads time from `clock`.
    pub fn new(pool: PgPool, clock: Arc<dyn Clock>) -> Self {
        Self {
            pool,
            clock,
            rng: Mutex::new(StdRng::from_entropy()),
            delivery_backoff: Backoff {
                base_seconds: 5,
                cap_seconds: 600,
            },
            observer: Arc::new(crate::NoObserver),
            instance: Uuid::new_v4().simple().to_string(),
            wakeups: broadcast::channel(256).0,
            outbox: Arc::default(),
        }
    }

    /// Seed the backoff jitter, for reproducible tests.
    #[must_use]
    pub fn with_jitter_seed(self, seed: u64) -> Self {
        Self {
            rng: Mutex::new(StdRng::seed_from_u64(seed)),
            ..self
        }
    }

    /// Use `backoff` between attempts of a webhook delivery (the server passes its
    /// job defaults, `BACKOFF_BASE_SECONDS` / `BACKOFF_CAP_SECONDS`).
    #[must_use]
    pub fn with_delivery_backoff(self, backoff: Backoff) -> Self {
        Self {
            delivery_backoff: backoff,
            ..self
        }
    }

    /// Report attempts and schedule ticks to `observer` (the server's metrics).
    #[must_use]
    pub fn with_observer(self, observer: Arc<dyn crate::Observer>) -> Self {
        Self { observer, ..self }
    }

    /// Tell the observer that the latest attempt of `job` ended with `outcome`.
    pub(crate) fn observe_attempt(&self, job: &Job, outcome: AttemptOutcome, now: DateTime<Utc>) {
        let duration = job
            .started_at
            .and_then(|started| (now - started).to_std().ok());
        self.observer.attempt_finished(&job.name, outcome, duration);
    }

    /// The underlying pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Connect this store to the other replicas' wake-ups, in both directions:
    /// `LISTEN` on [`QUEUE_CHANNEL`] and forward what arrives to
    /// [`JobStore::wakeups`], and start the task that sends this store's own
    /// wake-ups out. Returns once the subscription is active.
    ///
    /// The listener keeps one pool connection and reconnects by itself;
    /// notifications sent while it is disconnected are lost, which the long-poll
    /// fallback poll covers.
    pub async fn start_listener(&self) -> std::result::Result<JoinHandle<()>, sqlx::Error> {
        let mut listener = PgListener::connect_with(&self.pool).await?;
        listener.listen(QUEUE_CHANNEL).await?;
        let wakeups = self.wakeups.clone();
        let own_prefix = format!("{} ", self.instance);
        let receive = async move {
            loop {
                match listener.recv().await {
                    Ok(notification) => {
                        let payload = notification.payload();
                        // Our own waiters were already woken directly.
                        if payload.starts_with(&own_prefix) {
                            continue;
                        }
                        let queue = payload.split_once(' ').map_or(payload, |(_, queue)| queue);
                        // No receivers is fine: nobody is long-polling right now.
                        drop(wakeups.send(Arc::from(queue)));
                    }
                    Err(error) => {
                        tracing::warn!(%error, "queue listener: connection lost, retrying");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        };
        let pool = self.pool.clone();
        let outbox = Arc::clone(&self.outbox);
        let instance = self.instance.clone();
        let send = async move {
            loop {
                outbox.pending.notified().await;
                tokio::time::sleep(NOTIFY_COALESCE).await;
                if let Err(error) = flush(&pool, &outbox, &instance).await {
                    tracing::warn!(%error, "queue notifier: could not notify other replicas");
                }
            }
        };
        Ok(tokio::spawn(async move {
            tokio::join!(receive, send);
        }))
    }

    /// Send any wake-ups still waiting to go out to other replicas, now. For
    /// short-lived processes (the CLI) that never call [`Self::start_listener`].
    pub async fn flush_wakeups(&self) -> std::result::Result<(), sqlx::Error> {
        flush(&self.pool, &self.outbox, &self.instance).await
    }

    /// A job in `queue` may just have become claimable: wake this process's waiting
    /// claims now, and note the queue for the other replicas.
    ///
    /// Deliberately not a `pg_notify` inside the transition's transaction: NOTIFY
    /// takes a database-wide lock at commit, which serialised every enqueue (it
    /// halved enqueue throughput at 32 concurrent producers). Sending one
    /// notification per queue per [`NOTIFY_COALESCE`] from a separate connection
    /// keeps the hot path free of it. A wake-up lost to a crash in that window is
    /// covered by the fallback poll.
    pub(crate) fn wake(&self, queue: &str) {
        let queue: Arc<str> = Arc::from(queue);
        drop(self.wakeups.send(Arc::clone(&queue)));
        let first = self
            .outbox
            .queues
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(queue);
        if first {
            self.outbox.pending.notify_one();
        }
    }

    pub(crate) fn jitter(&self) -> f64 {
        self.rng
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .gen()
    }

    /// One attempt at the enqueue statement. `Ok(None)` means the key was held by a
    /// queued job that was gone by the time we looked: try again.
    pub(crate) async fn try_enqueue(
        executor: impl sqlx::PgExecutor<'_>,
        id: Uuid,
        job: &NewJob,
        now: DateTime<Utc>,
    ) -> Result<Option<Job>> {
        let row = job_query!(
            r"WITH ins AS (
                INSERT INTO jobs (id, name, queue, key, payload, priority, status, max_attempts,
                                  backoff_base_seconds, backoff_cap_seconds, run_at, created_at, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, 'queued', $7, $8, $9, $10, $11, $11)
                ON CONFLICT (key) WHERE status = 'queued' AND key IS NOT NULL DO NOTHING
                RETURNING *
              ), j AS (
                SELECT * FROM ins
                UNION ALL
                SELECT * FROM jobs
                 WHERE key = $4 AND status = 'queued' AND NOT EXISTS (SELECT 1 FROM ins)
              ) ",
            "j",
            id,
            job.name,
            job.queue,
            job.key,
            Json(&*job.payload) as _,
            job.priority,
            job.max_attempts,
            job.backoff.base_seconds,
            job.backoff.cap_seconds,
            job.run_at,
            now,
        )
        .fetch_optional(executor)
        .await?;
        Ok(row.map(Job::try_from).transpose()?)
    }

    /// Apply the reaper's decisions for one batch of expired jobs in one statement:
    /// move each job, close its attempt row, and record the event.
    async fn apply_expiries(
        connection: &mut sqlx::PgConnection,
        expiries: &Expiries,
        now: DateTime<Utc>,
    ) -> Result<Vec<Job>> {
        let rows = job_query!(
            r"WITH d AS (
                SELECT * FROM unnest($1::uuid[], $2::text[], $3::timestamptz[], $4::jsonb[],
                                     $6::uuid[])
                       AS t(id, status, run_at, error, event_id)
              ), j AS (
                UPDATE jobs
                   SET status = d.status,
                       run_at = CASE WHEN d.status = 'queued' THEN d.run_at ELSE jobs.run_at END,
                       finished_at = CASE WHEN d.status = 'queued' THEN NULL ELSE $5::timestamptz END,
                       last_error = d.error, lease_expires_at = NULL, updated_at = $5
                  FROM d WHERE jobs.id = d.id
                RETURNING jobs.*
              ), a AS (
                UPDATE job_attempts
                   SET finished_at = $5, outcome = 'lease_expired', error = j.last_error
                  FROM j WHERE job_attempts.job_id = j.id AND job_attempts.attempt = j.attempt
              ), ev AS (
                INSERT INTO deliveries (id, subscription_id, event_id, event, job_id, payload,
                                        next_attempt_at, created_at, updated_at)
                SELECT gen_random_uuid(), s.id, d.event_id, neeko_event_type(j.status), j.id,
                       neeko_job_event(d.event_id, $5::timestamptz, to_jsonb(j)), $5, $5, $5
                  FROM j
                  JOIN d ON d.id = j.id
                  JOIN subscriptions s
                    ON s.enabled AND neeko_event_type(j.status) = ANY(s.events)
                   AND (s.names IS NULL OR j.name = ANY(s.names))
              ) ",
            "j",
            &expiries.ids,
            &expiries.statuses,
            &expiries.run_ats,
            &expiries.errors,
            now,
            &expiries.event_ids,
        )
        .fetch_all(connection)
        .await?;
        Ok(rows
            .into_iter()
            .map(Job::try_from)
            .collect::<std::result::Result<_, _>>()?)
    }

    /// Why did a transition match no row? Always returns an error.
    async fn explain_miss(&self, id: Uuid, action: Action, attempt: Option<i32>) -> StoreError {
        let row = match sqlx::query!("SELECT status, attempt FROM jobs WHERE id = $1", id)
            .fetch_optional(&self.pool)
            .await
        {
            Ok(Some(row)) => row,
            Ok(None) => return Error::NotFound("job").into(),
            Err(e) => return e.into(),
        };
        let status: JobStatus = match row.status.parse() {
            Ok(status) => status,
            Err(e) => return sqlx::Error::Decode(Box::new(e)).into(),
        };
        let checked = match attempt {
            Some(attempt) => check_attempt_live(status, row.attempt, attempt),
            None => check_transition(action, status),
        };
        match checked {
            Err(conflict) => conflict.into(),
            // The job changed between the two statements and would now accept the
            // request; report the conflict we hit and let the caller retry.
            Ok(()) => Conflict::IllegalTransition { action, status }.into(),
        }
    }
}

#[async_trait]
impl JobStore for PgJobStore {
    async fn enqueue(&self, job: NewJob) -> Result<(Job, bool)> {
        let id = Uuid::now_v7();
        let now = self.clock.now();
        for _ in 0..KEY_RACE_RETRIES {
            if let Some(stored) = Self::try_enqueue(&self.pool, id, &job, now).await? {
                let created = stored.id == id;
                if created {
                    if stored.run_at <= now {
                        self.wake(&stored.queue);
                    }
                    tracing::info!(
                        job_id = %stored.id, name = %stored.name, queue = %stored.queue,
                        attempt = stored.attempt, from = "none", to = "queued",
                        "job transition"
                    );
                }
                return Ok((stored, created));
            }
        }
        Err(StoreError::Contention(
            "enqueue: the key's queued job kept changing",
        ))
    }

    async fn claim(&self, request: &ClaimRequest) -> Result<Vec<Job>> {
        let now = self.clock.now();
        let rows = job_query!(
            r"WITH picked AS (
                SELECT id FROM jobs c
                 WHERE c.queue = $1 AND c.status = 'queued' AND c.run_at <= $2
                   AND ($3::text[] IS NULL OR c.name = ANY($3))
                   AND (c.key IS NULL OR NOT EXISTS (
                         SELECT 1 FROM jobs r WHERE r.key = c.key AND r.status = 'running'))
                 ORDER BY c.priority DESC, c.run_at, c.id
                 FOR UPDATE SKIP LOCKED
                 LIMIT $4
              ), j AS (
                UPDATE jobs
                   SET status = 'running', attempt = jobs.attempt + 1, worker_id = $5,
                       started_at = $2, updated_at = $2,
                       lease_expires_at = $2::timestamptz + make_interval(secs => $6)
                  FROM picked WHERE jobs.id = picked.id
                RETURNING jobs.*
              ), a AS (
                INSERT INTO job_attempts (job_id, attempt, worker_id, started_at)
                SELECT id, attempt, $5, $2 FROM j
              ) ",
            "j ORDER BY priority DESC, run_at, id",
            request.queue,
            now,
            request.names.as_deref(),
            i64::from(request.max),
            request.worker_id,
            f64::from(request.lease_seconds),
        )
        .fetch_all(&self.pool)
        .await?;
        let jobs = rows
            .into_iter()
            .map(Job::try_from)
            .collect::<std::result::Result<Vec<_>, _>>()?;
        for job in &jobs {
            log_transition(job, JobStatus::Queued, None);
        }
        Ok(jobs)
    }

    async fn heartbeat(&self, id: Uuid, attempt: i32, lease_seconds: i32) -> Result<DateTime<Utc>> {
        let now = self.clock.now();
        let lease = sqlx::query_scalar!(
            r#"UPDATE jobs
                  SET lease_expires_at = $3::timestamptz + make_interval(secs => $4), updated_at = $3
                WHERE id = $1 AND status = 'running' AND attempt = $2
            RETURNING lease_expires_at AS "lease_expires_at!""#,
            id,
            attempt,
            now,
            f64::from(lease_seconds),
        )
        .fetch_optional(&self.pool)
        .await?;
        match lease {
            Some(lease) => Ok(lease),
            None => Err(self
                .explain_miss(id, Action::Heartbeat, Some(attempt))
                .await),
        }
    }

    async fn ack(&self, id: Uuid, attempt: i32, result: Option<Value>) -> Result<Job> {
        let now = self.clock.now();
        let row = job_query!(
            events("$5", "$4"),
            r"WITH j AS (
                UPDATE jobs
                   SET status = 'succeeded', result = $3, finished_at = $4, updated_at = $4,
                       lease_expires_at = NULL
                 WHERE id = $1 AND status = 'running' AND attempt = $2
                RETURNING jobs.*
              ), a AS (
                UPDATE job_attempts SET finished_at = $4, outcome = 'succeeded'
                  FROM j WHERE job_attempts.job_id = j.id AND job_attempts.attempt = $2
              ) ",
            "j",
            id,
            attempt,
            result,
            now,
            Uuid::now_v7(),
        )
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Err(self.explain_miss(id, Action::Ack, Some(attempt)).await);
        };
        let job = Job::try_from(row)?;
        if job.key.is_some() {
            self.wake(&job.queue); // a job waiting behind this key (P3b) may now be claimable
        }
        self.observe_attempt(&job, AttemptOutcome::Succeeded, now);
        log_transition(&job, JobStatus::Running, Some(now));
        Ok(job)
    }

    async fn fail(&self, id: Uuid, attempt: i32, error: Value, retry: bool) -> Result<Job> {
        let now = self.clock.now();
        let jitter = self.jitter();
        for _ in 0..KEY_RACE_RETRIES {
            // `d` decides, as neeko_core::transition::after_failure does: no retry
            // due → dead; retry due → queued, unless another job with this key is
            // already queued (P3a), in which case this one is superseded → cancelled. The delay is
            // neeko_core::backoff_delay_at(backoff, attempt, $6), computed here so the
            // whole transition stays one round trip.
            let outcome = job_query!(
                events("$7", "$5"),
                r"WITH d AS (
                    SELECT jobs.id, b.id AS blocker,
                           ($4::bool AND jobs.attempt < jobs.max_attempts) AS retryable
                      FROM jobs
                      LEFT JOIN LATERAL (
                           SELECT q.id FROM jobs q
                            WHERE q.key = jobs.key AND q.status = 'queued' LIMIT 1) b ON true
                     WHERE jobs.id = $1 AND jobs.status = 'running' AND jobs.attempt = $2
                       FOR UPDATE OF jobs
                  ), j AS (
                    UPDATE jobs
                       SET status = CASE WHEN NOT d.retryable THEN 'dead'
                                         WHEN d.blocker IS NULL THEN 'queued'
                                         ELSE 'cancelled' END,
                           run_at = CASE WHEN d.retryable AND d.blocker IS NULL
                                    THEN $5::timestamptz + make_interval(secs => $6::float8 * least(
                                           jobs.backoff_cap_seconds,
                                           jobs.backoff_base_seconds * power(2, least(jobs.attempt - 1, 30))))
                                    ELSE jobs.run_at END,
                           finished_at = CASE WHEN d.retryable AND d.blocker IS NULL THEN NULL ELSE $5 END,
                           last_error = CASE WHEN d.retryable AND d.blocker IS NOT NULL
                                        THEN $3::jsonb || jsonb_build_object('superseded_by', d.blocker)
                                        ELSE $3 END,
                           lease_expires_at = NULL, updated_at = $5
                      FROM d WHERE jobs.id = d.id
                    RETURNING jobs.*
                  ), a AS (
                    UPDATE job_attempts SET finished_at = $5, outcome = 'failed', error = $3
                      FROM j WHERE job_attempts.job_id = j.id AND job_attempts.attempt = $2
                  ) ",
                "j",
                id,
                attempt,
                error,
                retry,
                now,
                jitter,
                Uuid::now_v7(),
            )
            .fetch_optional(&self.pool)
            .await;
            let row = match outcome {
                Ok(row) => row,
                // A job with the same key was enqueued between `d` and `j`; decide again.
                Err(e) if violates_key_index(&e) => continue,
                Err(e) => return Err(e.into()),
            };
            let Some(row) = row else {
                return Err(self.explain_miss(id, Action::Fail, Some(attempt)).await);
            };
            let job = Job::try_from(row)?;
            if (job.status == JobStatus::Queued && job.run_at <= now) || job.key.is_some() {
                self.wake(&job.queue);
            }
            self.observe_attempt(&job, AttemptOutcome::Failed, now);
            log_transition(&job, JobStatus::Running, Some(now));
            return Ok(job);
        }
        Err(StoreError::Contention(
            "fail: the key's queued job kept changing",
        ))
    }

    async fn cancel(&self, id: Uuid) -> Result<Job> {
        let now = self.clock.now();
        let row = job_query!(
            events("$3", "$2"),
            r"WITH j AS (
                UPDATE jobs SET status = 'cancelled', finished_at = $2, updated_at = $2
                 WHERE id = $1 AND status = 'queued'
                RETURNING jobs.*
              ) ",
            "j",
            id,
            now,
            Uuid::now_v7(),
        )
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Err(self.explain_miss(id, Action::Cancel, None).await);
        };
        let job = Job::try_from(row)?;
        log_transition(&job, JobStatus::Queued, None);
        Ok(job)
    }

    async fn retry(&self, id: Uuid) -> Result<Job> {
        let now = self.clock.now();
        // max_attempts mirrors neeko_core::transition::max_attempts_after_retry.
        let outcome = job_query!(
            r"WITH j AS (
                UPDATE jobs
                   SET status = 'queued', max_attempts = greatest(max_attempts, attempt + 1),
                       run_at = $2, finished_at = NULL, updated_at = $2
                 WHERE id = $1 AND status = 'dead'
                RETURNING jobs.*
              ) ",
            "j",
            id,
            now,
        )
        .fetch_optional(&self.pool)
        .await;
        let row = match outcome {
            Ok(row) => row,
            Err(e) if violates_key_index(&e) => {
                let key = self.get(id).await?.key.unwrap_or_default();
                return Err(Conflict::KeyAlreadyQueued { key }.into());
            }
            Err(e) => return Err(e.into()),
        };
        let Some(row) = row else {
            return Err(self.explain_miss(id, Action::Retry, None).await);
        };
        let job = Job::try_from(row)?;
        self.wake(&job.queue);
        log_transition(&job, JobStatus::Dead, None);
        Ok(job)
    }

    async fn delete(&self, id: Uuid) -> Result<()> {
        let deleted = sqlx::query!(
            "DELETE FROM jobs WHERE id = $1 AND status IN ('succeeded', 'dead', 'cancelled')",
            id
        )
        .execute(&self.pool)
        .await?
        .rows_affected();
        if deleted == 0 {
            return Err(self.explain_miss(id, Action::Delete, None).await);
        }
        tracing::info!(job_id = %id, "job deleted");
        Ok(())
    }

    async fn reap(&self, now: DateTime<Utc>) -> Result<usize> {
        let mut total = 0;
        loop {
            let mut tx = self.pool.begin().await?;
            let locked = sqlx::query_scalar!(
                r#"SELECT pg_try_advisory_xact_lock($1) AS "locked!""#,
                REAPER_LOCK_KEY
            )
            .fetch_one(&mut *tx)
            .await?;
            if !locked {
                return Ok(total); // another replica is reaping
            }
            let expired = sqlx::query!(
                r#"SELECT j.id, j.attempt, j.max_attempts, j.backoff_base_seconds,
                          j.backoff_cap_seconds, j.lease_expires_at AS "lease_expires_at!",
                          b.id AS "blocker?"
                     FROM jobs j
                     LEFT JOIN LATERAL (
                          SELECT q.id FROM jobs q
                           WHERE q.key = j.key AND q.status = 'queued' LIMIT 1) b ON true
                    WHERE j.status = 'running' AND j.lease_expires_at < $1
                    ORDER BY j.lease_expires_at
                    LIMIT $2
                      FOR UPDATE OF j SKIP LOCKED"#,
                now,
                REAP_BATCH,
            )
            .fetch_all(&mut *tx)
            .await?;
            if expired.is_empty() {
                return Ok(total);
            }

            // Decide each job's fate with the domain rules, then apply all of them in
            // one statement.
            let count = expired.len();
            let mut expiries = Expiries::default();
            {
                let mut rng = self.rng.lock().unwrap_or_else(PoisonError::into_inner);
                for row in &expired {
                    let backoff = Backoff {
                        base_seconds: row.backoff_base_seconds,
                        cap_seconds: row.backoff_cap_seconds,
                    };
                    let superseded_by = row.blocker.filter(|_| row.attempt < row.max_attempts);
                    expiries.ids.push(row.id);
                    expiries.statuses.push(
                        after_failure(row.attempt, row.max_attempts, true, row.blocker.is_some())
                            .as_str()
                            .to_owned(),
                    );
                    expiries
                        .run_ats
                        .push(now + backoff_delay(backoff, row.attempt, &mut *rng));
                    expiries
                        .errors
                        .push(lease_expired_error(row.lease_expires_at, superseded_by));
                    expiries.event_ids.push(Uuid::now_v7());
                }
            }
            let rows = Self::apply_expiries(&mut tx, &expiries, now).await?;
            tx.commit().await?;

            for job in rows {
                if job.status == JobStatus::Queued || job.key.is_some() {
                    self.wake(&job.queue);
                }
                self.observe_attempt(&job, AttemptOutcome::LeaseExpired, now);
                tracing::info!(
                    job_id = %job.id, name = %job.name, queue = %job.queue, attempt = job.attempt,
                    from = "running", to = job.status.as_str(),
                    worker_id = job.worker_id.as_deref(), reason = "lease_expired",
                    duration_ms = duration_ms(&job, now),
                    "job transition"
                );
            }
            total += count;
            if i64::try_from(count).unwrap_or(i64::MAX) < REAP_BATCH {
                return Ok(total);
            }
        }
    }

    async fn get(&self, id: Uuid) -> Result<Job> {
        let row = job_query!("", "jobs WHERE id = $1", id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(Job::try_from(row.ok_or(Error::NotFound("job"))?)?)
    }

    async fn attempts(&self, id: Uuid) -> Result<Vec<JobAttempt>> {
        let rows = sqlx::query!(
            "SELECT attempt, worker_id, started_at, finished_at, outcome, error
               FROM job_attempts WHERE job_id = $1 ORDER BY attempt",
            id
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let outcome = row
                    .outcome
                    .as_deref()
                    .map(str::parse::<AttemptOutcome>)
                    .transpose()
                    .map_err(|e| sqlx::Error::Decode(Box::new(e)))?;
                Ok(JobAttempt {
                    attempt: row.attempt,
                    worker_id: row.worker_id,
                    started_at: row.started_at,
                    finished_at: row.finished_at,
                    outcome,
                    error: row.error,
                })
            })
            .collect()
    }

    async fn list(&self, filter: &ListFilter) -> Result<JobPage> {
        // Ids are UUIDv7, so "newest first" is the primary key backwards, and the
        // cursor is a plain id comparison. One extra row tells whether a page follows.
        let rows = job_query!(
            "",
            r"jobs
              WHERE ($1::text IS NULL OR status = $1) AND ($2::text IS NULL OR name = $2)
                AND ($3::text IS NULL OR queue = $3) AND ($4::text IS NULL OR key = $4)
                AND ($5::uuid IS NULL OR id < $5)
              ORDER BY id DESC LIMIT $6",
            filter.status.map(JobStatus::as_str),
            filter.name,
            filter.queue,
            filter.key,
            filter.cursor,
            filter.limit + 1,
        )
        .fetch_all(&self.pool)
        .await?;
        let mut jobs = rows
            .into_iter()
            .map(Job::try_from)
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let page = usize::try_from(filter.limit).unwrap_or(usize::MAX);
        let next_cursor = if jobs.len() > page {
            jobs.truncate(page);
            jobs.last().map(|job| job.id)
        } else {
            None
        };
        Ok(JobPage { jobs, next_cursor })
    }

    async fn stats(&self) -> Result<Vec<QueueStats>> {
        let now = self.clock.now();
        let rows = sqlx::query_as!(
            QueueStats,
            r#"SELECT queue, name,
                      count(*) FILTER (WHERE status = 'queued')  AS "queued!",
                      count(*) FILTER (WHERE status = 'running') AS "running!",
                      count(*) FILTER (WHERE status = 'dead')    AS "dead!",
                      extract(epoch FROM $1::timestamptz
                              - min(run_at) FILTER (WHERE status = 'queued' AND run_at <= $1)
                      )::float8 AS "oldest_queued_age_seconds?"
                 FROM jobs
                WHERE status IN ('queued', 'running', 'dead')
                GROUP BY queue, name
                ORDER BY queue, name"#,
            now
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    fn wakeups(&self) -> broadcast::Receiver<Arc<str>> {
        self.wakeups.subscribe()
    }

    async fn is_ready(&self) -> Result<bool> {
        Ok(crate::schema_is_current(&self.pool).await?)
    }
}

/// One `pg_notify` per queue in the outbox.
async fn flush(
    pool: &PgPool,
    outbox: &Outbox,
    instance: &str,
) -> std::result::Result<(), sqlx::Error> {
    let payloads: Vec<String> = {
        let mut queues = outbox.queues.lock().unwrap_or_else(PoisonError::into_inner);
        queues
            .drain()
            .map(|queue| format!("{instance} {queue}"))
            .collect()
    };
    if payloads.is_empty() {
        return Ok(());
    }
    sqlx::query!(
        "SELECT pg_notify('neeko_queue', payload) FROM unnest($1::text[]) AS payload",
        &payloads
    )
    .execute(pool)
    .await?;
    Ok(())
}

/// `last_error` (and the attempt's `error`) for a lease the reaper expired.
fn lease_expired_error(lease_expires_at: DateTime<Utc>, superseded_by: Option<Uuid>) -> Value {
    let mut error = json!({
        "type": "lease_expired",
        "message": format!(
            "the lease expired at {} without a heartbeat",
            lease_expires_at.to_rfc3339()
        ),
    });
    if let Some(blocker) = superseded_by {
        error["superseded_by"] = json!(blocker);
    }
    error
}

fn violates_key_index(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(db) if db.constraint() == Some(KEY_QUEUED_INDEX))
}

/// Milliseconds the latest attempt ran, for transitions out of `running`.
fn duration_ms(job: &Job, now: DateTime<Utc>) -> Option<i64> {
    job.started_at
        .map(|started| (now - started).max(TimeDelta::zero()).num_milliseconds())
}

/// The one structured event per state change: `job_id`, `name`, `queue`, `attempt`,
/// `from` → `to`, `worker_id`, and `duration_ms` when an attempt just ended (`ended`).
fn log_transition(job: &Job, from: JobStatus, ended: Option<DateTime<Utc>>) {
    tracing::info!(
        job_id = %job.id, name = %job.name, queue = %job.queue, attempt = job.attempt,
        from = from.as_str(), to = job.status.as_str(),
        worker_id = job.worker_id.as_deref(),
        duration_ms = ended.and_then(|now| duration_ms(job, now)),
        "job transition"
    );
}
