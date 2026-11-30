//! Every `JobStore` operation against a real PostgreSQL. Each test gets its own
//! freshly migrated database (`#[sqlx::test]`), and time is a `ManualClock`: no test
//! sleeps to make a lease expire or a backoff elapse.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::TimeDelta;
use neeko_core::{
    backoff_delay_at, AttemptOutcome, ClaimRequest, Clock, Conflict, Error, Job, JobDefaults,
    JobSpec, JobStatus, ListFilter, ManualClock, NewJob,
};
use neeko_store::{JobStore, PgJobStore, StoreError, REAPER_LOCK_KEY};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::json;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use uuid::Uuid;

const SEED: u64 = 7;

fn store(pool: PgPool) -> (Arc<ManualClock>, PgJobStore) {
    let clock = Arc::new(ManualClock::starting_now());
    let store = PgJobStore::new(pool, clock.clone()).with_jitter_seed(SEED);
    (clock, store)
}

/// A validated job from the JSON a producer would send.
fn job(clock: &ManualClock, spec: serde_json::Value) -> NewJob {
    serde_json::from_value::<JobSpec>(spec)
        .expect("spec parses")
        .validate(&JobDefaults::default(), clock.now())
        .expect("spec is valid")
}

fn claim_of(worker: &str, max: i32) -> ClaimRequest {
    ClaimRequest::new("default".into(), worker.into(), None, 60, max).unwrap()
}

async fn claim_one(store: &PgJobStore, worker: &str) -> Job {
    let mut jobs = store.claim(&claim_of(worker, 1)).await.unwrap();
    assert_eq!(jobs.len(), 1, "expected exactly one claimable job");
    jobs.remove(0)
}

fn conflict(result: Result<impl std::fmt::Debug, StoreError>) -> Conflict {
    match result {
        Err(StoreError::Job(Error::Conflict(conflict))) => conflict,
        other => panic!("expected a conflict, got {other:?}"),
    }
}

fn is_not_found(result: &Result<impl std::fmt::Debug, StoreError>) -> bool {
    matches!(result, Err(StoreError::Job(Error::NotFound(_))))
}

async fn count_jobs(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM jobs")
        .fetch_one(pool)
        .await
        .unwrap()
}

// ---------------------------------------------------------------- enqueue

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn enqueue_stores_a_queued_job(pool: PgPool) {
    let (clock, store) = store(pool);
    let (job, created) = store
        .enqueue(job(
            &clock,
            json!({"name": "send_email", "payload": {"to": "a@example.com"}, "priority": 3}),
        ))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(job.id.get_version_num(), 7, "ids are UUIDv7");
    assert_eq!(job.status, JobStatus::Queued);
    assert_eq!((job.attempt, job.max_attempts, job.priority), (0, 5, 3));
    assert_eq!(
        (job.backoff.base_seconds, job.backoff.cap_seconds),
        (5, 600)
    );
    assert_eq!(job.run_at, clock.now());
    assert_eq!(job.created_at, clock.now());
    assert_eq!(job.updated_at, clock.now());
    assert!(job.started_at.is_none() && job.finished_at.is_none());
    assert!(job.lease_expires_at.is_none() && job.worker_id.is_none());
    let payload: serde_json::Value = serde_json::from_str(job.payload.get()).unwrap();
    assert_eq!(payload, json!({"to": "a@example.com"}));

    let fetched = store.get(job.id).await.unwrap();
    assert_eq!(fetched.id, job.id);
    assert_eq!(fetched.name, "send_email");
    assert_eq!(store.attempts(job.id).await.unwrap(), []);
    assert!(is_not_found(&store.get(Uuid::now_v7()).await));
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn enqueue_debounces_by_key_while_queued(pool: PgPool) {
    let (clock, store) = store(pool.clone());
    let spec = json!({"name": "sync", "key": "user:1", "payload": {"v": 1}});
    let (first, created) = store.enqueue(job(&clock, spec.clone())).await.unwrap();
    assert!(created);

    let again = json!({"name": "sync", "key": "user:1", "payload": {"v": 2}});
    let (second, created) = store.enqueue(job(&clock, again.clone())).await.unwrap();
    assert!(!created, "a queued job holds the key");
    assert_eq!(second.id, first.id);
    assert_eq!(
        second.payload.get(),
        first.payload.get(),
        "the existing job is returned"
    );
    assert_eq!(count_jobs(&pool).await, 1);

    // other keys and unkeyed jobs are unaffected
    let other = json!({"name": "sync", "key": "user:2"});
    assert!(store.enqueue(job(&clock, other)).await.unwrap().1);
    for _ in 0..2 {
        assert!(
            store
                .enqueue(job(&clock, json!({"name": "sync"})))
                .await
                .unwrap()
                .1
        );
    }

    // a running job does not block a new one from being queued (guarantee 3)
    let running = store
        .claim(&ClaimRequest::new("default".into(), "w".into(), None, 60, 10).unwrap())
        .await
        .unwrap();
    assert!(running.iter().any(|j| j.id == first.id));
    let (third, created) = store.enqueue(job(&clock, again)).await.unwrap();
    assert!(created);
    assert_ne!(third.id, first.id);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn fifty_concurrent_enqueues_of_one_key_make_one_row(
    options: PgPoolOptions,
    connect: PgConnectOptions,
) {
    let pool = options
        .max_connections(20)
        .connect_with(connect)
        .await
        .unwrap();
    let (clock, store) = store(pool.clone());
    let store = Arc::new(store);

    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..50 {
        let store = Arc::clone(&store);
        let new = job(
            &clock,
            json!({"name": "sync", "key": "hot", "payload": {"i": i}}),
        );
        tasks.spawn(async move { store.enqueue(new).await.unwrap() });
    }
    let results = tasks.join_all().await;

    assert_eq!(results.iter().filter(|(_, created)| *created).count(), 1);
    let ids: HashSet<Uuid> = results.iter().map(|(job, _)| job.id).collect();
    assert_eq!(ids.len(), 1, "every caller got the same job");
    assert_eq!(count_jobs(&pool).await, 1);
}

// ---------------------------------------------------------------- claim

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn claim_starts_an_attempt(pool: PgPool) {
    let (clock, store) = store(pool);
    let (queued, _) = store
        .enqueue(job(&clock, json!({"name": "a"})))
        .await
        .unwrap();
    clock.advance(TimeDelta::seconds(3));

    let claimed = claim_one(&store, "worker-1").await;
    assert_eq!(claimed.id, queued.id);
    assert_eq!(claimed.status, JobStatus::Running);
    assert_eq!(claimed.attempt, 1);
    assert_eq!(claimed.worker_id.as_deref(), Some("worker-1"));
    assert_eq!(claimed.started_at, Some(clock.now()));
    assert_eq!(
        claimed.lease_expires_at,
        Some(clock.now() + TimeDelta::seconds(60))
    );
    assert_eq!(claimed.updated_at, clock.now());

    let attempts = store.attempts(queued.id).await.unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].attempt, 1);
    assert_eq!(attempts[0].worker_id, "worker-1");
    assert_eq!(attempts[0].started_at, clock.now());
    assert!(attempts[0].finished_at.is_none() && attempts[0].outcome.is_none());

    assert!(store
        .claim(&claim_of("worker-2", 1))
        .await
        .unwrap()
        .is_empty());
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn claim_order_is_priority_then_run_at_then_id(pool: PgPool) {
    let (clock, store) = store(pool);
    let now = clock.now();
    let earlier = (now - TimeDelta::seconds(30)).to_rfc3339();
    let mut expected = Vec::new();
    // enqueue in an order unrelated to the claim order
    let (low, _) = store
        .enqueue(job(&clock, json!({"name": "low", "priority": -1})))
        .await
        .unwrap();
    let (first_same, _) = store
        .enqueue(job(&clock, json!({"name": "same-1"})))
        .await
        .unwrap();
    let (second_same, _) = store
        .enqueue(job(&clock, json!({"name": "same-2"})))
        .await
        .unwrap();
    let (old, _) = store
        .enqueue(job(&clock, json!({"name": "old", "run_at": earlier})))
        .await
        .unwrap();
    let (high, _) = store
        .enqueue(job(&clock, json!({"name": "high", "priority": 9})))
        .await
        .unwrap();
    expected.extend([high.id, old.id, first_same.id, second_same.id, low.id]);

    let batch = store.claim(&claim_of("w", 100)).await.unwrap();
    assert_eq!(batch.iter().map(|j| j.id).collect::<Vec<_>>(), expected);
    // the returned batch agrees with the domain's ordering function
    let mut sorted = batch.clone();
    sorted.sort_by(neeko_core::transition::claim_order);
    assert_eq!(
        sorted.iter().map(|j| j.id).collect::<Vec<_>>(),
        batch.iter().map(|j| j.id).collect::<Vec<_>>()
    );
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn claim_respects_run_at_names_queue_and_max(pool: PgPool) {
    let (clock, store) = store(pool);
    let later = (clock.now() + TimeDelta::seconds(10)).to_rfc3339();
    let (future, _) = store
        .enqueue(job(&clock, json!({"name": "a", "run_at": later})))
        .await
        .unwrap();
    assert!(
        store.claim(&claim_of("w", 10)).await.unwrap().is_empty(),
        "not due yet"
    );
    clock.advance(TimeDelta::seconds(10));
    assert_eq!(
        claim_one(&store, "w").await.id,
        future.id,
        "due exactly at run_at"
    );

    // names
    let (a, _) = store
        .enqueue(job(&clock, json!({"name": "a"})))
        .await
        .unwrap();
    let (b, _) = store
        .enqueue(job(&clock, json!({"name": "b"})))
        .await
        .unwrap();
    let (c, _) = store
        .enqueue(job(&clock, json!({"name": "c"})))
        .await
        .unwrap();
    let only = |names: &[&str]| {
        ClaimRequest::new(
            "default".into(),
            "w".into(),
            Some(names.iter().map(|n| (*n).to_owned()).collect()),
            60,
            10,
        )
        .unwrap()
    };
    assert!(store.claim(&only(&["zzz"])).await.unwrap().is_empty());
    let got = store.claim(&only(&["c", "b"])).await.unwrap();
    assert_eq!(got.iter().map(|j| j.id).collect::<Vec<_>>(), [b.id, c.id]);

    // queue
    let (other, _) = store
        .enqueue(job(&clock, json!({"name": "a", "queue": "other"})))
        .await
        .unwrap();
    assert_eq!(
        claim_one(&store, "w").await.id,
        a.id,
        "only the default queue"
    );
    let from_other = ClaimRequest::new("other".into(), "w".into(), None, 60, 10).unwrap();
    assert_eq!(store.claim(&from_other).await.unwrap()[0].id, other.id);

    // max
    for _ in 0..5 {
        store
            .enqueue(job(&clock, json!({"name": "a"})))
            .await
            .unwrap();
    }
    assert_eq!(store.claim(&claim_of("w", 3)).await.unwrap().len(), 3);
    assert_eq!(store.claim(&claim_of("w", 3)).await.unwrap().len(), 2);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn a_key_runs_one_job_at_a_time(pool: PgPool) {
    let (clock, store) = store(pool);
    let spec = json!({"name": "sync", "key": "user:1"});
    let (first, _) = store.enqueue(job(&clock, spec.clone())).await.unwrap();
    let running = claim_one(&store, "worker-1").await;
    assert_eq!(running.id, first.id);

    // queued behind the running one
    let (second, created) = store.enqueue(job(&clock, spec)).await.unwrap();
    assert!(created);
    // an unkeyed job in the same queue is still claimable; the keyed one is skipped
    let (free, _) = store
        .enqueue(job(&clock, json!({"name": "free"})))
        .await
        .unwrap();
    let got = store.claim(&claim_of("worker-2", 10)).await.unwrap();
    assert_eq!(got.iter().map(|j| j.id).collect::<Vec<_>>(), [free.id]);
    assert!(store
        .claim(&claim_of("worker-2", 10))
        .await
        .unwrap()
        .is_empty());

    // …until the first acks
    store.ack(first.id, 1, None).await.unwrap();
    assert_eq!(claim_one(&store, "worker-2").await.id, second.id);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn concurrent_claims_never_share_a_job(options: PgPoolOptions, connect: PgConnectOptions) {
    let pool = options
        .max_connections(16)
        .connect_with(connect)
        .await
        .unwrap();
    let (clock, store) = store(pool);
    let store = Arc::new(store);
    for _ in 0..200 {
        store
            .enqueue(job(&clock, json!({"name": "a"})))
            .await
            .unwrap();
    }
    let mut tasks = tokio::task::JoinSet::new();
    for worker in 0..16 {
        let store = Arc::clone(&store);
        tasks.spawn(async move {
            let mut mine = Vec::new();
            loop {
                let batch = store
                    .claim(&claim_of(&format!("w{worker}"), 7))
                    .await
                    .unwrap();
                if batch.is_empty() {
                    return mine;
                }
                mine.extend(batch.into_iter().map(|j| j.id));
            }
        });
    }
    let claimed: Vec<Uuid> = tasks.join_all().await.into_iter().flatten().collect();
    assert_eq!(claimed.len(), 200, "every job claimed exactly once");
    assert_eq!(claimed.iter().collect::<HashSet<_>>().len(), 200);
}

// ---------------------------------------------------------------- heartbeat / ack / fail

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn heartbeat_extends_the_live_lease_only(pool: PgPool) {
    let (clock, store) = store(pool);
    let (queued, _) = store
        .enqueue(job(&clock, json!({"name": "a"})))
        .await
        .unwrap();
    assert!(
        matches!(
            conflict(store.heartbeat(queued.id, 1, 60).await),
            Conflict::StaleAttempt { .. }
        ),
        "not running yet"
    );
    let job = claim_one(&store, "w").await;

    clock.advance(TimeDelta::seconds(45));
    let lease = store.heartbeat(job.id, 1, 120).await.unwrap();
    assert_eq!(lease, clock.now() + TimeDelta::seconds(120));
    assert_eq!(
        store.get(job.id).await.unwrap().lease_expires_at,
        Some(lease)
    );

    // an expired lease that the reaper has not collected yet can still be rescued
    clock.advance(TimeDelta::seconds(500));
    assert!(store.heartbeat(job.id, 1, 60).await.is_ok());

    assert_eq!(
        conflict(store.heartbeat(job.id, 2, 60).await),
        Conflict::StaleAttempt {
            attempt: 2,
            current: 1,
            status: JobStatus::Running
        }
    );
    assert!(is_not_found(&store.heartbeat(Uuid::now_v7(), 1, 60).await));
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn ack_succeeds_the_job_and_closes_the_attempt(pool: PgPool) {
    let (clock, store) = store(pool);
    store
        .enqueue(job(&clock, json!({"name": "a"})))
        .await
        .unwrap();
    let job = claim_one(&store, "w").await;
    clock.advance(TimeDelta::seconds(2));

    let done = store
        .ack(job.id, 1, Some(json!({"rows": 12})))
        .await
        .unwrap();
    assert_eq!(done.status, JobStatus::Succeeded);
    assert_eq!(done.result, Some(json!({"rows": 12})));
    assert_eq!(done.finished_at, Some(clock.now()));
    assert!(done.lease_expires_at.is_none());
    assert_eq!(
        done.worker_id.as_deref(),
        Some("w"),
        "who ran it stays on record"
    );

    let attempts = store.attempts(job.id).await.unwrap();
    assert_eq!(attempts[0].outcome, Some(AttemptOutcome::Succeeded));
    assert_eq!(attempts[0].finished_at, Some(clock.now()));
    assert!(attempts[0].error.is_none());

    // a second ack, a heartbeat or a fail for the finished attempt is stale
    assert_eq!(
        conflict(store.ack(job.id, 1, None).await),
        Conflict::StaleAttempt {
            attempt: 1,
            current: 1,
            status: JobStatus::Succeeded
        }
    );
    assert!(matches!(
        conflict(store.heartbeat(job.id, 1, 60).await),
        Conflict::StaleAttempt { .. }
    ));
    assert!(matches!(
        conflict(store.fail(job.id, 1, json!({}), true).await),
        Conflict::StaleAttempt { .. }
    ));
    assert!(is_not_found(&store.ack(Uuid::now_v7(), 1, None).await));
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn fail_requeues_with_the_domain_backoff(pool: PgPool) {
    let (clock, store) = store(pool);
    store
        .enqueue(job(
            &clock,
            json!({"name": "a", "max_attempts": 4, "backoff": {"base_seconds": 10, "cap_seconds": 25}}),
        ))
        .await
        .unwrap();
    // The store draws its jitter fractions from StdRng(SEED); replay them here.
    let mut rng = StdRng::seed_from_u64(SEED);
    let error = json!({"type": "ValueError", "message": "boom"});

    for attempt in 1..=3 {
        let job = claim_one(&store, "w").await;
        assert_eq!(job.attempt, attempt);
        clock.advance(TimeDelta::seconds(1));
        let failed = store
            .fail(job.id, attempt, error.clone(), true)
            .await
            .unwrap();

        assert_eq!(failed.status, JobStatus::Queued);
        assert_eq!(failed.last_error, Some(error.clone()));
        assert!(failed.lease_expires_at.is_none() && failed.finished_at.is_none());
        let expected = backoff_delay_at(job.backoff, attempt, rng.gen::<f64>());
        let actual = failed.run_at - clock.now();
        assert!(
            (actual - expected).abs() <= TimeDelta::microseconds(2),
            "attempt {attempt}: SQL backoff {actual} != domain backoff {expected}"
        );
        // ceilings: 10 s, 20 s, then capped at 25 s
        assert!(actual < TimeDelta::seconds([10, 20, 25][usize::try_from(attempt).unwrap() - 1]));

        let attempts = store.attempts(job.id).await.unwrap();
        let last = attempts.last().unwrap();
        assert_eq!(last.outcome, Some(AttemptOutcome::Failed));
        assert_eq!(last.error, Some(error.clone()));
        assert_eq!(last.finished_at, Some(clock.now()));

        // not claimable until the backoff has elapsed
        if actual > TimeDelta::zero() {
            clock.set(failed.run_at - TimeDelta::microseconds(1));
            assert!(store.claim(&claim_of("w", 1)).await.unwrap().is_empty());
        }
        clock.set(failed.run_at);
    }

    // the fourth attempt is the last one
    let job = claim_one(&store, "w").await;
    let dead = store.fail(job.id, 4, error.clone(), true).await.unwrap();
    assert_eq!(dead.status, JobStatus::Dead);
    assert_eq!(dead.finished_at, Some(clock.now()));
    assert_eq!(store.attempts(job.id).await.unwrap().len(), 4);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn fail_without_retry_goes_straight_to_dead(pool: PgPool) {
    let (clock, store) = store(pool);
    store
        .enqueue(job(&clock, json!({"name": "a"})))
        .await
        .unwrap();
    let job = claim_one(&store, "w").await;
    let dead = store
        .fail(
            job.id,
            1,
            json!({"type": "Discard", "message": "no"}),
            false,
        )
        .await
        .unwrap();
    assert_eq!(dead.status, JobStatus::Dead);
    assert_eq!((dead.attempt, dead.max_attempts), (1, 5));
    assert!(matches!(
        conflict(store.fail(job.id, 2, json!({}), true).await),
        Conflict::StaleAttempt {
            attempt: 2,
            current: 1,
            status: JobStatus::Dead
        }
    ));
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn a_retry_is_superseded_when_its_key_is_already_queued(pool: PgPool) {
    let (clock, store) = store(pool);
    let spec = json!({"name": "sync", "key": "user:1"});
    store.enqueue(job(&clock, spec.clone())).await.unwrap();
    let running = claim_one(&store, "w").await;
    let (queued, _) = store.enqueue(job(&clock, spec.clone())).await.unwrap();

    // Re-queueing `running` would put two queued jobs under one key (P3a). The
    // queued job will do the work, so the failed one is superseded: it ends
    // cancelled — not dead, which would report a failure nobody has to act on.
    let failed = store
        .fail(running.id, 1, json!({"type": "E", "message": "m"}), true)
        .await
        .unwrap();
    assert_eq!(failed.status, JobStatus::Cancelled);
    assert_eq!(failed.finished_at, Some(clock.now()));
    assert_eq!(
        failed.last_error,
        Some(json!({"type": "E", "message": "m", "superseded_by": queued.id}))
    );
    let attempts = store.attempts(running.id).await.unwrap();
    assert_eq!(
        attempts[0].outcome,
        Some(AttemptOutcome::Failed),
        "the attempt did fail"
    );
    let stats = store.stats().await.unwrap();
    assert_eq!((stats[0].queued, stats[0].dead), (1, 0), "no dead letter");
    // the job that superseded it runs as usual
    assert_eq!(claim_one(&store, "w").await.id, queued.id);

    // When no retry was due anyway, a queued job with the key changes nothing: the
    // failure is final and the job is a dead letter.
    let (behind, _) = store.enqueue(job(&clock, spec)).await.unwrap();
    let discarded = store
        .fail(queued.id, 1, json!({"type": "E", "message": "m"}), false)
        .await
        .unwrap();
    assert_eq!(discarded.status, JobStatus::Dead);
    assert_eq!(
        discarded.last_error,
        Some(json!({"type": "E", "message": "m"}))
    );
    // …and an operator cannot re-queue that dead letter while its key is taken
    assert_eq!(
        conflict(store.retry(queued.id).await),
        Conflict::KeyAlreadyQueued {
            key: "user:1".into()
        }
    );
    // once the queued job has moved on, the retry is allowed
    assert_eq!(claim_one(&store, "w").await.id, behind.id);
    assert_eq!(
        store.retry(queued.id).await.unwrap().status,
        JobStatus::Queued
    );
}

// ---------------------------------------------------------------- cancel / retry / delete

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn cancel_only_from_queued(pool: PgPool) {
    let (clock, store) = store(pool);
    let (job_a, _) = store
        .enqueue(job(&clock, json!({"name": "a"})))
        .await
        .unwrap();
    clock.advance(TimeDelta::seconds(1));
    let cancelled = store.cancel(job_a.id).await.unwrap();
    assert_eq!(cancelled.status, JobStatus::Cancelled);
    assert_eq!(cancelled.finished_at, Some(clock.now()));
    assert!(store.claim(&claim_of("w", 1)).await.unwrap().is_empty());
    assert_eq!(
        conflict(store.cancel(job_a.id).await),
        Conflict::IllegalTransition {
            action: neeko_core::Action::Cancel,
            status: JobStatus::Cancelled
        }
    );

    store
        .enqueue(job(&clock, json!({"name": "b"})))
        .await
        .unwrap();
    let running = claim_one(&store, "w").await;
    assert!(matches!(
        conflict(store.cancel(running.id).await),
        Conflict::IllegalTransition {
            status: JobStatus::Running,
            ..
        }
    ));
    assert!(is_not_found(&store.cancel(Uuid::now_v7()).await));
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn retry_requeues_a_dead_job_with_room_for_one_attempt(pool: PgPool) {
    let (clock, store) = store(pool);
    let (queued, _) = store
        .enqueue(job(&clock, json!({"name": "a", "max_attempts": 1})))
        .await
        .unwrap();
    assert!(matches!(
        conflict(store.retry(queued.id).await),
        Conflict::IllegalTransition {
            status: JobStatus::Queued,
            ..
        }
    ));
    let job = claim_one(&store, "w").await;
    let error = json!({"type": "E", "message": "m"});
    assert_eq!(
        store
            .fail(job.id, 1, error.clone(), true)
            .await
            .unwrap()
            .status,
        JobStatus::Dead
    );

    clock.advance(TimeDelta::seconds(3600));
    let retried = store.retry(job.id).await.unwrap();
    assert_eq!(retried.status, JobStatus::Queued);
    assert_eq!((retried.attempt, retried.max_attempts), (1, 2));
    assert_eq!(retried.run_at, clock.now());
    assert!(retried.finished_at.is_none());
    assert_eq!(
        retried.last_error,
        Some(error),
        "the error stays until the next outcome"
    );

    let again = claim_one(&store, "w2").await;
    assert_eq!((again.id, again.attempt), (job.id, 2));
    assert_eq!(
        store.ack(job.id, 2, None).await.unwrap().status,
        JobStatus::Succeeded
    );
    let outcomes: Vec<_> = store
        .attempts(job.id)
        .await
        .unwrap()
        .into_iter()
        .map(|a| a.outcome.unwrap())
        .collect();
    assert_eq!(
        outcomes,
        [AttemptOutcome::Failed, AttemptOutcome::Succeeded]
    );
    assert!(is_not_found(&store.retry(Uuid::now_v7()).await));
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn delete_only_terminal_jobs(pool: PgPool) {
    let (clock, store) = store(pool.clone());
    let (queued, _) = store
        .enqueue(job(&clock, json!({"name": "a"})))
        .await
        .unwrap();
    assert!(matches!(
        conflict(store.delete(queued.id).await),
        Conflict::IllegalTransition {
            status: JobStatus::Queued,
            ..
        }
    ));
    let running = claim_one(&store, "w").await;
    assert!(matches!(
        conflict(store.delete(running.id).await),
        Conflict::IllegalTransition {
            status: JobStatus::Running,
            ..
        }
    ));
    store.ack(running.id, 1, None).await.unwrap();
    store.delete(running.id).await.unwrap();
    assert!(is_not_found(&store.get(running.id).await));
    assert!(is_not_found(&store.delete(running.id).await));
    let attempts: i64 = sqlx::query_scalar("SELECT count(*) FROM job_attempts")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(attempts, 0, "attempt rows go with the job");
}

// ---------------------------------------------------------------- reap

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn reap_returns_expired_leases_to_the_queue(pool: PgPool) {
    let (clock, store) = store(pool);
    store
        .enqueue(job(&clock, json!({"name": "a", "max_attempts": 2})))
        .await
        .unwrap();
    store
        .enqueue(job(&clock, json!({"name": "b"})))
        .await
        .unwrap();
    let crashed = claim_one(&store, "crashed").await; // 60 s lease
    let healthy = claim_one(&store, "healthy").await;

    clock.advance(TimeDelta::seconds(60));
    assert_eq!(
        store.reap(clock.now()).await.unwrap(),
        0,
        "a lease ending now is still held"
    );

    clock.advance(TimeDelta::seconds(1));
    store.heartbeat(healthy.id, 1, 60).await.unwrap();
    assert_eq!(store.reap(clock.now()).await.unwrap(), 1);
    assert_eq!(store.reap(clock.now()).await.unwrap(), 0, "idempotent");

    let requeued = store.get(crashed.id).await.unwrap();
    assert_eq!(requeued.status, JobStatus::Queued);
    assert_eq!(requeued.attempt, 1, "the lost attempt counts");
    assert!(requeued.lease_expires_at.is_none());
    let delay = requeued.run_at - clock.now();
    assert!(
        delay >= TimeDelta::zero() && delay < TimeDelta::seconds(5),
        "backoff of attempt 1"
    );
    let error = requeued.last_error.unwrap();
    assert_eq!(error["type"], "lease_expired");
    let attempts = store.attempts(crashed.id).await.unwrap();
    assert_eq!(attempts[0].outcome, Some(AttemptOutcome::LeaseExpired));
    assert_eq!(attempts[0].finished_at, Some(clock.now()));
    assert_eq!(attempts[0].error.as_ref().unwrap()["type"], "lease_expired");
    assert_eq!(
        store.get(healthy.id).await.unwrap().status,
        JobStatus::Running
    );

    // the crashed worker comes back: its attempt is no longer live
    assert!(matches!(
        conflict(store.ack(crashed.id, 1, None).await),
        Conflict::StaleAttempt {
            attempt: 1,
            current: 1,
            status: JobStatus::Queued
        }
    ));

    // second (last) attempt also expires → dead
    clock.set(requeued.run_at);
    let names = Some(vec!["a".to_owned()]);
    let second = store
        .claim(&ClaimRequest::new("default".into(), "w2".into(), names, 5, 1).unwrap())
        .await
        .unwrap()
        .remove(0);
    assert_eq!((second.id, second.attempt), (crashed.id, 2));
    assert!(matches!(
        conflict(store.ack(crashed.id, 1, None).await),
        Conflict::StaleAttempt {
            attempt: 1,
            current: 2,
            status: JobStatus::Running
        }
    ));
    clock.advance(TimeDelta::seconds(6));
    assert_eq!(store.reap(clock.now()).await.unwrap(), 1);
    let dead = store.get(crashed.id).await.unwrap();
    assert_eq!(dead.status, JobStatus::Dead);
    assert_eq!(dead.finished_at, Some(clock.now()));
    let outcomes: Vec<_> = store
        .attempts(crashed.id)
        .await
        .unwrap()
        .into_iter()
        .map(|a| a.outcome)
        .collect();
    assert_eq!(outcomes, [Some(AttemptOutcome::LeaseExpired); 2]);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn reap_handles_many_jobs_and_a_superseded_key(pool: PgPool) {
    let (clock, store) = store(pool);
    for _ in 0..30 {
        store
            .enqueue(job(&clock, json!({"name": "a"})))
            .await
            .unwrap();
    }
    let keyed = json!({"name": "k", "key": "user:1"});
    let (first, _) = store.enqueue(job(&clock, keyed.clone())).await.unwrap();
    assert_eq!(store.claim(&claim_of("w", 100)).await.unwrap().len(), 31);
    let (waiting, _) = store.enqueue(job(&clock, keyed)).await.unwrap();

    clock.advance(TimeDelta::seconds(61));
    assert_eq!(store.reap(clock.now()).await.unwrap(), 31);

    let superseded = store.get(first.id).await.unwrap();
    assert_eq!(
        superseded.status,
        JobStatus::Cancelled,
        "its key is already queued: superseded, not dead"
    );
    assert_eq!(
        superseded.last_error.unwrap()["superseded_by"],
        json!(waiting.id)
    );
    let stats = store.stats().await.unwrap();
    let a = stats.iter().find(|s| s.name == "a").unwrap();
    assert_eq!((a.queued, a.running, a.dead), (30, 0, 0));
    // jitter: thirty jobs with the same ceiling do not come back at the same instant
    let page = store
        .list(&ListFilter {
            name: Some("a".into()),
            limit: 100,
            ..ListFilter::default()
        })
        .await
        .unwrap();
    let run_ats: HashSet<_> = page.jobs.iter().map(|j| j.run_at).collect();
    assert!(
        run_ats.len() > 25,
        "only {} distinct run_at values",
        run_ats.len()
    );
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn reap_backs_off_while_another_replica_holds_the_lock(pool: PgPool) {
    let (clock, store) = store(pool.clone());
    store
        .enqueue(job(&clock, json!({"name": "a"})))
        .await
        .unwrap();
    claim_one(&store, "w").await;
    clock.advance(TimeDelta::seconds(61));

    let mut other_replica = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(REAPER_LOCK_KEY)
        .execute(&mut *other_replica)
        .await
        .unwrap();
    assert_eq!(store.reap(clock.now()).await.unwrap(), 0);
    other_replica.rollback().await.unwrap();
    assert_eq!(store.reap(clock.now()).await.unwrap(), 1);
}

// ---------------------------------------------------------------- list / stats

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn list_filters_and_pages_newest_first(pool: PgPool) {
    let (clock, store) = store(pool);
    let mut ids = Vec::new();
    for i in 0..7 {
        let queue = if i % 2 == 0 { "default" } else { "other" };
        let spec = json!({"name": format!("n{}", i % 3), "queue": queue, "key": format!("k{i}")});
        ids.push(store.enqueue(job(&clock, spec)).await.unwrap().0.id);
    }
    ids.reverse(); // newest first
    let all = ListFilter {
        limit: 100,
        ..ListFilter::default()
    };

    let page = store.list(&all).await.unwrap();
    assert_eq!(page.jobs.iter().map(|j| j.id).collect::<Vec<_>>(), ids);
    assert!(page.next_cursor.is_none());

    // paging: 3 + 3 + 1
    let mut seen = Vec::new();
    let mut cursor = None;
    let mut pages = 0;
    loop {
        let page = store
            .list(&ListFilter {
                limit: 3,
                cursor,
                ..all.clone()
            })
            .await
            .unwrap();
        seen.extend(page.jobs.iter().map(|j| j.id));
        pages += 1;
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!((pages, &seen), (3, &ids));
    // a page that ends exactly on the last row has no next page
    let exact = store
        .list(&ListFilter {
            limit: 7,
            ..all.clone()
        })
        .await
        .unwrap();
    assert!(exact.next_cursor.is_none());

    let by = |filter: ListFilter| {
        let store = &store;
        async move { store.list(&filter).await.unwrap().jobs.len() }
    };
    assert_eq!(
        by(ListFilter {
            queue: Some("other".into()),
            ..all.clone()
        })
        .await,
        3
    );
    assert_eq!(
        by(ListFilter {
            name: Some("n0".into()),
            ..all.clone()
        })
        .await,
        3
    );
    assert_eq!(
        by(ListFilter {
            key: Some("k4".into()),
            ..all.clone()
        })
        .await,
        1
    );
    assert_eq!(
        by(ListFilter {
            name: Some("n0".into()),
            queue: Some("other".into()),
            ..all.clone()
        })
        .await,
        1
    );
    store.claim(&claim_of("w", 2)).await.unwrap();
    assert_eq!(
        by(ListFilter {
            status: Some(JobStatus::Running),
            ..all.clone()
        })
        .await,
        2
    );
    assert_eq!(
        by(ListFilter {
            status: Some(JobStatus::Queued),
            ..all.clone()
        })
        .await,
        5
    );
    assert_eq!(
        by(ListFilter {
            status: Some(JobStatus::Dead),
            ..all
        })
        .await,
        0
    );
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn stats_count_per_queue_and_name(pool: PgPool) {
    let (clock, store) = store(pool);
    assert_eq!(store.stats().await.unwrap(), []);
    let later = (clock.now() + TimeDelta::seconds(3600)).to_rfc3339();
    for _ in 0..3 {
        store
            .enqueue(job(&clock, json!({"name": "a"})))
            .await
            .unwrap();
    }
    store
        .enqueue(job(&clock, json!({"name": "a", "run_at": later})))
        .await
        .unwrap();
    store
        .enqueue(job(
            &clock,
            json!({"name": "b", "queue": "other", "run_at": later}),
        ))
        .await
        .unwrap();
    clock.advance(TimeDelta::seconds(10));
    store
        .enqueue(job(&clock, json!({"name": "a"})))
        .await
        .unwrap();

    let first = claim_one(&store, "w").await;
    store
        .fail(first.id, 1, json!({"type": "E", "message": "m"}), false)
        .await
        .unwrap();
    let second = claim_one(&store, "w").await;
    store.ack(second.id, 1, None).await.unwrap(); // succeeded jobs are not counted
    claim_one(&store, "w").await;
    clock.advance(TimeDelta::milliseconds(2500));

    let stats = store.stats().await.unwrap();
    assert_eq!(stats.len(), 2);
    let (a, b) = (&stats[0], &stats[1]);
    assert_eq!((a.queue.as_str(), a.name.as_str()), ("default", "a"));
    assert_eq!((a.queued, a.running, a.dead), (2, 1, 1));
    // the only due queued job was enqueued 2.5 s ago; the one for later is not "old"
    assert_eq!(a.oldest_queued_age_seconds, Some(2.5));
    assert_eq!((b.queue.as_str(), b.name.as_str()), ("other", "b"));
    assert_eq!((b.queued, b.running, b.dead), (1, 0, 0));
    assert_eq!(b.oldest_queued_age_seconds, None, "nothing due");
}

// ---------------------------------------------------------------- notifications

/// Two stores on one database stand for two server replicas: every transition
/// happens on `store`, every wake-up is observed on `replica`, so each one crossed
/// PostgreSQL's LISTEN/NOTIFY.
#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn transitions_that_make_work_claimable_wake_other_replicas(pool: PgPool) {
    let (clock, store) = store(pool.clone());
    store.start_listener().await.unwrap();
    let replica = PgJobStore::new(pool, clock.clone());
    replica.start_listener().await.unwrap();
    let replica = &replica;
    let mut wakeups = replica.wakeups();
    let mut next = async || {
        tokio::time::timeout(Duration::from_secs(5), wakeups.recv())
            .await
            .expect("a notification within 5 s")
            .unwrap()
    };
    let quiet = async || {
        let mut wakeups = replica.wakeups();
        let silence = tokio::time::timeout(Duration::from_millis(300), wakeups.recv()).await;
        assert!(silence.is_err(), "unexpected notification {silence:?}");
    };

    // enqueue (due now)
    let long_name = "q".repeat(100); // longer than a PostgreSQL channel name could be
    store
        .enqueue(job(&clock, json!({"name": "a", "queue": long_name})))
        .await
        .unwrap();
    assert_eq!(&*next().await, long_name.as_str());

    // enqueue for later: nothing to wake for
    let later = (clock.now() + TimeDelta::seconds(60)).to_rfc3339();
    store
        .enqueue(job(&clock, json!({"name": "a", "run_at": later})))
        .await
        .unwrap();
    // a deduplicated enqueue creates nothing
    let keyed = json!({"name": "k", "key": "k1", "queue": "keyed"});
    store.enqueue(job(&clock, keyed.clone())).await.unwrap();
    assert_eq!(&*next().await, "keyed");
    store.enqueue(job(&clock, keyed.clone())).await.unwrap();
    quiet().await;

    // ack of a keyed job: a job waiting behind the key may now be claimable
    let keyed_claim = ClaimRequest::new("keyed".into(), "w".into(), None, 60, 1).unwrap();
    let running = store.claim(&keyed_claim).await.unwrap().remove(0);
    store.ack(running.id, 1, None).await.unwrap();
    assert_eq!(&*next().await, "keyed");

    // fail → dead needs no wake-up for an unkeyed job; retry from dead does
    store
        .enqueue(job(&clock, json!({"name": "a", "queue": "plain"})))
        .await
        .unwrap();
    assert_eq!(&*next().await, "plain");
    let plain_claim = ClaimRequest::new("plain".into(), "w".into(), None, 60, 1).unwrap();
    let running = store.claim(&plain_claim).await.unwrap().remove(0);
    store
        .fail(running.id, 1, json!({"type": "E", "message": "m"}), false)
        .await
        .unwrap();
    quiet().await;
    store.retry(running.id).await.unwrap();
    assert_eq!(&*next().await, "plain");

    // reap → queued
    store.claim(&plain_claim).await.unwrap();
    clock.advance(TimeDelta::seconds(61));
    assert_eq!(store.reap(clock.now()).await.unwrap(), 1);
    assert_eq!(&*next().await, "plain");
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn local_waiters_are_woken_once_and_bursts_are_coalesced(pool: PgPool) {
    let (clock, store) = store(pool.clone());
    store.start_listener().await.unwrap();
    let replica = PgJobStore::new(pool, clock.clone());
    replica.start_listener().await.unwrap();
    let (mut local, mut remote) = (store.wakeups(), replica.wakeups());

    for _ in 0..20 {
        store
            .enqueue(job(&clock, json!({"name": "a"})))
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let drain = |rx: &mut tokio::sync::broadcast::Receiver<Arc<str>>| {
        let mut count = 0;
        while rx.try_recv().is_ok() {
            count += 1;
        }
        count
    };
    // In this process: one wake-up per enqueue, immediately, and no echo of our own
    // notifications coming back through PostgreSQL.
    assert_eq!(drain(&mut local), 20);
    // Across replicas: the burst travels as a few coalesced notifications.
    let remote = drain(&mut remote);
    assert!(
        (1..20).contains(&remote),
        "{remote} notifications for 20 enqueues"
    );
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn a_short_lived_process_can_flush_its_wakeups(pool: PgPool) {
    let (clock, server) = store(pool.clone());
    server.start_listener().await.unwrap();
    let mut wakeups = server.wakeups();
    // the CLI: a store without a listener or notifier task
    let cli = PgJobStore::new(pool, clock.clone());
    cli.enqueue(job(&clock, json!({"name": "a", "queue": "ops"})))
        .await
        .unwrap();
    cli.flush_wakeups().await.unwrap();
    let queue = tokio::time::timeout(Duration::from_secs(5), wakeups.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&*queue, "ops");
}

// ---------------------------------------------------------------- tokens and retention

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn tokens_are_stored_by_hash_and_can_be_revoked(pool: PgPool) {
    use neeko_core::token::{generate_token, hash_token, Role};
    use neeko_store::TokenStore;

    let (clock, store) = store(pool.clone());
    let secret = generate_token();
    let created = store
        .create_token("ci", Role::Worker, &hash_token(&secret))
        .await
        .unwrap();
    assert_eq!((created.name.as_str(), created.role), ("ci", Role::Worker));
    assert_eq!(
        (created.created_at, created.last_used_at, created.revoked_at),
        (clock.now(), None, None)
    );
    let admin = store
        .create_token("ops", Role::Admin, &hash_token(&generate_token()))
        .await
        .unwrap();

    // nothing in the table lets anyone recover the token
    let row: (Vec<u8>, String) =
        sqlx::query_as("SELECT token_hash, name || role FROM api_tokens WHERE id = $1")
            .bind(created.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row.0, hash_token(&secret));
    assert!(!row.0.windows(8).any(|w| w == &secret.as_bytes()[..8]));

    // authenticating records the use
    clock.advance(TimeDelta::seconds(90));
    assert_eq!(
        store.authenticate(&hash_token(&secret)).await.unwrap(),
        Some((created.id, Role::Worker))
    );
    assert_eq!(
        store
            .authenticate(&hash_token("not a token"))
            .await
            .unwrap(),
        None
    );
    let listed = store.list_tokens().await.unwrap();
    assert_eq!(
        listed.iter().map(|t| t.id).collect::<Vec<_>>(),
        [created.id, admin.id]
    );
    assert_eq!(listed[0].last_used_at, Some(clock.now()));
    assert_eq!(listed[1].last_used_at, None);

    // revoked: no longer authenticates; revoking again keeps the first time
    let revoked = store.revoke_token(created.id).await.unwrap();
    assert_eq!(revoked.revoked_at, Some(clock.now()));
    assert_eq!(
        store.authenticate(&hash_token(&secret)).await.unwrap(),
        None
    );
    clock.advance(TimeDelta::seconds(5));
    assert_eq!(
        store.revoke_token(created.id).await.unwrap().revoked_at,
        revoked.revoked_at
    );
    assert!(is_not_found(&store.revoke_token(Uuid::now_v7()).await));
    // the same token cannot be registered twice
    assert!(store
        .create_token("again", Role::Admin, &hash_token(&secret))
        .await
        .is_err());
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn retention_removes_old_finished_jobs_and_keeps_dead_ones(pool: PgPool) {
    use neeko_store::{ListenerStore, Purged};

    let (clock, store) = store(pool.clone());
    let spec = serde_json::from_value::<neeko_core::SubscriptionSpec>(json!({
        "events": ["job.succeeded", "job.dead"], "url": "http://receiver.test/hook", "secret": "0123456789abcdef"
    }))
    .unwrap()
    .validate()
    .unwrap();
    let subscription = store
        .create_subscription(Uuid::now_v7(), &spec, b"sealed")
        .await
        .unwrap();
    let error = json!({"type": "E", "message": "m"});

    // Day 0: one of each terminal status, with their attempt rows and deliveries.
    let mut finish = Vec::new();
    for outcome in ["succeeded", "dead", "cancelled"] {
        let (queued, _) = store
            .enqueue(job(&clock, json!({"name": outcome})))
            .await
            .unwrap();
        match outcome {
            "cancelled" => drop(store.cancel(queued.id).await.unwrap()),
            "succeeded" => {
                claim_one(&store, "w").await;
                store.ack(queued.id, 1, None).await.unwrap();
            }
            _ => {
                claim_one(&store, "w").await;
                store
                    .fail(queued.id, 1, error.clone(), false)
                    .await
                    .unwrap();
            }
        }
        finish.push(queued.id);
    }
    // both deliveries were sent; one was accepted, the other was refused
    for due in store.lease_due_deliveries(clock.now(), 10).await.unwrap() {
        let delivered = due.delivery.event == "job.succeeded";
        let outcome = store
            .record_delivery(&due, delivered, json!({"status": 200}))
            .await
            .unwrap();
        assert!(outcome.is_some());
    }
    // Day 20: more of the same, plus a job still waiting.
    clock.advance(TimeDelta::days(20));
    let (recent, _) = store
        .enqueue(job(&clock, json!({"name": "recent"})))
        .await
        .unwrap();
    claim_one(&store, "w").await;
    store.ack(recent.id, 1, None).await.unwrap();
    let (waiting, _) = store
        .enqueue(job(&clock, json!({"name": "waiting"})))
        .await
        .unwrap();

    // Day 40, keeping 30 days: a dry run counts without deleting…
    clock.advance(TimeDelta::days(20));
    let cutoff = clock.now() - TimeDelta::days(30);
    assert_eq!(
        store.purge_finished(cutoff, true).await.unwrap(),
        Purged {
            jobs: 2,
            deliveries: 1
        }
    );
    assert_eq!(count_jobs(&pool).await, 5);
    // …the real run deletes the old succeeded and cancelled jobs, and only those.
    assert_eq!(
        store.purge_finished(cutoff, false).await.unwrap(),
        Purged {
            jobs: 2,
            deliveries: 1
        }
    );
    assert!(is_not_found(&store.get(finish[0]).await) && is_not_found(&store.get(finish[2]).await));
    assert_eq!(
        store.get(finish[1]).await.unwrap().status,
        JobStatus::Dead,
        "dead letters are kept"
    );
    assert_eq!(
        store.get(recent.id).await.unwrap().status,
        JobStatus::Succeeded,
        "too recent"
    );
    assert_eq!(
        store.get(waiting.id).await.unwrap().status,
        JobStatus::Queued
    );
    let attempts: i64 = sqlx::query_scalar("SELECT count(*) FROM job_attempts")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(attempts, 2, "attempt rows go with their jobs");
    // deliveries: the delivered one is gone; what was never accepted remains
    let left = store
        .list_deliveries(subscription.id, None, 10)
        .await
        .unwrap();
    let mut statuses: Vec<_> = left.iter().map(|d| d.status.as_str()).collect();
    statuses.sort_unstable();
    assert_eq!(statuses, ["failed", "pending"]);
    // nothing more to do
    assert_eq!(
        store.purge_finished(cutoff, false).await.unwrap(),
        Purged::default()
    );
}
