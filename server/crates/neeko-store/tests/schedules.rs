//! Schedules against a real PostgreSQL: storage, the scheduler tick and its
//! catch-up policy, pause/resume, run-now. Time is a `ManualClock`.

use std::sync::Arc;

use chrono::{DateTime, TimeDelta, Utc};
use neeko_core::{
    ClaimRequest, Clock, Conflict, Error, JobDefaults, JobStatus, ListFilter, ManualClock,
    NewSchedule, Schedule, ScheduleSpec,
};
use neeko_store::{JobStore, PgJobStore, ScheduleStore, StoreError, SCHEDULER_LOCK_KEY};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

fn utc(text: &str) -> DateTime<Utc> {
    text.parse().unwrap()
}

/// A store whose clock stands at 10:02 on 1 March 2026 (UTC).
fn store(pool: PgPool) -> (Arc<ManualClock>, PgJobStore) {
    let clock = Arc::new(ManualClock::new(utc("2026-03-01T10:02:00Z")));
    let store = PgJobStore::new(pool, clock.clone());
    (clock, store)
}

fn spec(clock: &ManualClock, spec: serde_json::Value) -> NewSchedule {
    serde_json::from_value::<ScheduleSpec>(spec)
        .expect("spec parses")
        .validate(&JobDefaults::default(), clock.now())
        .expect("spec is valid")
}

/// Every five minutes, UTC.
async fn every_five(
    store: &PgJobStore,
    clock: &ManualClock,
    name: &str,
    skip_missed: bool,
) -> Schedule {
    let new = spec(
        clock,
        json!({"name": name, "cron": "*/5 * * * *", "timezone": "UTC", "skip_missed": skip_missed,
               "job": {"name": "sweep", "payload": {"scope": name}}}),
    );
    store.create_schedule(new).await.unwrap()
}

async fn jobs(store: &PgJobStore) -> Vec<neeko_core::Job> {
    let all = ListFilter {
        limit: 1000,
        ..ListFilter::default()
    };
    let mut jobs = store.list(&all).await.unwrap().jobs;
    jobs.reverse(); // oldest first
    jobs
}

/// Claim and ack everything that is queued, so no key is held any more.
async fn drain(store: &PgJobStore) {
    let claim = ClaimRequest::new("default".into(), "w".into(), None, 60, 100).unwrap();
    for job in store.claim(&claim).await.unwrap() {
        store.ack(job.id, job.attempt, None).await.unwrap();
    }
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn schedules_are_stored_listed_and_deleted(pool: PgPool) {
    let (clock, store) = store(pool);
    let nightly = store
        .create_schedule(spec(
            &clock,
            json!({"name": "nightly-report", "cron": "0 3 * * *", "timezone": "Europe/Berlin",
                   "job": {"name": "build_report", "queue": "reports", "priority": 3}}),
        ))
        .await
        .unwrap();
    assert_eq!(nightly.id.get_version_num(), 7);
    assert_eq!(
        (nightly.cron.as_str(), nightly.timezone.as_str()),
        ("0 3 * * *", "Europe/Berlin")
    );
    assert_eq!(
        nightly.next_run_at,
        utc("2026-03-02T02:00:00Z"),
        "03:00 CET, stored in UTC"
    );
    assert!(nightly.enabled && !nightly.skip_missed && nightly.last_enqueued_at.is_none());
    assert_eq!(
        (nightly.job.name.as_str(), nightly.job.queue.as_str()),
        ("build_report", "reports")
    );
    assert_eq!((nightly.job.priority, nightly.job.max_attempts), (3, 5));
    assert_eq!(nightly.created_at, clock.now());

    let sweep = every_five(&store, &clock, "a-sweep", false).await;
    let fetched = store.get_schedule(nightly.id).await.unwrap();
    assert_eq!(
        (fetched.id, fetched.next_run_at),
        (nightly.id, nightly.next_run_at)
    );
    let names: Vec<_> = store
        .list_schedules()
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert_eq!(names, ["a-sweep", "nightly-report"], "by name");

    // names are unique
    let again = spec(
        &clock,
        json!({"name": "a-sweep", "cron": "@daily", "timezone": "UTC", "job": {"name": "x"}}),
    );
    assert!(matches!(
        store.create_schedule(again).await,
        Err(StoreError::Job(Error::Conflict(Conflict::NameTaken { name }))) if name == "a-sweep"
    ));

    store.delete_schedule(sweep.id).await.unwrap();
    for missing in [sweep.id, Uuid::now_v7()] {
        assert!(matches!(
            store.get_schedule(missing).await,
            Err(StoreError::Job(Error::NotFound("schedule")))
        ));
        assert!(matches!(
            store.delete_schedule(missing).await,
            Err(StoreError::Job(Error::NotFound("schedule")))
        ));
        assert!(matches!(
            store.run_schedule_now(missing).await,
            Err(StoreError::Job(Error::NotFound("schedule")))
        ));
        assert!(matches!(
            store.set_schedule_enabled(missing, false).await,
            Err(StoreError::Job(Error::NotFound("schedule")))
        ));
    }
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn a_tick_enqueues_what_is_due_and_moves_the_schedule_on(pool: PgPool) {
    let (clock, store) = store(pool);
    let schedule = every_five(&store, &clock, "sweep", false).await;
    assert_eq!(schedule.next_run_at, utc("2026-03-01T10:05:00Z"));

    clock.set(utc("2026-03-01T10:04:59Z"));
    assert_eq!(
        store.run_due_schedules(clock.now()).await.unwrap(),
        0,
        "not due yet"
    );
    assert!(jobs(&store).await.is_empty());

    clock.set(utc("2026-03-01T10:05:03Z")); // the tick that notices, three seconds late
    assert_eq!(store.run_due_schedules(clock.now()).await.unwrap(), 1);
    let enqueued = jobs(&store).await;
    assert_eq!(enqueued.len(), 1);
    let job = &enqueued[0];
    assert_eq!(
        (job.name.as_str(), job.queue.as_str(), job.status),
        ("sweep", "default", JobStatus::Queued)
    );
    assert_eq!(
        job.key.as_deref(),
        Some("schedule:sweep"),
        "the default key"
    );
    assert_eq!(job.payload.get(), r#"{"scope": "sweep"}"#);
    assert_eq!(job.run_at, clock.now());

    let after = store.get_schedule(schedule.id).await.unwrap();
    assert_eq!(after.next_run_at, utc("2026-03-01T10:10:00Z"));
    assert_eq!(after.last_enqueued_at, Some(clock.now()));

    assert_eq!(
        store.run_due_schedules(clock.now()).await.unwrap(),
        0,
        "a tick is idempotent"
    );
    assert_eq!(jobs(&store).await.len(), 1);

    // an explicit key in the template is used as it is
    let keyed = spec(
        &clock,
        json!({"name": "keyed", "cron": "*/5 * * * *", "timezone": "UTC", "job": {"name": "x", "key": "my-key"}}),
    );
    store.create_schedule(keyed).await.unwrap();
    clock.set(utc("2026-03-01T10:10:00Z"));
    drain(&store).await;
    assert_eq!(
        store.run_due_schedules(clock.now()).await.unwrap(),
        2,
        "due exactly at the fire time"
    );
    let mut keys: Vec<_> = jobs(&store)
        .await
        .into_iter()
        .filter_map(|j| j.key)
        .collect();
    keys.sort();
    assert_eq!(keys, ["my-key", "schedule:sweep", "schedule:sweep"]);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn after_an_outage_one_run_is_caught_up_not_twelve(pool: PgPool) {
    let (clock, store) = store(pool);
    let catch_up = every_five(&store, &clock, "catch-up", false).await;
    let skip = every_five(&store, &clock, "skip", true).await;

    // The server is down from 10:02 to 11:03: twelve fire times pass for each schedule.
    clock.set(utc("2026-03-01T11:03:20Z"));
    assert_eq!(store.run_due_schedules(clock.now()).await.unwrap(), 1);
    let enqueued = jobs(&store).await;
    assert_eq!(enqueued.len(), 1, "one run, not twelve");
    assert_eq!(enqueued[0].key.as_deref(), Some("schedule:catch-up"));
    assert_eq!(
        enqueued[0].run_at,
        clock.now(),
        "the caught-up run is due now"
    );

    // Both schedules are past everything they missed, in one step.
    let catch_up = store.get_schedule(catch_up.id).await.unwrap();
    let skipped = store.get_schedule(skip.id).await.unwrap();
    assert_eq!(catch_up.next_run_at, utc("2026-03-01T11:05:00Z"));
    assert_eq!(skipped.next_run_at, utc("2026-03-01T11:05:00Z"));
    assert_eq!(catch_up.last_enqueued_at, Some(clock.now()));
    assert_eq!(
        skipped.last_enqueued_at, None,
        "skip_missed enqueued nothing"
    );

    // Back to normal: the next fire time is noticed on time and both run.
    drain(&store).await;
    clock.set(utc("2026-03-01T11:05:04Z"));
    assert_eq!(store.run_due_schedules(clock.now()).await.unwrap(), 2);

    // skip_missed allows the delay of a slow tick: up to a minute is not "missed"…
    drain(&store).await;
    clock.set(utc("2026-03-01T11:11:00Z"));
    assert_eq!(
        store.run_due_schedules(clock.now()).await.unwrap(),
        2,
        "60 s late: still on time"
    );
    // …one second more is.
    drain(&store).await;
    clock.set(utc("2026-03-01T11:16:01Z"));
    assert_eq!(
        store.run_due_schedules(clock.now()).await.unwrap(),
        1,
        "61 s late: skipped"
    );
    assert_eq!(jobs(&store).await.len(), 6);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn the_schedule_key_keeps_a_slow_job_from_piling_up(pool: PgPool) {
    let (clock, store) = store(pool);
    let schedule = every_five(&store, &clock, "sweep", false).await;

    clock.set(utc("2026-03-01T10:05:00Z"));
    assert_eq!(store.run_due_schedules(clock.now()).await.unwrap(), 1);
    let first = jobs(&store).await.remove(0);

    // Nobody has claimed it by the next fire time: that tick's enqueue is
    // deduplicated against the job that is still queued.
    clock.set(utc("2026-03-01T10:10:00Z"));
    assert_eq!(store.run_due_schedules(clock.now()).await.unwrap(), 0);
    assert_eq!(jobs(&store).await.len(), 1);
    let after = store.get_schedule(schedule.id).await.unwrap();
    assert_eq!(
        after.next_run_at,
        utc("2026-03-01T10:15:00Z"),
        "the cadence moves on regardless"
    );
    assert_eq!(
        after.last_enqueued_at,
        Some(utc("2026-03-01T10:05:00Z")),
        "nothing new was enqueued"
    );

    // While the first job is *running*, the next tick queues one more behind it — and
    // only one, however many ticks pass (and it will not start until the first ends).
    let claim = ClaimRequest::new("default".into(), "w".into(), None, 3600, 10).unwrap();
    assert_eq!(store.claim(&claim).await.unwrap()[0].id, first.id);
    for minute in ["10:15", "10:20", "10:25"] {
        clock.set(utc(&format!("2026-03-01T{minute}:00Z")));
        store.run_due_schedules(clock.now()).await.unwrap();
    }
    let all = jobs(&store).await;
    assert_eq!(
        all.iter().map(|j| j.status).collect::<Vec<_>>(),
        [JobStatus::Running, JobStatus::Queued]
    );
    assert!(
        store.claim(&claim).await.unwrap().is_empty(),
        "one at a time per key"
    );
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn pause_and_resume(pool: PgPool) {
    let (clock, store) = store(pool);
    let schedule = every_five(&store, &clock, "sweep", false).await;

    let paused = store
        .set_schedule_enabled(schedule.id, false)
        .await
        .unwrap();
    assert!(!paused.enabled);
    assert_eq!(paused.next_run_at, schedule.next_run_at);
    clock.set(utc("2026-03-01T12:00:00Z"));
    assert_eq!(
        store.run_due_schedules(clock.now()).await.unwrap(),
        0,
        "a paused schedule does not fire"
    );
    assert!(jobs(&store).await.is_empty());
    // pausing twice is fine
    assert!(
        !store
            .set_schedule_enabled(schedule.id, false)
            .await
            .unwrap()
            .enabled
    );

    // Resuming starts from now: the two hours it was paused are not caught up.
    clock.set(utc("2026-03-01T12:01:30Z"));
    let resumed = store.set_schedule_enabled(schedule.id, true).await.unwrap();
    assert!(resumed.enabled);
    assert_eq!(resumed.next_run_at, utc("2026-03-01T12:05:00Z"));
    assert_eq!(store.run_due_schedules(clock.now()).await.unwrap(), 0);
    clock.set(utc("2026-03-01T12:05:00Z"));
    assert_eq!(store.run_due_schedules(clock.now()).await.unwrap(), 1);
    // resuming a schedule that is already running does not move it
    let again = store.set_schedule_enabled(schedule.id, true).await.unwrap();
    assert_eq!(again.next_run_at, utc("2026-03-01T12:10:00Z"));
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn run_now_enqueues_without_moving_the_cadence(pool: PgPool) {
    let (clock, store) = store(pool);
    let schedule = every_five(&store, &clock, "sweep", false).await;

    clock.set(utc("2026-03-01T10:03:00Z"));
    let (job, created) = store.run_schedule_now(schedule.id).await.unwrap();
    assert!(created);
    assert_eq!(
        (job.key.as_deref(), job.run_at),
        (Some("schedule:sweep"), clock.now())
    );
    let after = store.get_schedule(schedule.id).await.unwrap();
    assert_eq!(
        after.next_run_at, schedule.next_run_at,
        "the cadence is untouched"
    );
    assert_eq!(after.last_enqueued_at, Some(clock.now()));

    // while that job is queued, another run-now returns it
    clock.advance(TimeDelta::seconds(5));
    let (same, created) = store.run_schedule_now(schedule.id).await.unwrap();
    assert!(!created);
    assert_eq!(same.id, job.id);
    assert_eq!(
        store
            .get_schedule(schedule.id)
            .await
            .unwrap()
            .last_enqueued_at,
        Some(utc("2026-03-01T10:03:00Z"))
    );

    // a paused schedule can still be run by hand
    drain(&store).await;
    store
        .set_schedule_enabled(schedule.id, false)
        .await
        .unwrap();
    assert!(store.run_schedule_now(schedule.id).await.unwrap().1);
    assert!(!store.get_schedule(schedule.id).await.unwrap().enabled);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn only_one_replica_ticks_at_a_time(pool: PgPool) {
    let (clock, store) = store(pool.clone());
    every_five(&store, &clock, "sweep", false).await;
    clock.set(utc("2026-03-01T10:05:00Z"));

    let mut other_replica = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(SCHEDULER_LOCK_KEY)
        .execute(&mut *other_replica)
        .await
        .unwrap();
    assert_eq!(store.run_due_schedules(clock.now()).await.unwrap(), 0);
    assert!(jobs(&store).await.is_empty());
    other_replica.rollback().await.unwrap();
    assert_eq!(store.run_due_schedules(clock.now()).await.unwrap(), 1);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn a_schedule_follows_its_time_zone_through_a_dst_change(pool: PgPool) {
    let (clock, store) = store(pool);
    clock.set(utc("2026-03-28T12:00:00Z"));
    let new = spec(
        &clock,
        json!({"name": "morning", "cron": "30 7 * * *", "timezone": "Europe/Berlin", "job": {"name": "digest"}}),
    );
    let schedule = store.create_schedule(new).await.unwrap();
    assert_eq!(
        schedule.next_run_at,
        utc("2026-03-29T05:30:00Z"),
        "07:30 CEST on the day the clocks change"
    );
    clock.set(utc("2026-03-29T05:30:00Z"));
    assert_eq!(store.run_due_schedules(clock.now()).await.unwrap(), 1);
    assert_eq!(
        store.get_schedule(schedule.id).await.unwrap().next_run_at,
        utc("2026-03-30T05:30:00Z")
    );
}
