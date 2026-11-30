//! Listeners against a real PostgreSQL: events are written with the transition that
//! caused them, and the deliverer's side of the store (lease, record, redeliver).

use std::sync::Arc;

use chrono::{DateTime, TimeDelta, Utc};
use neeko_core::{
    ClaimRequest, Clock, Conflict, Delivery, DeliveryStatus, Error, Job, JobDefaults, JobSpec,
    JobStatus, ManualClock, NewJob, Subscription, SubscriptionSpec,
};
use neeko_store::{
    JobStore, ListenerStore, PgJobStore, StoreError, DELIVERER_LOCK_KEY,
    DELIVERY_LEASE_MARGIN_SECONDS,
};
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

fn store(pool: PgPool) -> (Arc<ManualClock>, PgJobStore) {
    let clock = Arc::new(ManualClock::new("2026-01-01T00:00:00Z".parse().unwrap()));
    let store = PgJobStore::new(pool, clock.clone()).with_jitter_seed(1);
    (clock, store)
}

fn job(clock: &ManualClock, spec: Value) -> NewJob {
    serde_json::from_value::<JobSpec>(spec)
        .unwrap()
        .validate(&JobDefaults::default(), clock.now())
        .unwrap()
}

const ALL_EVENTS: [&str; 4] = ["job.succeeded", "job.failed", "job.dead", "job.cancelled"];

async fn subscribe(store: &PgJobStore, spec: Value) -> Subscription {
    let mut spec = spec;
    spec["url"] = json!("http://receiver.test/hook");
    spec["secret"] = json!("0123456789abcdef");
    let new = serde_json::from_value::<SubscriptionSpec>(spec)
        .unwrap()
        .validate()
        .unwrap();
    store
        .create_subscription(Uuid::now_v7(), &new, b"sealed-secret")
        .await
        .unwrap()
}

async fn subscribe_to_everything(store: &PgJobStore) -> Subscription {
    subscribe(store, json!({"events": ALL_EVENTS})).await
}

async fn claim(store: &PgJobStore) -> Job {
    let request = ClaimRequest::new("default".into(), "worker-1".into(), None, 60, 1).unwrap();
    store.claim(&request).await.unwrap().remove(0)
}

/// A subscription's deliveries, in order of occurrence.
async fn deliveries(store: &PgJobStore, subscription: &Subscription) -> Vec<Delivery> {
    let mut all = store
        .list_deliveries(subscription.id, None, 1000)
        .await
        .unwrap();
    all.reverse();
    all
}

fn ts(value: &Value) -> DateTime<Utc> {
    value
        .as_str()
        .unwrap_or_else(|| panic!("not a timestamp: {value}"))
        .parse()
        .unwrap()
}

// ---------------------------------------------------------------- events

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn each_transition_that_ends_an_attempt_or_a_job_is_an_event(pool: PgPool) {
    let (clock, store) = store(pool);
    let subscription = subscribe_to_everything(&store).await;
    let error = json!({"type": "E", "message": "m"});

    // enqueue and claim are not events
    let (queued, _) = store
        .enqueue(job(&clock, json!({"name": "send_email", "key": "email:1", "payload": {"to": "a"}, "max_attempts": 2})))
        .await
        .unwrap();
    let running = claim(&store).await;
    assert_eq!(deliveries(&store, &subscription).await, []);

    // fail with a retry scheduled → job.failed
    clock.advance(TimeDelta::seconds(2));
    let failed = store
        .fail(running.id, 1, error.clone(), true)
        .await
        .unwrap();
    // second attempt fails for good → job.dead
    clock.set(failed.run_at);
    claim(&store).await;
    clock.advance(TimeDelta::seconds(1));
    let dead = store
        .fail(running.id, 2, error.clone(), true)
        .await
        .unwrap();
    assert_eq!(dead.status, JobStatus::Dead);
    // an operator retry is not an event; the ack that follows → job.succeeded
    store.retry(running.id).await.unwrap();
    claim(&store).await;
    clock.advance(TimeDelta::seconds(1));
    store
        .ack(running.id, 3, Some(json!({"ok": true})))
        .await
        .unwrap();
    // cancel → job.cancelled
    let (to_cancel, _) = store
        .enqueue(job(&clock, json!({"name": "send_email"})))
        .await
        .unwrap();
    store.cancel(to_cancel.id).await.unwrap();
    // an expired lease is a failed attempt too → job.failed
    let (to_expire, _) = store
        .enqueue(job(&clock, json!({"name": "resize"})))
        .await
        .unwrap();
    claim(&store).await;
    clock.advance(TimeDelta::seconds(61));
    assert_eq!(store.reap(clock.now()).await.unwrap(), 1);

    let events = deliveries(&store, &subscription).await;
    let summary: Vec<(&str, Uuid)> = events
        .iter()
        .map(|d| (d.event.as_str(), d.job_id))
        .collect();
    assert_eq!(
        summary,
        [
            ("job.failed", queued.id),
            ("job.dead", queued.id),
            ("job.succeeded", queued.id),
            ("job.cancelled", to_cancel.id),
            ("job.failed", to_expire.id),
        ],
        "in order of occurrence"
    );
    for delivery in &events {
        assert_eq!(delivery.status, DeliveryStatus::Pending);
        assert_eq!((delivery.attempt, &delivery.last_response), (0, &None));
        assert_eq!(delivery.next_attempt_at, delivery.created_at, "due at once");
        assert_eq!(delivery.event_id.get_version_num(), 7);
        let body = &delivery.payload;
        assert_eq!(body["id"], json!(delivery.event_id));
        assert_eq!(body["type"], delivery.event.as_str());
        assert_eq!(ts(&body["occurred_at"]), delivery.created_at);
        assert!(
            body["occurred_at"].as_str().unwrap().ends_with('Z'),
            "{}",
            body["occurred_at"]
        );
        let mut keys: Vec<&str> = body
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, ["id", "job", "occurred_at", "retry", "type"]);
        let mut job_keys: Vec<&str> = body["job"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        job_keys.sort_unstable();
        assert_eq!(
            job_keys,
            [
                "attempt",
                "finished_at",
                "id",
                "key",
                "last_error",
                "max_attempts",
                "name",
                "payload",
                "queue",
                "result",
                "started_at",
                "status",
                "worker_id"
            ]
        );
    }

    // job.failed: a retry is scheduled, and the event says when
    let failed_event = &events[0].payload;
    assert_eq!(
        failed_event["retry"],
        json!({"will_retry": true, "next_run_at": failed_event["retry"]["next_run_at"]})
    );
    assert_eq!(ts(&failed_event["retry"]["next_run_at"]), failed.run_at);
    assert_eq!(failed_event["job"]["status"], "queued");
    assert_eq!(
        (
            &failed_event["job"]["attempt"],
            &failed_event["job"]["max_attempts"]
        ),
        (&json!(1), &json!(2))
    );
    assert_eq!(failed_event["job"]["last_error"], error);
    assert_eq!(failed_event["job"]["key"], "email:1");
    assert_eq!(failed_event["job"]["payload"], json!({"to": "a"}));
    assert_eq!(failed_event["job"]["worker_id"], "worker-1");
    assert!(failed_event["job"]["finished_at"].is_null());
    // job.dead and the rest: no retry
    assert_eq!(events[1].payload["retry"], json!({"will_retry": false}));
    assert_eq!(events[1].payload["job"]["status"], "dead");
    assert_eq!(
        ts(&events[1].payload["job"]["finished_at"]),
        dead.finished_at.unwrap()
    );
    // job.succeeded carries the small result
    assert_eq!(events[2].payload["job"]["result"], json!({"ok": true}));
    assert_eq!(
        (
            &events[2].payload["job"]["status"],
            &events[2].payload["job"]["attempt"]
        ),
        (&json!("succeeded"), &json!(3))
    );
    assert_eq!(events[2].payload["retry"], json!({"will_retry": false}));
    // job.cancelled: never started
    assert_eq!(events[3].payload["job"]["status"], "cancelled");
    assert!(
        events[3].payload["job"]["started_at"].is_null()
            && events[3].payload["job"]["worker_id"].is_null()
    );
    // lease expiry
    assert_eq!(
        events[4].payload["job"]["last_error"]["type"],
        "lease_expired"
    );
    assert_eq!(events[4].payload["retry"]["will_retry"], true);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn subscriptions_filter_by_event_and_job_name(pool: PgPool) {
    let (clock, store) = store(pool);
    let everything = subscribe_to_everything(&store).await;
    let only_dead = subscribe(&store, json!({"events": ["job.dead"]})).await;
    let only_emails = subscribe(
        &store,
        json!({"events": ALL_EVENTS, "names": ["send_email", "send_sms"]}),
    )
    .await;
    let disabled = subscribe(&store, json!({"events": ALL_EVENTS, "enabled": false})).await;

    for (name, succeed) in [("send_email", true), ("resize", true), ("resize", false)] {
        store
            .enqueue(job(&clock, json!({"name": name})))
            .await
            .unwrap();
        let running = claim(&store).await;
        if succeed {
            store.ack(running.id, 1, None).await.unwrap();
        } else {
            store
                .fail(running.id, 1, json!({"type": "E", "message": "m"}), false)
                .await
                .unwrap();
        }
    }

    let events = |all: Vec<Delivery>| -> Vec<(String, String)> {
        all.into_iter()
            .map(|d| {
                (
                    d.event,
                    d.payload["job"]["name"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };
    let pair = |event: &str, name: &str| (event.to_owned(), name.to_owned());
    assert_eq!(
        events(deliveries(&store, &everything).await),
        [
            pair("job.succeeded", "send_email"),
            pair("job.succeeded", "resize"),
            pair("job.dead", "resize")
        ]
    );
    assert_eq!(
        events(deliveries(&store, &only_dead).await),
        [pair("job.dead", "resize")]
    );
    assert_eq!(
        events(deliveries(&store, &only_emails).await),
        [pair("job.succeeded", "send_email")]
    );
    assert!(
        deliveries(&store, &disabled).await.is_empty(),
        "a paused subscription records nothing"
    );

    // Pausing a subscription that has deliveries waiting: they stay where they are,
    // nothing is sent, and events that happen meanwhile are not recorded for it.
    let paused = store
        .set_subscription_enabled(only_emails.id, false)
        .await
        .unwrap();
    assert!(!paused.enabled);
    store
        .enqueue(job(&clock, json!({"name": "send_email"})))
        .await
        .unwrap();
    let running = claim(&store).await;
    store.ack(running.id, 1, None).await.unwrap();
    let waiting = deliveries(&store, &only_emails).await;
    assert_eq!(
        waiting.len(),
        1,
        "the event during the pause was not recorded"
    );
    assert_eq!(
        deliveries(&store, &everything).await.len(),
        4,
        "other subscribers got it"
    );
    let leased = store.lease_due_deliveries(clock.now(), 10).await.unwrap();
    assert!(
        leased
            .iter()
            .all(|d| d.delivery.subscription_id != only_emails.id),
        "nothing is sent while paused"
    );
    // Resumed: what was waiting goes out, and new events are recorded again.
    assert!(
        store
            .set_subscription_enabled(only_emails.id, true)
            .await
            .unwrap()
            .enabled
    );
    let leased = store.lease_due_deliveries(clock.now(), 10).await.unwrap();
    assert_eq!(
        leased.iter().map(|d| d.delivery.id).collect::<Vec<_>>(),
        [waiting[0].id]
    );
    store
        .enqueue(job(&clock, json!({"name": "send_email"})))
        .await
        .unwrap();
    let running = claim(&store).await;
    store.ack(running.id, 1, None).await.unwrap();
    assert_eq!(deliveries(&store, &only_emails).await.len(), 2);
    // both calls are idempotent; an unknown id is not found
    assert!(
        store
            .set_subscription_enabled(only_emails.id, true)
            .await
            .unwrap()
            .enabled
    );
    assert!(matches!(
        store.set_subscription_enabled(Uuid::now_v7(), false).await,
        Err(StoreError::Job(Error::NotFound("subscription")))
    ));

    // one event, several subscribers: the same event id, a delivery id each
    let for_everything = deliveries(&store, &everything).await;
    let for_dead = deliveries(&store, &only_dead).await;
    assert_eq!(for_everything[2].event_id, for_dead[0].event_id);
    assert_eq!(for_everything[2].payload, for_dead[0].payload);
    assert_ne!(for_everything[2].id, for_dead[0].id);
}

/// "Fail the transaction, see neither": the event is part of the transition's own
/// statement, so when the event cannot be written the transition does not happen.
#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn a_transition_and_its_event_commit_or_fail_together(pool: PgPool) {
    let (clock, store) = store(pool.clone());
    let subscription = subscribe_to_everything(&store).await;
    store
        .enqueue(job(&clock, json!({"name": "send_email"})))
        .await
        .unwrap();
    let running = claim(&store).await;

    // Make writing a job.succeeded delivery impossible.
    sqlx::query(
        "ALTER TABLE deliveries ADD CONSTRAINT no_success CHECK (event <> 'job.succeeded')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let outcome = store.ack(running.id, 1, None).await;
    assert!(
        matches!(outcome, Err(StoreError::Database(_))),
        "{outcome:?}"
    );

    // Neither happened: the job is still running, its attempt still open, no event.
    let unchanged = store.get(running.id).await.unwrap();
    assert_eq!(
        (unchanged.status, unchanged.finished_at),
        (JobStatus::Running, None)
    );
    assert_eq!(unchanged.lease_expires_at, running.lease_expires_at);
    let attempts = store.attempts(running.id).await.unwrap();
    assert!(attempts[0].finished_at.is_none() && attempts[0].outcome.is_none());
    assert_eq!(deliveries(&store, &subscription).await, []);

    // With the obstacle gone, both happen.
    sqlx::query("ALTER TABLE deliveries DROP CONSTRAINT no_success")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        store.ack(running.id, 1, None).await.unwrap().status,
        JobStatus::Succeeded
    );
    assert_eq!(deliveries(&store, &subscription).await.len(), 1);

    // The same holds for the reaper's batch: one event that cannot be written and
    // none of the expired jobs are moved.
    for _ in 0..3 {
        store
            .enqueue(job(&clock, json!({"name": "send_email"})))
            .await
            .unwrap();
        claim(&store).await;
    }
    clock.advance(TimeDelta::seconds(61));
    sqlx::query("ALTER TABLE deliveries ADD CONSTRAINT no_failure CHECK (event <> 'job.failed')")
        .execute(&pool)
        .await
        .unwrap();
    assert!(store.reap(clock.now()).await.is_err());
    let stats = store.stats().await.unwrap();
    assert_eq!((stats[0].running, stats[0].queued), (3, 0));
    assert_eq!(deliveries(&store, &subscription).await.len(), 1);
    sqlx::query("ALTER TABLE deliveries DROP CONSTRAINT no_failure")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(store.reap(clock.now()).await.unwrap(), 3);
    assert_eq!(deliveries(&store, &subscription).await.len(), 4);
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn a_superseded_job_is_a_cancelled_event_not_a_dead_one(pool: PgPool) {
    let (clock, store) = store(pool);
    let subscription = subscribe_to_everything(&store).await;
    let keyed = json!({"name": "sync", "key": "user:1"});
    store.enqueue(job(&clock, keyed.clone())).await.unwrap();
    let running = claim(&store).await;
    let (queued, _) = store.enqueue(job(&clock, keyed)).await.unwrap();

    // The running job fails with a retry due while another job with its key waits.
    store
        .fail(running.id, 1, json!({"type": "E", "message": "m"}), true)
        .await
        .unwrap();

    let events = deliveries(&store, &subscription).await;
    assert_eq!(events.len(), 1);
    let event = &events[0].payload;
    assert_eq!(
        event["type"], "job.cancelled",
        "a listener for job.dead hears nothing"
    );
    assert_eq!(event["job"]["status"], "cancelled");
    assert_eq!(event["retry"], json!({"will_retry": false}));
    // the event says why, and which job took over
    assert_eq!(
        event["job"]["last_error"],
        json!({"type": "E", "message": "m", "superseded_by": queued.id})
    );
}

// ---------------------------------------------------------------- subscriptions

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn subscriptions_are_stored_without_exposing_the_secret(pool: PgPool) {
    let (clock, store) = store(pool.clone());
    let first = subscribe(&store, json!({"events": ["job.dead", "job.succeeded"], "names": ["a"], "timeout_seconds": 3, "max_attempts": 2})).await;
    assert_eq!(first.events, ["job.dead", "job.succeeded"]);
    assert_eq!(first.names.as_deref(), Some(["a".to_owned()].as_slice()));
    assert_eq!(
        (first.timeout_seconds, first.max_attempts, first.enabled),
        (3, 2, true)
    );
    assert_eq!(first.created_at, clock.now());
    let second = subscribe_to_everything(&store).await;

    assert_eq!(store.get_subscription(first.id).await.unwrap(), first);
    assert_eq!(
        store.list_subscriptions().await.unwrap(),
        [first.clone(), second.clone()]
    );
    assert!(!serde_json::to_string(&first).unwrap().contains("secret"));
    let stored: Vec<u8> =
        sqlx::query_scalar("SELECT secret_ciphertext FROM subscriptions WHERE id = $1")
            .bind(first.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        stored, b"sealed-secret",
        "the store keeps exactly the bytes it was given"
    );

    // deleting a subscription takes its deliveries with it
    store
        .enqueue(job(&clock, json!({"name": "a"})))
        .await
        .unwrap();
    let running = claim(&store).await;
    store.ack(running.id, 1, None).await.unwrap();
    let delivery = deliveries(&store, &first).await.remove(0);
    store.delete_subscription(first.id).await.unwrap();
    for missing in [first.id, Uuid::now_v7()] {
        assert!(matches!(
            store.get_subscription(missing).await,
            Err(StoreError::Job(Error::NotFound("subscription")))
        ));
        assert!(matches!(
            store.delete_subscription(missing).await,
            Err(StoreError::Job(Error::NotFound("subscription")))
        ));
        assert!(matches!(
            store.list_deliveries(missing, None, 10).await,
            Err(StoreError::Job(Error::NotFound("subscription")))
        ));
    }
    assert!(matches!(
        store.redeliver(delivery.id).await,
        Err(StoreError::Job(Error::NotFound("delivery")))
    ));
    assert_eq!(
        deliveries(&store, &second).await.len(),
        1,
        "the other subscription keeps its own"
    );
}

// ---------------------------------------------------------------- the deliverer's side

/// Produce `count` job.succeeded events.
async fn succeed(store: &PgJobStore, clock: &ManualClock, count: usize) {
    for _ in 0..count {
        store
            .enqueue(job(clock, json!({"name": "send_email"})))
            .await
            .unwrap();
        let running = claim(store).await;
        store.ack(running.id, 1, None).await.unwrap();
    }
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn leasing_respects_order_and_the_per_subscription_cap(pool: PgPool) {
    let (clock, store) = store(pool.clone());
    let slow = subscribe(
        &store,
        json!({"events": ["job.succeeded"], "timeout_seconds": 5}),
    )
    .await;
    let other = subscribe_to_everything(&store).await;
    succeed(&store, &clock, 5).await;
    let in_order: Vec<Uuid> = deliveries(&store, &slow)
        .await
        .iter()
        .map(|d| d.id)
        .collect();

    // a cap of 2: each subscription's two oldest go out
    let first = store.lease_due_deliveries(clock.now(), 2).await.unwrap();
    assert_eq!(first.len(), 4);
    let of_slow: Vec<Uuid> = first
        .iter()
        .filter(|d| d.delivery.subscription_id == slow.id)
        .map(|d| d.delivery.id)
        .collect();
    assert_eq!(of_slow, in_order[..2], "the oldest first");
    for due in &first {
        assert_eq!(
            due.delivery.attempt, 1,
            "the attempt is counted when it is leased"
        );
        assert_eq!(due.url, "http://receiver.test/hook");
        assert_eq!(due.secret_ciphertext, b"sealed-secret");
    }
    assert_eq!((first[0].timeout_seconds, first[0].max_attempts), (5, 8));

    // while those are in flight nothing more is handed out for either subscription
    assert!(store
        .lease_due_deliveries(clock.now(), 2)
        .await
        .unwrap()
        .is_empty());
    // one of the slow subscription's is answered: exactly one slot frees up
    let done = first.iter().find(|d| d.delivery.id == in_order[0]).unwrap();
    assert_eq!(
        store
            .record_delivery(done, true, json!({"status": 200, "body": "ok"}))
            .await
            .unwrap(),
        Some(DeliveryStatus::Delivered)
    );
    let next = store.lease_due_deliveries(clock.now(), 2).await.unwrap();
    assert_eq!(
        next.iter().map(|d| d.delivery.id).collect::<Vec<_>>(),
        [in_order[2]]
    );
    // a larger cap lets the rest out
    assert_eq!(
        store
            .lease_due_deliveries(clock.now(), 10)
            .await
            .unwrap()
            .len(),
        2 + 3
    );

    // a lease that is never answered (the process died) runs out: timeout + margin
    let lease = TimeDelta::seconds(5 + i64::from(DELIVERY_LEASE_MARGIN_SECONDS));
    clock.advance(lease);
    assert!(
        !store
            .lease_due_deliveries(clock.now(), 10)
            .await
            .unwrap()
            .iter()
            .any(|d| d.delivery.subscription_id == slow.id),
        "still leased at exactly the lease's end"
    );
    clock.advance(TimeDelta::seconds(1));
    let again = store.lease_due_deliveries(clock.now(), 10).await.unwrap();
    let of_slow: Vec<(Uuid, i32)> = again
        .iter()
        .filter(|d| d.delivery.subscription_id == slow.id)
        .map(|d| (d.delivery.id, d.delivery.attempt))
        .collect();
    assert_eq!(of_slow.len(), 4);
    assert_eq!(
        of_slow[0],
        (in_order[1], 2),
        "the lost attempt counted; order is kept"
    );
    // the late answer of the attempt that was given up on is ignored
    let stale = first.iter().find(|d| d.delivery.id == in_order[1]).unwrap();
    assert_eq!(
        store
            .record_delivery(stale, true, json!({"status": 200}))
            .await
            .unwrap(),
        None
    );
    let _ = other;

    // another replica holding the deliverer lock: nothing is leased here
    clock.advance(TimeDelta::seconds(3600));
    let mut other_replica = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(DELIVERER_LOCK_KEY)
        .execute(&mut *other_replica)
        .await
        .unwrap();
    assert!(store
        .lease_due_deliveries(clock.now(), 10)
        .await
        .unwrap()
        .is_empty());
    other_replica.rollback().await.unwrap();
    assert!(!store
        .lease_due_deliveries(clock.now(), 10)
        .await
        .unwrap()
        .is_empty());
}

#[sqlx::test(migrator = "neeko_store::MIGRATOR")]
async fn failed_attempts_back_off_and_end_dead(pool: PgPool) {
    let (clock, store) = store(pool);
    let subscription = subscribe(
        &store,
        json!({"events": ["job.succeeded"], "max_attempts": 3}),
    )
    .await;
    succeed(&store, &clock, 1).await;
    let refused = json!({"status": 503, "body": "try later"});

    // attempts 1 and 2 fail: retried after the job backoff (5 s, then 10 s ceilings)
    for (attempt, ceiling) in [(1, 5), (2, 10)] {
        let due = store
            .lease_due_deliveries(clock.now(), 10)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(due.delivery.attempt, attempt);
        assert_eq!(
            store
                .record_delivery(&due, false, refused.clone())
                .await
                .unwrap(),
            Some(DeliveryStatus::Failed)
        );
        let failed = deliveries(&store, &subscription).await.remove(0);
        assert_eq!(
            (failed.status, failed.attempt),
            (DeliveryStatus::Failed, attempt)
        );
        assert_eq!(failed.last_response, Some(refused.clone()));
        let delay = failed.next_attempt_at - clock.now();
        assert!(
            delay >= TimeDelta::zero() && delay < TimeDelta::seconds(ceiling),
            "{delay}"
        );
        if delay > TimeDelta::zero() {
            clock.set(failed.next_attempt_at - TimeDelta::microseconds(1));
            assert!(
                store
                    .lease_due_deliveries(clock.now(), 10)
                    .await
                    .unwrap()
                    .is_empty(),
                "not before its time"
            );
        }
        clock.set(failed.next_attempt_at);
    }

    // the third attempt is the last
    let due = store
        .lease_due_deliveries(clock.now(), 10)
        .await
        .unwrap()
        .remove(0);
    let timed_out = json!({"error": "no answer within 10 s"});
    assert_eq!(
        store
            .record_delivery(&due, false, timed_out.clone())
            .await
            .unwrap(),
        Some(DeliveryStatus::Dead)
    );
    let dead = deliveries(&store, &subscription).await.remove(0);
    assert_eq!(
        (dead.status, dead.attempt, dead.last_response.as_ref()),
        (DeliveryStatus::Dead, 3, Some(&timed_out))
    );
    clock.advance(TimeDelta::days(30));
    assert!(
        store
            .lease_due_deliveries(clock.now(), 10)
            .await
            .unwrap()
            .is_empty(),
        "dead stays dead"
    );
    assert_eq!(
        store
            .list_deliveries(subscription.id, Some(DeliveryStatus::Dead), 10)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .list_deliveries(subscription.id, Some(DeliveryStatus::Pending), 10)
            .await
            .unwrap(),
        []
    );

    // redeliver: from scratch, with the same ids and body
    let again = store.redeliver(dead.id).await.unwrap();
    assert_eq!(
        (again.status, again.attempt, again.next_attempt_at),
        (DeliveryStatus::Pending, 0, clock.now())
    );
    assert_eq!(
        (again.id, again.event_id, &again.payload),
        (dead.id, dead.event_id, &dead.payload)
    );
    let due = store
        .lease_due_deliveries(clock.now(), 10)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(due.delivery.attempt, 1);
    // …but not while it is being sent
    assert!(matches!(
        store.redeliver(dead.id).await,
        Err(StoreError::Job(Error::Conflict(Conflict::DeliveryInFlight)))
    ));
    store
        .record_delivery(&due, true, json!({"status": 204, "body": ""}))
        .await
        .unwrap();
    // a delivered one can be sent again too (the receiver lost it)
    assert_eq!(
        store.redeliver(dead.id).await.unwrap().status,
        DeliveryStatus::Pending
    );
    assert!(matches!(
        store.redeliver(Uuid::now_v7()).await,
        Err(StoreError::Job(Error::NotFound("delivery")))
    ));
}
