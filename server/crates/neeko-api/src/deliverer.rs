//! The deliverer (`docs/SPEC.md` §7, §12): a tokio task that POSTs job events to
//! subscribers as signed webhooks.
//!
//! It leases the deliveries that are due (the store caps how many one subscription
//! may have in flight) and sends each in a task of its own, so a slow receiver delays
//! only its own deliveries and never the loop. It looks for work every tick, and
//! again as soon as an attempt finishes — a finished attempt frees a slot, so a
//! backlog drains as fast as the receiver answers, not one batch per tick.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use neeko_core::listener::RESPONSE_EXCERPT_BYTES;
use neeko_core::{webhook, Clock, DeliveryStatus, DueDelivery, SecretsKey};
use neeko_store::Store;

use crate::metrics::Metrics;
use serde_json::{json, Value};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

/// After an attempt finishes, how long the loop waits for others to finish too
/// before it leases again.
const COALESCE: Duration = Duration::from_millis(5);

/// Handle to the running deliverer.
pub struct Deliverer {
    counters: Arc<Counters>,
    task: JoinHandle<()>,
}

#[derive(Default)]
struct Counters {
    delivered: AtomicU64,
    failed: AtomicU64,
}

/// What one delivery task needs.
struct Context {
    store: Arc<dyn Store>,
    clock: Arc<dyn Clock>,
    key: SecretsKey,
    http: reqwest::Client,
    counters: Arc<Counters>,
    metrics: Arc<Metrics>,
    /// Signalled when an attempt ends: a slot is free.
    finished: Notify,
}

impl Deliverer {
    /// Look for due deliveries every `interval` (1 s), with at most `per_subscription`
    /// (`DELIVERER_CONCURRENCY`) in flight per subscription.
    ///
    /// # Panics
    ///
    /// If the HTTP client cannot be created (the TLS backend fails to initialise).
    pub fn spawn(
        store: Arc<dyn Store>,
        clock: Arc<dyn Clock>,
        key: SecretsKey,
        per_subscription: i32,
        interval: Duration,
        metrics: Arc<Metrics>,
    ) -> Self {
        let counters = Arc::new(Counters::default());
        let context = Arc::new(Context {
            store,
            clock,
            key,
            // A redirect is not a delivery: the subscriber registered this URL.
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .user_agent(concat!("neeko/", env!("CARGO_PKG_VERSION")))
                .build()
                .expect("a default HTTP client can always be built"),
            counters: Arc::clone(&counters),
            metrics,
            finished: Notify::new(),
        });
        let task = tokio::spawn(async move {
            let mut ticks = tokio::time::interval(interval);
            ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = ticks.tick() => {}
                    () = context.finished.notified() => {
                        // Let the attempts that finish together free their slots
                        // together: one lease for all of them.
                        tokio::time::sleep(COALESCE).await;
                    }
                }
                let now = context.clock.now();
                match context
                    .store
                    .lease_due_deliveries(now, per_subscription)
                    .await
                {
                    Ok(due) => {
                        for delivery in due {
                            tokio::spawn(deliver(Arc::clone(&context), delivery));
                        }
                    }
                    Err(error) => tracing::error!(%error, "deliverer: tick failed"),
                }
            }
        });
        Self { counters, task }
    }

    /// Attempts answered with 2xx since this process started.
    pub fn delivered_total(&self) -> u64 {
        self.counters.delivered.load(Ordering::Relaxed)
    }

    /// Attempts that failed since this process started.
    pub fn failed_total(&self) -> u64 {
        self.counters.failed.load(Ordering::Relaxed)
    }

    /// Stop looking for deliveries. Attempts already in flight finish on their own.
    pub fn stop(&self) {
        self.task.abort();
    }
}

/// Make one attempt and record how it went.
async fn deliver(context: Arc<Context>, due: DueDelivery) {
    let (delivered, response) = attempt(&context, &due).await;
    let counter = if delivered {
        &context.counters.delivered
    } else {
        &context.counters.failed
    };
    counter.fetch_add(1, Ordering::Relaxed);
    context.metrics.delivery(&due.delivery.event, delivered);
    match context
        .store
        .record_delivery(&due, delivered, response)
        .await
    {
        Ok(Some(DeliveryStatus::Dead)) => tracing::warn!(
            delivery_id = %due.delivery.id, subscription_id = %due.delivery.subscription_id,
            attempts = due.delivery.attempt, "deliverer: delivery is dead"
        ),
        Ok(_) => {}
        // The attempt stays leased and is made again when the lease runs out.
        Err(error) => tracing::error!(%error, delivery_id = %due.delivery.id,
            "deliverer: could not record the attempt"),
    }
    context.finished.notify_one();
}

/// POST the event. Returns whether the receiver accepted it (2xx) and what to keep
/// as `last_response`.
async fn attempt(context: &Context, due: &DueDelivery) -> (bool, Value) {
    let delivery = &due.delivery;
    let Ok(secret) = context
        .key
        .open(&due.secret_ciphertext, delivery.subscription_id.as_bytes())
    else {
        return (
            false,
            json!({ "error": "the subscription's secret cannot be decrypted with this SECRETS_KEY" }),
        );
    };
    let body = match serde_json::to_vec(&delivery.payload) {
        Ok(body) => body,
        Err(error) => return (false, json!({ "error": error.to_string() })),
    };
    let timestamp = context.clock.now().timestamp();
    let timeout = Duration::from_secs(u64::try_from(due.timeout_seconds).unwrap_or(10));
    let sent = context
        .http
        .post(&due.url)
        .timeout(timeout)
        .header("Content-Type", "application/json")
        .header(webhook::HEADER_EVENT, &delivery.event)
        .header(webhook::HEADER_DELIVERY, delivery.id.to_string())
        .header(webhook::HEADER_TIMESTAMP, timestamp)
        .header(
            webhook::HEADER_SIGNATURE,
            webhook::sign(&secret, timestamp, &body),
        )
        .body(body)
        .send()
        .await;
    match sent {
        Ok(mut response) => {
            let status = response.status();
            // Keep only the start of the answer, and never read more than that.
            let mut excerpt = Vec::new();
            while excerpt.len() < RESPONSE_EXCERPT_BYTES {
                match response.chunk().await {
                    Ok(Some(chunk)) => excerpt.extend_from_slice(&chunk),
                    _ => break,
                }
            }
            excerpt.truncate(RESPONSE_EXCERPT_BYTES);
            (
                status.is_success(),
                json!({ "status": status.as_u16(), "body": String::from_utf8_lossy(&excerpt) }),
            )
        }
        Err(error) if error.is_timeout() => (
            false,
            json!({ "error": format!("no answer within {} s", due.timeout_seconds) }),
        ),
        Err(error) => (false, json!({ "error": error.without_url().to_string() })),
    }
}
