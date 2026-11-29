//! The lease reaper (`docs/SPEC.md` §7): a tokio task that periodically asks the
//! store to expire leases. The store guards each run with an advisory lock, so
//! several replicas can all run this task and only one reaps at a time.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use neeko_core::Clock;
use neeko_store::Store;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

/// Handle to the running reaper.
pub struct Reaper {
    expired: Arc<AtomicU64>,
    task: JoinHandle<()>,
}

impl Reaper {
    /// Start reaping every `interval` (`REAPER_INTERVAL_SECONDS`, default 5 s).
    pub fn spawn(store: Arc<dyn Store>, clock: Arc<dyn Clock>, interval: Duration) -> Self {
        let expired = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&expired);
        let task = tokio::spawn(async move {
            let mut ticks = tokio::time::interval(interval);
            ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                match store.reap(clock.now()).await {
                    Ok(0) => {}
                    Ok(count) => {
                        counter.fetch_add(count as u64, Ordering::Relaxed);
                        tracing::info!(count, "reaper: expired leases");
                    }
                    Err(error) => tracing::error!(%error, "reaper: run failed"),
                }
            }
        });
        Self { expired, task }
    }

    /// Leases this process has expired since it started (`reaper_expired_total`; the
    /// `/metrics` endpoint that exposes it comes in a later step).
    pub fn expired_total(&self) -> u64 {
        self.expired.load(Ordering::Relaxed)
    }

    /// Stop the task.
    pub fn stop(&self) {
        self.task.abort();
    }
}
