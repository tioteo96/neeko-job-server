//! The scheduler (`docs/SPEC.md` §7, §11): a tokio task that periodically asks the
//! store to run the schedules that are due. The store guards each tick with an
//! advisory lock, so replicas can all run this task.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use neeko_core::Clock;
use neeko_store::Store;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

/// Handle to the running scheduler.
pub struct Scheduler {
    enqueued: Arc<AtomicU64>,
    task: JoinHandle<()>,
}

impl Scheduler {
    /// Tick every `interval` (`SCHEDULER_INTERVAL_SECONDS`, default 5 s).
    pub fn spawn(store: Arc<dyn Store>, clock: Arc<dyn Clock>, interval: Duration) -> Self {
        let enqueued = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&enqueued);
        let task = tokio::spawn(async move {
            let mut ticks = tokio::time::interval(interval);
            ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                match store.run_due_schedules(clock.now()).await {
                    Ok(count) => {
                        counter.fetch_add(count as u64, Ordering::Relaxed);
                    }
                    Err(error) => tracing::error!(%error, "scheduler: tick failed"),
                }
            }
        });
        Self { enqueued, task }
    }

    /// Jobs this process has enqueued from schedules since it started.
    pub fn enqueued_total(&self) -> u64 {
        self.enqueued.load(Ordering::Relaxed)
    }

    /// Stop the task.
    pub fn stop(&self) {
        self.task.abort();
    }
}
