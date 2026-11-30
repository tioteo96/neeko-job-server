//! The state machine as pure functions (`docs/SPEC.md` §4.1).
//!
//! The store executes these rules inside SQL statements for speed; the functions here
//! are the reference the store's tests compare against, and they produce the conflict
//! errors when a statement matches no row.

use std::cmp::Ordering;
use std::fmt;

use chrono::{DateTime, Utc};

use crate::error::Conflict;
use crate::model::{Job, JobStatus};

/// Something that can be requested of an existing job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Action {
    /// `queued → running`
    Claim,
    /// `running → running`, extending the lease
    Heartbeat,
    /// `running → succeeded`
    Ack,
    /// `running → queued | dead | cancelled` (cancelled: superseded, see
    /// [`after_failure`])
    Fail,
    /// `running → queued | dead | cancelled`, by the reaper
    ExpireLease,
    /// `queued → cancelled`
    Cancel,
    /// `dead → queued`
    Retry,
    /// remove a terminal job
    Delete,
}

impl Action {
    /// Every action.
    pub const ALL: [Self; 8] = [
        Self::Claim,
        Self::Heartbeat,
        Self::Ack,
        Self::Fail,
        Self::ExpireLease,
        Self::Cancel,
        Self::Retry,
        Self::Delete,
    ];

    /// The statuses this action is allowed from.
    pub const fn allowed_from(self) -> &'static [JobStatus] {
        match self {
            Self::Claim | Self::Cancel => &[JobStatus::Queued],
            Self::Heartbeat | Self::Ack | Self::Fail | Self::ExpireLease => &[JobStatus::Running],
            Self::Retry => &[JobStatus::Dead],
            Self::Delete => &[JobStatus::Succeeded, JobStatus::Dead, JobStatus::Cancelled],
        }
    }

    /// Whether worker calls for this action must name the live attempt.
    pub const fn requires_live_attempt(self) -> bool {
        matches!(self, Self::Heartbeat | Self::Ack | Self::Fail)
    }
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(match self {
            Self::Claim => "claim",
            Self::Heartbeat => "heartbeat",
            Self::Ack => "ack",
            Self::Fail => "fail",
            Self::ExpireLease => "expire the lease of",
            Self::Cancel => "cancel",
            Self::Retry => "retry",
            Self::Delete => "delete",
        })
    }
}

/// Is `action` allowed on a job in `status`?
pub fn check_transition(action: Action, status: JobStatus) -> Result<(), Conflict> {
    if action.allowed_from().contains(&status) {
        Ok(())
    } else {
        Err(Conflict::IllegalTransition { action, status })
    }
}

/// Is `attempt` still the live attempt of a job in `status` whose latest attempt is
/// `current`? (Guarantee 5.)
///
/// An attempt is live while the job is `running` and `attempt` is its latest. An
/// expired lease does not end liveness by itself: the attempt stays live until the
/// reaper (or a newer claim, which requires the reaper first) moves the job on, so a
/// late heartbeat can still rescue it.
pub fn check_attempt_live(status: JobStatus, current: i32, attempt: i32) -> Result<(), Conflict> {
    if status == JobStatus::Running && attempt == current {
        Ok(())
    } else {
        Err(Conflict::StaleAttempt {
            attempt,
            current,
            status,
        })
    }
}

/// Has the lease run out at `now`? (What the reaper looks for.)
pub fn lease_expired(lease_expires_at: Option<DateTime<Utc>>, now: DateTime<Utc>) -> bool {
    lease_expires_at.is_some_and(|at| at < now)
}

/// Where a job goes when attempt number `attempt` fails or its lease expires.
///
/// - `queued`: the caller allows a retry and attempts are left.
/// - `cancelled`: a retry was due, but another job with the same key is already
///   queued (`key_already_queued`). Re-queueing would break debounce (P3a), and the
///   queued job will do the work, so this one is *superseded*: it ends quietly, not
///   as a dead letter.
/// - `dead`: no retry was due — the handler asked for none, or attempts ran out.
pub fn after_failure(
    attempt: i32,
    max_attempts: i32,
    retry_allowed: bool,
    key_already_queued: bool,
) -> JobStatus {
    match (retry_allowed && attempt < max_attempts, key_already_queued) {
        (true, false) => JobStatus::Queued,
        (true, true) => JobStatus::Cancelled,
        (false, _) => JobStatus::Dead,
    }
}

/// `max_attempts` after an operator retries a dead job: room for one more attempt.
pub fn max_attempts_after_retry(max_attempts: i32, attempt: i32) -> i32 {
    max_attempts.max(attempt.saturating_add(1))
}

/// Can `job` be claimed at `now`, key rule aside?
pub fn is_due(job: &Job, now: DateTime<Utc>) -> bool {
    job.status == JobStatus::Queued && job.run_at <= now
}

/// Claim order within a queue: `priority DESC, run_at ASC, id ASC` (guarantee 6).
pub fn claim_order(a: &Job, b: &Job) -> Ordering {
    b.priority
        .cmp(&a.priority)
        .then_with(|| a.run_at.cmp(&b.run_at))
        .then_with(|| a.id.cmp(&b.id))
}

#[cfg(test)]
mod tests {
    use chrono::TimeDelta;
    use serde_json::value::RawValue;
    use uuid::Uuid;

    use super::*;
    use crate::model::Backoff;
    use JobStatus::{Cancelled, Dead, Queued, Running, Succeeded};

    #[test]
    fn transition_table_is_exactly_the_spec() {
        // (action, statuses it is allowed from) — SPEC §4.1
        let table: [(Action, &[JobStatus]); 8] = [
            (Action::Claim, &[Queued]),
            (Action::Heartbeat, &[Running]),
            (Action::Ack, &[Running]),
            (Action::Fail, &[Running]),
            (Action::ExpireLease, &[Running]),
            (Action::Cancel, &[Queued]),
            (Action::Retry, &[Dead]),
            (Action::Delete, &[Succeeded, Dead, Cancelled]),
        ];
        assert_eq!(table.len(), Action::ALL.len());
        for (action, allowed) in table {
            for status in JobStatus::ALL {
                let result = check_transition(action, status);
                if allowed.contains(&status) {
                    assert_eq!(result, Ok(()), "{action} from {status}");
                } else {
                    assert_eq!(
                        result,
                        Err(Conflict::IllegalTransition { action, status }),
                        "{action} from {status}"
                    );
                }
            }
        }
    }

    #[test]
    fn illegal_transition_reads_well() {
        let err = check_transition(Action::Cancel, Running).unwrap_err();
        assert_eq!(err.to_string(), "cannot cancel a job that is running");
    }

    #[test]
    fn attempt_liveness() {
        assert_eq!(check_attempt_live(Running, 2, 2), Ok(()));
        // a superseded worker
        assert_eq!(
            check_attempt_live(Running, 3, 2),
            Err(Conflict::StaleAttempt {
                attempt: 2,
                current: 3,
                status: Running
            })
        );
        // an attempt from the future is just as wrong
        assert!(check_attempt_live(Running, 2, 3).is_err());
        // the right number, but the job has moved on
        for status in [Queued, Succeeded, Dead, Cancelled] {
            assert!(check_attempt_live(status, 2, 2).is_err(), "{status}");
        }
        for action in Action::ALL {
            assert_eq!(
                action.requires_live_attempt(),
                matches!(action, Action::Heartbeat | Action::Ack | Action::Fail)
            );
        }
    }

    #[test]
    fn lease_expiry_is_strict() {
        let now = Utc::now();
        assert!(!lease_expired(None, now));
        assert!(
            !lease_expired(Some(now), now),
            "expires_at == now is still held"
        );
        assert!(!lease_expired(Some(now + TimeDelta::seconds(1)), now));
        assert!(lease_expired(Some(now - TimeDelta::microseconds(1)), now));
    }

    #[test]
    fn failure_requeues_until_attempts_run_out() {
        assert_eq!(after_failure(1, 5, true, false), Queued);
        assert_eq!(after_failure(4, 5, true, false), Queued);
        assert_eq!(after_failure(5, 5, true, false), Dead);
        assert_eq!(after_failure(6, 5, true, false), Dead);
        assert_eq!(after_failure(1, 1, true, false), Dead);
        // the handler asked not to retry
        assert_eq!(after_failure(1, 5, false, false), Dead);
        // a retry was due, but another job with the same key is already queued:
        // superseded, which is not a dead letter
        assert_eq!(after_failure(1, 5, true, true), Cancelled);
        assert_eq!(after_failure(4, 5, true, true), Cancelled);
        // no retry was due anyway: dead, whatever is queued
        assert_eq!(after_failure(5, 5, true, true), Dead);
        assert_eq!(after_failure(1, 5, false, true), Dead);
    }

    #[test]
    fn operator_retry_makes_room_for_one_more_attempt() {
        assert_eq!(max_attempts_after_retry(5, 5), 6);
        assert_eq!(
            max_attempts_after_retry(5, 2),
            5,
            "discarded early: cap unchanged"
        );
        assert_eq!(max_attempts_after_retry(1, 1), 2);
        assert_eq!(max_attempts_after_retry(i32::MAX, i32::MAX), i32::MAX);
    }

    fn job(priority: i32, run_at: DateTime<Utc>, id: u128) -> Job {
        Job {
            id: Uuid::from_u128(id),
            name: "n".into(),
            queue: "q".into(),
            key: None,
            payload: RawValue::from_string("{}".into()).unwrap(),
            priority,
            status: Queued,
            attempt: 0,
            max_attempts: 5,
            backoff: Backoff {
                base_seconds: 5,
                cap_seconds: 600,
            },
            run_at,
            created_at: run_at,
            updated_at: run_at,
            started_at: None,
            finished_at: None,
            lease_expires_at: None,
            worker_id: None,
            last_error: None,
            result: None,
        }
    }

    #[test]
    fn claim_order_is_priority_then_run_at_then_id() {
        let t = Utc::now();
        let later = t + TimeDelta::seconds(1);
        let mut jobs = [
            job(0, later, 1),
            job(0, t, 3),
            job(0, t, 2),
            job(10, later, 4),
            job(-5, t, 0),
        ];
        jobs.sort_by(claim_order);
        let ids: Vec<u128> = jobs.iter().map(|j| j.id.as_u128()).collect();
        assert_eq!(ids, [4, 2, 3, 1, 0]);
    }

    #[test]
    fn due_means_queued_and_run_at_reached() {
        let now = Utc::now();
        assert!(is_due(&job(0, now, 1), now));
        assert!(!is_due(&job(0, now + TimeDelta::microseconds(1), 1), now));
        let mut running = job(0, now, 1);
        running.status = Running;
        assert!(!is_due(&running, now));
    }
}
