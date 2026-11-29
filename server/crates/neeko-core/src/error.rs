//! Typed domain errors. The API maps each variant to one HTTP status (`docs/SPEC.md` §5.1).

use serde::Serialize;

use crate::model::{Job, JobStatus};
use crate::transition::Action;

/// Everything a job operation can refuse to do.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Nothing of this kind (`job`, `schedule`, …) has that id. → `404`
    #[error("{0} not found")]
    NotFound(&'static str),
    /// The job exists but is not in a state that allows the request. → `409`
    #[error("{0}")]
    Conflict(#[from] Conflict),
    /// A queued job with the same key already exists (P3a); it is carried here. → `200`
    #[error("a queued job with the same key already exists ({})", .0.id)]
    Deduplicated(Box<Job>),
    /// A size limit was exceeded. → `413`
    #[error("{what} is {actual} bytes; the limit is {limit}")]
    PayloadTooLarge {
        /// Which part of the request (`payload`, `result`, `request body`).
        what: &'static str,
        /// Size received.
        actual: usize,
        /// Size allowed.
        limit: usize,
    },
    /// One or more fields violate their constraints. → `422`
    #[error("validation failed: {}", summarize(.0))]
    Validation(Vec<FieldIssue>),
}

impl Error {
    /// A validation error about a single field.
    pub fn invalid(field: &'static str, message: impl Into<String>) -> Self {
        Self::Validation(vec![FieldIssue::new(field, message)])
    }
}

/// Why a request conflicts with the job's current state.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Conflict {
    /// A worker call named an attempt that is not the live one (guarantee 5).
    #[error("attempt {attempt} is not live ({})", describe_current(*.status, *.current))]
    StaleAttempt {
        /// The attempt the caller named.
        attempt: i32,
        /// The job's latest attempt.
        current: i32,
        /// The job's status.
        status: JobStatus,
    },
    /// The state machine has no such edge from the job's status.
    #[error("cannot {action} a job that is {status}")]
    IllegalTransition {
        /// What was requested.
        action: Action,
        /// The job's status.
        status: JobStatus,
    },
    /// Re-queueing would put a second queued job under the same key (P3a).
    #[error("another job with key {key:?} is already queued")]
    KeyAlreadyQueued {
        /// The contested key.
        key: String,
    },
    /// A schedule with this name already exists.
    #[error("a schedule named {name:?} already exists")]
    NameTaken {
        /// The contested name.
        name: String,
    },
    /// The delivery is being sent right now; try again once the attempt has ended.
    #[error("the delivery is being sent right now")]
    DeliveryInFlight,
}

/// One violated field constraint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FieldIssue {
    /// Field path as it appears in the request (`backoff.cap_seconds`).
    pub field: &'static str,
    /// What is wrong with it.
    pub message: String,
}

impl FieldIssue {
    /// Build an issue.
    pub fn new(field: &'static str, message: impl Into<String>) -> Self {
        Self {
            field,
            message: message.into(),
        }
    }
}

fn summarize(issues: &[FieldIssue]) -> String {
    issues
        .iter()
        .map(|i| format!("{}: {}", i.field, i.message))
        .collect::<Vec<_>>()
        .join("; ")
}

fn describe_current(status: JobStatus, current: i32) -> String {
    if status == JobStatus::Running {
        format!("current: {current}")
    } else {
        format!("job is {status}, last attempt: {current}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_attempt_message_matches_the_spec_example() {
        let c = Conflict::StaleAttempt {
            attempt: 2,
            current: 3,
            status: JobStatus::Running,
        };
        assert_eq!(c.to_string(), "attempt 2 is not live (current: 3)");
        let c = Conflict::StaleAttempt {
            attempt: 1,
            current: 1,
            status: JobStatus::Succeeded,
        };
        assert_eq!(
            c.to_string(),
            "attempt 1 is not live (job is succeeded, last attempt: 1)"
        );
    }

    #[test]
    fn validation_lists_every_issue() {
        let e = Error::Validation(vec![
            FieldIssue::new("name", "must not be empty"),
            FieldIssue::new("priority", "out of range"),
        ]);
        assert_eq!(
            e.to_string(),
            "validation failed: name: must not be empty; priority: out of range"
        );
    }
}
