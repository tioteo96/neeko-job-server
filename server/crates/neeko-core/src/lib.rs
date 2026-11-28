//! neeko domain — the job model and its rules, with no I/O.
//!
//! Everything in this crate is pure: the state machine (which transitions are allowed
//! and what they require), backoff computation, attempt liveness, claim ordering, and
//! the typed errors the API maps to HTTP status codes. The store and the API depend on
//! it; it depends on nothing but `serde`, `chrono` and `uuid`.
//!
//! Step 2 of the build plan fills this crate in. The specification is `docs/SPEC.md`
//! §2–§4; keep the vocabulary identical.

#![forbid(unsafe_code)]

/// Protocol version carried in every URL path (`/v1/...`). See ADR-009.
pub const PROTOCOL_VERSION: &str = "v1";

/// Status of a job. See `docs/SPEC.md` §4.1 and `docs/job-states.svg`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    /// Waiting to be claimed (`run_at` may be in the future).
    Queued,
    /// Claimed by a worker; the lease is ticking.
    Running,
    /// Terminal: the handler acked.
    Succeeded,
    /// Terminal: attempts exhausted, or the handler asked not to retry.
    Dead,
    /// Terminal: cancelled while queued.
    Cancelled,
}

impl JobStatus {
    /// Terminal statuses never change again (and are the only ones `DELETE` accepts).
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Dead | Self::Cancelled)
    }

    /// The exact string stored in `jobs.status` and sent on the wire.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Dead => "dead",
            Self::Cancelled => "cancelled",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::JobStatus;

    #[test]
    fn terminal_statuses() {
        assert!(!JobStatus::Queued.is_terminal());
        assert!(!JobStatus::Running.is_terminal());
        assert!(JobStatus::Succeeded.is_terminal());
        assert!(JobStatus::Dead.is_terminal());
        assert!(JobStatus::Cancelled.is_terminal());
    }

    #[test]
    fn wire_names_match_the_spec() {
        for (s, name) in [
            (JobStatus::Queued, "queued"),
            (JobStatus::Running, "running"),
            (JobStatus::Succeeded, "succeeded"),
            (JobStatus::Dead, "dead"),
            (JobStatus::Cancelled, "cancelled"),
        ] {
            assert_eq!(s.as_str(), name);
            assert_eq!(serde_json::to_string(&s).unwrap(), format!("\"{name}\""));
        }
    }
}
