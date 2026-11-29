//! neeko domain — the job model and its rules, with no I/O.
//!
//! Everything in this crate is pure: the state machine (which transitions are allowed
//! and what they require), backoff computation, attempt liveness, claim ordering,
//! request validation, and the typed errors the API maps to HTTP status codes. The
//! store and the API depend on it; it never touches a socket, a file or a database.
//!
//! The specification is `docs/SPEC.md` §2–§4; the vocabulary here is identical.

#![forbid(unsafe_code)]

pub mod backoff;
pub mod clock;
pub mod error;
pub mod listener;
pub mod model;
pub mod schedule;
pub mod secrets;
pub mod token;
pub mod transition;
pub mod validate;
pub mod webhook;

pub use backoff::{backoff_ceiling, backoff_delay, backoff_delay_at};
pub use clock::{Clock, ManualClock, SystemClock};
pub use error::{Conflict, Error, FieldIssue};
pub use listener::{
    Delivery, DeliveryStatus, DueDelivery, JobTemplate, NewSchedule, NewSubscription, Schedule,
    ScheduleSpec, Subscription, SubscriptionSpec, EVENT_TYPES,
};
pub use model::{
    AttemptOutcome, Backoff, ClaimRequest, Job, JobAttempt, JobPage, JobStatus, ListFilter, NewJob,
    QueueStats,
};
pub use schedule::CronSchedule;
pub use secrets::{SecretsError, SecretsKey};
pub use token::{ApiToken, Role};
pub use transition::Action;
pub use validate::{BackoffSpec, JobDefaults, JobSpec};

/// Protocol version carried in every URL path (`/v1/...`). See ADR-009.
pub const PROTOCOL_VERSION: &str = "v1";
