//! Schedules, subscriptions and deliveries: the data of `docs/SPEC.md` §11 and §12,
//! and the validation of the requests that create them.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::Value;
use uuid::Uuid;

use crate::error::{Error, FieldIssue};
use crate::model::{Backoff, NewJob, UnknownStatus};
use crate::schedule::CronSchedule;
use crate::validate::{is_valid_queue, JobDefaults, JobSpec, MAX_ATTEMPTS_RANGE, NAME_MAX_CHARS};

/// The job events a subscription can ask for.
pub const EVENT_TYPES: [&str; 4] = ["job.succeeded", "job.failed", "job.dead", "job.cancelled"];
/// Longest schedule name, in characters (same alphabet as queue names).
pub const SCHEDULE_NAME_MAX_CHARS: usize = 100;
/// Longest subscription URL, in bytes.
pub const URL_MAX_BYTES: usize = 2000;
/// Subscription secret length, in bytes.
pub const SECRET_BYTES: std::ops::RangeInclusive<usize> = 16..=256;
/// `timeout_seconds` range of a subscription.
pub const TIMEOUT_SECONDS_RANGE: std::ops::RangeInclusive<i32> = 1..=60;

// ---------------------------------------------------------------- schedules

/// The job a schedule enqueues, with every default already resolved.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobTemplate {
    /// Selects the handler.
    pub name: String,
    /// A JSON object.
    pub payload: Box<RawValue>,
    /// The lane.
    pub queue: String,
    /// `None` means the default key `schedule:<schedule name>`.
    pub key: Option<String>,
    /// −1000..=1000.
    pub priority: i32,
    /// 1..=100.
    pub max_attempts: i32,
    /// Backoff settings.
    pub backoff: Backoff,
}

impl JobTemplate {
    /// The job to enqueue for `schedule_name` at `now`. Without an explicit key the
    /// job gets `schedule:<name>`, so a run that is still queued absorbs the next
    /// tick instead of piling up behind itself (P3a).
    pub fn instantiate(&self, schedule_name: &str, now: DateTime<Utc>) -> NewJob {
        NewJob {
            name: self.name.clone(),
            queue: self.queue.clone(),
            key: Some(
                self.key
                    .clone()
                    .unwrap_or_else(|| format!("schedule:{schedule_name}")),
            ),
            payload: self.payload.clone(),
            priority: self.priority,
            max_attempts: self.max_attempts,
            backoff: self.backoff,
            run_at: now,
        }
    }
}

/// A schedule as stored (`docs/SPEC.md` §11).
#[derive(Debug, Clone, Serialize)]
pub struct Schedule {
    /// `UUIDv7`.
    pub id: Uuid,
    /// Unique name.
    pub name: String,
    /// The cron expression as given.
    pub cron: String,
    /// IANA time zone the expression is evaluated in.
    pub timezone: String,
    /// The job template.
    pub job: JobTemplate,
    /// `false` while paused.
    pub enabled: bool,
    /// Catch-up policy: skip fire times that were missed.
    pub skip_missed: bool,
    /// When the scheduler (or run-now) last created a job for this schedule.
    pub last_enqueued_at: Option<DateTime<Utc>>,
    /// The fire time the scheduler is waiting for.
    pub next_run_at: DateTime<Utc>,
    /// Creation time.
    pub created_at: DateTime<Utc>,
    /// Last change.
    pub updated_at: DateTime<Utc>,
}

/// A validated schedule, ready to be stored. Built by [`ScheduleSpec::validate`].
#[derive(Debug, Clone)]
pub struct NewSchedule {
    /// Unique name.
    pub name: String,
    /// The cron expression.
    pub cron: String,
    /// IANA time zone.
    pub timezone: String,
    /// The job template.
    pub job: JobTemplate,
    /// Catch-up policy.
    pub skip_missed: bool,
    /// First fire time after creation.
    pub next_run_at: DateTime<Utc>,
}

/// The body of `POST /v1/schedules`. Unknown fields are rejected.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleSpec {
    /// Unique name, 1–100 of `[A-Za-z0-9_.-]`.
    pub name: String,
    /// Five-field cron expression or alias.
    pub cron: String,
    /// IANA time zone name.
    pub timezone: String,
    /// The job to enqueue (the body of `POST /v1/jobs`, without `run_at`).
    pub job: JobSpec,
    /// `false` when absent.
    #[serde(default)]
    pub skip_missed: bool,
}

impl ScheduleSpec {
    /// Check every constraint and compute the first fire time.
    pub fn validate(
        self,
        defaults: &JobDefaults,
        now: DateTime<Utc>,
    ) -> Result<NewSchedule, Error> {
        let mut issues = Vec::new();
        if !is_valid_schedule_name(&self.name) {
            issues.push(FieldIssue::new(
                "name",
                format!("must be 1 to {SCHEDULE_NAME_MAX_CHARS} characters of [A-Za-z0-9_.-]"),
            ));
        }
        if self.job.run_at.is_some() {
            issues.push(FieldIssue::new(
                "job.run_at",
                "a schedule's jobs run when the schedule fires; remove run_at",
            ));
        }
        let cron = collect(CronSchedule::parse(&self.cron, &self.timezone), &mut issues)?;
        let job = collect(self.job.validate(defaults, now), &mut issues)?;
        let (Some(cron), Some(job), true) = (cron, job, issues.is_empty()) else {
            return Err(Error::Validation(issues));
        };
        let next_run_at = cron
            .next_after(now)
            .ok_or_else(|| Error::invalid("cron", "this expression never fires"))?;
        Ok(NewSchedule {
            name: self.name,
            cron: self.cron.trim().to_owned(),
            timezone: self.timezone,
            job: JobTemplate {
                name: job.name,
                payload: job.payload,
                queue: job.queue,
                key: job.key,
                priority: job.priority,
                max_attempts: job.max_attempts,
                backoff: job.backoff,
            },
            skip_missed: self.skip_missed,
            next_run_at,
        })
    }
}

/// Is `name` a valid schedule name?
pub fn is_valid_schedule_name(name: &str) -> bool {
    name.len() <= SCHEDULE_NAME_MAX_CHARS && is_valid_queue(name)
}

/// Fold a nested validation result into `issues`; other errors pass through.
fn collect<T>(result: Result<T, Error>, issues: &mut Vec<FieldIssue>) -> Result<Option<T>, Error> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(Error::Validation(more)) => {
            issues.extend(more);
            Ok(None)
        }
        Err(other) => Err(other),
    }
}

// ---------------------------------------------------------------- subscriptions

/// A subscription as returned by the API. The secret is never part of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Subscription {
    /// `UUIDv7`.
    pub id: Uuid,
    /// Event types delivered.
    pub events: Vec<String>,
    /// Only jobs with these names; `None` means all.
    pub names: Option<Vec<String>>,
    /// Where deliveries are sent.
    pub url: String,
    /// `false`: no events are recorded for it and nothing is sent.
    pub enabled: bool,
    /// Per-attempt HTTP timeout.
    pub timeout_seconds: i32,
    /// Attempts before a delivery is dead.
    pub max_attempts: i32,
    /// Creation time.
    pub created_at: DateTime<Utc>,
    /// Last change.
    pub updated_at: DateTime<Utc>,
}

/// A validated subscription. Built by [`SubscriptionSpec::validate`]. The secret is
/// still plain here; the caller encrypts it before storing.
#[derive(Clone)]
pub struct NewSubscription {
    /// Event types.
    pub events: Vec<String>,
    /// Job-name filter.
    pub names: Option<Vec<String>>,
    /// Receiver URL.
    pub url: String,
    /// The signing secret, in the clear.
    pub secret: String,
    /// Whether it starts enabled.
    pub enabled: bool,
    /// Per-attempt HTTP timeout.
    pub timeout_seconds: i32,
    /// Attempts before a delivery is dead.
    pub max_attempts: i32,
}

/// The body of `POST /v1/subscriptions`. Unknown fields are rejected.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionSpec {
    /// At least one of [`EVENT_TYPES`].
    pub events: Vec<String>,
    /// Optional job-name filter; `null` or absent means all names.
    #[serde(default)]
    pub names: Option<Vec<String>>,
    /// `http://` or `https://` URL.
    pub url: String,
    /// The secret deliveries are signed with, 16–256 bytes.
    pub secret: String,
    /// `true` when absent.
    #[serde(default = "enabled_by_default")]
    pub enabled: bool,
    /// 10 when absent.
    #[serde(default)]
    pub timeout_seconds: Option<i32>,
    /// 8 when absent.
    #[serde(default)]
    pub max_attempts: Option<i32>,
}

fn enabled_by_default() -> bool {
    true
}

impl SubscriptionSpec {
    /// Check every constraint.
    pub fn validate(self) -> Result<NewSubscription, Error> {
        let mut issues = Vec::new();
        let mut events = self.events;
        events.sort();
        events.dedup();
        if events.is_empty() {
            issues.push(FieldIssue::new("events", "name at least one event type"));
        }
        if let Some(unknown) = events.iter().find(|e| !EVENT_TYPES.contains(&e.as_str())) {
            issues.push(FieldIssue::new(
                "events",
                format!(
                    "unknown event type {unknown:?}; known: {}",
                    EVENT_TYPES.join(", ")
                ),
            ));
        }
        if let Some(names) = &self.names {
            let bad = |name: &String| name.is_empty() || name.chars().count() > NAME_MAX_CHARS;
            if names.is_empty() || names.iter().any(bad) {
                issues.push(FieldIssue::new(
                    "names",
                    format!("must be a non-empty list of job names (1 to {NAME_MAX_CHARS} characters); omit it for all names"),
                ));
            }
        }
        if !is_valid_url(&self.url) {
            issues.push(FieldIssue::new(
                "url",
                format!("must be an http:// or https:// URL of at most {URL_MAX_BYTES} bytes"),
            ));
        }
        if !SECRET_BYTES.contains(&self.secret.len()) {
            issues.push(FieldIssue::new(
                "secret",
                format!(
                    "must be {} to {} bytes",
                    SECRET_BYTES.start(),
                    SECRET_BYTES.end()
                ),
            ));
        }
        let timeout_seconds = self.timeout_seconds.unwrap_or(10);
        if !TIMEOUT_SECONDS_RANGE.contains(&timeout_seconds) {
            issues.push(FieldIssue::new(
                "timeout_seconds",
                "must be between 1 and 60",
            ));
        }
        let max_attempts = self.max_attempts.unwrap_or(8);
        if !MAX_ATTEMPTS_RANGE.contains(&max_attempts) {
            issues.push(FieldIssue::new("max_attempts", "must be between 1 and 100"));
        }
        if !issues.is_empty() {
            return Err(Error::Validation(issues));
        }
        Ok(NewSubscription {
            events,
            names: self.names,
            url: self.url,
            secret: self.secret,
            enabled: self.enabled,
            timeout_seconds,
            max_attempts,
        })
    }
}

/// A plain structural check: scheme, a host, no whitespace or control characters.
/// (Whether the receiver answers is found out by delivering.)
fn is_valid_url(url: &str) -> bool {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"));
    let Some(rest) = rest else { return false };
    let host = rest.split(['/', '?', '#']).next().unwrap_or_default();
    url.len() <= URL_MAX_BYTES
        && !host.is_empty()
        && !host.starts_with(':')
        && !host.contains('@')
        && url.chars().all(|c| !c.is_whitespace() && !c.is_control())
}

// ---------------------------------------------------------------- deliveries

/// Where a delivery stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryStatus {
    /// Not sent yet (or being sent).
    Pending,
    /// The receiver answered 2xx.
    Delivered,
    /// The last attempt failed; another is scheduled.
    Failed,
    /// Attempts exhausted; kept until re-sent.
    Dead,
}

impl DeliveryStatus {
    /// The exact string stored and sent on the wire.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Delivered => "delivered",
            Self::Failed => "failed",
            Self::Dead => "dead",
        }
    }
}

impl fmt::Display for DeliveryStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.as_str())
    }
}

impl FromStr for DeliveryStatus {
    type Err = UnknownStatus;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        [Self::Pending, Self::Delivered, Self::Failed, Self::Dead]
            .into_iter()
            .find(|status| status.as_str() == s)
            .ok_or_else(|| UnknownStatus(s.to_owned()))
    }
}

/// One event addressed to one subscription.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Delivery {
    /// The delivery id (`X-Neeko-Delivery`); the same across retries.
    pub id: Uuid,
    /// The subscription it is for.
    pub subscription_id: Uuid,
    /// The event's id (the body's `id`); shared by every subscription's delivery of
    /// the same event.
    pub event_id: Uuid,
    /// The event type.
    pub event: String,
    /// The job the event is about.
    pub job_id: Uuid,
    /// The request body.
    pub payload: Value,
    /// Attempts made so far.
    pub attempt: i32,
    /// Where it stands.
    pub status: DeliveryStatus,
    /// When the next attempt is due (for `pending` and `failed`).
    pub next_attempt_at: DateTime<Utc>,
    /// What the last attempt got back: `{status?, body?, error?}`.
    pub last_response: Option<Value>,
    /// When the event occurred.
    pub created_at: DateTime<Utc>,
    /// Last change.
    pub updated_at: DateTime<Utc>,
}

/// A delivery the deliverer has just leased, with what it needs to send it.
#[derive(Debug, Clone)]
pub struct DueDelivery {
    /// The delivery; `attempt` is already the number of the attempt about to be made.
    pub delivery: Delivery,
    /// The receiver.
    pub url: String,
    /// The subscription's secret, still encrypted.
    pub secret_ciphertext: Vec<u8>,
    /// HTTP timeout for this attempt.
    pub timeout_seconds: i32,
    /// Attempts before the delivery is dead.
    pub max_attempts: i32,
}

/// Longest excerpt of a receiver's response body kept in `last_response`, in bytes.
pub const RESPONSE_EXCERPT_BYTES: usize = 1024;

#[cfg(test)]
mod tests {
    use super::*;

    fn fields(error: Error) -> Vec<&'static str> {
        match error {
            Error::Validation(issues) => issues.into_iter().map(|i| i.field).collect(),
            other => panic!("expected a validation error, got {other:?}"),
        }
    }

    fn schedule(json: &str) -> Result<NewSchedule, Error> {
        let now = "2026-03-01T10:02:00Z".parse().unwrap();
        serde_json::from_str::<ScheduleSpec>(json)
            .expect("parses")
            .validate(&JobDefaults::default(), now)
    }

    #[test]
    fn a_schedule_resolves_its_template_and_first_fire_time() {
        let new = schedule(
            r#"{"name": "nightly-report", "cron": " 0 3 * * * ", "timezone": "Europe/Berlin",
                "job": {"name": "build_report", "payload": {"kind": "daily"}, "queue": "reports"}}"#,
        )
        .unwrap();
        assert_eq!(
            (new.name.as_str(), new.cron.as_str()),
            ("nightly-report", "0 3 * * *")
        );
        assert_eq!(new.next_run_at.to_rfc3339(), "2026-03-02T02:00:00+00:00");
        assert!(!new.skip_missed);
        assert_eq!(
            (new.job.max_attempts, new.job.priority),
            (5, 0),
            "server defaults, resolved"
        );
        assert_eq!(new.job.key, None);

        let job = new.job.instantiate(&new.name, new.next_run_at);
        assert_eq!(job.key.as_deref(), Some("schedule:nightly-report"));
        assert_eq!(
            (job.name.as_str(), job.queue.as_str()),
            ("build_report", "reports")
        );
        assert_eq!(job.payload.get(), r#"{"kind": "daily"}"#);
        assert_eq!(job.run_at, new.next_run_at);

        // an explicit key is kept
        let keyed = schedule(
            r#"{"name": "s", "cron": "@hourly", "timezone": "UTC", "skip_missed": true,
                "job": {"name": "j", "key": "mine"}}"#,
        )
        .unwrap();
        assert!(keyed.skip_missed);
        assert_eq!(
            keyed.job.instantiate("s", keyed.next_run_at).key.as_deref(),
            Some("mine")
        );
        // the template survives storage as JSON
        let stored = serde_json::to_string(&new.job).unwrap();
        let back: JobTemplate = serde_json::from_str(&stored).unwrap();
        assert_eq!(back.payload.get(), new.job.payload.get());
    }

    #[test]
    fn schedule_problems_are_reported_together() {
        let error = schedule(
            r#"{"name": "has space", "cron": "nope", "timezone": "Mars/Base",
                "job": {"name": "", "priority": 5000, "run_at": "2030-01-01T00:00:00Z"}}"#,
        )
        .unwrap_err();
        assert_eq!(
            fields(error),
            ["name", "job.run_at", "timezone", "cron", "name", "priority"]
        );
        assert!(
            serde_json::from_str::<ScheduleSpec>(r#"{"name": "s", "cron": "@daily"}"#).is_err()
        );
        assert!(
            is_valid_schedule_name(&"s".repeat(100)) && !is_valid_schedule_name(&"s".repeat(101))
        );
    }

    fn subscription(json: &str) -> Result<NewSubscription, Error> {
        serde_json::from_str::<SubscriptionSpec>(json)
            .expect("parses")
            .validate()
    }

    #[test]
    fn a_subscription_gets_its_defaults() {
        let new = subscription(
            r#"{"events": ["job.dead", "job.succeeded", "job.dead"],
                "url": "https://example.com/hooks/neeko?x=1", "secret": "0123456789abcdef"}"#,
        )
        .unwrap();
        assert_eq!(
            new.events,
            ["job.dead", "job.succeeded"],
            "sorted, without duplicates"
        );
        assert_eq!((new.names, new.enabled), (None, true));
        assert_eq!((new.timeout_seconds, new.max_attempts), (10, 8));
    }

    #[test]
    fn subscription_constraints() {
        let error = subscription(
            r#"{"events": ["job.started"], "names": [], "url": "ftp://example.com",
                "secret": "short", "timeout_seconds": 0, "max_attempts": 101}"#,
        )
        .err()
        .unwrap();
        assert_eq!(
            fields(error),
            [
                "events",
                "names",
                "url",
                "secret",
                "timeout_seconds",
                "max_attempts"
            ]
        );
        let empty =
            subscription(r#"{"events": [], "url": "http://h", "secret": "0123456789abcdef"}"#);
        assert_eq!(fields(empty.err().unwrap()), ["events"]);
        for (url, ok) in [
            ("http://localhost:9000/hook", true),
            ("https://example.com", true),
            ("http://[::1]:8000/x", true),
            ("https://", false),
            ("http:///path", false),
            ("https://user:pw@example.com/", false),
            ("https://exa mple.com", false),
            ("example.com/hook", false),
            ("http://:80/", false),
        ] {
            assert_eq!(is_valid_url(url), ok, "{url}");
        }
        assert!(!is_valid_url(&format!(
            "https://example.com/{}",
            "x".repeat(2000)
        )));
    }

    #[test]
    fn delivery_status_names() {
        for status in [
            DeliveryStatus::Pending,
            DeliveryStatus::Delivered,
            DeliveryStatus::Failed,
            DeliveryStatus::Dead,
        ] {
            assert_eq!(status.as_str().parse::<DeliveryStatus>().unwrap(), status);
            assert_eq!(
                serde_json::to_string(&status).unwrap(),
                format!("\"{status}\"")
            );
        }
    }
}
