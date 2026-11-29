//! Request validation (`docs/SPEC.md` §5.3, §5.4): the constraints on every field a
//! producer or worker may send, checked before anything reaches the store.

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::error::{Error, FieldIssue};
use crate::model::{Backoff, ClaimRequest, NewJob};

/// Longest job name, in characters.
pub const NAME_MAX_CHARS: usize = 200;
/// Longest queue name, in characters.
pub const QUEUE_MAX_CHARS: usize = 100;
/// Longest key, in characters.
pub const KEY_MAX_CHARS: usize = 500;
/// Longest worker id, in characters.
pub const WORKER_ID_MAX_CHARS: usize = 200;
/// Priority range.
pub const PRIORITY_RANGE: std::ops::RangeInclusive<i32> = -1000..=1000;
/// `max_attempts` range.
pub const MAX_ATTEMPTS_RANGE: std::ops::RangeInclusive<i32> = 1..=100;
/// `backoff.base_seconds` range.
pub const BACKOFF_BASE_RANGE: std::ops::RangeInclusive<i32> = 1..=3600;
/// `lease_seconds` range.
pub const LEASE_SECONDS_RANGE: std::ops::RangeInclusive<i32> = 5..=3600;
/// Claim batch size range.
pub const CLAIM_MAX_RANGE: std::ops::RangeInclusive<i32> = 1..=100;
/// Largest ack `result`, in bytes (16 KiB).
pub const RESULT_LIMIT_BYTES: usize = 16 * 1024;

/// Server-wide defaults applied to fields a producer leaves out, plus the payload limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobDefaults {
    /// `DEFAULT_MAX_ATTEMPTS`
    pub max_attempts: i32,
    /// `BACKOFF_BASE_SECONDS` / `BACKOFF_CAP_SECONDS`
    pub backoff: Backoff,
    /// `PAYLOAD_LIMIT_BYTES`
    pub payload_limit_bytes: usize,
}

impl Default for JobDefaults {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            backoff: Backoff {
                base_seconds: 5,
                cap_seconds: 600,
            },
            payload_limit_bytes: 65_536,
        }
    }
}

/// The body of `POST /v1/jobs`, as sent. Unknown fields are rejected.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobSpec {
    /// Selects the handler. Required.
    pub name: String,
    /// A JSON object; `{}` when absent.
    #[serde(default)]
    pub payload: Option<Box<RawValue>>,
    /// `"default"` when absent.
    #[serde(default)]
    pub queue: Option<String>,
    /// Optional key (P3).
    #[serde(default)]
    pub key: Option<String>,
    /// 0 when absent.
    #[serde(default)]
    pub priority: Option<i32>,
    /// Now when absent.
    #[serde(default)]
    pub run_at: Option<DateTime<Utc>>,
    /// Server default when absent.
    #[serde(default)]
    pub max_attempts: Option<i32>,
    /// Server defaults when absent.
    #[serde(default)]
    pub backoff: Option<BackoffSpec>,
}

/// `backoff` in a [`JobSpec`]; either field may be left to the server default.
#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackoffSpec {
    /// 1..=3600.
    #[serde(default)]
    pub base_seconds: Option<i32>,
    /// At least `base_seconds`.
    #[serde(default)]
    pub cap_seconds: Option<i32>,
}

impl JobSpec {
    /// Apply defaults and check every constraint. Reports all field problems at
    /// once; an oversized payload wins over field problems (`413` before `422`).
    pub fn validate(self, defaults: &JobDefaults, now: DateTime<Utc>) -> Result<NewJob, Error> {
        let mut issues = Vec::new();

        let payload = match self.payload {
            Some(raw) => {
                let actual = raw.get().len();
                if actual > defaults.payload_limit_bytes {
                    return Err(Error::PayloadTooLarge {
                        what: "payload",
                        actual,
                        limit: defaults.payload_limit_bytes,
                    });
                }
                if !raw.get().starts_with('{') {
                    issues.push(FieldIssue::new("payload", "must be a JSON object"));
                }
                raw
            }
            None => empty_object(),
        };

        check_name(&self.name, &mut issues);
        let queue = self.queue.unwrap_or_else(|| "default".to_owned());
        check_queue(&queue, &mut issues);
        if let Some(key) = &self.key {
            if key.chars().count() > KEY_MAX_CHARS {
                issues.push(FieldIssue::new(
                    "key",
                    format!("must be at most {KEY_MAX_CHARS} characters"),
                ));
            }
        }
        let priority = self.priority.unwrap_or(0);
        check_range("priority", priority, &PRIORITY_RANGE, &mut issues);
        let max_attempts = self.max_attempts.unwrap_or(defaults.max_attempts);
        check_range(
            "max_attempts",
            max_attempts,
            &MAX_ATTEMPTS_RANGE,
            &mut issues,
        );

        let spec = self.backoff.unwrap_or_default();
        let backoff = Backoff {
            base_seconds: spec.base_seconds.unwrap_or(defaults.backoff.base_seconds),
            cap_seconds: spec.cap_seconds.unwrap_or(defaults.backoff.cap_seconds),
        };
        check_range(
            "backoff.base_seconds",
            backoff.base_seconds,
            &BACKOFF_BASE_RANGE,
            &mut issues,
        );
        if backoff.cap_seconds < backoff.base_seconds {
            issues.push(FieldIssue::new(
                "backoff.cap_seconds",
                format!("must be at least base_seconds ({})", backoff.base_seconds),
            ));
        }

        if !issues.is_empty() {
            return Err(Error::Validation(issues));
        }
        Ok(NewJob {
            name: self.name,
            queue,
            key: self.key,
            payload,
            priority,
            max_attempts,
            backoff,
            run_at: self.run_at.unwrap_or(now),
        })
    }
}

impl ClaimRequest {
    /// Check a claim's fields (`docs/SPEC.md` §5.4).
    pub fn new(
        queue: String,
        worker_id: String,
        names: Option<Vec<String>>,
        lease_seconds: i32,
        max: i32,
    ) -> Result<Self, Error> {
        let mut issues = Vec::new();
        check_queue(&queue, &mut issues);
        let worker_chars = worker_id.chars().count();
        if worker_chars == 0 || worker_chars > WORKER_ID_MAX_CHARS {
            issues.push(FieldIssue::new(
                "worker_id",
                format!("must be 1 to {WORKER_ID_MAX_CHARS} characters"),
            ));
        }
        if let Some(names) = &names {
            if names.is_empty() {
                issues.push(FieldIssue::new(
                    "names",
                    "must not be empty; omit it to claim any name",
                ));
            }
            for name in names {
                check_name(name, &mut issues);
            }
        }
        check_range(
            "lease_seconds",
            lease_seconds,
            &LEASE_SECONDS_RANGE,
            &mut issues,
        );
        check_range("max", max, &CLAIM_MAX_RANGE, &mut issues);
        if !issues.is_empty() {
            return Err(Error::Validation(issues));
        }
        Ok(Self {
            queue,
            worker_id,
            names,
            lease_seconds,
            max,
        })
    }
}

/// Check a heartbeat's `lease_seconds`.
pub fn check_lease_seconds(lease_seconds: i32) -> Result<(), Error> {
    let mut issues = Vec::new();
    check_range(
        "lease_seconds",
        lease_seconds,
        &LEASE_SECONDS_RANGE,
        &mut issues,
    );
    if issues.is_empty() {
        Ok(())
    } else {
        Err(Error::Validation(issues))
    }
}

/// Is `queue` a valid queue name (1–100 of `[A-Za-z0-9_.-]`)?
pub fn is_valid_queue(queue: &str) -> bool {
    !queue.is_empty()
        && queue.len() <= QUEUE_MAX_CHARS
        && queue
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

fn check_queue(queue: &str, issues: &mut Vec<FieldIssue>) {
    if !is_valid_queue(queue) {
        issues.push(FieldIssue::new(
            "queue",
            format!("must be 1 to {QUEUE_MAX_CHARS} characters of [A-Za-z0-9_.-]"),
        ));
    }
}

fn check_name(name: &str, issues: &mut Vec<FieldIssue>) {
    let chars = name.chars().count();
    if chars == 0 || chars > NAME_MAX_CHARS {
        issues.push(FieldIssue::new(
            "name",
            format!("must be 1 to {NAME_MAX_CHARS} characters"),
        ));
    }
}

fn check_range(
    field: &'static str,
    value: i32,
    range: &std::ops::RangeInclusive<i32>,
    issues: &mut Vec<FieldIssue>,
) {
    if !range.contains(&value) {
        issues.push(FieldIssue::new(
            field,
            format!("must be between {} and {}", range.start(), range.end()),
        ));
    }
}

fn empty_object() -> Box<RawValue> {
    RawValue::from_string("{}".to_owned()).expect("{} is valid JSON")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(json: &str) -> JobSpec {
        serde_json::from_str(json).expect("parses")
    }

    fn fields(err: Error) -> Vec<&'static str> {
        match err {
            Error::Validation(issues) => issues.into_iter().map(|i| i.field).collect(),
            other => panic!("expected a validation error, got {other:?}"),
        }
    }

    #[test]
    fn defaults_are_applied() {
        let now = Utc::now();
        let job = spec(r#"{"name": "send_email"}"#)
            .validate(&JobDefaults::default(), now)
            .unwrap();
        assert_eq!(job.name, "send_email");
        assert_eq!(job.queue, "default");
        assert_eq!(job.key, None);
        assert_eq!(job.payload.get(), "{}");
        assert_eq!(job.priority, 0);
        assert_eq!(job.max_attempts, 5);
        assert_eq!(job.backoff, JobDefaults::default().backoff);
        assert_eq!(job.run_at, now);
    }

    #[test]
    fn explicit_fields_are_kept_and_payload_is_untouched() {
        let job = spec(
            r#"{"name": "n", "payload": {"b": 1,  "a": [1, 2]}, "queue": "mail.high-1", "key": "k",
                "priority": -1000, "run_at": "2030-01-02T03:04:05Z", "max_attempts": 100,
                "backoff": {"base_seconds": 3600, "cap_seconds": 3600}}"#,
        )
        .validate(&JobDefaults::default(), Utc::now())
        .unwrap();
        assert_eq!(job.payload.get(), r#"{"b": 1,  "a": [1, 2]}"#);
        assert_eq!(job.queue, "mail.high-1");
        assert_eq!(job.key.as_deref(), Some("k"));
        assert_eq!(job.priority, -1000);
        assert_eq!(job.max_attempts, 100);
        assert_eq!(job.backoff.base_seconds, 3600);
        assert_eq!(job.run_at.to_rfc3339(), "2030-01-02T03:04:05+00:00");
    }

    #[test]
    fn partial_backoff_falls_back_to_defaults() {
        let job = spec(r#"{"name": "n", "backoff": {"base_seconds": 1}}"#)
            .validate(&JobDefaults::default(), Utc::now())
            .unwrap();
        assert_eq!(
            (job.backoff.base_seconds, job.backoff.cap_seconds),
            (1, 600)
        );
        // a base above the default cap needs an explicit cap
        let err = spec(r#"{"name": "n", "backoff": {"base_seconds": 900}}"#)
            .validate(&JobDefaults::default(), Utc::now())
            .unwrap_err();
        assert_eq!(fields(err), ["backoff.cap_seconds"]);
    }

    #[test]
    fn unknown_fields_are_rejected_at_parse_time() {
        assert!(serde_json::from_str::<JobSpec>(r#"{"name": "n", "nmae": 1}"#).is_err());
        assert!(serde_json::from_str::<JobSpec>(r#"{"name": "n", "backoff": {"x": 1}}"#).is_err());
        assert!(
            serde_json::from_str::<JobSpec>(r"{}").is_err(),
            "name is required"
        );
    }

    #[test]
    fn every_violation_is_reported_together() {
        let long = "x".repeat(501);
        let err = spec(&format!(
            r#"{{"name": "", "payload": [1], "queue": "has space", "key": "{long}",
                "priority": 1001, "max_attempts": 0,
                "backoff": {{"base_seconds": 0, "cap_seconds": -1}}}}"#
        ))
        .validate(&JobDefaults::default(), Utc::now())
        .unwrap_err();
        assert_eq!(
            fields(err),
            [
                "payload",
                "name",
                "queue",
                "key",
                "priority",
                "max_attempts",
                "backoff.base_seconds",
                "backoff.cap_seconds"
            ]
        );
    }

    #[test]
    fn boundaries() {
        let ok = |json: &str| {
            spec(json)
                .validate(&JobDefaults::default(), Utc::now())
                .is_ok()
        };
        assert!(
            ok(&format!(r#"{{"name": "{}"}}"#, "é".repeat(200))),
            "200 chars, 400 bytes"
        );
        assert!(!ok(&format!(r#"{{"name": "{}"}}"#, "é".repeat(201))));
        assert!(ok(&format!(
            r#"{{"name": "n", "queue": "{}"}}"#,
            "q".repeat(100)
        )));
        assert!(!ok(&format!(
            r#"{{"name": "n", "queue": "{}"}}"#,
            "q".repeat(101)
        )));
        assert!(!ok(r#"{"name": "n", "queue": ""}"#));
        assert!(!ok(r#"{"name": "n", "queue": "a/b"}"#));
        assert!(ok(&format!(
            r#"{{"name": "n", "key": "{}"}}"#,
            "k".repeat(500)
        )));
        assert!(ok(r#"{"name": "n", "priority": 1000}"#));
        assert!(!ok(r#"{"name": "n", "priority": -1001}"#));
        assert!(!ok(r#"{"name": "n", "max_attempts": 101}"#));
        assert!(!ok(
            r#"{"name": "n", "backoff": {"base_seconds": 3601, "cap_seconds": 4000}}"#
        ));
        for not_an_object in ["[]", "\"s\"", "1", "true", "null"] {
            let json = format!(r#"{{"name": "n", "payload": {not_an_object}}}"#);
            // JSON null means "absent" and becomes {}
            assert_eq!(ok(&json), not_an_object == "null", "{not_an_object}");
        }
    }

    #[test]
    fn payload_limit_is_on_the_raw_bytes() {
        let defaults = JobDefaults {
            payload_limit_bytes: 20,
            ..JobDefaults::default()
        };
        let exactly = r#"{"a":"0123456789ab"}"#; // 20 bytes
        assert_eq!(exactly.len(), 20);
        assert!(spec(&format!(r#"{{"name": "n", "payload": {exactly}}}"#))
            .validate(&defaults, Utc::now())
            .is_ok());
        let over = r#"{"a":"0123456789abc"}"#;
        match spec(&format!(r#"{{"name": "", "payload": {over}}}"#)).validate(&defaults, Utc::now())
        {
            Err(Error::PayloadTooLarge {
                what,
                actual,
                limit,
            }) => {
                assert_eq!((what, actual, limit), ("payload", 21, 20));
            }
            other => panic!("expected PayloadTooLarge (even with other problems), got {other:?}"),
        }
    }

    #[test]
    fn claim_requests_are_checked() {
        let claim = |worker: &str, names: Option<Vec<&str>>, lease, max| {
            ClaimRequest::new(
                "default".into(),
                worker.into(),
                names.map(|n| n.into_iter().map(str::to_owned).collect()),
                lease,
                max,
            )
        };
        assert!(claim("w1", None, 60, 1).is_ok());
        assert!(claim("w1", Some(vec!["a", "b"]), 5, 100).is_ok());
        assert_eq!(fields(claim("", None, 60, 1).unwrap_err()), ["worker_id"]);
        assert_eq!(
            fields(claim("w", Some(vec![]), 60, 1).unwrap_err()),
            ["names"]
        );
        assert_eq!(
            fields(claim("w", Some(vec![""]), 60, 1).unwrap_err()),
            ["name"]
        );
        assert_eq!(
            fields(claim("w", None, 4, 101).unwrap_err()),
            ["lease_seconds", "max"]
        );
        assert_eq!(
            fields(claim("w", None, 3601, 0).unwrap_err()),
            ["lease_seconds", "max"]
        );
        let bad_queue = ClaimRequest::new("no/slash".into(), "w".into(), None, 60, 1);
        assert_eq!(fields(bad_queue.unwrap_err()), ["queue"]);
        assert!(check_lease_seconds(5).is_ok());
        assert!(check_lease_seconds(4).is_err());
    }
}
