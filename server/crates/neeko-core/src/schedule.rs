//! Cron schedules (`docs/SPEC.md` §11): when a schedule fires, and what a scheduler
//! tick does with a fire time it finds in the past.

use std::str::FromStr;

use chrono::{DateTime, TimeDelta, Utc};
use chrono_tz::Tz;
use croner::parser::{CronParser, Seconds, Year};

use crate::error::{Error, FieldIssue};

/// A due fire time older than this was *missed* (the server was down, or the
/// schedule's lock was held elsewhere), not merely noticed a tick late.
pub const MISSED_AFTER: TimeDelta = TimeDelta::seconds(60);

/// How many upcoming fire times responses carry, for the caller to sanity-check.
pub const PREVIEW_FIRE_TIMES: usize = 5;

/// A parsed cron expression in a time zone.
///
/// Syntax: the five fields `minute hour day-of-month month day-of-week`, or one of
/// the aliases `@hourly`, `@daily`, `@weekly`, `@monthly`, `@yearly`. No seconds field.
///
/// Fire times are computed on the wall clock of the schedule's zone and returned in
/// UTC. Across a daylight-saving change:
/// - a job at a fixed time that does not exist that day (the clocks skip it) fires
///   once, at the first instant after the gap;
/// - a job at a fixed time that happens twice fires once, the first time;
/// - a job with a wildcard or step in the minute or hour (`*/15 * * * *`) keeps to
///   the wall clock: nothing in the skipped hour, both passes of the repeated one.
#[derive(Debug, Clone)]
pub struct CronSchedule {
    cron: croner::Cron,
    zone: Tz,
}

impl CronSchedule {
    /// Parse and validate. Problems are reported against the fields `cron` and
    /// `timezone`.
    pub fn parse(expression: &str, timezone: &str) -> Result<Self, Error> {
        let mut issues = Vec::new();
        let zone = Tz::from_str(timezone).map_err(|_| {
            issues.push(FieldIssue::new(
                "timezone",
                format!("{timezone:?} is not an IANA time zone name (for example \"Europe/Berlin\" or \"UTC\")"),
            ));
        });
        let cron = CronParser::builder()
            .seconds(Seconds::Disallowed)
            .year(Year::Disallowed)
            .build()
            .parse(expression.trim())
            .map_err(|e| {
                issues.push(FieldIssue::new(
                    "cron",
                    format!("not a five-field cron expression or alias: {e}"),
                ));
            });
        match (cron, zone) {
            (Ok(cron), Ok(zone)) => {
                let schedule = Self { cron, zone };
                // An expression can be well-formed and still never fire (31 February).
                if schedule.next_after(Utc::now()).is_none() {
                    return Err(Error::invalid("cron", "this expression never fires"));
                }
                Ok(schedule)
            }
            _ => Err(Error::Validation(issues)),
        }
    }

    /// The first fire time strictly after `after`, or `None` if there is none.
    pub fn next_after(&self, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.cron
            .find_next_occurrence(&after.with_timezone(&self.zone), false)
            .ok()
            .map(|at| at.with_timezone(&Utc))
    }

    /// The next `count` fire times strictly after `after`.
    pub fn upcoming(&self, after: DateTime<Utc>, count: usize) -> Vec<DateTime<Utc>> {
        let mut times = Vec::with_capacity(count);
        let mut cursor = after;
        while times.len() < count {
            let Some(next) = self.next_after(cursor) else {
                break;
            };
            times.push(next);
            cursor = next;
        }
        times
    }
}

/// Should a tick at `now` enqueue a run for the fire time `due` it found in the past?
///
/// Catch-up policy: however many fire times were missed, a tick enqueues **at most
/// one** run and then moves the schedule to the next fire time after `now`. With
/// `skip_missed`, a fire time that is more than [`MISSED_AFTER`] in the past enqueues
/// nothing at all.
pub fn should_enqueue(due: DateTime<Utc>, now: DateTime<Utc>, skip_missed: bool) -> bool {
    !(skip_missed && now - due > MISSED_AFTER)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(text: &str) -> DateTime<Utc> {
        text.parse().unwrap()
    }

    fn fields(error: Error) -> Vec<&'static str> {
        match error {
            Error::Validation(issues) => issues.into_iter().map(|i| i.field).collect(),
            other => panic!("expected a validation error, got {other:?}"),
        }
    }

    #[test]
    fn five_fields_and_aliases_parse() {
        for expression in [
            "* * * * *",
            "*/5 * * * *",
            "0 9 * * 1-5",
            "30 2 1 * *",
            "0 0 * * SUN",
            "15,45 8-18/2 * JAN,JUL MON",
            "@hourly",
            "@daily",
            "@weekly",
            "@monthly",
            "@yearly",
            "  0 12 * * *  ",
        ] {
            assert!(
                CronSchedule::parse(expression, "UTC").is_ok(),
                "{expression}"
            );
        }
    }

    #[test]
    fn invalid_expressions_and_zones_are_validation_errors() {
        for expression in [
            "",
            "* * * *",
            "0 * * * * *", // six fields: seconds are not supported
            "0 0 0 1 1 * 2030",
            "60 * * * *",
            "* 24 * * *",
            "every minute",
            "@reboot",
            "0 0 31 2 *", // well-formed, never fires
        ] {
            let error = CronSchedule::parse(expression, "UTC").expect_err(expression);
            assert_eq!(fields(error), ["cron"], "{expression}");
        }
        for zone in ["", "Mars/Olympus", "CEST", "+02:00"] {
            let error = CronSchedule::parse("* * * * *", zone).expect_err(zone);
            assert_eq!(fields(error), ["timezone"], "{zone}");
        }
        let both = CronSchedule::parse("nope", "nowhere").unwrap_err();
        assert_eq!(fields(both), ["timezone", "cron"]);
    }

    #[test]
    fn next_fire_time_is_strictly_after() {
        let every_five = CronSchedule::parse("*/5 * * * *", "UTC").unwrap();
        assert_eq!(
            every_five.next_after(utc("2026-03-01T10:02:11Z")),
            Some(utc("2026-03-01T10:05:00Z"))
        );
        assert_eq!(
            every_five.next_after(utc("2026-03-01T10:05:00Z")),
            Some(utc("2026-03-01T10:10:00Z")),
            "a fire time is not its own successor"
        );
        let hourly = CronSchedule::parse("@hourly", "UTC").unwrap();
        assert_eq!(
            hourly.next_after(utc("2026-12-31T23:00:00Z")),
            Some(utc("2027-01-01T00:00:00Z"))
        );
        let weekly = CronSchedule::parse("@weekly", "UTC").unwrap();
        // 2026-03-01 is a Sunday
        assert_eq!(
            weekly.next_after(utc("2026-02-25T12:00:00Z")),
            Some(utc("2026-03-01T00:00:00Z"))
        );
        let weekdays = CronSchedule::parse("0 9 * * 1-5", "UTC").unwrap();
        // from a Friday morning after 09:00 to Monday
        assert_eq!(
            weekdays.next_after(utc("2026-02-27T09:00:00Z")),
            Some(utc("2026-03-02T09:00:00Z"))
        );
    }

    #[test]
    fn fire_times_follow_the_zone_and_are_returned_in_utc() {
        let daily = CronSchedule::parse("0 9 * * *", "Europe/Berlin").unwrap();
        // winter: CET = UTC+1; summer: CEST = UTC+2
        assert_eq!(
            daily.next_after(utc("2026-01-15T00:00:00Z")),
            Some(utc("2026-01-15T08:00:00Z"))
        );
        assert_eq!(
            daily.next_after(utc("2026-07-15T00:00:00Z")),
            Some(utc("2026-07-15T07:00:00Z"))
        );
        let tokyo = CronSchedule::parse("@daily", "Asia/Tokyo").unwrap();
        assert_eq!(
            tokyo.next_after(utc("2026-01-15T00:00:00Z")),
            Some(utc("2026-01-15T15:00:00Z"))
        );
        assert_eq!(
            daily.upcoming(utc("2026-03-27T12:00:00Z"), 5),
            [
                utc("2026-03-28T08:00:00Z"),
                utc("2026-03-29T07:00:00Z"), // the clocks went forward that night
                utc("2026-03-30T07:00:00Z"),
                utc("2026-03-31T07:00:00Z"),
                utc("2026-04-01T07:00:00Z"),
            ]
        );
    }

    /// Europe/Berlin, 29 March 2026: 02:00 CET jumps to 03:00 CEST (01:00 UTC).
    #[test]
    fn spring_forward() {
        let before = utc("2026-03-28T12:00:00Z");
        // A fixed time inside the gap fires once, at the first instant after it…
        let in_gap = CronSchedule::parse("30 2 * * *", "Europe/Berlin").unwrap();
        assert_eq!(
            in_gap.upcoming(before, 3),
            [
                utc("2026-03-29T01:00:00Z"), // 03:00 CEST, standing in for 02:30
                utc("2026-03-30T00:30:00Z"), // 02:30 CEST
                utc("2026-03-31T00:30:00Z"),
            ]
        );
        // …so a daily job still runs exactly once that day, 23 hours after the last.
        let midnight = CronSchedule::parse("0 0 * * *", "Europe/Berlin").unwrap();
        assert_eq!(
            midnight.upcoming(before, 2),
            [utc("2026-03-28T23:00:00Z"), utc("2026-03-29T22:00:00Z")]
        );
        // An interval job keeps to the wall clock: nothing between 02:00 and 03:00.
        let half_hourly = CronSchedule::parse("*/30 * * * *", "Europe/Berlin").unwrap();
        assert_eq!(
            half_hourly.upcoming(utc("2026-03-29T00:15:00Z"), 3),
            [
                utc("2026-03-29T00:30:00Z"), // 01:30 CET
                utc("2026-03-29T01:00:00Z"), // 03:00 CEST: the next wall-clock half hour
                utc("2026-03-29T01:30:00Z"), // 03:30 CEST
            ]
        );
    }

    /// Europe/Berlin, 25 October 2026: 03:00 CEST falls back to 02:00 CET (01:00 UTC).
    #[test]
    fn fall_back() {
        // A fixed time that happens twice fires once, the first time (CEST).
        let ambiguous = CronSchedule::parse("30 2 * * *", "Europe/Berlin").unwrap();
        assert_eq!(
            ambiguous.upcoming(utc("2026-10-24T12:00:00Z"), 3),
            [
                utc("2026-10-25T00:30:00Z"), // 02:30 CEST — not again at 02:30 CET
                utc("2026-10-26T01:30:00Z"), // 02:30 CET
                utc("2026-10-27T01:30:00Z"),
            ]
        );
        // An interval job fires in both passes of the repeated hour.
        let half_hourly = CronSchedule::parse("*/30 * * * *", "Europe/Berlin").unwrap();
        assert_eq!(
            half_hourly.upcoming(utc("2026-10-25T00:15:00Z"), 4),
            [
                utc("2026-10-25T00:30:00Z"), // 02:30 CEST
                utc("2026-10-25T01:00:00Z"), // 02:00 CET
                utc("2026-10-25T01:30:00Z"), // 02:30 CET
                utc("2026-10-25T02:00:00Z"), // 03:00 CET
            ]
        );
        // and a daily job is 25 hours apart that night
        let daily = CronSchedule::parse("0 12 * * *", "Europe/Berlin").unwrap();
        assert_eq!(
            daily.upcoming(utc("2026-10-24T11:00:00Z"), 2),
            [utc("2026-10-25T11:00:00Z"), utc("2026-10-26T11:00:00Z")]
        );
    }

    #[test]
    fn southern_hemisphere_transitions() {
        // Australia/Sydney: 4 October 2026 02:00 AEST → 03:00 AEDT; 5 April 2026 03:00 → 02:00.
        let job = CronSchedule::parse("30 2 * * *", "Australia/Sydney").unwrap();
        assert_eq!(
            job.next_after(utc("2026-10-03T12:00:00Z")),
            Some(utc("2026-10-03T16:00:00Z"))
        );
        assert_eq!(
            job.upcoming(utc("2026-04-04T12:00:00Z"), 2),
            [utc("2026-04-04T15:30:00Z"), utc("2026-04-05T16:30:00Z")]
        );
    }

    #[test]
    fn catch_up_enqueues_at_most_one_run() {
        let now = utc("2026-03-01T12:00:00Z");
        let on_time = now - TimeDelta::seconds(4);
        let an_hour_ago = now - TimeDelta::hours(1);
        // default: one run, however late
        assert!(should_enqueue(on_time, now, false));
        assert!(should_enqueue(an_hour_ago, now, false));
        // skip_missed: only a fire time noticed in time
        assert!(should_enqueue(on_time, now, true));
        assert!(should_enqueue(now - MISSED_AFTER, now, true));
        assert!(!should_enqueue(
            now - MISSED_AFTER - TimeDelta::seconds(1),
            now,
            true
        ));
        assert!(!should_enqueue(an_hour_ago, now, true));
        // and the schedule then moves past everything it missed in one step
        let every_five = CronSchedule::parse("*/5 * * * *", "UTC").unwrap();
        assert_eq!(
            every_five.next_after(now),
            Some(utc("2026-03-01T12:05:00Z"))
        );
    }
}
