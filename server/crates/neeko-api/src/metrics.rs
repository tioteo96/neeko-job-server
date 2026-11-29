//! `/metrics` in the Prometheus text format (`docs/SPEC.md` §13).
//!
//! Counters and histograms are kept in this process and start at zero when it
//! starts; Prometheus adds replicas up and handles resets. The job gauges are read
//! from the database when scraped, at most once every [`GAUGE_CACHE`], so they are
//! the same whichever replica answers.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use neeko_core::{AttemptOutcome, QueueStats};
use neeko_store::{Observer, Store, StoreError};

/// How long the gauges read from the database are reused.
pub const GAUGE_CACHE: Duration = Duration::from_secs(5);

/// Buckets of `job_attempt_duration_seconds`: handlers run from milliseconds to minutes.
const ATTEMPT_BUCKETS: &[f64] = &[
    0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0,
];
/// Buckets of `http_request_duration_seconds`: the hot path is around a millisecond;
/// a long-poll claim may be held for 30 s.
const HTTP_BUCKETS: &[f64] = &[
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

struct Histogram {
    bounds: &'static [f64],
    /// Observations at or below each bound (cumulative, as Prometheus wants them).
    buckets: Vec<u64>,
    sum: f64,
    count: u64,
}

impl Histogram {
    fn new(bounds: &'static [f64]) -> Self {
        Self {
            bounds,
            buckets: vec![0; bounds.len()],
            sum: 0.0,
            count: 0,
        }
    }

    fn observe(&mut self, value: f64) {
        for (bucket, bound) in self.buckets.iter_mut().zip(self.bounds) {
            if value <= *bound {
                *bucket += 1;
            }
        }
        self.sum += value;
        self.count += 1;
    }
}

type Counters<K> = Mutex<BTreeMap<K, u64>>;
type Histograms<K> = Mutex<BTreeMap<K, Histogram>>;

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Everything this process counts.
#[derive(Default)]
pub struct Metrics {
    attempts: Counters<(String, &'static str)>,
    attempt_duration: Histograms<String>,
    claims: Counters<(String, &'static str)>,
    schedule_ticks: Counters<String>,
    deliveries: Counters<(String, &'static str)>,
    http: Histograms<(String, String, u16)>,
    reaper_expired: AtomicU64,
    gauges: tokio::sync::Mutex<Option<(Instant, Vec<QueueStats>)>>,
}

impl Metrics {
    /// A claim request ended: with jobs, or empty-handed.
    pub fn claim(&self, queue: &str, got_jobs: bool) {
        let result = if got_jobs { "job" } else { "empty" };
        *locked(&self.claims)
            .entry((queue.to_owned(), result))
            .or_default() += 1;
    }

    /// A webhook delivery attempt ended.
    pub fn delivery(&self, event: &str, delivered: bool) {
        let result = if delivered { "delivered" } else { "failed" };
        *locked(&self.deliveries)
            .entry((event.to_owned(), result))
            .or_default() += 1;
    }

    /// An HTTP request was answered. `route` is the route's pattern, not the path.
    pub fn http_request(&self, route: &str, method: &str, status: u16, elapsed: Duration) {
        locked(&self.http)
            .entry((route.to_owned(), method.to_owned(), status))
            .or_insert_with(|| Histogram::new(HTTP_BUCKETS))
            .observe(elapsed.as_secs_f64());
    }

    /// The whole exposition. Reads the job gauges from `store` unless a recent copy
    /// is at hand.
    pub async fn render(&self, store: &dyn Store) -> Result<String, StoreError> {
        let stats = {
            let mut cached = self.gauges.lock().await;
            match &*cached {
                Some((at, stats)) if at.elapsed() < GAUGE_CACHE => stats.clone(),
                _ => {
                    let stats = store.stats().await?;
                    *cached = Some((Instant::now(), stats.clone()));
                    stats
                }
            }
        };
        let mut out = String::with_capacity(4096);
        Self::render_gauges(&mut out, &stats);
        self.render_counters(&mut out);
        self.render_histograms(&mut out);
        Ok(out)
    }

    fn render_gauges(out: &mut String, stats: &[QueueStats]) {
        type Pick = fn(&QueueStats) -> i64;
        let gauges: [(&str, &str, Pick); 3] = [
            (
                "jobs_queued",
                "Jobs waiting to be claimed (including ones not yet due).",
                |s| s.queued,
            ),
            (
                "jobs_running",
                "Jobs claimed by a worker and not yet finished.",
                |s| s.running,
            ),
            (
                "jobs_dead",
                "Dead letters: jobs that failed for good and await an operator.",
                |s| s.dead,
            ),
        ];
        for (name, help, pick) in gauges {
            header(out, name, help, "gauge");
            for row in stats {
                let labels = [("queue", row.queue.as_str()), ("name", row.name.as_str())];
                sample(out, name, &labels, pick(row));
            }
        }
        header(
            out,
            "oldest_queued_age_seconds",
            "How long the oldest due job in the queue has been waiting to be claimed.",
            "gauge",
        );
        let mut oldest: BTreeMap<&str, f64> = BTreeMap::new();
        for row in stats {
            if let Some(age) = row.oldest_queued_age_seconds {
                let entry = oldest.entry(row.queue.as_str()).or_insert(0.0);
                *entry = entry.max(age);
            }
        }
        // A queue with nothing due is reported as 0: "no backlog", not "no data".
        for row in stats {
            oldest.entry(row.queue.as_str()).or_insert(0.0);
        }
        for (queue, age) in oldest {
            sample(out, "oldest_queued_age_seconds", &[("queue", queue)], age);
        }
    }

    fn render_counters(&self, out: &mut String) {
        header(
            out,
            "job_attempts_total",
            "Attempts that ended, by job name and outcome.",
            "counter",
        );
        for ((name, outcome), count) in &*locked(&self.attempts) {
            sample(
                out,
                "job_attempts_total",
                &[("name", name), ("outcome", outcome)],
                count,
            );
        }
        header(
            out,
            "claims_total",
            "Claim requests answered, by queue and result.",
            "counter",
        );
        for ((queue, result), count) in &*locked(&self.claims) {
            sample(
                out,
                "claims_total",
                &[("queue", queue), ("result", result)],
                count,
            );
        }
        header(
            out,
            "reaper_expired_total",
            "Leases this process expired.",
            "counter",
        );
        sample(
            out,
            "reaper_expired_total",
            &[],
            self.reaper_expired.load(Ordering::Relaxed),
        );
        header(
            out,
            "schedule_ticks_total",
            "Times a schedule's fire time was handled by this process.",
            "counter",
        );
        for (name, count) in &*locked(&self.schedule_ticks) {
            sample(out, "schedule_ticks_total", &[("name", name)], count);
        }
        header(
            out,
            "deliveries_total",
            "Webhook delivery attempts, by event and result.",
            "counter",
        );
        for ((event, result), count) in &*locked(&self.deliveries) {
            sample(
                out,
                "deliveries_total",
                &[("event", event), ("result", result)],
                count,
            );
        }
    }

    fn render_histograms(&self, out: &mut String) {
        header(
            out,
            "job_attempt_duration_seconds",
            "How long attempts ran, from claim to outcome, by job name.",
            "histogram",
        );
        for (name, histogram) in &*locked(&self.attempt_duration) {
            histogram_samples(
                out,
                "job_attempt_duration_seconds",
                &[("name", name)],
                histogram,
            );
        }
        header(
            out,
            "http_request_duration_seconds",
            "How long requests took, by route pattern, method and status.",
            "histogram",
        );
        for ((route, method, status), histogram) in &*locked(&self.http) {
            let status = status.to_string();
            let labels = [
                ("route", route.as_str()),
                ("method", method),
                ("status", &status),
            ];
            histogram_samples(out, "http_request_duration_seconds", &labels, histogram);
        }
    }
}

impl Observer for Metrics {
    fn attempt_finished(&self, name: &str, outcome: AttemptOutcome, duration: Option<Duration>) {
        *locked(&self.attempts)
            .entry((name.to_owned(), outcome.as_str()))
            .or_default() += 1;
        if outcome == AttemptOutcome::LeaseExpired {
            self.reaper_expired.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(duration) = duration {
            locked(&self.attempt_duration)
                .entry(name.to_owned())
                .or_insert_with(|| Histogram::new(ATTEMPT_BUCKETS))
                .observe(duration.as_secs_f64());
        }
    }

    fn schedule_tick(&self, name: &str) {
        *locked(&self.schedule_ticks)
            .entry(name.to_owned())
            .or_default() += 1;
    }
}

fn header(out: &mut String, name: &str, help: &str, kind: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

fn sample(out: &mut String, name: &str, labels: &[(&str, &str)], value: impl std::fmt::Display) {
    out.push_str(name);
    write_labels(out, labels, None);
    let _ = writeln!(out, " {value}");
}

fn write_labels(out: &mut String, labels: &[(&str, &str)], le: Option<&str>) {
    if labels.is_empty() && le.is_none() {
        return;
    }
    out.push('{');
    let mut first = true;
    for (key, value) in labels.iter().copied().chain(le.map(|le| ("le", le))) {
        if !first {
            out.push(',');
        }
        first = false;
        let _ = write!(out, "{key}=\"");
        for c in value.chars() {
            match c {
                '\\' => out.push_str("\\\\"),
                '"' => out.push_str("\\\""),
                '\n' => out.push_str("\\n"),
                c => out.push(c),
            }
        }
        out.push('"');
    }
    out.push('}');
}

fn histogram_samples(out: &mut String, name: &str, labels: &[(&str, &str)], histogram: &Histogram) {
    for (bound, count) in histogram.bounds.iter().zip(&histogram.buckets) {
        let _ = write!(out, "{name}_bucket");
        write_labels(out, labels, Some(&bound.to_string()));
        let _ = writeln!(out, " {count}");
    }
    let _ = write!(out, "{name}_bucket");
    write_labels(out, labels, Some("+Inf"));
    let _ = writeln!(out, " {}", histogram.count);
    sample(out, &format!("{name}_sum"), labels, histogram.sum);
    sample(out, &format!("{name}_count"), labels, histogram.count);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histograms_are_cumulative() {
        let mut histogram = Histogram::new(&[0.1, 1.0, 10.0]);
        for value in [0.05, 0.1, 0.5, 5.0, 50.0] {
            histogram.observe(value);
        }
        assert_eq!(
            histogram.buckets,
            [2, 3, 4],
            "a bound includes its own value"
        );
        assert_eq!(histogram.count, 5);
        assert!((histogram.sum - 55.65).abs() < 1e-9);
        let mut out = String::new();
        histogram_samples(&mut out, "d", &[("name", "a")], &histogram);
        assert_eq!(
            out,
            "d_bucket{name=\"a\",le=\"0.1\"} 2\nd_bucket{name=\"a\",le=\"1\"} 3\n\
             d_bucket{name=\"a\",le=\"10\"} 4\nd_bucket{name=\"a\",le=\"+Inf\"} 5\n\
             d_sum{name=\"a\"} 55.65\nd_count{name=\"a\"} 5\n"
        );
    }

    #[test]
    fn label_values_are_escaped() {
        let mut out = String::new();
        sample(&mut out, "m", &[("name", "a\"b\\c\nd")], 1);
        assert_eq!(out, "m{name=\"a\\\"b\\\\c\\nd\"} 1\n");
        let mut bare = String::new();
        sample(&mut bare, "m", &[], 7);
        assert_eq!(bare, "m 7\n");
    }

    #[test]
    fn counters_count() {
        let metrics = Metrics::default();
        metrics.claim("default", true);
        metrics.claim("default", false);
        metrics.claim("default", false);
        metrics.delivery("job.dead", false);
        metrics.attempt_finished(
            "a",
            AttemptOutcome::Succeeded,
            Some(Duration::from_millis(200)),
        );
        metrics.attempt_finished("a", AttemptOutcome::LeaseExpired, None);
        metrics.schedule_tick("nightly");
        metrics.http_request("/v1/jobs", "POST", 201, Duration::from_millis(2));
        let mut out = String::new();
        metrics.render_counters(&mut out);
        metrics.render_histograms(&mut out);
        for line in [
            "claims_total{queue=\"default\",result=\"empty\"} 2",
            "claims_total{queue=\"default\",result=\"job\"} 1",
            "deliveries_total{event=\"job.dead\",result=\"failed\"} 1",
            "job_attempts_total{name=\"a\",outcome=\"succeeded\"} 1",
            "job_attempts_total{name=\"a\",outcome=\"lease_expired\"} 1",
            "reaper_expired_total 1",
            "schedule_ticks_total{name=\"nightly\"} 1",
            "job_attempt_duration_seconds_bucket{name=\"a\",le=\"0.25\"} 1",
            "job_attempt_duration_seconds_count{name=\"a\"} 1",
            "http_request_duration_seconds_bucket{route=\"/v1/jobs\",method=\"POST\",status=\"201\",le=\"0.0025\"} 1",
            "# TYPE http_request_duration_seconds histogram",
        ] {
            assert!(out.lines().any(|l| l == line), "missing {line:?} in\n{out}");
        }
    }
}
