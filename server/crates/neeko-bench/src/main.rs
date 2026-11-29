//! Hot-path benchmark (`make bench`): enqueue, claim and ack against the PostgreSQL
//! at `DATABASE_URL`, at several levels of concurrency, in two layers:
//!
//! - `store` — calling the `JobStore` directly: what the database round trip costs;
//! - `http`  — through the real router on a loopback socket with an HTTP client:
//!   what a producer or worker sees (auth, JSON, validation included).
//!
//! Each phase runs `--jobs` operations split over N concurrent workers and reports
//! p50/p99 latency and throughput. Rows live in a queue of their own and are deleted
//! afterwards. Numbers depend on the machine and on where PostgreSQL's WAL lands;
//! compare runs on the same setup.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use clap::Parser;
use neeko_api::auth::Role;
use neeko_api::{ApiConfig, AppState};
use neeko_core::{ClaimRequest, Clock, JobDefaults, JobSpec, SystemClock};
use neeko_store::{JobStore, PgJobStore, PoolConfig};
use serde_json::{json, Value};
use tokio::sync::Mutex;

#[derive(Parser)]
#[command(about = "neeko hot-path benchmark")]
struct Args {
    /// PostgreSQL to benchmark against.
    #[arg(long, env = "DATABASE_URL")]
    database_url: String,
    /// Operations per phase.
    #[arg(long, default_value_t = 4000)]
    jobs: usize,
    /// Concurrency levels to run.
    #[arg(long, value_delimiter = ',', default_value = "1,8,32")]
    workers: Vec<usize>,
    /// Connection pool size (the server default is 16).
    #[arg(long, default_value_t = 16)]
    pool: u32,
    /// Layers to run.
    #[arg(long, value_delimiter = ',', default_value = "store,http")]
    layers: Vec<String>,
}

const TOKEN: &str = "bench-admin-token";

/// One way of performing the three hot-path operations.
#[derive(Clone)]
enum Driver {
    Store(Arc<PgJobStore>),
    Http {
        client: reqwest::Client,
        base: String,
    },
}

impl Driver {
    async fn enqueue(&self, queue: &str) -> anyhow::Result<()> {
        let body = json!({"name": "bench", "queue": queue, "payload": {"n": 1, "to": "someone@example.com"}});
        match self {
            Self::Store(store) => {
                let spec: JobSpec = serde_json::from_value(body)?;
                let job = spec.validate(&JobDefaults::default(), SystemClock.now())?;
                store.enqueue(job).await?;
            }
            Self::Http { client, base } => {
                let response = client
                    .post(format!("{base}/v1/jobs"))
                    .bearer_auth(TOKEN)
                    .json(&body)
                    .send()
                    .await?;
                anyhow::ensure!(response.status() == 201, "enqueue: {}", response.status());
                response.bytes().await?;
            }
        }
        Ok(())
    }

    /// Claim one job; returns its id and attempt.
    async fn claim(&self, queue: &str, worker: &str) -> anyhow::Result<(String, i64)> {
        match self {
            Self::Store(store) => {
                let request = ClaimRequest::new(queue.to_owned(), worker.to_owned(), None, 60, 1)?;
                let job = store.claim(&request).await?.pop().context("claim: empty")?;
                Ok((job.id.to_string(), i64::from(job.attempt)))
            }
            Self::Http { client, base } => {
                let response = client
                    .post(format!("{base}/v1/queues/{queue}/claim"))
                    .bearer_auth(TOKEN)
                    .json(&json!({"worker_id": worker}))
                    .send()
                    .await?;
                anyhow::ensure!(response.status() == 200, "claim: {}", response.status());
                let body: Value = response.json().await?;
                let claimed = &body["jobs"][0];
                Ok((
                    claimed["job"]["id"]
                        .as_str()
                        .context("claim: no id")?
                        .to_owned(),
                    claimed["attempt"].as_i64().context("claim: no attempt")?,
                ))
            }
        }
    }

    async fn ack(&self, id: &str, attempt: i64) -> anyhow::Result<()> {
        match self {
            Self::Store(store) => {
                store
                    .ack(id.parse()?, i32::try_from(attempt)?, None)
                    .await?;
            }
            Self::Http { client, base } => {
                let response = client
                    .post(format!("{base}/v1/jobs/{id}/ack"))
                    .bearer_auth(TOKEN)
                    .json(&json!({"attempt": attempt}))
                    .send()
                    .await?;
                anyhow::ensure!(response.status() == 200, "ack: {}", response.status());
                response.bytes().await?;
            }
        }
        Ok(())
    }
}

/// Run `total` operations over `workers` tasks; returns every latency and the wall time.
async fn phase<F, Fut>(
    total: usize,
    workers: usize,
    op: F,
) -> anyhow::Result<(Vec<Duration>, Duration)>
where
    F: Fn(usize) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = anyhow::Result<()>> + Send,
{
    let next = Arc::new(AtomicUsize::new(0));
    let op = Arc::new(op);
    let started = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for worker in 0..workers {
        let (next, op) = (Arc::clone(&next), Arc::clone(&op));
        tasks.spawn(async move {
            let mut latencies = Vec::with_capacity(total / workers + 1);
            while next.fetch_add(1, Ordering::Relaxed) < total {
                let begun = Instant::now();
                op(worker).await?;
                latencies.push(begun.elapsed());
            }
            anyhow::Ok(latencies)
        });
    }
    let mut all = Vec::with_capacity(total);
    while let Some(joined) = tasks.join_next().await {
        all.extend(joined??);
    }
    Ok((all, started.elapsed()))
}

fn report(
    layer: &str,
    operation: &str,
    workers: usize,
    mut latencies: Vec<Duration>,
    wall: Duration,
) {
    latencies.sort_unstable();
    let percentile = |p: usize| latencies[(latencies.len() * p / 100).min(latencies.len() - 1)];
    #[allow(clippy::cast_precision_loss)]
    let throughput = latencies.len() as f64 / wall.as_secs_f64();
    println!(
        "| {layer:<5} | {operation:<7} | {workers:>7} | {:>8.2} | {:>8.2} | {throughput:>8.0} |",
        percentile(50).as_secs_f64() * 1e3,
        percentile(99).as_secs_f64() * 1e3,
    );
}

async fn run(layer: &str, driver: Driver, workers: usize, jobs: usize) -> anyhow::Result<()> {
    let queue = format!("bench-{}", uuid::Uuid::now_v7().simple());

    let (d, q) = (driver.clone(), queue.clone());
    let (latencies, wall) = phase(jobs, workers, move |_| {
        let (d, q) = (d.clone(), q.clone());
        async move { d.enqueue(&q).await }
    })
    .await?;
    report(layer, "enqueue", workers, latencies, wall);

    let claimed = Arc::new(Mutex::new(Vec::with_capacity(jobs)));
    let (d, q, sink) = (driver.clone(), queue.clone(), Arc::clone(&claimed));
    let (latencies, wall) = phase(jobs, workers, move |worker| {
        let (d, q, sink) = (d.clone(), q.clone(), Arc::clone(&sink));
        async move {
            let job = d.claim(&q, &format!("bench-{worker}")).await?;
            sink.lock().await.push(job);
            Ok(())
        }
    })
    .await?;
    report(layer, "claim", workers, latencies, wall);

    let (d, source) = (driver.clone(), Arc::clone(&claimed));
    let (latencies, wall) = phase(jobs, workers, move |_| {
        let (d, source) = (d.clone(), Arc::clone(&source));
        async move {
            let (id, attempt) = source.lock().await.pop().context("ack: nothing claimed")?;
            d.ack(&id, attempt).await
        }
    })
    .await?;
    report(layer, "ack", workers, latencies, wall);
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let pool = neeko_store::connect(
        &args.database_url,
        &PoolConfig {
            max_connections: args.pool,
            ..PoolConfig::default()
        },
    )
    .await
    .context("connecting to DATABASE_URL")?;
    neeko_store::migrate(&pool).await?;
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let store = Arc::new(PgJobStore::new(pool.clone(), Arc::clone(&clock)));
    store.start_listener().await?;

    let app = neeko_api::router(AppState::new(
        store.clone(),
        clock,
        ApiConfig {
            tokens: [(TOKEN.to_owned(), Role::Admin)].into(),
            ..ApiConfig::default()
        },
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, app).await });

    println!(
        "{} operations per phase, pool of {} connections\n",
        args.jobs, args.pool
    );
    println!("| layer | op      | workers | p50 (ms) | p99 (ms) |    ops/s |");
    println!("|-------|---------|--------:|---------:|---------:|---------:|");
    for layer in &args.layers {
        let driver = match layer.as_str() {
            "store" => Driver::Store(Arc::clone(&store)),
            "http" => Driver::Http {
                client: reqwest::Client::new(),
                base: base.clone(),
            },
            other => anyhow::bail!("unknown layer {other:?} (expected store or http)"),
        };
        for &workers in &args.workers {
            // a short warm-up so connections are open and statements prepared
            run_quiet(driver.clone(), workers).await?;
            run(layer, driver.clone(), workers, args.jobs).await?;
        }
    }

    sqlx::query("DELETE FROM jobs WHERE queue LIKE 'bench-%'")
        .execute(&pool)
        .await?;
    Ok(())
}

/// Warm-up: a few operations per worker, results discarded.
async fn run_quiet(driver: Driver, workers: usize) -> anyhow::Result<()> {
    let queue = format!("bench-warmup-{}", uuid::Uuid::now_v7().simple());
    let count = workers * 4;
    let (d, q) = (driver.clone(), queue.clone());
    phase(count, workers, move |_| {
        let (d, q) = (d.clone(), q.clone());
        async move { d.enqueue(&q).await }
    })
    .await?;
    phase(count, workers, move |worker| {
        let (d, q) = (driver.clone(), queue.clone());
        async move {
            let (id, attempt) = d.claim(&q, &format!("warm-{worker}")).await?;
            d.ack(&id, attempt).await
        }
    })
    .await?;
    Ok(())
}
