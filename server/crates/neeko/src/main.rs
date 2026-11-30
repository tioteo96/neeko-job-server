//! `neeko` — the job server binary and operator CLI.
//!
//! `serve` runs the HTTP API with the reaper, the scheduler and the deliverer;
//! `migrate` applies the schema; `healthcheck` asks a running server whether it is
//! up (for container health checks). The rest (`jobs …`, `schedules …`,
//! `subscriptions …`, `deliveries …`, `tokens …`, `stats`, `reap-once`, `retention`)
//! is the operator's tool and talks to the database directly, so it works when the
//! server is down. Configuration is environment variables (`docs/SPEC.md` §8).

#![forbid(unsafe_code)]

mod cli;
mod settings;
mod telemetry;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::{Parser, Subcommand};
use neeko_api::deliverer::Deliverer;
use neeko_api::metrics::Metrics;
use neeko_api::reaper::Reaper;
use neeko_api::scheduler::Scheduler;
use neeko_api::{ApiConfig, AppState};
use neeko_core::{Clock, SecretsKey, SystemClock};
use neeko_store::{JobStore, ListenerStore, PgJobStore, Store};
use settings::{ServeSettings, Settings};

#[derive(Parser)]
#[command(name = "neeko", version, about = "neeko job server")]
struct Cli {
    #[command(flatten)]
    settings: Settings,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the HTTP server with the reaper, the scheduler and the deliverer.
    Serve(ServeSettings),
    /// Apply pending database migrations and exit.
    Migrate,
    /// Exit 0 if the server on this machine answers /healthz (for container health checks).
    Healthcheck {
        /// The server's address.
        #[arg(long, env = "BIND", default_value = "0.0.0.0:8080")]
        bind: String,
    },
    /// Inspect and manage jobs.
    #[command(subcommand)]
    Jobs(cli::JobsCommand),
    /// Manage cron schedules.
    #[command(subcommand)]
    Schedules(cli::SchedulesCommand),
    /// Manage webhook subscriptions.
    #[command(subcommand)]
    Subscriptions(cli::SubscriptionsCommand),
    /// Inspect and re-send webhook deliveries.
    #[command(subcommand)]
    Deliveries(cli::DeliveriesCommand),
    /// Manage API tokens.
    #[command(subcommand)]
    Tokens(cli::TokensCommand),
    /// Counts per queue and job name.
    Stats,
    /// Expire overdue leases once, now, and exit.
    ReapOnce,
    /// Delete succeeded and cancelled jobs (and delivered webhooks) older than N days.
    /// Dead jobs are kept.
    Retention {
        /// Delete what finished more than this many days ago.
        #[arg(long)]
        older_than_days: u32,
        /// Only report what would be deleted.
        #[arg(long)]
        dry_run: bool,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let Cli { settings, command } = Cli::parse();
    let _telemetry = telemetry::init(settings.log_format, &settings.log_level)?;

    if let Command::Healthcheck { bind } = &command {
        return cli::healthcheck(bind).await;
    }
    // Needs no database: it only makes up a token.
    if matches!(command, Command::Tokens(cli::TokensCommand::Generate)) {
        cli::generate();
        return Ok(());
    }
    // Validate everything before touching the network, so a bad value fails fast.
    let secrets_key = settings.secrets_key()?;
    let serve_config = match &command {
        Command::Serve(serve) => Some(serve.api_config(secrets_key.clone())?),
        _ => None,
    };
    let pool = neeko_store::connect(settings.database_url()?, &settings.pool()?)
        .await
        .context("connecting to DATABASE_URL")?;
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let store = PgJobStore::new(pool.clone(), Arc::clone(&clock));

    match command {
        Command::Healthcheck { .. } => unreachable!("handled above"),
        Command::Migrate => {
            neeko_store::migrate(&pool)
                .await
                .context("applying migrations")?;
            tracing::info!("migrations applied");
        }
        Command::Serve(serve_settings) => {
            if serve_settings.migrate {
                neeko_store::migrate(&pool)
                    .await
                    .context("applying migrations")?;
                tracing::info!("migrations applied");
            }
            let config = serve_config.expect("validated above");
            serve(&serve_settings, config, store, clock, secrets_key).await?;
        }
        Command::Jobs(command) => {
            cli::jobs(&store, command).await?;
            // e.g. `jobs retry`: tell running servers there is work.
            store.flush_wakeups().await?;
        }
        Command::Schedules(command) => {
            cli::schedules(&store, clock.as_ref(), command).await?;
            store.flush_wakeups().await?; // run-now: tell running servers there is work
        }
        Command::Subscriptions(command) => {
            cli::subscriptions(&store, secrets_key.as_ref(), command).await?;
        }
        Command::Deliveries(command) => cli::deliveries(&store, command).await?,
        Command::Tokens(command) => cli::tokens(&store, command).await?,
        Command::Stats => cli::stats(&store).await?,
        Command::ReapOnce => {
            let count = store.reap(clock.now()).await?;
            store.flush_wakeups().await?;
            println!("expired {count} lease(s)");
        }
        Command::Retention {
            older_than_days,
            dry_run,
        } => {
            let cutoff = clock.now() - chrono::TimeDelta::days(i64::from(older_than_days));
            let purged = store.purge_finished(cutoff, dry_run).await?;
            println!(
                "{} {} job(s) and {} delivered webhook(s) that finished before {}",
                if dry_run { "would delete" } else { "deleted" },
                purged.jobs,
                purged.deliveries,
                cutoff.format("%Y-%m-%dT%H:%M:%SZ"),
            );
        }
    }
    Ok(())
}

/// `neeko serve`: the API, the reaper, the scheduler and the deliverer, until a
/// shutdown signal.
async fn serve(
    settings: &ServeSettings,
    config: ApiConfig,
    store: PgJobStore,
    clock: Arc<dyn Clock>,
    secrets_key: Option<SecretsKey>,
) -> anyhow::Result<()> {
    if !config.tokens.is_empty() {
        tracing::warn!(
            count = config.tokens.len(),
            "BOOTSTRAP_TOKENS is set: static tokens are for local development only"
        );
    }
    let metrics = Arc::new(Metrics::default());
    let store = store
        .with_delivery_backoff(config.defaults.backoff)
        .with_observer(metrics.clone());
    store
        .start_listener()
        .await
        .context("subscribing to queue notifications")?;
    // Without the key, existing subscriptions could never be delivered to.
    let subscriptions = store.list_subscriptions().await?.len();
    anyhow::ensure!(
        secrets_key.is_some() || subscriptions == 0,
        "SECRETS_KEY is required: {subscriptions} subscription(s) exist"
    );
    let store: Arc<dyn Store> = Arc::new(store);
    let reaper = Reaper::spawn(
        Arc::clone(&store),
        Arc::clone(&clock),
        Duration::from_secs(settings.reaper_interval_seconds),
    );
    let scheduler = Scheduler::spawn(
        Arc::clone(&store),
        Arc::clone(&clock),
        Duration::from_secs(settings.scheduler_interval_seconds),
    );
    // No key, no subscriptions (creating one is refused): nothing to deliver.
    let deliverer = secrets_key.map(|key| {
        Deliverer::spawn(
            Arc::clone(&store),
            Arc::clone(&clock),
            key,
            settings.deliverer_concurrency,
            Duration::from_secs(1),
            metrics.clone(),
        )
    });
    let app = neeko_api::router(AppState::new(store, clock, config).with_metrics(metrics));
    let listener = tokio::net::TcpListener::bind(&settings.bind)
        .await
        .with_context(|| format!("binding {}", settings.bind))?;
    tracing::info!(bind = %settings.bind, version = env!("CARGO_PKG_VERSION"), "neeko listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("serving")?;
    reaper.stop();
    scheduler.stop();
    if let Some(deliverer) = &deliverer {
        deliverer.stop();
    }
    tracing::info!(
        reaper_expired_total = reaper.expired_total(),
        scheduler_enqueued_total = scheduler.enqueued_total(),
        deliveries_delivered_total = deliverer.as_ref().map(Deliverer::delivered_total),
        deliveries_failed_total = deliverer.as_ref().map(Deliverer::failed_total),
        "neeko stopped"
    );
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("install Ctrl+C handler");
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
    tracing::info!("shutdown signal received");
}
