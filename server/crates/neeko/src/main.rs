//! `neeko` — the job server binary and operator CLI.
//!
//! Step 1: `serve` (operations endpoints only) and `migrate`. Step 2 adds the job
//! commands (`jobs list|show|cancel|retry|delete`, `stats`, `reap-once`); later steps
//! add schedules, subscriptions, deliveries and tokens. Configuration is environment
//! variables (`docs/SPEC.md` §8); every command fails fast on a bad value.

#![forbid(unsafe_code)]

use anyhow::Context;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(name = "neeko", version, about = "neeko job server")]
struct Cli {
    /// PostgreSQL connection string.
    #[arg(long, env = "DATABASE_URL")]
    database_url: String,

    /// Connection pool size.
    #[arg(long, env = "DATABASE_POOL_SIZE", default_value_t = 16)]
    database_pool_size: u32,

    /// `json` (default) or `pretty`.
    #[arg(long, env = "LOG_FORMAT", default_value = "json")]
    log_format: String,

    /// Log level / filter (tracing `EnvFilter` syntax).
    #[arg(long, env = "LOG_LEVEL", default_value = "info")]
    log_level: String,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the HTTP server.
    Serve {
        /// Address to listen on.
        #[arg(long, env = "BIND", default_value = "0.0.0.0:8080")]
        bind: String,
    },
    /// Apply pending database migrations and exit.
    Migrate,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    init_tracing(&cli.log_format, &cli.log_level)?;

    let pool = neeko_store::connect(&cli.database_url, cli.database_pool_size)
        .await
        .context("connecting to DATABASE_URL")?;

    match cli.command {
        Command::Migrate => {
            neeko_store::migrate(&pool)
                .await
                .context("applying migrations")?;
            tracing::info!("migrations applied");
        }
        Command::Serve { bind } => {
            let app = neeko_api::router(neeko_api::AppState { pool });
            let listener = tokio::net::TcpListener::bind(&bind)
                .await
                .with_context(|| format!("binding {bind}"))?;
            tracing::info!(%bind, "neeko listening");
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown_signal())
                .await
                .context("serving")?;
        }
    }
    Ok(())
}

fn init_tracing(format: &str, level: &str) -> anyhow::Result<()> {
    let filter =
        EnvFilter::try_new(level).with_context(|| format!("invalid LOG_LEVEL {level:?}"))?;
    match format {
        "json" => tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .init(),
        "pretty" => tracing_subscriber::fmt()
            .pretty()
            .with_env_filter(filter)
            .init(),
        other => anyhow::bail!("invalid LOG_FORMAT {other:?} (expected json or pretty)"),
    }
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
