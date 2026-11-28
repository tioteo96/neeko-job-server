//! neeko persistence — PostgreSQL behind the `JobStore` trait (ADR-003).
//!
//! Step 1 ships the connection helpers and the embedded migrations only. Step 2 adds
//! the `JobStore` trait and its PostgreSQL implementation (enqueue, claim with
//! `FOR UPDATE SKIP LOCKED`, heartbeat, ack, fail, cancel, retry, reap, get, list,
//! stats) with one transaction per operation, plus LISTEN/NOTIFY for long-poll claims.
//!
//! Migrations live in `server/migrations/` and are embedded at compile time, so the
//! binary can migrate without the source tree (`neeko migrate`).

#![forbid(unsafe_code)]

use sqlx::migrate::Migrator;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

/// All SQL migrations, embedded. `0001_schema.sql` is the full v0 data model.
pub static MIGRATOR: Migrator = sqlx::migrate!("../../migrations");

/// Open a connection pool to `database_url` with `pool_size` connections.
pub async fn connect(database_url: &str, pool_size: u32) -> Result<PgPool, sqlx::Error> {
    PgPoolOptions::new()
        .max_connections(pool_size)
        .connect(database_url)
        .await
}

/// Apply every migration not yet applied. Safe to run on every start.
pub async fn migrate(pool: &PgPool) -> Result<(), sqlx::migrate::MigrateError> {
    MIGRATOR.run(pool).await
}

/// `true` when the database has every embedded migration applied (what `/readyz`
/// checks, so a replica on an older schema never reports ready).
pub async fn schema_is_current(pool: &PgPool) -> Result<bool, sqlx::Error> {
    let Some(latest) = MIGRATOR.iter().map(|m| m.version).max() else {
        return Ok(true);
    };
    let applied: Option<i64> =
        sqlx::query_scalar("SELECT max(version) FROM _sqlx_migrations WHERE success")
            .fetch_one(pool)
            .await?;
    Ok(applied == Some(latest))
}
