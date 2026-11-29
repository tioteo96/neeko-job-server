//! Smoke test: the embedded migrations apply to a real PostgreSQL and create the
//! v0 schema. Needs `DATABASE_URL` (see the Makefile / docker-compose.yml).

use std::env;

fn database_url() -> String {
    env::var("DATABASE_URL")
        .expect("DATABASE_URL must point at a PostgreSQL (run `make db`); neeko tests never use an in-memory substitute")
}

#[tokio::test]
async fn migrations_apply_and_create_the_schema() {
    let pool = neeko_store::connect(&database_url(), &neeko_store::PoolConfig::default())
        .await
        .expect("connect");
    neeko_store::migrate(&pool).await.expect("migrate");
    assert!(neeko_store::schema_is_current(&pool)
        .await
        .expect("version check"));

    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT table_name FROM information_schema.tables \
         WHERE table_schema = 'public' AND table_type = 'BASE TABLE' ORDER BY 1",
    )
    .fetch_all(&pool)
    .await
    .expect("list tables");
    for expected in [
        "jobs",
        "job_attempts",
        "schedules",
        "subscriptions",
        "deliveries",
    ] {
        assert!(
            tables.iter().any(|t| t == expected),
            "missing table {expected}: {tables:?}"
        );
    }

    let indexes: Vec<String> =
        sqlx::query_scalar("SELECT indexname FROM pg_indexes WHERE tablename = 'jobs' ORDER BY 1")
            .fetch_all(&pool)
            .await
            .expect("list indexes");
    for expected in [
        "jobs_claim_idx",
        "jobs_key_queued_uidx",
        "jobs_key_running_idx",
        "jobs_reaper_idx",
        "jobs_name_created_idx",
        "jobs_status_created_idx",
    ] {
        assert!(
            indexes.iter().any(|i| i == expected),
            "missing index {expected}: {indexes:?}"
        );
    }
}
