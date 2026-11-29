//! Housekeeping (`neeko retention`): removing what nobody needs any more.

use chrono::{DateTime, Utc};

use crate::{PgJobStore, Result};

/// Rows deleted per statement, so a large purge never holds long locks or produces
/// one huge transaction.
const PURGE_BATCH: i64 = 1000;

/// What a purge removed (or, for a dry run, would remove).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Purged {
    /// `succeeded` and `cancelled` jobs, with their attempt rows.
    pub jobs: u64,
    /// `delivered` webhook deliveries.
    pub deliveries: u64,
}

impl PgJobStore {
    /// Delete `succeeded` and `cancelled` jobs that finished before `older_than`, and
    /// `delivered` deliveries last touched before it. **Dead** jobs and dead
    /// deliveries are kept: they are waiting for an operator. With `dry_run`, only
    /// count.
    pub async fn purge_finished(&self, older_than: DateTime<Utc>, dry_run: bool) -> Result<Purged> {
        if dry_run {
            let jobs = sqlx::query_scalar!(
                r#"SELECT count(*) AS "count!" FROM jobs
                    WHERE status IN ('succeeded', 'cancelled') AND finished_at < $1"#,
                older_than
            )
            .fetch_one(&self.pool)
            .await?;
            let deliveries = sqlx::query_scalar!(
                r#"SELECT count(*) AS "count!" FROM deliveries
                    WHERE status = 'delivered' AND updated_at < $1"#,
                older_than
            )
            .fetch_one(&self.pool)
            .await?;
            return Ok(Purged {
                jobs: u64::try_from(jobs).unwrap_or(0),
                deliveries: u64::try_from(deliveries).unwrap_or(0),
            });
        }
        let mut purged = Purged::default();
        loop {
            let deleted = sqlx::query!(
                "DELETE FROM jobs WHERE id IN (
                     SELECT id FROM jobs
                      WHERE status IN ('succeeded', 'cancelled') AND finished_at < $1
                      LIMIT $2 FOR UPDATE SKIP LOCKED)",
                older_than,
                PURGE_BATCH,
            )
            .execute(&self.pool)
            .await?
            .rows_affected();
            purged.jobs += deleted;
            if deleted == 0 {
                break;
            }
        }
        loop {
            let deleted = sqlx::query!(
                "DELETE FROM deliveries WHERE id IN (
                     SELECT id FROM deliveries
                      WHERE status = 'delivered' AND updated_at < $1
                      LIMIT $2 FOR UPDATE SKIP LOCKED)",
                older_than,
                PURGE_BATCH,
            )
            .execute(&self.pool)
            .await?
            .rows_affected();
            purged.deliveries += deleted;
            if deleted == 0 {
                break;
            }
        }
        tracing::info!(jobs = purged.jobs, deliveries = purged.deliveries, %older_than, "retention: purged");
        Ok(purged)
    }
}
