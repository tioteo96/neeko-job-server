//! Schedules in PostgreSQL (`docs/SPEC.md` §11): storage and the scheduler tick.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use neeko_core::schedule::should_enqueue;
use neeko_core::{Conflict, CronSchedule, Error, Job, JobTemplate, NewSchedule, Schedule};
use sqlx::types::Json;
use uuid::Uuid;

use crate::{PgJobStore, Result, ScheduleStore, StoreError};

/// Advisory-lock key of the scheduler tick. ASCII `neeko` followed by task number 2.
pub const SCHEDULER_LOCK_KEY: i64 = 0x6e65_656b_6f00_0002;

/// Most schedules one tick handles; the rest are picked up by the next tick.
const TICK_BATCH: i64 = 100;

const NAME_CONSTRAINT: &str = "schedules_name_key";

struct ScheduleRow {
    id: Uuid,
    name: String,
    cron: String,
    timezone: String,
    job_template: Json<JobTemplate>,
    enabled: bool,
    skip_missed: bool,
    last_enqueued_at: Option<DateTime<Utc>>,
    next_run_at: DateTime<Utc>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl From<ScheduleRow> for Schedule {
    fn from(row: ScheduleRow) -> Self {
        Self {
            id: row.id,
            name: row.name,
            cron: row.cron,
            timezone: row.timezone,
            job: row.job_template.0,
            enabled: row.enabled,
            skip_missed: row.skip_missed,
            last_enqueued_at: row.last_enqueued_at,
            next_run_at: row.next_run_at,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }
    }
}

/// `sqlx::query_as!` for statements returning schedule rows: `$head`, the column
/// list, then `$tail`.
macro_rules! schedule_query {
    ($head:tt, $tail:tt $(, $arg:expr)* $(,)?) => {
        sqlx::query_as!(
            ScheduleRow,
            $head
                + r#"id, name, cron, timezone, job_template AS "job_template: Json<JobTemplate>",
                     enabled, skip_missed, last_enqueued_at, next_run_at, created_at, updated_at "#
                + $tail
            $(, $arg)*
        )
    };
}

impl PgJobStore {
    /// Enqueue a schedule's job at `now` on `executor`. `Ok(None)` when the key kept
    /// changing hands (the caller treats that as "not created").
    async fn enqueue_from_schedule(
        executor: &mut sqlx::PgConnection,
        schedule: &Schedule,
        now: DateTime<Utc>,
    ) -> Result<Option<(Job, bool)>> {
        let job = schedule.job.instantiate(&schedule.name, now);
        let id = Uuid::now_v7();
        for _ in 0..4 {
            if let Some(stored) = Self::try_enqueue(&mut *executor, id, &job, now).await? {
                let created = stored.id == id;
                return Ok(Some((stored, created)));
            }
        }
        Ok(None)
    }
}

#[async_trait]
impl ScheduleStore for PgJobStore {
    async fn create_schedule(&self, schedule: NewSchedule) -> Result<Schedule> {
        let now = self.clock.now();
        let outcome = schedule_query!(
            "INSERT INTO schedules (id, name, cron, timezone, job_template, skip_missed,
                                    next_run_at, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8) RETURNING ",
            "",
            Uuid::now_v7(),
            schedule.name,
            schedule.cron,
            schedule.timezone,
            Json(&schedule.job) as _,
            schedule.skip_missed,
            schedule.next_run_at,
            now,
        )
        .fetch_one(&self.pool)
        .await;
        match outcome {
            Ok(row) => {
                let created = Schedule::from(row);
                tracing::info!(schedule_id = %created.id, name = %created.name, cron = %created.cron,
                    timezone = %created.timezone, next_run_at = %created.next_run_at, "schedule created");
                Ok(created)
            }
            Err(sqlx::Error::Database(db)) if db.constraint() == Some(NAME_CONSTRAINT) => {
                Err(Conflict::NameTaken {
                    name: schedule.name,
                }
                .into())
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn get_schedule(&self, id: Uuid) -> Result<Schedule> {
        let row = schedule_query!("SELECT ", "FROM schedules WHERE id = $1", id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.ok_or(Error::NotFound("schedule"))?.into())
    }

    async fn list_schedules(&self) -> Result<Vec<Schedule>> {
        let rows = schedule_query!("SELECT ", "FROM schedules ORDER BY name")
            .fetch_all(&self.pool)
            .await?;
        Ok(rows.into_iter().map(Schedule::from).collect())
    }

    async fn delete_schedule(&self, id: Uuid) -> Result<()> {
        let deleted = sqlx::query!("DELETE FROM schedules WHERE id = $1", id)
            .execute(&self.pool)
            .await?
            .rows_affected();
        if deleted == 0 {
            return Err(Error::NotFound("schedule").into());
        }
        tracing::info!(schedule_id = %id, "schedule deleted");
        Ok(())
    }

    async fn set_schedule_enabled(&self, id: Uuid, enabled: bool) -> Result<Schedule> {
        let now = self.clock.now();
        let current = self.get_schedule(id).await?;
        // Resuming starts from now: fire times that passed while paused are not run.
        let next_run_at = if enabled && !current.enabled {
            CronSchedule::parse(&current.cron, &current.timezone)?
                .next_after(now)
                .ok_or_else(|| Error::invalid("cron", "this expression never fires"))?
        } else {
            current.next_run_at
        };
        let row = schedule_query!(
            "UPDATE schedules SET enabled = $2, next_run_at = $3, updated_at = $4
              WHERE id = $1 RETURNING ",
            "",
            id,
            enabled,
            next_run_at,
            now,
        )
        .fetch_optional(&self.pool)
        .await?;
        let schedule = Schedule::from(row.ok_or(Error::NotFound("schedule"))?);
        tracing::info!(schedule_id = %id, name = %schedule.name, enabled, "schedule {}",
            if enabled { "resumed" } else { "paused" });
        Ok(schedule)
    }

    async fn run_schedule_now(&self, id: Uuid) -> Result<(Job, bool)> {
        let now = self.clock.now();
        let schedule = self.get_schedule(id).await?;
        let mut tx = self.pool.begin().await?;
        let (job, created) = Self::enqueue_from_schedule(&mut tx, &schedule, now)
            .await?
            .ok_or(StoreError::Contention(
                "run-now: the key's queued job kept changing",
            ))?;
        if created {
            sqlx::query!(
                "UPDATE schedules SET last_enqueued_at = $2, updated_at = $2 WHERE id = $1",
                id,
                now
            )
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        if created {
            self.wake(&job.queue);
        }
        tracing::info!(schedule_id = %id, name = %schedule.name, job_id = %job.id, created,
            "schedule run now");
        Ok((job, created))
    }

    async fn run_due_schedules(&self, now: DateTime<Utc>) -> Result<usize> {
        let mut tx = self.pool.begin().await?;
        let locked = sqlx::query_scalar!(
            r#"SELECT pg_try_advisory_xact_lock($1) AS "locked!""#,
            SCHEDULER_LOCK_KEY
        )
        .fetch_one(&mut *tx)
        .await?;
        if !locked {
            return Ok(0); // another replica is scheduling
        }
        let due = schedule_query!(
            "SELECT ",
            "FROM schedules WHERE enabled AND next_run_at <= $1
              ORDER BY next_run_at LIMIT $2 FOR UPDATE",
            now,
            TICK_BATCH,
        )
        .fetch_all(&mut *tx)
        .await?;

        let mut created_jobs = Vec::new();
        for schedule in due.into_iter().map(Schedule::from) {
            // The expression was validated when the schedule was written; if it no
            // longer parses or has no future, pause the schedule rather than spin.
            let next = CronSchedule::parse(&schedule.cron, &schedule.timezone)
                .ok()
                .and_then(|cron| cron.next_after(now));
            let Some(next) = next else {
                tracing::error!(schedule_id = %schedule.id, name = %schedule.name,
                    cron = %schedule.cron, "schedule has no next fire time; pausing it");
                sqlx::query!(
                    "UPDATE schedules SET enabled = false, updated_at = $2 WHERE id = $1",
                    schedule.id,
                    now
                )
                .execute(&mut *tx)
                .await?;
                continue;
            };
            self.observer.schedule_tick(&schedule.name);
            let enqueue = should_enqueue(schedule.next_run_at, now, schedule.skip_missed);
            let outcome = if enqueue {
                Self::enqueue_from_schedule(&mut tx, &schedule, now).await?
            } else {
                None
            };
            let created = outcome.as_ref().is_some_and(|(_, created)| *created);
            sqlx::query!(
                "UPDATE schedules
                    SET next_run_at = $2, updated_at = $3,
                        last_enqueued_at = CASE WHEN $4 THEN $3 ELSE last_enqueued_at END
                  WHERE id = $1",
                schedule.id,
                next,
                now,
                created,
            )
            .execute(&mut *tx)
            .await?;
            tracing::info!(
                schedule_id = %schedule.id, name = %schedule.name, due = %schedule.next_run_at,
                next_run_at = %next,
                job_id = outcome.as_ref().map(|(job, _)| job.id.to_string()),
                outcome = match (&outcome, enqueue) {
                    (Some((_, true)), _) => "enqueued",
                    (Some((_, false)), _) => "deduplicated",
                    (None, true) => "contended",
                    (None, false) => "skipped_missed",
                },
                "schedule tick"
            );
            if let Some((job, true)) = outcome {
                created_jobs.push(job);
            }
        }
        tx.commit().await?;
        for job in &created_jobs {
            tracing::info!(job_id = %job.id, name = %job.name, queue = %job.queue, attempt = 0,
                from = "none", to = "queued", "job transition");
            self.wake(&job.queue);
        }
        Ok(created_jobs.len())
    }
}
