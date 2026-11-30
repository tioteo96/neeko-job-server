//! Subscriptions and deliveries in PostgreSQL (`docs/SPEC.md` §12).
//!
//! Delivery rows are *created* by the job transitions in `postgres.rs`, inside the
//! transition's own statement. This module is everything after that: listing, the
//! deliverer's lease, recording an attempt, re-sending.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use neeko_core::{
    backoff_delay_at, Conflict, Delivery, DeliveryStatus, DueDelivery, Error, NewSubscription,
    Subscription,
};
use serde_json::Value;
use uuid::Uuid;

use crate::{ListenerStore, PgJobStore, Result};

/// Advisory-lock key of the deliverer's lease step. ASCII `neeko`, task number 3.
pub const DELIVERER_LOCK_KEY: i64 = 0x6e65_656b_6f00_0003;

/// A delivery being sent is leased for the subscription's timeout plus this margin;
/// if the process dies mid-send, the delivery becomes due again after that.
pub const DELIVERY_LEASE_MARGIN_SECONDS: i32 = 15;

/// Most deliveries one lease step hands out.
const LEASE_BATCH: i64 = 500;

struct DeliveryRow {
    id: Uuid,
    subscription_id: Uuid,
    event_id: Uuid,
    event: String,
    job_id: Uuid,
    payload: Value,
    attempt: i32,
    status: String,
    next_attempt_at: DateTime<Utc>,
    last_response: Option<Value>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl TryFrom<DeliveryRow> for Delivery {
    type Error = sqlx::Error;

    fn try_from(row: DeliveryRow) -> std::result::Result<Self, sqlx::Error> {
        Ok(Self {
            id: row.id,
            subscription_id: row.subscription_id,
            event_id: row.event_id,
            event: row.event,
            job_id: row.job_id,
            payload: row.payload,
            attempt: row.attempt,
            status: row
                .status
                .parse()
                .map_err(|e| sqlx::Error::Decode(Box::new(e)))?,
            next_attempt_at: row.next_attempt_at,
            last_response: row.last_response,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }
}

#[async_trait]
impl ListenerStore for PgJobStore {
    async fn create_subscription(
        &self,
        id: Uuid,
        subscription: &NewSubscription,
        secret_ciphertext: &[u8],
    ) -> Result<Subscription> {
        let now = self.clock.now();
        let created = sqlx::query_as!(
            Subscription,
            "INSERT INTO subscriptions (id, events, names, url, secret_ciphertext, enabled,
                                        timeout_seconds, max_attempts, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)
             RETURNING id, events, names, url, enabled, timeout_seconds, max_attempts,
                       created_at, updated_at",
            id,
            &subscription.events,
            subscription.names.as_deref(),
            subscription.url,
            secret_ciphertext,
            subscription.enabled,
            subscription.timeout_seconds,
            subscription.max_attempts,
            now,
        )
        .fetch_one(&self.pool)
        .await?;
        tracing::info!(subscription_id = %id, url = %created.url, events = ?created.events,
            "subscription created");
        Ok(created)
    }

    async fn get_subscription(&self, id: Uuid) -> Result<Subscription> {
        let found = sqlx::query_as!(
            Subscription,
            "SELECT id, events, names, url, enabled, timeout_seconds, max_attempts,
                    created_at, updated_at
               FROM subscriptions WHERE id = $1",
            id
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(found.ok_or(Error::NotFound("subscription"))?)
    }

    async fn list_subscriptions(&self) -> Result<Vec<Subscription>> {
        Ok(sqlx::query_as!(
            Subscription,
            "SELECT id, events, names, url, enabled, timeout_seconds, max_attempts,
                    created_at, updated_at
               FROM subscriptions ORDER BY id"
        )
        .fetch_all(&self.pool)
        .await?)
    }

    async fn delete_subscription(&self, id: Uuid) -> Result<()> {
        let deleted = sqlx::query!("DELETE FROM subscriptions WHERE id = $1", id)
            .execute(&self.pool)
            .await?
            .rows_affected();
        if deleted == 0 {
            return Err(Error::NotFound("subscription").into());
        }
        tracing::info!(subscription_id = %id, "subscription deleted");
        Ok(())
    }

    async fn set_subscription_enabled(&self, id: Uuid, enabled: bool) -> Result<Subscription> {
        let updated = sqlx::query_as!(
            Subscription,
            "UPDATE subscriptions SET enabled = $2, updated_at = $3 WHERE id = $1
             RETURNING id, events, names, url, enabled, timeout_seconds, max_attempts,
                       created_at, updated_at",
            id,
            enabled,
            self.clock.now(),
        )
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("subscription"))?;
        tracing::info!(subscription_id = %id, enabled, "subscription {}",
            if enabled { "resumed" } else { "paused" });
        Ok(updated)
    }

    async fn list_deliveries(
        &self,
        subscription_id: Uuid,
        status: Option<DeliveryStatus>,
        limit: i64,
    ) -> Result<Vec<Delivery>> {
        self.get_subscription(subscription_id).await?;
        let rows = sqlx::query_as!(
            DeliveryRow,
            "SELECT id, subscription_id, event_id, event, job_id, payload, attempt, status,
                    next_attempt_at, last_response, created_at, updated_at
               FROM deliveries
              WHERE subscription_id = $1 AND ($2::text IS NULL OR status = $2)
              ORDER BY seq DESC LIMIT $3",
            subscription_id,
            status.map(DeliveryStatus::as_str),
            limit,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(Delivery::try_from)
            .collect::<std::result::Result<_, _>>()?)
    }

    async fn redeliver(&self, delivery_id: Uuid) -> Result<Delivery> {
        let now = self.clock.now();
        let row = sqlx::query_as!(
            DeliveryRow,
            "UPDATE deliveries
                SET status = 'pending', attempt = 0, next_attempt_at = $2, updated_at = $2
              WHERE id = $1 AND (locked_until IS NULL OR locked_until < $2)
            RETURNING id, subscription_id, event_id, event, job_id, payload, attempt, status,
                      next_attempt_at, last_response, created_at, updated_at",
            delivery_id,
            now,
        )
        .fetch_optional(&self.pool)
        .await?;
        if let Some(row) = row {
            tracing::info!(delivery_id = %delivery_id, "delivery queued for redelivery");
            return Ok(row.try_into()?);
        }
        let exists = sqlx::query_scalar!("SELECT 1 FROM deliveries WHERE id = $1", delivery_id)
            .fetch_optional(&self.pool)
            .await?
            .is_some();
        Err(if exists {
            Conflict::DeliveryInFlight.into()
        } else {
            Error::NotFound("delivery").into()
        })
    }

    async fn lease_due_deliveries(
        &self,
        now: DateTime<Utc>,
        per_subscription: i32,
    ) -> Result<Vec<DueDelivery>> {
        let mut tx = self.pool.begin().await?;
        let locked = sqlx::query_scalar!(
            r#"SELECT pg_try_advisory_xact_lock($1) AS "locked!""#,
            DELIVERER_LOCK_KEY
        )
        .fetch_one(&mut *tx)
        .await?;
        if !locked {
            return Ok(Vec::new()); // another replica is delivering
        }
        // `free`: how many more each enabled subscription may have in flight (a paused
        // subscription gets none: what was already waiting for it stays waiting).
        // `picked`: for each, that many of its oldest due deliveries, read off an
        // index in order of occurrence — the cost does not grow with the backlog.
        let rows = sqlx::query!(
            r#"WITH free AS (
                 SELECT s.id,
                        $2::int - (SELECT count(*) FROM deliveries b
                                    WHERE b.subscription_id = s.id AND b.locked_until >= $1
                                      AND b.status IN ('pending', 'failed')) AS slots
                   FROM subscriptions s
                  WHERE s.enabled
               ), picked AS (
                 SELECT due.id
                   FROM free
                  CROSS JOIN LATERAL (
                        SELECT d.id FROM deliveries d
                         WHERE d.subscription_id = free.id AND d.status IN ('pending', 'failed')
                           AND d.next_attempt_at <= $1
                           AND (d.locked_until IS NULL OR d.locked_until < $1)
                         ORDER BY d.seq
                         LIMIT greatest(free.slots, 0)) due
                  LIMIT $3
               )
               UPDATE deliveries d
                  SET attempt = d.attempt + 1, updated_at = $1,
                      locked_until = $1::timestamptz + make_interval(secs => s.timeout_seconds + $4::int)
                 FROM picked, subscriptions s
                WHERE d.id = picked.id AND s.id = d.subscription_id
            RETURNING d.id, d.subscription_id, d.event_id, d.event, d.job_id, d.payload, d.attempt,
                      d.status, d.next_attempt_at, d.last_response, d.created_at, d.updated_at,
                      d.seq, s.url, s.secret_ciphertext, s.timeout_seconds, s.max_attempts"#,
            now,
            per_subscription,
            LEASE_BATCH,
            DELIVERY_LEASE_MARGIN_SECONDS,
        )
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;

        let mut leased = Vec::with_capacity(rows.len());
        for row in rows {
            let delivery = Delivery::try_from(DeliveryRow {
                id: row.id,
                subscription_id: row.subscription_id,
                event_id: row.event_id,
                event: row.event,
                job_id: row.job_id,
                payload: row.payload,
                attempt: row.attempt,
                status: row.status,
                next_attempt_at: row.next_attempt_at,
                last_response: row.last_response,
                created_at: row.created_at,
                updated_at: row.updated_at,
            })?;
            leased.push((
                row.seq,
                DueDelivery {
                    delivery,
                    url: row.url,
                    secret_ciphertext: row.secret_ciphertext,
                    timeout_seconds: row.timeout_seconds,
                    max_attempts: row.max_attempts,
                },
            ));
        }
        leased.sort_by_key(|(seq, _)| *seq);
        Ok(leased.into_iter().map(|(_, due)| due).collect())
    }

    async fn record_delivery(
        &self,
        due: &DueDelivery,
        delivered: bool,
        response: Value,
    ) -> Result<Option<DeliveryStatus>> {
        let now = self.clock.now();
        let attempt = due.delivery.attempt;
        let (status, next_attempt_at) = if delivered {
            (DeliveryStatus::Delivered, now)
        } else if attempt >= due.max_attempts {
            (DeliveryStatus::Dead, now)
        } else {
            // the same policy as job retries: exponential, capped, full jitter
            let delay = backoff_delay_at(self.delivery_backoff, attempt, self.jitter());
            (DeliveryStatus::Failed, now + delay)
        };
        let updated = sqlx::query!(
            "UPDATE deliveries
                SET status = $3, next_attempt_at = $4, last_response = $5, locked_until = NULL,
                    updated_at = $6
              WHERE id = $1 AND attempt = $2 AND status IN ('pending', 'failed')",
            due.delivery.id,
            attempt,
            status.as_str(),
            next_attempt_at,
            response,
            now,
        )
        .execute(&self.pool)
        .await?
        .rows_affected();
        if updated == 0 {
            return Ok(None);
        }
        tracing::info!(
            delivery_id = %due.delivery.id, subscription_id = %due.delivery.subscription_id,
            event = %due.delivery.event, job_id = %due.delivery.job_id, attempt,
            status = status.as_str(), "delivery attempt recorded"
        );
        Ok(Some(status))
    }
}
