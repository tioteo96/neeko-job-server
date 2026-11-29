//! The worker protocol (`docs/SPEC.md` §5.4): claim (with long-poll), heartbeat,
//! ack, fail.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::{DateTime, Utc};
use neeko_core::validate::{check_lease_seconds, RESULT_LIMIT_BYTES};
use neeko_core::{ClaimRequest, Error, Job};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::Value;
use tokio::sync::broadcast;
use tokio::time::Instant;

use crate::auth::{Auth, Role};
use crate::error::ApiError;
use crate::extract::{job_id, JsonBody};
use crate::jobs::JobBody;
use crate::AppState;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ClaimBody {
    worker_id: String,
    #[serde(default)]
    names: Option<Vec<String>>,
    #[serde(default)]
    lease_seconds: Option<i32>,
    #[serde(default)]
    wait_seconds: u64,
    #[serde(default)]
    max: Option<i32>,
}

#[derive(Serialize)]
struct Claimed {
    jobs: Vec<ClaimedJob>,
}

#[derive(Serialize)]
struct ClaimedJob {
    attempt: i32,
    lease_expires_at: Option<DateTime<Utc>>,
    job: Job,
}

/// `POST /v1/queues/{queue}/claim`.
///
/// Long-poll: when nothing is claimable the request waits up to `wait_seconds`
/// (capped by `CLAIM_MAX_WAIT_SECONDS`) and tries again whenever the store reports a
/// wake-up for this queue, and at least every `claim_poll_interval` (1 s) in case a
/// notification was missed or a job simply became due. No database connection is
/// held while waiting. `204` when the wait ends empty-handed.
pub(crate) async fn claim(
    State(state): State<AppState>,
    auth: Auth,
    Path(queue): Path<String>,
    JsonBody(body): JsonBody<ClaimBody>,
) -> Result<Response, ApiError> {
    auth.require(Role::Worker)?;
    let request = ClaimRequest::new(
        queue,
        body.worker_id,
        body.names,
        body.lease_seconds
            .unwrap_or(state.config.default_lease_seconds),
        body.max.unwrap_or(1),
    )?;
    let wait = Duration::from_secs(body.wait_seconds).min(state.config.claim_max_wait);
    let deadline = Instant::now() + wait;
    // Subscribe before the first attempt: a job enqueued between an empty claim and
    // the wait below is then already in the channel.
    let mut wakeups = state.store.wakeups();
    loop {
        let jobs = state.store.claim(&request).await?;
        if !jobs.is_empty() {
            state.metrics.claim(&request.queue, true);
            let jobs = jobs
                .into_iter()
                .map(|job| ClaimedJob {
                    attempt: job.attempt,
                    lease_expires_at: job.lease_expires_at,
                    job,
                })
                .collect();
            return Ok(Json(Claimed { jobs }).into_response());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            state.metrics.claim(&request.queue, false);
            return Ok(StatusCode::NO_CONTENT.into_response());
        }
        tokio::select! {
            () = tokio::time::sleep(remaining.min(state.config.claim_poll_interval)) => {}
            () = woken(&mut wakeups, &request.queue) => {}
        }
    }
}

/// Resolves when `queue` gets a wake-up (or the channel overflowed, which may have
/// hidden one).
async fn woken(wakeups: &mut broadcast::Receiver<Arc<str>>, queue: &str) {
    loop {
        match wakeups.recv().await {
            Ok(name) if &*name == queue => return,
            Ok(_) => {}
            Err(broadcast::error::RecvError::Lagged(_)) => return,
            // The store is gone; leave the fallback poll in charge.
            Err(broadcast::error::RecvError::Closed) => std::future::pending().await,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HeartbeatBody {
    attempt: i32,
    #[serde(default)]
    lease_seconds: Option<i32>,
}

#[derive(Serialize)]
pub(crate) struct Lease {
    lease_expires_at: DateTime<Utc>,
}

/// `POST /v1/jobs/{id}/heartbeat` — extend the lease of the live attempt.
pub(crate) async fn heartbeat(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    JsonBody(body): JsonBody<HeartbeatBody>,
) -> Result<Json<Lease>, ApiError> {
    auth.require(Role::Worker)?;
    let lease_seconds = body
        .lease_seconds
        .unwrap_or(state.config.default_lease_seconds);
    check_lease_seconds(lease_seconds)?;
    let lease_expires_at = state
        .store
        .heartbeat(job_id(&id)?, body.attempt, lease_seconds)
        .await?;
    Ok(Json(Lease { lease_expires_at }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AckBody {
    attempt: i32,
    #[serde(default)]
    result: Option<Box<RawValue>>,
}

/// `POST /v1/jobs/{id}/ack` — `running → succeeded`.
pub(crate) async fn ack(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    JsonBody(body): JsonBody<AckBody>,
) -> Result<Json<JobBody>, ApiError> {
    auth.require(Role::Worker)?;
    let result = match body.result {
        None => None,
        Some(raw) if raw.get().len() > RESULT_LIMIT_BYTES => {
            return Err(Error::PayloadTooLarge {
                what: "result",
                actual: raw.get().len(),
                limit: RESULT_LIMIT_BYTES,
            }
            .into());
        }
        Some(raw) => Some(
            serde_json::from_str::<Value>(raw.get())
                .map_err(|e| ApiError::BadRequest(format!("invalid result: {e}")))?,
        ),
    };
    let job = state.store.ack(job_id(&id)?, body.attempt, result).await?;
    Ok(Json(JobBody { job }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FailBody {
    attempt: i32,
    error: FailError,
    #[serde(default = "yes")]
    retry: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct FailError {
    r#type: String,
    message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    traceback: Option<String>,
}

fn yes() -> bool {
    true
}

/// `POST /v1/jobs/{id}/fail` — `running → queued` (backoff) or `→ dead`.
pub(crate) async fn fail(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    JsonBody(body): JsonBody<FailBody>,
) -> Result<Json<JobBody>, ApiError> {
    auth.require(Role::Worker)?;
    let error = serde_json::to_value(&body.error).map_err(|_| ApiError::Internal)?;
    let job = state
        .store
        .fail(job_id(&id)?, body.attempt, error, body.retry)
        .await?;
    Ok(Json(JobBody { job }))
}
