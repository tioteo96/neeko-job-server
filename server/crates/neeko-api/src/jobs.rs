//! Producer and admin routes (`docs/SPEC.md` §5.3).

use std::collections::HashMap;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use neeko_core::{Error, Job, JobAttempt, JobPage, JobSpec, JobStatus, ListFilter};
use serde::Serialize;

use crate::auth::{Auth, Role};
use crate::error::ApiError;
use crate::extract::{job_id, JsonBody};
use crate::AppState;

/// Default and maximum page size of `GET /v1/jobs`.
const LIST_DEFAULT_LIMIT: i64 = 100;
const LIST_MAX_LIMIT: i64 = 1000;

/// `{job}` — the body of every response about one job.
#[derive(Serialize)]
pub(crate) struct JobBody {
    pub job: Job,
}

/// `{job, deduplicated}` — the response of `POST /v1/jobs`.
#[derive(Serialize)]
pub(crate) struct Enqueued {
    pub job: Job,
    pub deduplicated: bool,
}

#[derive(Serialize)]
pub(crate) struct JobWithAttempts {
    #[serde(flatten)]
    job: Job,
    attempts: Vec<JobAttempt>,
}

#[derive(Serialize)]
pub(crate) struct JobDetail {
    job: JobWithAttempts,
}

/// `POST /v1/jobs` — `201` when created, `200` + `deduplicated: true` when a queued
/// job already holds the key.
pub(crate) async fn enqueue(
    State(state): State<AppState>,
    auth: Auth,
    JsonBody(spec): JsonBody<JobSpec>,
) -> Result<(StatusCode, Json<Enqueued>), ApiError> {
    auth.require(Role::Producer)?;
    let job = spec.validate(&state.config.defaults, state.clock.now())?;
    let (job, created) = state.store.enqueue(job).await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        Json(Enqueued {
            job,
            deduplicated: !created,
        }),
    ))
}

/// `GET /v1/jobs/{id}` — the job with its attempt history.
pub(crate) async fn show(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<Json<JobDetail>, ApiError> {
    auth.require(Role::Producer)?;
    let id = job_id(&id)?;
    let job = state.store.get(id).await?;
    let attempts = state.store.attempts(id).await?;
    Ok(Json(JobDetail {
        job: JobWithAttempts { job, attempts },
    }))
}

/// `GET /v1/jobs` — newest first, filtered, paged by cursor.
pub(crate) async fn list(
    State(state): State<AppState>,
    auth: Auth,
    Query(mut query): Query<HashMap<String, String>>,
) -> Result<Json<JobPage>, ApiError> {
    auth.require(Role::Admin)?;
    // An empty value (`?status=&name=x`) means "no filter".
    let mut take = |name: &str| query.remove(name).filter(|value| !value.is_empty());
    let status = take("status")
        .map(|raw| {
            raw.parse::<JobStatus>()
                .map_err(|e| Error::invalid("status", e.to_string()))
        })
        .transpose()?;
    let limit = match take("limit") {
        None => LIST_DEFAULT_LIMIT,
        Some(raw) => raw
            .parse::<i64>()
            .ok()
            .filter(|limit| (1..=LIST_MAX_LIMIT).contains(limit))
            .ok_or_else(|| {
                Error::invalid("limit", format!("must be between 1 and {LIST_MAX_LIMIT}"))
            })?,
    };
    let cursor = take("cursor")
        .map(|raw| {
            raw.parse()
                .map_err(|_| Error::invalid("cursor", "must be a next_cursor from a previous page"))
        })
        .transpose()?;
    let filter = ListFilter {
        status,
        name: take("name"),
        queue: take("queue"),
        key: take("key"),
        limit,
        cursor,
    };
    if let Some(unknown) = query.keys().next() {
        return Err(ApiError::BadRequest(format!(
            "unknown query parameter {unknown:?}"
        )));
    }
    Ok(Json(state.store.list(&filter).await?))
}

/// `POST /v1/jobs/{id}/cancel` — `queued → cancelled`.
pub(crate) async fn cancel(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<Json<JobBody>, ApiError> {
    auth.require(Role::Producer)?;
    let job = state.store.cancel(job_id(&id)?).await?;
    Ok(Json(JobBody { job }))
}

/// `POST /v1/jobs/{id}/retry` — `dead → queued`.
pub(crate) async fn retry(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<Json<JobBody>, ApiError> {
    auth.require(Role::Admin)?;
    let job = state.store.retry(job_id(&id)?).await?;
    Ok(Json(JobBody { job }))
}

/// `DELETE /v1/jobs/{id}` — terminal jobs only.
pub(crate) async fn delete(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    auth.require(Role::Admin)?;
    state.store.delete(job_id(&id)?).await?;
    Ok(StatusCode::NO_CONTENT)
}
