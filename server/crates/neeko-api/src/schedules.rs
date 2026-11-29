//! Schedule routes (`docs/SPEC.md` §5.5, §11). All admin.

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use chrono::{DateTime, Utc};
use neeko_core::schedule::PREVIEW_FIRE_TIMES;
use neeko_core::{CronSchedule, Schedule, ScheduleSpec};
use serde::Serialize;

use crate::auth::{Auth, Role};
use crate::error::ApiError;
use crate::extract::{parse_id, JsonBody};
use crate::jobs::Enqueued;
use crate::AppState;

/// A schedule plus the next fire times of its expression, so a caller can check
/// that the cron and time zone mean what they intended.
#[derive(Serialize)]
pub(crate) struct ScheduleView {
    #[serde(flatten)]
    schedule: Schedule,
    next_fire_times: Vec<DateTime<Utc>>,
}

#[derive(Serialize)]
pub(crate) struct ScheduleBody {
    schedule: ScheduleView,
}

#[derive(Serialize)]
pub(crate) struct ScheduleList {
    schedules: Vec<ScheduleView>,
}

fn view(schedule: Schedule, now: DateTime<Utc>) -> ScheduleView {
    // What the expression yields from now on. (A paused schedule does not fire;
    // `enabled` says so.)
    let next_fire_times = CronSchedule::parse(&schedule.cron, &schedule.timezone)
        .map(|cron| cron.upcoming(now, PREVIEW_FIRE_TIMES))
        .unwrap_or_default();
    ScheduleView {
        schedule,
        next_fire_times,
    }
}

fn body(state: &AppState, schedule: Schedule) -> Json<ScheduleBody> {
    Json(ScheduleBody {
        schedule: view(schedule, state.clock.now()),
    })
}

/// `POST /v1/schedules`
pub(crate) async fn create(
    State(state): State<AppState>,
    auth: Auth,
    JsonBody(spec): JsonBody<ScheduleSpec>,
) -> Result<(StatusCode, Json<ScheduleBody>), ApiError> {
    auth.require(Role::Admin)?;
    let new = spec.validate(&state.config.defaults, state.clock.now())?;
    let schedule = state.store.create_schedule(new).await?;
    Ok((StatusCode::CREATED, body(&state, schedule)))
}

/// `GET /v1/schedules`
pub(crate) async fn list(
    State(state): State<AppState>,
    auth: Auth,
) -> Result<Json<ScheduleList>, ApiError> {
    auth.require(Role::Admin)?;
    let now = state.clock.now();
    let schedules = state.store.list_schedules().await?;
    Ok(Json(ScheduleList {
        schedules: schedules.into_iter().map(|s| view(s, now)).collect(),
    }))
}

/// `GET /v1/schedules/{id}`
pub(crate) async fn show(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<Json<ScheduleBody>, ApiError> {
    auth.require(Role::Admin)?;
    let schedule = state.store.get_schedule(parse_id(&id, "schedule")?).await?;
    Ok(body(&state, schedule))
}

/// `DELETE /v1/schedules/{id}`
pub(crate) async fn delete(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    auth.require(Role::Admin)?;
    state
        .store
        .delete_schedule(parse_id(&id, "schedule")?)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /v1/schedules/{id}/pause`
pub(crate) async fn pause(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<Json<ScheduleBody>, ApiError> {
    set_enabled(&state, auth, &id, false).await
}

/// `POST /v1/schedules/{id}/resume`
pub(crate) async fn resume(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<Json<ScheduleBody>, ApiError> {
    set_enabled(&state, auth, &id, true).await
}

async fn set_enabled(
    state: &AppState,
    auth: Auth,
    id: &str,
    enabled: bool,
) -> Result<Json<ScheduleBody>, ApiError> {
    auth.require(Role::Admin)?;
    let schedule = state
        .store
        .set_schedule_enabled(parse_id(id, "schedule")?, enabled)
        .await?;
    Ok(body(state, schedule))
}

/// `POST /v1/schedules/{id}/run-now` — enqueue the job now; the cadence is unchanged.
/// Answers like `POST /v1/jobs`: `201`, or `200` with `deduplicated: true`.
pub(crate) async fn run_now(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Enqueued>), ApiError> {
    auth.require(Role::Admin)?;
    let (job, created) = state
        .store
        .run_schedule_now(parse_id(&id, "schedule")?)
        .await?;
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
