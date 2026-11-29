//! Operations endpoints (`docs/SPEC.md` §5.7): `/healthz`, `/readyz`, `/metrics`,
//! `/v1/stats`.

use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::http::request::Parts;
use axum::http::{StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;
use neeko_core::QueueStats;
use serde::Serialize;
use serde_json::{json, Value};

use crate::auth::{Auth, Role};
use crate::error::ApiError;
use crate::AppState;

/// Liveness: the process is up.
pub(crate) async fn healthz() -> Json<Value> {
    Json(json!({
        "status": "ok",
        "protocol": neeko_core::PROTOCOL_VERSION,
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

/// Readiness: the database answers and every migration is applied.
pub(crate) async fn readyz(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    match state.store.is_ready().await {
        Ok(true) => (StatusCode::OK, Json(json!({ "status": "ready" }))),
        Ok(false) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "migrations_pending" })),
        ),
        Err(error) => {
            tracing::warn!(%error, "readyz: database check failed");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "status": "database_unreachable" })),
            )
        }
    }
}

#[derive(Serialize)]
pub(crate) struct Stats {
    stats: Vec<QueueStats>,
}

/// `GET /v1/stats` — counts per `(queue, name)`.
pub(crate) async fn stats(
    State(state): State<AppState>,
    auth: Auth,
) -> Result<Json<Stats>, ApiError> {
    auth.require(Role::Admin)?;
    Ok(Json(Stats {
        stats: state.store.stats().await?,
    }))
}

/// `GET /metrics` — Prometheus text format. Open by default; with
/// `METRICS_AUTH=token` it needs a valid token of any role.
pub(crate) async fn metrics(
    State(state): State<AppState>,
    parts: Parts,
) -> Result<Response, ApiError> {
    if state.config.metrics_need_token {
        Auth::from_parts(&parts, &state).await?;
    }
    let body = state.metrics.render(state.store.as_ref()).await?;
    Ok((
        [(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        body,
    )
        .into_response())
}

/// Any path that is not a route.
pub(crate) async fn not_found(uri: Uri) -> ApiError {
    ApiError::NotFound(format!("no route for {}", uri.path()))
}
