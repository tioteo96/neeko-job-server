//! neeko HTTP API — axum router.
//!
//! Step 1 serves only the operations endpoints (`/healthz`, `/readyz`). Step 2 adds the
//! `/v1` job and worker routes, auth, the error shape and long-poll claims; later steps
//! add schedules, subscriptions, `/metrics`. Route tables are `docs/SPEC.md` §5.

#![forbid(unsafe_code)]

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use sqlx::PgPool;

/// Shared application state handed to every handler.
#[derive(Clone)]
pub struct AppState {
    /// The PostgreSQL pool.
    pub pool: PgPool,
}

/// Build the router. Add it to a listener with `axum::serve`.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .with_state(state)
}

/// Liveness: the process is up.
async fn healthz() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "ok",
        "protocol": neeko_core::PROTOCOL_VERSION,
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

/// Readiness: the database answers and every migration is applied.
async fn readyz(State(state): State<AppState>) -> (StatusCode, Json<serde_json::Value>) {
    match neeko_store::schema_is_current(&state.pool).await {
        Ok(true) => (
            StatusCode::OK,
            Json(serde_json::json!({ "status": "ready" })),
        ),
        Ok(false) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({ "status": "migrations_pending" })),
        ),
        Err(e) => {
            tracing::warn!(error = %e, "readyz: database check failed");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({ "status": "database_unreachable" })),
            )
        }
    }
}
