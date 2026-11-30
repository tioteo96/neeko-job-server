//! Subscription and delivery routes (`docs/SPEC.md` §5.6, §12). All admin.

use std::collections::HashMap;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use neeko_core::{Delivery, DeliveryStatus, Error, Subscription, SubscriptionSpec};
use serde::Serialize;
use uuid::Uuid;

use crate::auth::{Auth, Role};
use crate::error::ApiError;
use crate::extract::{parse_id, JsonBody};
use crate::AppState;

const DELIVERIES_DEFAULT_LIMIT: i64 = 100;
const DELIVERIES_MAX_LIMIT: i64 = 1000;

#[derive(Serialize)]
pub(crate) struct SubscriptionBody {
    subscription: Subscription,
}

#[derive(Serialize)]
pub(crate) struct SubscriptionList {
    subscriptions: Vec<Subscription>,
}

#[derive(Serialize)]
pub(crate) struct DeliveryBody {
    delivery: Delivery,
}

#[derive(Serialize)]
pub(crate) struct DeliveryList {
    deliveries: Vec<Delivery>,
}

/// `POST /v1/subscriptions`. The secret is encrypted before it reaches the store and
/// is never returned, not even here.
pub(crate) async fn create(
    State(state): State<AppState>,
    auth: Auth,
    JsonBody(spec): JsonBody<SubscriptionSpec>,
) -> Result<(StatusCode, Json<SubscriptionBody>), ApiError> {
    auth.require(Role::Admin)?;
    let new = spec.validate()?;
    let Some(key) = &state.config.secrets_key else {
        return Err(Error::invalid(
            "secret",
            "this server has no SECRETS_KEY configured, so it cannot keep subscription secrets",
        )
        .into());
    };
    let id = Uuid::now_v7();
    let sealed = key.seal(new.secret.as_bytes(), id.as_bytes());
    let subscription = state.store.create_subscription(id, &new, &sealed).await?;
    Ok((StatusCode::CREATED, Json(SubscriptionBody { subscription })))
}

/// `GET /v1/subscriptions`
pub(crate) async fn list(
    State(state): State<AppState>,
    auth: Auth,
) -> Result<Json<SubscriptionList>, ApiError> {
    auth.require(Role::Admin)?;
    Ok(Json(SubscriptionList {
        subscriptions: state.store.list_subscriptions().await?,
    }))
}

/// `GET /v1/subscriptions/{id}`
pub(crate) async fn show(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<Json<SubscriptionBody>, ApiError> {
    auth.require(Role::Admin)?;
    let subscription = state
        .store
        .get_subscription(parse_id(&id, "subscription")?)
        .await?;
    Ok(Json(SubscriptionBody { subscription }))
}

/// `DELETE /v1/subscriptions/{id}` — with its deliveries.
pub(crate) async fn delete(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    auth.require(Role::Admin)?;
    state
        .store
        .delete_subscription(parse_id(&id, "subscription")?)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /v1/subscriptions/{id}/pause` — stop sending, and stop recording events
/// for it.
pub(crate) async fn pause(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<Json<SubscriptionBody>, ApiError> {
    set_enabled(&state, auth, &id, false).await
}

/// `POST /v1/subscriptions/{id}/resume` — record and send again from now on (plus
/// whatever was already waiting when it was paused).
pub(crate) async fn resume(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<Json<SubscriptionBody>, ApiError> {
    set_enabled(&state, auth, &id, true).await
}

async fn set_enabled(
    state: &AppState,
    auth: Auth,
    id: &str,
    enabled: bool,
) -> Result<Json<SubscriptionBody>, ApiError> {
    auth.require(Role::Admin)?;
    let subscription = state
        .store
        .set_subscription_enabled(parse_id(id, "subscription")?, enabled)
        .await?;
    Ok(Json(SubscriptionBody { subscription }))
}

/// `GET /v1/subscriptions/{id}/deliveries?status=&limit=` — newest first.
pub(crate) async fn deliveries(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    Query(mut query): Query<HashMap<String, String>>,
) -> Result<Json<DeliveryList>, ApiError> {
    auth.require(Role::Admin)?;
    let mut take = |name: &str| query.remove(name).filter(|value| !value.is_empty());
    let status = take("status")
        .map(|raw| {
            raw.parse::<DeliveryStatus>()
                .map_err(|_| Error::invalid("status", "must be pending, delivered, failed or dead"))
        })
        .transpose()?;
    let limit = match take("limit") {
        None => DELIVERIES_DEFAULT_LIMIT,
        Some(raw) => raw
            .parse::<i64>()
            .ok()
            .filter(|limit| (1..=DELIVERIES_MAX_LIMIT).contains(limit))
            .ok_or_else(|| {
                Error::invalid(
                    "limit",
                    format!("must be between 1 and {DELIVERIES_MAX_LIMIT}"),
                )
            })?,
    };
    if let Some(unknown) = query.keys().next() {
        return Err(ApiError::BadRequest(format!(
            "unknown query parameter {unknown:?}"
        )));
    }
    let deliveries = state
        .store
        .list_deliveries(parse_id(&id, "subscription")?, status, limit)
        .await?;
    Ok(Json(DeliveryList { deliveries }))
}

/// `POST /v1/deliveries/{id}/redeliver` — send it again from scratch.
pub(crate) async fn redeliver(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<Json<DeliveryBody>, ApiError> {
    auth.require(Role::Admin)?;
    let delivery = state.store.redeliver(parse_id(&id, "delivery")?).await?;
    Ok(Json(DeliveryBody { delivery }))
}
