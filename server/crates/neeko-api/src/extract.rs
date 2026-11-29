//! Request extraction with the spec's error shape instead of axum's plain-text
//! rejections.

use axum::body::Bytes;
use axum::extract::{FromRequest, Request};
use axum::http::header::CONTENT_LENGTH;
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::error::ApiError;
use crate::AppState;

/// A JSON request body. The size limit is enforced on the raw bytes **before** any
/// JSON is parsed (`413`); a body that is not valid JSON for `T` — malformed, a
/// wrong type, an unknown field — is `400`.
pub struct JsonBody<T>(pub T);

impl<T: DeserializeOwned> FromRequest<AppState> for JsonBody<T> {
    type Rejection = ApiError;

    async fn from_request(request: Request, state: &AppState) -> Result<Self, ApiError> {
        let limit = state.config.body_limit();
        let too_large = ApiError::BodyTooLarge { limit };
        let declared = request
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<usize>().ok());
        if declared.is_some_and(|length| length > limit) {
            return Err(too_large);
        }
        // Without a Content-Length (chunked), the router's body limit stops the read.
        let Ok(body) = Bytes::from_request(request, state).await else {
            return Err(too_large);
        };
        if body.len() > limit {
            return Err(too_large);
        }
        serde_json::from_slice(&body)
            .map(Self)
            .map_err(|e| ApiError::BadRequest(format!("invalid request body: {e}")))
    }
}

/// Parse a job id from the path. A malformed id names no job: `404`.
pub fn job_id(raw: &str) -> Result<Uuid, ApiError> {
    parse_id(raw, "job")
}

/// Parse the id of a `what` (schedule, subscription, …) from the path; `404` if it
/// is not a UUID.
pub fn parse_id(raw: &str, what: &'static str) -> Result<Uuid, ApiError> {
    raw.parse()
        .map_err(|_| ApiError::Job(neeko_core::Error::NotFound(what)))
}
