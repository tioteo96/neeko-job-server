//! The error shape of `docs/SPEC.md` §5.1 and the mapping from typed errors to it.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use neeko_core::{Conflict, Error};
use neeko_store::StoreError;
use serde_json::{json, Value};

/// Everything a handler can answer instead of a success.
#[derive(Debug)]
pub enum ApiError {
    /// `400 bad_request` — malformed JSON, unknown fields.
    BadRequest(String),
    /// `401 unauthorized`.
    Unauthorized(&'static str),
    /// `403 forbidden`.
    Forbidden(String),
    /// `404 not_found` — for routes; a missing job arrives as [`Error::NotFound`].
    NotFound(String),
    /// `413 payload_too_large` — the raw body is over the limit; nothing was parsed.
    BodyTooLarge {
        /// The limit in bytes.
        limit: usize,
    },
    /// A domain error; the status depends on the variant.
    Job(Error),
    /// `500 internal` — already logged; the client gets no detail.
    Internal,
}

impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        Self::Job(error)
    }
}

impl From<StoreError> for ApiError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Job(error) => Self::Job(error),
            other => {
                tracing::error!(error = %other, "store failure");
                Self::Internal
            }
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, kind, message, details) = match self {
            Self::BadRequest(message) => (StatusCode::BAD_REQUEST, "bad_request", message, None),
            Self::Unauthorized(message) => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                message.to_owned(),
                None,
            ),
            Self::Forbidden(message) => (StatusCode::FORBIDDEN, "forbidden", message, None),
            Self::NotFound(message) => (StatusCode::NOT_FOUND, "not_found", message, None),
            Self::BodyTooLarge { limit } => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                format!("the request body exceeds {limit} bytes"),
                Some(json!({ "limit": limit })),
            ),
            Self::Internal => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "internal error".to_owned(),
                None,
            ),
            Self::Job(error) => {
                let message = error.to_string();
                match error {
                    // Not an error on the wire: the producer gets the existing job.
                    Error::Deduplicated(job) => {
                        return (
                            StatusCode::OK,
                            Json(crate::jobs::Enqueued {
                                job: *job,
                                deduplicated: true,
                            }),
                        )
                            .into_response();
                    }
                    Error::NotFound(_) => (StatusCode::NOT_FOUND, "not_found", message, None),
                    Error::Conflict(conflict) => (
                        StatusCode::CONFLICT,
                        "conflict",
                        message,
                        Some(conflict_details(&conflict)),
                    ),
                    Error::PayloadTooLarge { actual, limit, .. } => (
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "payload_too_large",
                        message,
                        Some(json!({ "limit": limit, "actual": actual })),
                    ),
                    Error::Validation(issues) => (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "validation",
                        message,
                        Some(json!({ "fields": issues })),
                    ),
                }
            }
        };
        let mut error = json!({ "type": kind, "message": message });
        if let Some(details) = details {
            error["details"] = details;
        }
        (status, Json(json!({ "error": error }))).into_response()
    }
}

fn conflict_details(conflict: &Conflict) -> Value {
    match conflict {
        Conflict::StaleAttempt {
            attempt,
            current,
            status,
        } => json!({ "attempt": attempt, "current_attempt": current, "status": status }),
        Conflict::IllegalTransition { status, .. } => json!({ "status": status }),
        Conflict::KeyAlreadyQueued { key } => json!({ "key": key }),
        Conflict::NameTaken { name } => json!({ "name": name }),
        Conflict::DeliveryInFlight => json!({}),
    }
}
