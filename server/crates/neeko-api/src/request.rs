//! Per-request middleware: a request id on every request, and the request's
//! duration in the metrics.
//!
//! The id is taken from an incoming `X-Request-Id` header if it has one (so an id
//! chosen by a caller or a proxy follows the request through) and generated
//! otherwise. It is returned in the response header and attached to every log line
//! written while the request is handled — including the `job transition` events of
//! the claim, heartbeat, ack or fail it carried, which ties a job's attempt to the
//! requests that moved it.

use std::time::Instant;

use axum::extract::{MatchedPath, Request, State};
use axum::http::{HeaderName, HeaderValue};
use axum::middleware::Next;
use axum::response::Response;
use tracing::Instrument;
use uuid::Uuid;

use crate::AppState;

/// The header a request id arrives in and is returned in.
pub const REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");

/// An incoming id is used only if it is short and plain: it ends up in log lines.
fn acceptable(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

pub(crate) async fn track(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let id = request
        .headers()
        .get(&REQUEST_ID)
        .and_then(|value| value.to_str().ok())
        .filter(|id| acceptable(id))
        .map_or_else(|| Uuid::now_v7().to_string(), str::to_owned);
    // The route's pattern, never the raw path: ids in paths must not become labels.
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or("unmatched", MatchedPath::as_str)
        .to_owned();
    let method = request.method().as_str().to_owned();
    let span = tracing::info_span!("request", request_id = %id, %method, %route);
    let started = Instant::now();
    let mut response = next.run(request).instrument(span.clone()).await;
    let elapsed = started.elapsed();
    let status = response.status().as_u16();
    state.metrics.http_request(&route, &method, status, elapsed);
    span.in_scope(|| {
        tracing::debug!(
            status,
            duration_ms = elapsed.as_secs_f64() * 1e3,
            "request handled"
        );
    });
    if let Ok(value) = HeaderValue::from_str(&id) {
        response.headers_mut().insert(REQUEST_ID, value);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::acceptable;

    #[test]
    fn incoming_ids_must_be_short_and_plain() {
        for ok in [
            "abc",
            "0193a5b8-0000-7000-8000-000000000000",
            "req_1.2:3",
            &"x".repeat(64),
        ] {
            assert!(acceptable(ok), "{ok}");
        }
        for bad in [
            "",
            "has space",
            "new\nline",
            "quo\"te",
            &"x".repeat(65),
            "ünïcode",
        ] {
            assert!(!acceptable(bad), "{bad:?}");
        }
    }
}
