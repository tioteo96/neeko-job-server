//! Bearer-token authentication and the three roles (`docs/SPEC.md` §9).
//!
//! Tokens are managed in the database (`api_tokens`, only their SHA-256 hashes).
//! Looking one up costs a query, so verified hashes are cached in memory for a short
//! time: a request with a token seen in the last [`AUTH_CACHE_TTL`] is authenticated
//! without touching the database, which keeps authentication off the hot path. The
//! price is that a revocation takes up to that long to reach every replica.
//!
//! `BOOTSTRAP_TOKENS` — a static list from configuration, for local development —
//! is checked first and never touches the database.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::extract::FromRequestParts;
use axum::http::header::AUTHORIZATION;
use axum::http::request::Parts;
use neeko_core::token::{hash_token, TokenHash};
use neeko_store::{Store, StoreError};

pub use neeko_core::token::Role;

use crate::error::ApiError;
use crate::AppState;

/// How long a verified token is trusted without asking the database again, and so
/// the longest a revoked token keeps working.
pub const AUTH_CACHE_TTL: Duration = Duration::from_secs(30);
/// How long an unknown token is remembered as unknown, so that a client hammering
/// the server with a bad token costs one query per period, not one per request.
pub const AUTH_NEGATIVE_TTL: Duration = Duration::from_secs(5);
/// The cache is emptied when it reaches this many entries (a flood of distinct bad
/// tokens must not grow it without bound).
const CACHE_LIMIT: usize = 10_000;

/// Parse `BOOTSTRAP_TOKENS`: `role:token,role:token`. Empty input is an empty map.
pub fn parse_tokens(spec: &str) -> Result<HashMap<String, Role>, String> {
    let mut tokens = HashMap::new();
    for entry in spec.split(',').map(str::trim).filter(|e| !e.is_empty()) {
        let (role, token) = entry
            .split_once(':')
            .ok_or_else(|| format!("expected role:token, got {entry:?}"))?;
        if token.is_empty() {
            return Err(format!("empty token for role {role:?}"));
        }
        if tokens.insert(token.to_owned(), role.parse()?).is_some() {
            return Err("the same token is listed twice".to_owned());
        }
    }
    Ok(tokens)
}

struct Cached {
    role: Option<Role>,
    until: Instant,
}

/// Maps a presented token to a role.
pub struct Authenticator {
    /// Hashes of the `BOOTSTRAP_TOKENS`.
    bootstrap: HashMap<TokenHash, Role>,
    cache: Mutex<HashMap<TokenHash, Cached>>,
    ttl: Duration,
    negative_ttl: Duration,
}

impl Authenticator {
    /// An authenticator that knows the given static tokens besides the managed ones.
    pub fn new(bootstrap: &HashMap<String, Role>, ttl: Duration) -> Self {
        Self {
            bootstrap: bootstrap
                .iter()
                .map(|(token, role)| (hash_token(token), *role))
                .collect(),
            cache: Mutex::new(HashMap::new()),
            ttl,
            negative_ttl: ttl.min(AUTH_NEGATIVE_TTL),
        }
    }

    /// The role of `token`, or `None` if it is unknown or revoked.
    pub async fn role_of(
        &self,
        store: &dyn Store,
        token: &str,
    ) -> Result<Option<Role>, StoreError> {
        let hash = hash_token(token);
        if let Some(role) = self.bootstrap.get(&hash) {
            return Ok(Some(*role));
        }
        let now = Instant::now();
        if let Some(cached) = self
            .cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&hash)
        {
            if cached.until > now {
                return Ok(cached.role);
            }
        }
        let role = store.authenticate(&hash).await?.map(|(_, role)| role);
        let ttl = if role.is_some() {
            self.ttl
        } else {
            self.negative_ttl
        };
        let mut cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        if cache.len() >= CACHE_LIMIT {
            cache.clear();
        }
        cache.insert(
            hash,
            Cached {
                role,
                until: now + ttl,
            },
        );
        Ok(role)
    }
}

/// The authenticated caller. Extracting it rejects with `401` when the token is
/// missing, unknown or revoked; handlers then call [`Auth::require`] for the route's
/// role.
#[derive(Debug, Clone, Copy)]
pub struct Auth(pub Role);

impl Auth {
    /// `403` unless the caller holds `role` — or is an admin.
    pub fn require(self, role: Role) -> Result<(), ApiError> {
        if self.0.allows(role) {
            Ok(())
        } else {
            Err(ApiError::Forbidden(format!(
                "this route needs the {role} role; the token has {}",
                self.0
            )))
        }
    }

    /// The bearer token of a request, if it carries one in the right form.
    pub(crate) fn bearer(parts: &Parts) -> Result<&str, ApiError> {
        parts
            .headers
            .get(AUTHORIZATION)
            .ok_or(ApiError::Unauthorized("missing Authorization header"))?
            .to_str()
            .ok()
            .and_then(|value| value.strip_prefix("Bearer "))
            .map(str::trim)
            .ok_or(ApiError::Unauthorized(
                "Authorization must be `Bearer <token>`",
            ))
    }

    /// Authenticate a request.
    pub(crate) async fn from_parts(parts: &Parts, state: &AppState) -> Result<Self, ApiError> {
        let token = Self::bearer(parts)?;
        state
            .auth
            .role_of(state.store.as_ref(), token)
            .await?
            .map(Auth)
            .ok_or(ApiError::Unauthorized("unknown or revoked token"))
    }
}

impl FromRequestParts<AppState> for Auth {
    type Rejection = ApiError;

    fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> impl Future<Output = Result<Self, ApiError>> + Send {
        Self::from_parts(parts, state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_parse() {
        let tokens = parse_tokens("producer:p1, worker:w1,admin:a1,").unwrap();
        assert_eq!(tokens.len(), 3);
        assert_eq!(tokens["p1"], Role::Producer);
        assert_eq!(tokens["w1"], Role::Worker);
        assert_eq!(tokens["a1"], Role::Admin);
        assert!(parse_tokens("").unwrap().is_empty());
        // a token may itself contain a colon
        assert_eq!(parse_tokens("admin:a:b").unwrap()["a:b"], Role::Admin);
    }

    #[test]
    fn bad_token_lists_fail() {
        assert!(parse_tokens("root:x").is_err());
        assert!(parse_tokens("admin").is_err());
        assert!(parse_tokens("admin:").is_err());
        assert!(parse_tokens("admin:x,worker:x").is_err());
    }

    #[test]
    fn admin_passes_every_role_check() {
        for role in [Role::Producer, Role::Worker, Role::Admin] {
            assert!(Auth(Role::Admin).require(role).is_ok());
            assert!(Auth(role).require(role).is_ok());
        }
        assert!(Auth(Role::Producer).require(Role::Worker).is_err());
        assert!(Auth(Role::Worker).require(Role::Producer).is_err());
        assert!(Auth(Role::Worker).require(Role::Admin).is_err());
    }
}
