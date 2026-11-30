//! API tokens and roles (`docs/SPEC.md` §9).
//!
//! A token is the prefix `neeko_` followed by 32 random bytes written as 43 URL-safe
//! base64 characters. The prefix carries no secret: it lets secret scanners, and
//! people reading a configuration file, recognise a neeko token. The server keeps
//! only the SHA-256 hash of the whole token: it is high-entropy, so a fast hash is
//! enough and a database leak does not reveal any token.

use std::fmt;
use std::str::FromStr;

use base64::Engine;
use chrono::{DateTime, Utc};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

/// What a token may do. An admin token may do everything.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Enqueue, read and cancel jobs.
    Producer,
    /// Claim, heartbeat, ack and fail.
    Worker,
    /// Everything.
    Admin,
}

impl Role {
    /// Every role.
    pub const ALL: [Self; 3] = [Self::Producer, Self::Worker, Self::Admin];

    /// The role's name in configuration, storage and messages.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Producer => "producer",
            Self::Worker => "worker",
            Self::Admin => "admin",
        }
    }

    /// May a token with this role use a route that needs `required`?
    pub fn allows(self, required: Self) -> bool {
        self == required || self == Self::Admin
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.as_str())
    }
}

impl FromStr for Role {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        Self::ALL
            .into_iter()
            .find(|role| role.as_str() == s)
            .ok_or_else(|| format!("unknown role {s:?} (expected producer, worker or admin)"))
    }
}

/// A managed token as the server knows it: everything but the token itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ApiToken {
    /// `UUIDv7`.
    pub id: Uuid,
    /// A label for humans: who or what holds the token.
    pub name: String,
    /// What it may do.
    pub role: Role,
    /// When it was created.
    pub created_at: DateTime<Utc>,
    /// Roughly when it was last used (refreshed at most once per cache period).
    pub last_used_at: Option<DateTime<Utc>>,
    /// When it was revoked; `None` while it is valid.
    pub revoked_at: Option<DateTime<Utc>>,
}

/// The SHA-256 hash of a token: what is stored and looked up.
pub type TokenHash = [u8; 32];

/// What every generated token starts with.
pub const TOKEN_PREFIX: &str = "neeko_";

/// A new random token: [`TOKEN_PREFIX`], then 32 bytes from the operating system's
/// generator as 43 URL-safe base64 characters without padding (49 characters in all).
pub fn generate_token() -> String {
    let mut bytes = [0_u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    let random = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    format!("{TOKEN_PREFIX}{random}")
}

/// Does `token` have the shape [`generate_token`] produces? Tokens supplied from
/// outside (`neeko tokens create --from-env`) must, so that a weak hand-made secret
/// cannot be registered and every token stays recognisable to secret scanners.
pub fn is_well_formed(token: &str) -> bool {
    token.strip_prefix(TOKEN_PREFIX).is_some_and(|random| {
        random.len() == 43
            && random
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    })
}

/// The hash under which `token` is stored.
pub fn hash_token(token: &str) -> TokenHash {
    Sha256::digest(token.as_bytes()).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_prefixed_url_safe_and_never_repeat() {
        let tokens: Vec<String> = (0..100).map(|_| generate_token()).collect();
        for token in &tokens {
            let random = token
                .strip_prefix("neeko_")
                .expect("recognisable by its prefix");
            assert_eq!(random.len(), 43, "32 bytes of base64 without padding");
            assert_eq!(token.len(), 49);
            assert!(token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'));
        }
        let distinct: std::collections::HashSet<&String> = tokens.iter().collect();
        assert_eq!(distinct.len(), 100);
    }

    #[test]
    fn well_formed_means_generated_shape() {
        assert!(is_well_formed(&generate_token()));
        let random = "A".repeat(43);
        assert!(is_well_formed(&format!("neeko_{random}")));
        for bad in [
            String::new(),
            random.clone(),                       // no prefix
            format!("neeko_{}", "A".repeat(42)),  // too short
            format!("neeko_{}", "A".repeat(44)),  // too long
            format!("neeko_{}!", "A".repeat(42)), // not URL-safe
            format!("NEEKO_{random}"),
            format!(" neeko_{random}"),
            "neeko_password".to_owned(),
        ] {
            assert!(!is_well_formed(&bad), "{bad:?}");
        }
    }

    #[test]
    fn hashing_is_sha256() {
        // SHA-256("abc"), FIPS 180-2 appendix B.1
        assert_eq!(
            hex::encode(hash_token("abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_ne!(hash_token("a"), hash_token("b"));
    }

    #[test]
    fn roles() {
        for role in Role::ALL {
            assert_eq!(role.as_str().parse::<Role>().unwrap(), role);
            assert_eq!(serde_json::to_string(&role).unwrap(), format!("\"{role}\""));
            assert!(Role::Admin.allows(role), "an admin may do everything");
            assert!(role.allows(role));
        }
        assert!(!Role::Producer.allows(Role::Worker));
        assert!(!Role::Worker.allows(Role::Producer));
        assert!(!Role::Producer.allows(Role::Admin) && !Role::Worker.allows(Role::Admin));
        assert!("root".parse::<Role>().is_err());
    }
}
