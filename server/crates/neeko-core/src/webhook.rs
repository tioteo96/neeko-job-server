//! Webhook signatures (`docs/SPEC.md` §12.3): how an event delivery is signed, and
//! the same check a receiver makes.

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

/// Header: the event type, e.g. `job.succeeded`.
pub const HEADER_EVENT: &str = "X-Neeko-Event";
/// Header: the delivery id (stable across retries of the same delivery).
pub const HEADER_DELIVERY: &str = "X-Neeko-Delivery";
/// Header: when this attempt was signed, in Unix seconds.
pub const HEADER_TIMESTAMP: &str = "X-Neeko-Timestamp";
/// Header: `v1=<hex HMAC-SHA256(secret, "<timestamp>.<raw body>")>`.
pub const HEADER_SIGNATURE: &str = "X-Neeko-Signature";
/// Receivers reject a timestamp further than this from their own clock, in seconds.
pub const DEFAULT_TOLERANCE_SECONDS: i64 = 300;

const SCHEME: &str = "v1=";

fn mac(secret: &[u8], timestamp: i64, body: &[u8]) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts a key of any length");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    mac
}

/// The value of `X-Neeko-Signature` for `body` sent at `timestamp`.
pub fn sign(secret: &[u8], timestamp: i64, body: &[u8]) -> String {
    format!(
        "{SCHEME}{}",
        hex::encode(mac(secret, timestamp, body).finalize().into_bytes())
    )
}

/// Is `signature` the right `X-Neeko-Signature` for `body` at `timestamp`? Compared
/// in constant time. (A receiver also checks that `timestamp` is recent.)
pub fn verify(secret: &[u8], timestamp: i64, body: &[u8], signature: &str) -> bool {
    signature
        .strip_prefix(SCHEME)
        .and_then(|hex| hex::decode(hex).ok())
        .is_some_and(|expected| mac(secret, timestamp, body).verify_slice(&expected).is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The test vector every SDK checks its own verification against
    /// (`fixtures/v1/webhook_signature.json`).
    #[test]
    fn fixed_test_vector() {
        let vector: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../fixtures/v1/webhook_signature.json"
        ))
        .unwrap();
        let secret = vector["secret"].as_str().unwrap().as_bytes();
        let timestamp = vector["timestamp"].as_i64().unwrap();
        let body = vector["body"].as_str().unwrap().as_bytes();
        let signature = vector["signature"].as_str().unwrap();
        assert_eq!(sign(secret, timestamp, body), signature);
        assert!(verify(secret, timestamp, body, signature));
    }

    #[test]
    fn any_change_breaks_the_signature() {
        let (secret, timestamp, body) = (
            b"whsec_test".as_slice(),
            1_767_225_600,
            b"{\"a\":1}".as_slice(),
        );
        let signature = sign(secret, timestamp, body);
        assert!(signature.starts_with("v1=") && signature.len() == 3 + 64);
        assert!(verify(secret, timestamp, body, &signature));
        assert!(!verify(b"another secret", timestamp, body, &signature));
        assert!(!verify(secret, timestamp + 1, body, &signature));
        assert!(!verify(secret, timestamp, b"{\"a\":2}", &signature));
        assert!(!verify(
            secret,
            timestamp,
            body,
            &signature.replace("v1=", "v2=")
        ));
        assert!(
            !verify(secret, timestamp, body, &signature[3..]),
            "the scheme prefix is required"
        );
        assert!(!verify(secret, timestamp, body, "v1=not-hex"));
        assert!(!verify(secret, timestamp, body, ""));
        // the timestamp and body are bound together, not just concatenated
        assert_ne!(sign(secret, 12, b"3.x"), sign(secret, 123, b".x"));
    }
}
