//! Subscription secrets at rest (ADR-011): the server must be able to recover a
//! secret to sign with it, so it is stored encrypted, not hashed.
//!
//! XChaCha20-Poly1305 with a random 192-bit nonce per secret. The stored value is
//! `nonce || ciphertext || tag`; the subscription's id is bound in as associated
//! data, so a ciphertext copied onto another row does not decrypt.

use base64::Engine;
use chacha20poly1305::aead::{Aead, Payload};
use chacha20poly1305::{Key, KeyInit, XChaCha20Poly1305, XNonce};
use rand::RngCore;

const NONCE_LEN: usize = 24;

/// The server-side key (`SECRETS_KEY`): 32 random bytes, base64 in configuration.
#[derive(Clone)]
pub struct SecretsKey(Key);

/// A secret could not be sealed or opened.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SecretsError {
    /// `SECRETS_KEY` is not base64 of exactly 32 bytes.
    #[error("SECRETS_KEY must be 32 bytes, base64-encoded (for example: openssl rand -base64 32)")]
    InvalidKey,
    /// The stored value does not decrypt: wrong key, another row's value, or damage.
    #[error("the stored secret cannot be decrypted with this SECRETS_KEY")]
    Undecryptable,
}

impl SecretsKey {
    /// Parse the configured key.
    pub fn from_base64(encoded: &str) -> Result<Self, SecretsError> {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded.trim())
            .map_err(|_| SecretsError::InvalidKey)?;
        let bytes: [u8; 32] = bytes.try_into().map_err(|_| SecretsError::InvalidKey)?;
        Ok(Self(Key::from(bytes)))
    }

    /// Encrypt `secret` for the row identified by `context`.
    ///
    /// # Panics
    ///
    /// Only if the cipher rejects the input, which it does for messages of hundreds
    /// of gigabytes; secrets are at most 256 bytes.
    pub fn seal(&self, secret: &[u8], context: &[u8]) -> Vec<u8> {
        let mut nonce = [0_u8; NONCE_LEN];
        rand::thread_rng().fill_bytes(&mut nonce);
        let ciphertext = XChaCha20Poly1305::new(&self.0)
            .encrypt(
                &XNonce::from(nonce),
                Payload {
                    msg: secret,
                    aad: context,
                },
            )
            .expect("encryption with a valid key and nonce cannot fail");
        [nonce.as_slice(), &ciphertext].concat()
    }

    /// Decrypt a value produced by [`Self::seal`] with the same `context`.
    pub fn open(&self, sealed: &[u8], context: &[u8]) -> Result<Vec<u8>, SecretsError> {
        let (nonce, ciphertext) = sealed
            .split_at_checked(NONCE_LEN)
            .ok_or(SecretsError::Undecryptable)?;
        let nonce: [u8; NONCE_LEN] = nonce.try_into().map_err(|_| SecretsError::Undecryptable)?;
        XChaCha20Poly1305::new(&self.0)
            .decrypt(
                &XNonce::from(nonce),
                Payload {
                    msg: ciphertext,
                    aad: context,
                },
            )
            .map_err(|_| SecretsError::Undecryptable)
    }
}

impl std::fmt::Debug for SecretsKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SecretsKey(…)") // never print key material
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

    #[test]
    fn round_trip() {
        let key = SecretsKey::from_base64(KEY).unwrap();
        let sealed = key.seal(b"whsec_correct horse", b"subscription-1");
        assert_eq!(sealed.len(), 24 + 19 + 16, "nonce + secret + tag");
        assert!(
            !sealed.windows(5).any(|w| w == b"whsec"),
            "not stored in the clear"
        );
        assert_eq!(
            key.open(&sealed, b"subscription-1").unwrap(),
            b"whsec_correct horse"
        );
        // a fresh nonce every time
        assert_ne!(sealed, key.seal(b"whsec_correct horse", b"subscription-1"));
    }

    #[test]
    fn wrong_key_row_or_damage_does_not_decrypt() {
        let key = SecretsKey::from_base64(KEY).unwrap();
        let sealed = key.seal(b"secret", b"subscription-1");
        let other =
            SecretsKey::from_base64("//////////////////////////////////////////8=").unwrap();
        assert_eq!(
            other.open(&sealed, b"subscription-1"),
            Err(SecretsError::Undecryptable)
        );
        assert_eq!(
            key.open(&sealed, b"subscription-2"),
            Err(SecretsError::Undecryptable)
        );
        let mut damaged = sealed.clone();
        *damaged.last_mut().unwrap() ^= 1;
        assert_eq!(
            key.open(&damaged, b"subscription-1"),
            Err(SecretsError::Undecryptable)
        );
        assert_eq!(
            key.open(&sealed[..10], b"subscription-1"),
            Err(SecretsError::Undecryptable)
        );
        assert_eq!(
            key.open(b"", b"subscription-1"),
            Err(SecretsError::Undecryptable)
        );
    }

    #[test]
    fn keys_must_be_32_bytes_of_base64() {
        for bad in ["", "not base64!", "c2hvcnQ=", &format!("{KEY}AAAA")] {
            assert_eq!(
                SecretsKey::from_base64(bad).unwrap_err(),
                SecretsError::InvalidKey,
                "{bad}"
            );
        }
        assert!(SecretsKey::from_base64(&format!("  {KEY}\n")).is_ok());
        assert_eq!(
            format!("{:?}", SecretsKey::from_base64(KEY).unwrap()),
            "SecretsKey(…)"
        );
    }
}
