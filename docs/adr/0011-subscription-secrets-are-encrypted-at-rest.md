# ADR-0011: Subscription secrets are encrypted at rest with a server-side key

**Status:** accepted · 2026-11-29

## Context

Every webhook delivery is signed with its subscription's secret (HMAC-SHA256), so the server must be able to recover the secret each time it sends. A hash, which is how API tokens are stored, cannot be used. Storing the secret in the clear would let anyone who can read the database (a backup, a replica, a SQL console) forge events to every receiver.

## Decision

Secrets are stored encrypted with an AEAD: XChaCha20-Poly1305, a random 192-bit nonce per secret, the stored value being nonce, ciphertext and tag. The subscription's id is bound in as associated data, so a ciphertext copied onto another row does not decrypt. The key is 32 random bytes supplied in configuration (SECRETS_KEY, base64) and never stored in the database. The API returns a secret to nobody, not even to the request that set it. The server refuses to start without the key once a subscription exists, and refuses to create a subscription without it.

## Consequences

A database leak alone does not expose signing secrets; the key and the database must both leak. The key becomes a piece of state the operator must keep: losing it makes every stored secret unreadable, and deliveries then fail with an explicit error until the subscriptions are created again. Rotating the key is not built: it needs every secret re-encrypted, and is left until there is a real need. XChaCha20's long nonce makes random nonces safe without a counter, which suits several replicas writing at once.
