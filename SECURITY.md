# Security policy

## Reporting a vulnerability

Please report privately, not in a public issue:
<https://github.com/tioteo96/neeko-job-server/security/advisories/new>.

Say what you found, how to reproduce it and what an attacker gains. You will get an
answer within a week. Fixes are released as a new patch version and credited to the
reporter unless they prefer otherwise.

## Supported versions

The latest released version. While the project is at 0.x, fixes are not backported.

## What neeko protects, and what it leaves to you

| | |
|---|---|
| API tokens | `neeko_` + 32 random bytes (pattern `neeko_[A-Za-z0-9_-]{43}`, for secret scanners); only a SHA-256 hash is stored. A token is shown once, at creation. Three roles (producer, worker, admin); every `/v1` route checks the role. Revocation reaches every replica within 30 seconds. |
| Subscription secrets | Encrypted at rest (XChaCha20-Poly1305) with `SECRETS_KEY`, which never enters the database. Never returned by the API. |
| Webhooks | Signed with HMAC-SHA256 over a timestamp and the body. Receivers must verify (the SDK's `neeko.webhooks.verify`) and deduplicate. |
| Transport | **Yours.** The server speaks plain HTTP: put it behind TLS (a load balancer or reverse proxy) or on a private network. Tokens are bearer credentials. |
| The database | **Yours.** Job payloads and results are stored as sent. Do not put secrets in payloads; pass a reference instead. Anyone who can write to the database can do anything. |
| `/metrics`, `/healthz`, `/readyz` | Open by default. Set `METRICS_AUTH=token`, or keep them off the public network: metric labels contain queue and job names. |
| Webhook targets | An admin can point a subscription at any URL the server can reach, including internal ones. Give admin tokens only to people who may do that, or restrict the server's egress. |
| `BOOTSTRAP_TOKENS` | A development convenience: static tokens in an environment variable. Do not use it in production. |

Out of scope: multi-tenant isolation (one deployment serves one trust domain), and
denial of service by a holder of a valid token.
