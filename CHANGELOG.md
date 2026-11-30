# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project follows
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). The HTTP protocol is
versioned separately, in the URL path (`/v1`).

## [Unreleased]

## [0.1.1] - 2026-11-30

### Added

- `neeko tokens generate` prints a new token without registering it (no database
  needed), and `neeko tokens create --from-env VAR` / `tokens bootstrap --from-env VAR`
  register a token supplied in an environment variable without printing it. Together
  they let a token be created where command output is logged, such as a one-off
  container task: the token goes from the secret store to the server and to its
  clients and appears nowhere else. Registration is idempotent.

No change to the HTTP protocol, the database schema or the Python SDK's behaviour.

## [0.1.0] - 2026-11-29

The first release: a standalone job server on PostgreSQL, a Python SDK, and the
documents needed to run it and to write SDKs in other languages.

### Added

**Server**

- Job lifecycle over HTTP/JSON (`/v1`): enqueue, claim with a lease and long-poll,
  heartbeat, ack, fail, cancel, retry, delete, list, stats. Each hot-path transition
  is one SQL statement.
- At-least-once execution: leases with heartbeats, a reaper that returns jobs whose
  worker died, and attempt numbers that stop a superseded worker from overwriting a
  newer attempt (`409`).
- Per-key rules enforced by the server: at most one queued job per key (debounce) and
  never two running at once (mutual exclusion).
- Retries with exponential backoff and full jitter, per-job attempt limits, dead
  letters that an operator can inspect, re-run or delete.
- Cron schedules run by the server, in an IANA time zone, correct across
  daylight-saving changes; one catch-up run after downtime, or none with `skip_missed`;
  pause, resume, run-now.
- Listeners: job events (`job.succeeded`, `job.failed`, `job.dead`, `job.cancelled`)
  recorded in the same statement as the transition and delivered as HMAC-signed
  webhooks with retries, dead deliveries and redelivery. Subscriptions can be paused
  and resumed. Subscription secrets are encrypted at rest.
- Managed API tokens (`neeko_…`) with three roles (producer, worker, admin), stored
  as SHA-256 hashes and cached briefly in memory.
- `/metrics` in Prometheus format, structured JSON logs with a request id on every
  line, `/healthz`, `/readyz`; optional OpenTelemetry trace export (`otel` feature).
- Operator CLI in the same binary, working directly on the database: `jobs`,
  `schedules`, `subscriptions`, `deliveries`, `tokens`, `stats`, `reap-once`,
  `retention`, `migrate`, `healthcheck`.
- A static, non-root container image (about 22 MB) for amd64 and arm64.

**Python SDK** (`neeko`, Python 3.12+)

- `Client`, asynchronous with a blocking facade: jobs, schedules, subscriptions,
  deliveries. Typed errors; one retry on calls that are safe to repeat, and never on
  an enqueue without a key.
- `Worker`: handlers by job name (`async def`, or plain `def` run in a thread), batch
  long-poll claims, heartbeats, `Discard`, in-process hooks, graceful shutdown with a
  grace period.
- `neeko.webhooks.verify` for receivers.

**Documents and tooling**

- `docs/SPEC.md` (the specification), eleven ADRs, `docs/PROTOCOL.md` (for SDK
  authors), `docs/DEPLOY.md`, two diagrams.
- `fixtures/v1/`: one sample of every response, checked by the server's tests and
  parsed by the SDK's.
- `tests/conformance/`: a suite that proves a worker SDK in any language.
- A hot-path benchmark (`make bench`) and a load test (`make loadtest`).

[Unreleased]: https://github.com/tioteo96/neeko-job-server/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/tioteo96/neeko-job-server/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/tioteo96/neeko-job-server/releases/tag/v0.1.0
