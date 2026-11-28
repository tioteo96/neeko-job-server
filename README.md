# neeko

A standalone **job server**: it owns background jobs for the applications around it.
Producers enqueue over HTTP, workers run jobs through a small SDK, and the server keeps
every job and its state, enforces per-key rules (one pending, one running), retries with
backoff, keeps dead letters, runs cron schedules and notifies listeners with signed
webhooks. It knows nothing about what the jobs do.

Where it sits among the three shapes of background-job system:

| shape | examples | what you get |
|---|---|---|
| message broker | RabbitMQ, SQS, Kafka | delivery of opaque messages; every app rebuilds the job layer |
| embedded library | Celery, Sidekiq, Oban | job semantics, tied to one language and often to the app's own database |
| **job server** | Gearman, Faktory, **neeko** | the job layer as a service; any language through thin SDKs |

Server: Rust (tokio, axum, sqlx) on PostgreSQL 16. First SDK: Python 3.12. Protocol:
HTTP + JSON, documented for other languages.

**Status:** step 1 of 5 — specification and scaffold. Nothing serves jobs yet.

## Documents

- [`docs/SPEC.md`](docs/SPEC.md) — the specification (source of truth)
- [`docs/adr/`](docs/adr/) — decisions and why
- [`docs/architecture.svg`](docs/architecture.svg) · [`docs/job-states.svg`](docs/job-states.svg)
- [`docs/PROTOCOL.md`](docs/PROTOCOL.md) — for SDK authors (filled in step 5)

## Quick start (development)

```bash
make db        # PostgreSQL 16 in docker, on localhost:5433
make migrate   # apply server/migrations
make lint      # cargo fmt --check, clippy -D warnings, ruff, mypy
make test      # cargo test (uses the docker database) + pytest
make run       # the server on http://localhost:8080 (/healthz, /readyz)
```

Requires Docker, a Rust stable toolchain (`rustup`), and `uv` for the Python SDK.

## Layout

```
server/            Rust workspace: crates/neeko-core (domain), neeko-store (PostgreSQL),
                   neeko-api (HTTP), neeko (binary + CLI); migrations/
sdk/python/        the `neeko` Python package (client + worker) — scaffold
docs/              SPEC, ADRs, diagrams (+ tools/ that generate them), PROTOCOL
fixtures/          JSON samples shared by server and SDK tests (from step 3)
```

## License

MIT — see [LICENSE](LICENSE).
