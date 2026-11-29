# neeko

A standalone **job server**: a service that owns background jobs for the applications
around it. Producers enqueue over HTTP, workers run the jobs through a small SDK, and
the server keeps every job and its state, retries failures, keeps dead letters, runs
cron schedules and tells your application when jobs finish. It knows nothing about
what the jobs do.

Background-job systems come in three shapes, and neeko is the third:

| shape | examples | what you get |
|---|---|---|
| message broker | RabbitMQ, SQS, Kafka | delivery of opaque messages; every application rebuilds the job layer on top |
| embedded library | Celery, Sidekiq, Oban | job semantics, tied to one language and usually to the application's own database |
| **job server** | Gearman, Faktory, **neeko** | the job layer as a service; any language, through thin SDKs |

It is one small container and one PostgreSQL database. Server: Rust. First SDK: Python.
Protocol: HTTP + JSON, documented so an SDK can be written in any language.

## Features

- **At-least-once execution.** A claimed job holds a lease its worker keeps alive; if
  the worker dies, the job returns to the queue. An accepted job always ends
  succeeded, dead or cancelled, never silently lost.
- **Per-key rules, enforced by the server.** Give jobs a key and a burst of triggers
  becomes one run (*debounce*), and two jobs for the same thing never run at once
  (*mutual exclusion*).
- **Retries and dead letters.** Exponential backoff with jitter, a per-job attempt
  limit, and dead letters you can inspect, re-run or delete.
- **Schedules.** Cron expressions in a time zone, run by the server; correct across
  daylight-saving changes; one catch-up run after downtime, not twelve.
- **Listeners.** Signed webhooks when a job succeeds, fails, dies or is cancelled,
  recorded in the same transaction as the job's change and delivered with retries.
- **Fast.** One SQL statement per transition: about 9,500 transitions a second on a
  laptop, and a job starts about 2 ms after it is enqueued ([measurements](docs/LOADTEST.md)).
- **Operable by one person.** Prometheus metrics, structured logs with request ids,
  health and readiness endpoints, role-based API tokens, and a CLI that works on the
  database directly.
- **Any language.** The protocol is [documented for SDK authors](docs/PROTOCOL.md),
  with a conformance suite to prove an implementation.

## Quick start

You need Docker, and [`uv`](https://docs.astral.sh/uv/) for the Python examples.

```bash
docker compose up        # PostgreSQL, then the server on http://localhost:8080
```

The compose file gives the server three development tokens: `dev-producer`,
`dev-worker` and `dev-admin`.

**1. Enqueue a job** (terminal 2):

```bash
curl -s -X POST localhost:8080/v1/jobs \
  -H 'Authorization: Bearer dev-producer' -H 'Content-Type: application/json' \
  -d '{"name": "send_welcome_email", "payload": {"user_id": 1}}'
# 201  {"job": {"id": "0195…", "status": "queued", "attempt": 0, …}, "deduplicated": false}
```

**2. Run a worker.** [`examples/worker.py`](examples/worker.py) is a worker with a
handful of handlers:

```python
from neeko import Worker

worker = Worker(base_url="http://localhost:8080", token="dev-worker", queues=["default"])

@worker.handler("send_welcome_email")
async def send_welcome_email(*, user_id: int) -> None:
    ...                      # the payload's keys arrive as keyword arguments

await worker.run()           # until Ctrl+C: it finishes what it is running first
```

```bash
make example-worker          # it picks the job up at once
curl -s localhost:8080/v1/jobs/$ID -H 'Authorization: Bearer dev-producer'
# 200  {"job": {"status": "succeeded", …, "attempts": [{"attempt": 1, "outcome": "succeeded", …}]}}
```

**3. Be told when jobs finish.** Start a webhook receiver and subscribe it
(terminal 3):

```bash
make example-receiver        # http://localhost:9000/hooks/neeko, verifies every signature

curl -s -X POST localhost:8080/v1/subscriptions \
  -H 'Authorization: Bearer dev-admin' -H 'Content-Type: application/json' \
  -d '{"url": "http://host.docker.internal:9000/hooks/neeko",
       "secret": "whsec_example_secret_change_me",
       "events": ["job.succeeded", "job.failed", "job.dead", "job.cancelled"]}'
```

**4. Produce some work:**

```bash
make example-producer        # plain and keyed jobs, one that fails once, one that is refused
```

The producer prints how each job ended, the worker logs what it ran and retried, and
the receiver prints each event as it arrives.

**5. Schedule something:**

```bash
curl -s -X POST localhost:8080/v1/schedules \
  -H 'Authorization: Bearer dev-admin' -H 'Content-Type: application/json' \
  -d '{"name": "nightly-index", "cron": "0 3 * * *", "timezone": "Europe/Berlin",
       "job": {"name": "rebuild_search_index", "payload": {"collection": "articles"}}}'
# 201  {"schedule": {…, "next_fire_times": ["…", "…", "…", "…", "…"]}}
```

And the operator's view, straight from the database:

```bash
docker compose exec server neeko stats
docker compose exec server neeko jobs list --status dead
docker compose exec server neeko schedules list
curl -s localhost:8080/metrics | grep ^jobs_
```

`docker compose down -v` removes everything again.

## Documents

| | |
|---|---|
| [`docs/SPEC.md`](docs/SPEC.md) | the specification: guarantees, the state machine, every endpoint, configuration |
| [`docs/PROTOCOL.md`](docs/PROTOCOL.md) | for SDK authors: the wire protocol and what an SDK must do |
| [`docs/DEPLOY.md`](docs/DEPLOY.md) | running it: tokens, migrations, upgrades, metrics and alerts, retention, backups |
| [`sdk/python/README.md`](sdk/python/README.md) | the Python SDK: client, worker, webhook verification |
| [`docs/LOADTEST.md`](docs/LOADTEST.md) | benchmark and load-test results against the sizing |
| [`docs/adr/`](docs/adr/) | the decisions and why |
| [`docs/architecture.svg`](docs/architecture.svg) · [`docs/job-states.svg`](docs/job-states.svg) | the system, and a job's life |
| [`CHANGELOG.md`](CHANGELOG.md) · [`CONTRIBUTING.md`](CONTRIBUTING.md) · [`SECURITY.md`](SECURITY.md) | |

## Development

```bash
make db        # PostgreSQL 16 in docker, on localhost:5433
make migrate   # apply server/migrations (builds the server)
make lint      # cargo fmt --check, clippy -D warnings, ruff, mypy --strict
make test      # Rust tests, the SDK against a real server, the conformance suite
make run       # the server on http://localhost:8080 with the development tokens
make bench     # hot-path latency and throughput
```

Requires Docker, a stable Rust toolchain (`rustup`) and `uv`. More in
[CONTRIBUTING.md](CONTRIBUTING.md).

```
server/            Rust workspace: neeko-core (the domain, no I/O), neeko-store
                   (PostgreSQL), neeko-api (HTTP and background tasks), neeko (the
                   binary and CLI), neeko-bench; migrations/
sdk/python/        the `neeko` Python package: Client, Worker, webhooks
examples/          a producer, a worker and two webhook receivers
fixtures/v1/       one sample of every server response: the contract between server and SDKs
tests/conformance/ proves a worker SDK in any language
loadtest/          the load test behind docs/LOADTEST.md
docs/              specification, protocol, deployment, ADRs, diagrams
```

## License

MIT — see [LICENSE](LICENSE).
