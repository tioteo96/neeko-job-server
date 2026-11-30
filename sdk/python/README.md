# neeko (Python SDK)

Client and worker SDK for the [neeko job server](../../README.md). Python 3.12+,
asyncio, [httpx](https://www.python-httpx.org/). It speaks only the server's HTTP/JSON
protocol; the behaviour every neeko SDK shares is
[`docs/SPEC.md` §10](../../docs/SPEC.md#10-sdk-semantics).

## Install

The SDK is not on PyPI yet. Install it from the repository, pinned to a release tag:

```bash
uv add "neeko @ git+https://github.com/tioteo96/neeko-job-server@v0.1.0#subdirectory=sdk/python"
# or
pip install "neeko @ git+https://github.com/tioteo96/neeko-job-server@v0.1.0#subdirectory=sdk/python"
```

Each GitHub release also carries the built wheel. To work on the SDK itself: `uv sync`
in `sdk/python/`.

## Quick start

With the server running (`docker compose up` in the repository root):

```bash
make example-worker      # terminal 1
make example-producer    # terminal 2
```

(With the package installed these are simply `python examples/worker.py` and
`python examples/producer.py`.)

[`examples/producer.py`](../../examples/producer.py) and
[`examples/worker.py`](../../examples/worker.py) show everything below in about a
hundred lines.

## Client: enqueue and inspect

```python
from neeko import Client

async with Client(base_url="http://localhost:8080", token="…") as client:
    job = await client.enqueue(
        "send_email",
        payload={"to": "ada@example.com"},
        key="email:42",          # optional; see "Keys" below
        queue="default",
        priority=0,              # higher is claimed first
        run_at=None,             # a timezone-aware datetime to delay the job
        max_attempts=None,       # server default: 5
        backoff=None,            # Backoff(base_seconds=…, cap_seconds=…)
    )
    job.deduplicated             # True when an existing queued job was returned
    await client.get_job(job.id) # with job.attempts, the attempt history
    await client.cancel(job.id)  # only while it is queued
    await client.retry(job.id)   # re-queue a dead job (admin token)
    await client.stats()         # counts per queue and name (admin token)
```

Create one `Client` and share it: it holds one keep-alive connection pool.

For scripts and synchronous code, `Client(...).sync()` returns a blocking facade with
the same methods (it drives the async client; it is not a second implementation, and
it cannot be used from inside a running event loop):

```python
with Client(base_url=…, token=…).sync() as client:
    client.enqueue("send_email", payload={"to": "ada@example.com"})
```

### Keys

A key is how the server debounces: while a job with key `K` is waiting, enqueueing `K`
again returns that job (`deduplicated=True`) instead of adding another, and two jobs
with the same key never run at the same time.

### Retries: what the client repeats, and what it never does

A call that is safe to repeat is retried **once**, after a short pause, on a
connection error, a timeout or a 5xx answer.

| call | repeated? | why |
|---|---|---|
| `get_job`, `stats`, every `get_*` and `list_*` | yes | reads |
| `enqueue` **with** a key | yes | the server keeps one queued job per key, so a repeat cannot create a second one. If the first try did land, the retry returns that job with `deduplicated=True`. |
| `enqueue` **without** a key | **never** | a repeat could create a duplicate job. A timeout raises `TransportError` and the job may or may not exist. If that matters, give the job a key. |
| `cancel` | yes | cancelling a cancelled job is a no-op: the SDK returns the job |
| `retry` | never | a second re-queue could run the job once more than intended |
| `pause_schedule`, `resume_schedule`, `pause_subscription`, `resume_subscription`, `run_schedule_now` | yes | idempotent; run-now is a keyed enqueue |
| `create_schedule`, `create_subscription`, `delete_*`, `redeliver` | never | a repeat of a call that did land would fail or act twice |

### Errors

Every failure is a `neeko.NeekoError`; no exception exposes the HTTP library.

| exception | server error type | HTTP |
|---|---|---|
| `BadRequestError` | `bad_request` | 400 |
| `UnauthorizedError` | `unauthorized` | 401 |
| `ForbiddenError` | `forbidden` | 403 |
| `NotFoundError` | `not_found` | 404 |
| `ConflictError` | `conflict` | 409 |
| `PayloadTooLargeError` | `payload_too_large` | 413 |
| `ValidationFailedError` | `validation` | 422 |
| `InternalServerError` | `internal` | 5xx |
| `TransportError` | — | could not reach the server, or no answer in time |
| `ProtocolError` | — | the answer is not the neeko protocol |

The first eight are `ApiError`s with `.status`, `.message` and `.details` (for a
validation error, `details["fields"]` lists every offending field).

## Schedules

```python
schedule = await client.create_schedule(
    "nightly-report",
    cron="0 3 * * *",            # five fields, or @hourly / @daily / @weekly
    timezone="Europe/Berlin",    # an IANA name; default "UTC"
    job_name="build_report",
    payload={"kind": "daily"},
    skip_missed=False,
)
schedule.next_fire_times         # the next five, in UTC: check they are what you meant
await client.list_schedules()
await client.pause_schedule(schedule.id)
await client.resume_schedule(schedule.id)
job = await client.run_schedule_now(schedule.id)   # now, without moving the cadence
await client.delete_schedule(schedule.id)
```

The server runs the schedule; there is nothing to deploy and nothing on the worker
side — a scheduled job is an ordinary job. Its key defaults to `schedule:<name>`, so a
run that has not started yet absorbs the next tick instead of piling up. After
downtime the server catches up with one run, however many fire times passed
(`skip_missed=True`: with none). All of these need an admin token.

## Listeners: webhooks for job events

Subscribe a URL to be told when jobs finish, instead of polling:

```python
subscription = await client.create_subscription(
    url="https://app.example.com/hooks/neeko",
    secret="…16 to 256 bytes; keep it, the server never shows it again…",
    events=["job.succeeded", "job.dead"],     # also: job.failed, job.cancelled
    names=["send_email"],                     # optional: only these job names
)
await client.pause_subscription(subscription.id)    # stop sending; events meanwhile are dropped
await client.resume_subscription(subscription.id)
await client.list_deliveries(subscription.id, status="dead")   # what was never accepted
await client.redeliver(delivery_id)
await client.delete_subscription(subscription.id)
```

### Receiving

```python
from neeko import webhooks

event = webhooks.verify(request.headers, raw_body, secret)   # tolerance_seconds=300
event.type            # "job.succeeded" | "job.failed" | "job.dead" | "job.cancelled"
event.job.id, event.job.name, event.job.status, event.job.result, event.job.last_error
event.retry.will_retry, event.retry.next_run_at
```

`verify` checks the HMAC signature over the **raw request body** and that the
timestamp is recent, and returns the parsed event. It raises
`webhooks.InvalidSignatureError`, `webhooks.TimestampOutOfToleranceError` or
`webhooks.MalformedWebhookError` (all `webhooks.WebhookVerificationError`): answer
those with a 4xx. Answer an accepted event with any 2xx, quickly.

Three things every receiver must do:

- pass the body **exactly as received** — a re-serialised copy of the parsed JSON does
  not match the signature;
- **deduplicate on `event.id`** — deliveries are at-least-once, so the same event can
  arrive twice;
- **not rely on arrival order** — a retried delivery is overtaken by later ones; use
  `event.occurred_at` or `event.job.attempt`.

Events carry status and metadata, plus the handler's small result. They are not a
channel for job output: handlers store their real output before returning.

[`examples/receiver_wsgi.py`](../../examples/receiver_wsgi.py) is a complete receiver
on the standard library; [`examples/receiver_fastapi.py`](../../examples/receiver_fastapi.py)
is the same in FastAPI.

## Worker: run handlers

```python
from neeko import Discard, Worker

worker = Worker(
    base_url="http://localhost:8080", token="…",
    queues=["default"], concurrency=4, lease_seconds=60,
    worker_id=None,          # defaults to "<host>:<pid>"
    grace_seconds=30,        # see "Shutdown"
)

@worker.handler("send_email")
async def send_email(*, to: str, **_: object) -> None:
    ...

await worker.run()           # until SIGINT / SIGTERM
```

### The handler contract

- A handler is a function registered under a job name. The worker claims
  **only the names it has handlers for**, so different deployments can serve different
  job names from the same queue.
- It may be **`async def` or plain `def`**:
  - an `async def` handler runs on the worker's event loop and **must not block it**:
    no long computation and no blocking I/O, or every running job's heartbeat stalls.
    Move blocking work out with `await asyncio.to_thread(...)`;
  - a plain `def` handler runs in a thread (one per `concurrency` slot), so it may
    block. Use it for CPU-heavy or blocking code. Python threads share one
    interpreter lock, so pure-Python computation does not get faster with more of
    them; for real CPU parallelism run more worker processes.
- The job's payload keys arrive as **keyword arguments**. Accept `**_` if producers may
  add keys later.
- **Returning** a small `dict` (JSON, at most 16 KiB) stores it as the job's
  informational result. Any other return value is ignored. Results are for humans and
  dashboards; persist real output yourself, before returning.
- **Raising** fails the attempt. The server records `{type, message, traceback}` and
  retries the job after a backoff, until its attempts run out; then it is a dead letter.
- **Raising `neeko.Discard`** fails the attempt *without* retry: the job goes straight
  to dead. Use it for a payload the handler can never process.

### Idempotency

The server guarantees **at-least-once** execution, not exactly-once. A handler can run
again for the same job after it failed, after its worker died, or after a success that
the server never heard about. Write handlers so that a second run is harmless: check
whether the work is already done, use the job id or a business key as an idempotency
key with downstream services, make writes upserts.

### While a job runs

The worker extends the job's lease with a heartbeat every `lease_seconds / 3`. If the
server answers that the attempt is no longer the live one (the lease expired and the
job was handed to someone else), the worker **cancels the handler** and reports
nothing for it: that attempt's outcome no longer counts. Handlers that cannot be
interrupted safely should finish well within the lease, or use a longer lease.
A plain `def` handler cannot be cancelled at all — a thread runs to its end — so
there the worker only stops waiting for it and discards its outcome.

### Concurrency and queues

`concurrency` handlers run at once. Each claim is one long-poll (25 s) asking for as
many jobs as there are free slots. With several queues the free slots are split evenly
between the queues' claims; run one `Worker` per queue if a queue needs slots of its own.

### Shutdown

On SIGINT or SIGTERM (or `worker.stop()`), the worker stops claiming and lets running
handlers finish for up to `grace_seconds` (default 30), acking them as usual. Handlers
still running after that are cancelled and their attempts handed back to the server as
failed, with retry. (A plain `def` handler still running then keeps the process alive
until it returns or the platform kills it.) **Set your deployment's stop timeout to at least `grace_seconds`**
(for example `terminationGracePeriodSeconds`, or `stop_grace_period` in Compose);
otherwise the process is killed mid-handler and those jobs wait for their leases to
expire.

### Hooks are for this process only

```python
worker.on_success(lambda job: ...)
worker.on_failure(lambda job, error, will_retry: ...)
worker.on_dead(lambda job, error: ...)
```

`will_retry` is the server's decision. When it is `False` the job is normally dead and
`on_dead` runs as well. The exception: the server cancels a failed job instead of
retrying it when another job with the same key is already queued to do the work
(`job.status` is then `cancelled`, and `on_dead` does not run).

Hooks run inside the worker process after an outcome was reported: use them for logging
and metrics. They are **not** a way to tell another service that a job finished: a hook
is lost if the process dies at the wrong moment, and it only runs where the worker
runs. For that, use the server's listeners (signed webhooks), which are delivered by
the server with retries.

### Logging

The worker logs through the standard `logging` module, logger `neeko.worker`. Every
record carries the same attributes for structured formatters: `event`, `worker_id`,
`queue`, `job_id`, `job_name`, `attempt`, `duration_ms`, `error_type` (`None` where
one does not apply). Events: `worker.started`, `worker.stopping`, `worker.stopped`,
`job.started`, `job.succeeded`, `job.failed`, `job.dead`, `job.superseded`,
`claim.error`, `heartbeat.error`, `report.error`, `result.ignored`, `hook.error`.

## Development

```bash
uv sync
uv run ruff check .
uv run mypy .
uv run pytest -q         # unit + contract tests; integration tests need a server
```

The integration tests start the server binary from this checkout against the
development database (`make db && make migrate` first), or use a running server when
`NEEKO_TEST_URL` is set. `make test` in the repository root runs everything.

`fixtures/v1/` in the repository root holds a sample of every server response. The
server's tests check that it still produces those shapes and this package's tests parse
them: that is the contract between the two, with no shared code.
