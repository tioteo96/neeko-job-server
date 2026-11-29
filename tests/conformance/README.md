# Worker conformance suite

Proves that a worker SDK, in any language, behaves as
[`docs/PROTOCOL.md`](../../docs/PROTOCOL.md) §4 requires. The suite never looks inside
the worker: it starts **your worker as a process**, enqueues jobs over HTTP, and checks
what the server recorded.

## What your worker must provide

A program that reads its configuration from the environment:

| variable | meaning |
|---|---|
| `NEEKO_URL` | the server, e.g. `http://127.0.0.1:8080` |
| `NEEKO_TOKEN` | a worker token |
| `NEEKO_QUEUE` | the one queue to claim from |
| `NEEKO_LEASE_SECONDS` | the lease to ask for (the suite sets 5, so heartbeats matter) |
| `NEEKO_CONCURRENCY` | handlers to run at once (the suite sets 4) |
| `NEEKO_GRACE_SECONDS` | the shutdown grace period (the suite sets 10) |

and registers exactly these handlers, written with your SDK's public API the way an
application would write them:

| job name | behaviour |
|---|---|
| `conformance.echo` | return the payload (a map) as the result |
| `conformance.none` | do nothing; return nothing |
| `conformance.fail` | raise an ordinary error whose message is `payload.message` |
| `conformance.fail_once` | the first time a given `payload.token` is seen, raise an error; afterwards return `{"token": <token>}` |
| `conformance.discard` | raise your SDK's `Discard` with the message `payload.message` |
| `conformance.sleep` | sleep `payload.seconds`, then return `{"slept": <seconds>}` |

It must **not** register `conformance.unhandled`. On `SIGTERM` it shuts down gracefully
and exits with status 0.

[`reference_worker.py`](reference_worker.py) is this program for the Python SDK, in
about forty lines.

## Running it

```bash
make conformance                                   # the Python SDK's reference worker

NEEKO_CONFORMANCE_WORKER="node my-sdk/conformance-worker.js" make conformance
```

The suite starts a server from this checkout (`make migrate` builds it) against the
development database, or uses the one at `NEEKO_TEST_URL` (with
`NEEKO_TEST_WORKER_TOKEN` and `NEEKO_TEST_ADMIN_TOKEN`, default the development tokens).
It needs only Python with `pytest` and `httpx`; it does not use the Python SDK itself.

## What it checks

| test | protocol rule (PROTOCOL.md) |
|---|---|
| a returned map becomes the result; nothing returned stores nothing | §4.3 handler contract |
| an error fails the attempt with `{type, message}` and is retried until dead | §4.3 |
| a handler that fails once succeeds on the retry | §4.3 |
| `Discard` kills the job on the first attempt | §4.3 |
| only registered names are claimed | §4.1 names filter |
| a job longer than its lease finishes on its first attempt | §4.2 heartbeat cadence |
| several jobs run at once | §4.1 batch claim |
| after a stall longer than the lease, the worker carries on and the job still ends well | §4.4 attempt liveness |
| `SIGTERM` mid-job: the job is acked, then the process exits 0 | §4.5 graceful shutdown |
