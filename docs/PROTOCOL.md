# neeko protocol v1 — for SDK authors

Everything needed to write a neeko client or worker SDK in any language, without
reading the server's code. The server's own behaviour (state machine, storage,
configuration) is in [SPEC.md](SPEC.md); this document is the wire contract and the
behaviour an SDK must have.

To prove an implementation: run the conformance suite in
[`tests/conformance/`](../tests/conformance/README.md) against it, and parse every file
in [`fixtures/v1/`](../fixtures/v1/), which holds a real sample of each response below.

---

## 1. Basics

- **Transport:** HTTP/1.1 or HTTP/2, JSON bodies, UTF-8. Base path `/v1`.
- **Authentication:** `Authorization: Bearer <token>` on every `/v1` request. A token
  has one role: `producer`, `worker` or `admin`. An admin token may do everything.
- **Identifiers** are UUIDs (job, schedule, subscription and event ids are UUIDv7).
- **Timestamps** are RFC 3339 in UTC with a `Z` suffix and up to microsecond precision
  (`2026-01-01T00:00:38Z`, `2026-01-01T00:00:46.077639Z`). Send timestamps with an
  explicit offset.
- **Unknown fields:** the server rejects unknown request fields (`400`). An SDK must
  **ignore** unknown response fields, so that a newer server does not break it.
- **Request ids:** send `X-Request-Id` (1–64 characters of `[A-Za-z0-9._:-]`) to have
  your id appear in the server's logs; every response carries the id that was used.

### 1.1 Errors

Any non-2xx answer has this body:

```json
{"error": {"type": "conflict", "message": "attempt 1 is not live (current: 2)", "details": {}}}
```

| HTTP | `type` | meaning | repeat the request? |
|---|---|---|---|
| 400 | `bad_request` | malformed JSON, unknown field, wrong type, missing field | no: a bug |
| 401 | `unauthorized` | token missing, unknown or revoked | no |
| 403 | `forbidden` | the token's role may not use this route | no |
| 404 | `not_found` | no such job / schedule / subscription / delivery / route | no |
| 409 | `conflict` | the object is not in a state that allows the request | no (see §4.4) |
| 413 | `payload_too_large` | body, payload or result over its limit | no |
| 422 | `validation` | a field violates a constraint | no |
| 5xx | `internal` | the server failed; whether the request took effect is unknown | see §3 |

`details`, when present: for `validation`, `{"fields": [{"field", "message"}, …]}` with
every offending field; for a stale attempt, `{"attempt", "current_attempt", "status"}`;
for an illegal transition, `{"status"}`; for `payload_too_large`, `{"limit", "actual"?}`.

Map each `type` to its own exception or error value. Keep "the server refused" apart
from "the server could not be reached".

---

## 2. The job

```json
{
  "id": "0195…", "name": "send_email", "queue": "default", "key": "email:42",
  "payload": {"to": "ada@example.com"}, "priority": 0,
  "status": "queued", "attempt": 0, "max_attempts": 5,
  "backoff": {"base_seconds": 5, "cap_seconds": 600},
  "run_at": "…", "created_at": "…", "updated_at": "…",
  "started_at": null, "finished_at": null, "lease_expires_at": null,
  "worker_id": null, "last_error": null, "result": null
}
```

`status` is one of `queued`, `running`, `succeeded`, `dead`, `cancelled`. `attempt` is
the number of the latest attempt (0 before the first claim). `last_error` is
`{type, message, traceback?}`, plus `superseded_by` when the job was superseded (§4.3). A response
about one job is always wrapped: `{"job": {…}}`.

**Keys.** While a job with key K is `queued`, enqueueing K again returns that job
instead of creating one. Two jobs with the same key never run at the same time.

---

## 3. Client (producer) calls

| Call | Request | Success |
|---|---|---|
| enqueue | `POST /v1/jobs` `{name, payload?, queue?, key?, priority?, run_at?, max_attempts?, backoff?}` | `201 {job, deduplicated: false}` created, or `200 {job, deduplicated: true}` when a queued job already holds the key |
| get | `GET /v1/jobs/{id}` | `200 {job}`; the job also has `attempts: [{attempt, worker_id, started_at, finished_at, outcome, error}]`, oldest first |
| cancel | `POST /v1/jobs/{id}/cancel` | `200 {job}`; `409` unless the job is `queued` |
| retry | `POST /v1/jobs/{id}/retry` (admin) | `200 {job}`; `409` unless the job is `dead` |
| stats | `GET /v1/stats` (admin) | `200 {stats: [{queue, name, queued, running, dead, oldest_queued_age_seconds}]}` |

Enqueue fields: `name` 1–200 characters; `payload` a JSON **object** of at most 65536
bytes (default `{}`); `queue` 1–100 characters of `[A-Za-z0-9_.-]` (default
`"default"`); `key` at most 500 characters; `priority` −1000..1000 (higher first);
`run_at` a timestamp (default now); `max_attempts` 1..100; `backoff`
`{base_seconds?: 1..3600, cap_seconds?: ≥ base}`.

Schedules and subscriptions (admin) are in SPEC §5.5 and §5.6; an SDK that offers them
wraps those routes one to one.

### 3.1 Which calls a client may repeat

A client retries **at most once**, after a short pause (about 0.1–0.2 s), and only on
a connection error, a timeout or a `5xx`. Never on a `4xx`. And only these calls:

| call | repeat? | why |
|---|---|---|
| any `GET` | yes | read |
| enqueue **with** a key | yes | the key makes it idempotent. If the first try had landed, the repeat answers `200` with `deduplicated: true`: treat that as success. |
| enqueue **without** a key | **never** | the repeat could create a second job. Surface the error; the caller decides. Say so in the SDK's documentation. |
| cancel | yes | a `409` whose `details.status` is `cancelled` means it is cancelled: success |
| retry | never | a second re-queue could run the job once more |
| pause / resume of a schedule or subscription, run-now of a schedule | yes | idempotent; run-now is a keyed enqueue |
| create / delete of a schedule or subscription, redeliver | never | |

---

## 4. Worker protocol

A worker claims jobs, runs the application's handler for each, keeps the job's lease
alive while the handler runs, and reports the outcome.

### 4.1 Claim

```
POST /v1/queues/{queue}/claim
{"worker_id": "host:1234", "names": ["send_email", "resize"], "lease_seconds": 60,
 "wait_seconds": 25, "max": 4}
```

- `200 {"jobs": [{"attempt": 1, "lease_expires_at": "…", "job": {…}}, …]}` in claim
  order (priority descending, then `run_at`, then id), at most `max` jobs.
- `204` with no body when nothing became claimable within `wait_seconds`.

`worker_id` 1–200 characters, recorded on the job (default: `<host>:<pid>`).
`names`: only jobs with these names; omit for any name; an empty list is `422`.
`lease_seconds` 5..3600 (default 60). `wait_seconds` ≥ 0 (default 0; the server caps it
at 30). `max` 1..100 (default 1).

**An SDK must:**

- send `names` = exactly the job names it has handlers for, and refuse to start with
  no handlers — deployments with different handlers can then share a queue;
- long-poll: `wait_seconds` 25, with an HTTP timeout comfortably above it (35 s);
- claim in batches: `max` = the number of free concurrency slots, and never claim a
  job it has no free slot for;
- run one claim at a time per queue, and immediately claim again after an answer;
- on `401`, `403`, `400` or `422` from claim: stop (it will not get better). On
  anything else: wait and try again, doubling the pause from 1 s up to 30 s.

**The attempt number is the worker's ticket.** Every later call about a claimed job
carries the `attempt` from the claim.

### 4.2 Heartbeat

```
POST /v1/jobs/{id}/heartbeat   {"attempt": 1, "lease_seconds": 60}
→ 200 {"lease_expires_at": "…"}      (the lease now ends lease_seconds from now)
```

While a handler runs, heartbeat **every `lease_seconds / 3`**: two heartbeats can be
lost before the lease runs out. If a heartbeat fails for any reason other than `409`
or `404`, just try again at the next interval.

### 4.3 Ack and fail

```
POST /v1/jobs/{id}/ack    {"attempt": 1, "result": {"rows": 42}}        → 200 {job}  (succeeded)
POST /v1/jobs/{id}/fail   {"attempt": 1, "retry": true,
                           "error": {"type": "ValueError", "message": "…", "traceback": "…"}}
                                                                        → 200 {job}  (queued, dead or cancelled)
```

- **ack**: `result` is optional, any JSON of at most 16 KiB (`413` above), purely
  informational.
- **fail**: `error.type` and `error.message` are required strings, `error.traceback`
  optional (keep the whole body under the server's limit: send the *end* of a long
  traceback). `retry` defaults to `true`. The returned job's `status` is the server's
  decision: `queued` (it will run again, not before `run_at`); `dead` (no attempts
  left, or `retry` was `false`); or `cancelled` — a retry was due, but another job
  with the same key is already queued and will do the work, so this one was
  *superseded* (`last_error.superseded_by` names the other job). Treat `cancelled` as
  "failed, will not be retried, not a dead letter".

**The handler contract every SDK offers:**

- handlers are registered by job name; the payload's keys are passed as named arguments;
- a returned small map (JSON, ≤ 16 KiB) becomes the ack `result`; any other return
  value is ignored;
- an error raised by the handler → `fail` with `retry: true`;
- the SDK provides **`Discard`** (or the language's equivalent): raising it → `fail`
  with `retry: false`, so the job goes straight to `dead`. For payloads that can never
  be processed;
- the SDK's documentation says prominently that execution is **at-least-once** and
  handlers must be idempotent.

### 4.4 Attempt liveness: what a `409` means

An attempt is *live* while the job is `running` and the attempt is its latest. The
server ends an attempt's liveness when it acks or fails, or when its lease expires and
the reaper returns the job to the queue (after which another worker may hold a newer
attempt).

- **`409` (or `404`) on a heartbeat:** the attempt is no longer live. **Cancel the
  handler and report nothing** for it: no ack, no fail, no outcome hooks. Someone else
  owns the job now.
- **`409` on ack or fail:** drop the outcome the same way — with one exception.
  Heartbeat, ack and fail may be repeated once on a connection error, timeout or `5xx`
  (like any idempotent call). If the *repeat* answers `409` and its `details` show
  `current_attempt` = this attempt and `status` = what the call was aiming for
  (`succeeded` for ack; `queued`, `dead` or `cancelled` for fail), the first try had
  landed: the outcome stands.

### 4.5 Graceful shutdown

On SIGINT/SIGTERM (or the platform's stop signal):

1. stop claiming (abandon a claim that is in flight; any job it was granted returns to
   the queue when its lease expires);
2. let running handlers finish, for a grace period (default 30 s), and ack/fail them
   normally;
3. cancel what is still running and report each as `fail` with `retry: true`, so the
   jobs are re-queued at once instead of waiting for their leases;
4. exit.

Document that the deployment's stop timeout must be at least the grace period.

### 4.6 Hooks

If the SDK offers in-process hooks (on success / on failure / on dead), they run after
the outcome was recorded, and "will retry" is the server's answer (the returned job is
`queued`), not a guess. Hooks are for logs and metrics inside the worker. Telling
*another service* that a job finished is what webhooks are for (§5).

---

## 5. Webhooks (for receivers)

The server POSTs job events to subscribed URLs.

```
POST <subscription url>
Content-Type: application/json
X-Neeko-Event: job.succeeded
X-Neeko-Delivery: <delivery id — the same for every retry of this delivery>
X-Neeko-Timestamp: 1767225600
X-Neeko-Signature: v1=32ebc12abfc4b945a1c71449c7e9cc0a61de800dd4f0b4e38155d1c2953b4703

{"id": "<event id>", "type": "job.succeeded", "occurred_at": "…",
 "job": {"id", "name", "queue", "key", "payload", "attempt", "max_attempts", "status",
         "started_at", "finished_at", "last_error", "result", "worker_id"},
 "retry": {"will_retry": false}}
```

Event types: `job.succeeded`, `job.failed` (an attempt failed and a retry is
scheduled; `retry` is `{"will_retry": true, "next_run_at": "…"}`), `job.dead` (failed
for good), `job.cancelled` (cancelled on request, or superseded after a failure by a
queued job with the same key: then `job.last_error.superseded_by` is set). Answer any `2xx` within the subscription's timeout (default 10 s) to
accept; anything else is retried with backoff and eventually marked dead.

### 5.1 Verifying a request

```
signed    = <X-Neeko-Timestamp as sent> + "." + <the raw request body, byte for byte>
expected  = "v1=" + lowercase_hex( HMAC-SHA256( key = subscription secret, message = signed ) )
```

1. Compute `expected` and compare it with `X-Neeko-Signature` **in constant time**.
   Reject on mismatch.
2. Reject if the timestamp is more than **300 s** from the receiver's clock (it is
   signed, so a replayed request cannot be given a fresh one).
3. Only then parse the body.

Use the raw body: re-serialising parsed JSON changes the bytes and breaks the signature.

**Test vector** (also in [`fixtures/v1/webhook_signature.json`](../fixtures/v1/webhook_signature.json)):

```
secret     whsec_test_0123456789abcdef
timestamp  1767225600
body       {"id":"0195c6e0-0000-7000-8000-000000000001","type":"job.succeeded","occurred_at":"2026-01-01T00:00:00Z","job":{"id":"0195c6e0-0000-7000-8000-000000000002","name":"send_email","queue":"default","key":null,"payload":{"to":"ada@example.com"},"attempt":1,"max_attempts":5,"status":"succeeded","started_at":"2025-12-31T23:59:58Z","finished_at":"2026-01-01T00:00:00Z","last_error":null,"result":{"message_id":"m-1"},"worker_id":"worker-1"},"retry":{"will_retry":false}}
signature  v1=32ebc12abfc4b945a1c71449c7e9cc0a61de800dd4f0b4e38155d1c2953b4703
```

An SDK's verification helper must produce exactly this signature for this input, and
must reject it when any byte of the body, the timestamp or the secret changes.

### 5.2 What a receiver must tolerate

- **Duplicates.** Delivery is at-least-once. Deduplicate on the event `id`.
- **Out-of-order arrival.** Deliveries do not wait for each other. Order by
  `occurred_at`, or by the job's `attempt` and `status`.
- Events carry status and metadata and the small `result`; they are not a channel for
  a job's output.

---

## 6. Checklist

A conforming SDK:

- [ ] maps every error `type` to a distinct error, and transport failures to another;
- [ ] ignores unknown response fields;
- [ ] retries only the calls in §3.1, once, and never a keyless enqueue;
- [ ] claims with `names` = its handlers, `wait_seconds` 25, `max` = free slots;
- [ ] heartbeats every `lease_seconds / 3` while a handler runs;
- [ ] on a heartbeat `409`: cancels the handler and reports nothing;
- [ ] turns a raised error into `fail` with `{type, message, traceback}` and
      `retry: true`, and `Discard` into `retry: false`;
- [ ] stores a small returned map as the ack `result`;
- [ ] shuts down gracefully as in §4.5;
- [ ] verifies webhooks as in §5.1, passing the test vector;
- [ ] passes `tests/conformance/` and parses every file in `fixtures/v1/`.
