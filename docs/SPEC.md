# neeko — specification

**Status:** released (current version **v0.1.1**); everything in this document is implemented. This
document is the source of truth: when code and spec disagree, fix one of them in the
same change.
Decisions with their reasoning live in [`adr/`](adr/); this file states *what*.

neeko is a **standalone job server**: a service that owns background jobs for the
applications around it. Producers enqueue jobs over HTTP; workers claim and run them
through a worker SDK; the server stores every job and its state, enforces per-key
rules, retries, keeps dead letters, runs schedules and notifies listeners. It knows
nothing about what the jobs do.

Diagrams: [`architecture.svg`](architecture.svg) (the system), [`job-states.svg`](job-states.svg)
(the state machine).

---

## 1. Scope

### 1.1 Priorities (in order)

| # | Priority | What it means for design |
|---|---|---|
| P1 | **Performance** | Low latency on the hot path (enqueue, claim, heartbeat, ack/fail); small memory; no GC pauses; thousands of transitions per second on one small server. Measure, don't guess. |
| P2 | **At-least-once execution** | An accepted job ends `succeeded`, `dead` or `cancelled`; it is never silently lost. |
| P3 | **Per-key rules** | (a) *Debounce*: at most one `queued` job per key. (b) *Mutual exclusion*: a keyed job is never claimed while another job with the same key is `running`. Both enforced by the server. |
| P4 | **Retries + dead letters** | Exponential backoff with jitter, per-job attempt cap, inspectable and re-runnable dead letters. |
| P5 | **Schedules** | Cron with a time zone, run by the server. |
| P6 | **Listeners** | Signed webhooks on `job.succeeded` / `job.failed` / `job.dead` / `job.cancelled`. Status and metadata, not results. |
| P7 | **Operable by one person** | One container + one PostgreSQL, `/metrics`, structured logs, a CLI. |
| P8 | **Language-neutral protocol** | HTTP + JSON, documented so an SDK can be written from [`PROTOCOL.md`](PROTOCOL.md) alone. First SDK: Python. |

### 1.2 Non-goals

Exactly-once delivery (handlers must be idempotent); workflows, DAGs, job
dependencies, fan-in/fan-out; streaming or pub/sub; multi-tenant isolation; a web UI;
scaling the server beyond several stateless replicas sharing one database.

### 1.3 Sizing (v0, limits configurable)

Tens of thousands of jobs per day with 10× headroom; payloads ≤ 64 KiB; handler
durations from sub-second to minutes (default lease 60 s + heartbeats); a handful of
queues, a few dozen job names, up to a few dozen worker processes.

---

## 2. Concepts

| Term | Definition |
|---|---|
| **job** | One unit of work: `name` (selects the handler), `payload` (JSON object, passed to the handler as keyword arguments), `queue`, optional `key`, `priority`, `run_at`, `max_attempts`, backoff settings. |
| **queue** | A named lane workers subscribe to. Default `"default"`. For isolating worker pools, not a priority level. |
| **key** | Free-form string a producer attaches. Subject to the per-key rules (P3). |
| **attempt** | One execution of a job by one worker. Numbered from 1. |
| **lease** | A claimed job is held for `lease_seconds`; the worker must heartbeat to extend. Expiry ⇒ the server assumes the worker died. |
| **status** | `queued` · `running` · `succeeded` · `dead` · `cancelled`. A failed attempt with retries left returns the job to `queued` with a future `run_at` and `last_error` set. |
| **dead letter** | A job in status `dead`: attempts exhausted, or the handler asked not to retry. Kept until an operator retries or deletes it. |
| **schedule** | Cron expression + IANA time zone + job template. The server enqueues on each tick. |
| **listener / subscription** | A registration of a URL + secret for job events, delivered as signed webhooks. |
| **producer / worker / handler** | Producer: anything that enqueues. Worker: a process on a worker SDK that claims jobs and reports back. Handler: application code registered under a job name; receives the payload as kwargs; returns nothing meaningful; raises on failure. |

Identifiers are **UUIDv7** (time-ordered). Timestamps are RFC 3339 in UTC, with
microsecond resolution.

**Time** is the server process's clock, not the database's `now()`: every statement
receives "now" as a parameter. (This is what lets tests move time instead of sleeping.)
Replicas must therefore keep their clocks synchronised (NTP); leases and backoff are
in seconds, so ordinary clock discipline is ample.

---

## 3. Guarantees

1. **Durability.** A `201`/`200` from enqueue means the job is committed to the
   database.
2. **At-least-once.** A job may run more than once (lease expiry, worker crash after
   the handler finished but before ack). Handlers must be idempotent.
3. **Per-key debounce.** While a job with key K is `queued`, enqueue(K) returns the
   existing job with `deduplicated: true`. A `running` job with key K does not block
   a new one from being queued. The rule holds for *every* way into `queued`: an
   attempt that fails (or whose lease expires) while another job with its key is
   already queued is not re-queued. If a retry was due, the queued job stands in
   for it and the failed job is **superseded**: it ends `cancelled`, with
   `last_error.superseded_by` = the queued job's id. It is not a dead letter — the
   work is still going to be done — so it raises `job.cancelled`, not `job.dead`, and
   is not counted in `jobs_dead`. (If no retry was due anyway, the job is `dead` as
   usual.) An operator `retry` of a dead job whose key is queued is refused with `409`.
4. **Per-key mutual exclusion.** Claim never returns a keyed job while another job
   with the same key is `running` (in any queue).
5. **Attempt liveness.** Every worker call (heartbeat, ack, fail) carries the attempt
   number; a call for an attempt that is no longer the live one is rejected with
   `409`. A superseded worker can never overwrite a newer attempt's outcome. An
   attempt is *live* while the job is `running` and the attempt is its latest. A lease
   that has run out does not end liveness by itself — the reaper does, when it next
   runs — so a heartbeat, ack or fail that arrives late but before the reaper is
   still accepted.
6. **Ordering** within a queue: `priority DESC, run_at ASC, id ASC`. No other
   ordering guarantee, including across keys.
7. **Events are transactional.** A delivery row is written in the same transaction
   as the job transition that caused it (never lost, never duplicated by a crash
   between the two). Delivery itself is at-least-once.

---

## 4. Job lifecycle

### 4.1 State machine

The server owns every transition; workers only request them.

| Transition | From → To | Requested by | Server checks |
|---|---|---|---|
| enqueue | — → `queued` | producer | validation; key debounce (returns existing) |
| claim | `queued` → `running` | worker | `run_at <= now`; queue; name filter; key not running; `attempt += 1`; sets lease, `worker_id`, `started_at` |
| heartbeat | `running` → `running` | worker | attempt is live; extends `lease_expires_at` |
| ack | `running` → `succeeded` | worker | attempt is live; stores optional `result` |
| fail (retry allowed, attempts left, key not already queued) | `running` → `queued` | worker | attempt is live; `run_at = now + backoff(attempt)`; `last_error` set |
| fail (no retry, or `attempt >= max_attempts`) | `running` → `dead` | worker | attempt is live; `last_error` set |
| fail (retry allowed, attempts left, **key already queued**) | `running` → `cancelled` | worker | attempt is live; superseded (guarantee 3): `last_error` set, plus `superseded_by` |
| lease expired | `running` → `queued`, `dead` or `cancelled` | reaper | `lease_expires_at < now`; then the same as a failed attempt with error `{type: "lease_expired", message}` |
| cancel | `queued` → `cancelled` | producer/admin | `409` from any other status. (A *running* job is never cancelled on request; only the server moves one to `cancelled`, when it is superseded.) |
| retry | `dead` → `queued` | admin | `max_attempts = max(max_attempts, attempt + 1)`; `run_at = now`; `409` if another job with the key is queued |

Terminal statuses: `succeeded`, `dead`, `cancelled`. `DELETE` is allowed only on terminal jobs.

What each transition does to the bookkeeping fields:

| field | set | cleared |
|---|---|---|
| `attempt` | `+1` on claim | never (an operator retry keeps counting) |
| `started_at`, `worker_id` | on claim (latest attempt) | never — they keep describing the latest attempt |
| `lease_expires_at` | on claim and heartbeat | on every transition out of `running` |
| `finished_at` | on reaching `succeeded`, `dead`, `cancelled` | on retry (`dead` → `queued`) |
| `last_error` | on fail and lease expiry | never — it stays until the next failure overwrites it |
| `result` | on ack | — |
| `updated_at` | on every transition and heartbeat | — |

Every transition is one database transaction, and each hot-path transition (enqueue,
claim, heartbeat, ack, fail) is a single SQL statement — one round trip — that also
opens or closes the `job_attempts` row.

### 4.2 Backoff

```
delay = random_uniform(0, min(cap, base × 2^(attempt − 1)))     # "full jitter"
```

Defaults: `base = 5 s`, `cap = 600 s`, `max_attempts = 5`. Each is overridable per job at
enqueue; server-wide defaults come from configuration. `attempt` is the number of the
attempt that just failed, so the first retry waits at most `base`. The delay is drawn
independently for every failure (and for every job the reaper expires in one run), to
the microsecond.

### 4.3 Attempt history

`job_attempts` keeps one row per attempt: worker, start, finish, outcome
(`succeeded` | `failed` | `lease_expired`), error. The `jobs` row holds only the latest.

---

## 5. HTTP API v1

Base path `/v1`. Request and response bodies are JSON (`Content-Type: application/json`).
Auth: `Authorization: Bearer <token>`. Roles: **producer**, **worker**, **admin** (an
admin token may do everything). Tokens and the role of every route are in §9.

Every response carries `X-Request-Id`: the id the caller sent in that header (1–64
characters of `[A-Za-z0-9._:-]`), or one the server generated. The same id is on every
log line the request produced (§13).

### 5.1 Error shape

```json
{ "error": { "type": "conflict", "message": "attempt 2 is not live (current: 3)", "details": {} } }
```

| HTTP | `type` | When |
|---|---|---|
| 400 | `bad_request` | malformed JSON, unknown fields or query parameters, a field of the wrong JSON type, a missing required field |
| 401 | `unauthorized` | missing/invalid token |
| 403 | `forbidden` | role not allowed |
| 404 | `not_found` | no such job (including an id that is not a UUID); no such route |
| 409 | `conflict` | illegal transition; stale attempt; retry while the key is queued |
| 413 | `payload_too_large` | request body, `payload` or `result` over its limit |
| 422 | `validation` | field constraints (empty name, bad cron, …) |
| 500 | `internal` | logged by the server; the response carries no detail |

`details` is present where it helps a client act: `validation` → `{fields: [{field,
message}, …]}` (every violated field, not just the first); `conflict` → `{attempt,
current_attempt, status}` for a stale attempt, `{status}` for an illegal transition,
`{key}` for a contested key; `payload_too_large` → `{limit, actual?}`.

Size limits are enforced in two stages. First on the **raw body, before any JSON is
parsed**: a body longer than `PAYLOAD_LIMIT_BYTES + 4096` (the allowance covers
everything that is not the payload) is refused with `413`, by `Content-Length` when
present, otherwise as soon as the read passes the limit. Then exactly: the `payload`
value's own bytes as sent must be ≤ `PAYLOAD_LIMIT_BYTES`, and an ack `result` ≤ 16 KiB.
When a request is both too large and invalid, `413` wins.

### 5.2 Job representation

```json
{
  "id": "0193…", "name": "send_email", "queue": "default", "key": "email:42",
  "payload": {"to": "…"}, "priority": 0,
  "status": "queued", "attempt": 0, "max_attempts": 5,
  "backoff": {"base_seconds": 5, "cap_seconds": 600},
  "run_at": "…", "created_at": "…", "updated_at": "…",
  "started_at": null, "finished_at": null, "lease_expires_at": null,
  "worker_id": null, "last_error": null, "result": null
}
```
`GET /v1/jobs/{id}` additionally returns `"attempts": [ {attempt, worker_id, started_at, finished_at, outcome, error}, … ]`
inside the job object, oldest first. `outcome` is `null` while the attempt is running.

Every response about one job wraps it: `{"job": {…}}`. The payload is stored and
returned as the JSON the producer sent (PostgreSQL `jsonb` normalises whitespace and
key order).

### 5.3 Jobs (producer side)

| Method & path | Role | Body / query | Responses |
|---|---|---|---|
| `POST /v1/jobs` | producer | `{name, payload?={}, queue?="default", key?, priority?=0, run_at?, max_attempts?, backoff?: {base_seconds?, cap_seconds?}}` | `201 {job, deduplicated: false}` created · `200 {job, deduplicated: true}` a queued job with the same key exists · `413` · `422` |
| `GET /v1/jobs/{id}` | producer, admin | | `200 {job + attempts}` · `404` |
| `GET /v1/jobs` | admin | `?status=&name=&queue=&key=&limit=100&cursor=` | `200 {jobs: [...], next_cursor}` newest first (by id); pass `next_cursor` as `cursor` for the next page; `null` on the last page. `limit` 1..1000. A parameter with an empty value is ignored. |
| `POST /v1/jobs/{id}/cancel` | producer, admin | | `200 {job}` · `409` not queued |
| `POST /v1/jobs/{id}/retry` | admin | | `200 {job}` · `409` not dead, or its key is queued |
| `DELETE /v1/jobs/{id}` | admin | | `204` · `409` not terminal |

Validation: `name` 1–200 chars; `queue` 1–100 chars `[A-Za-z0-9_.-]`; `key` ≤ 500 chars;
`payload` a JSON object ≤ `PAYLOAD_LIMIT_BYTES` (default 65536); `priority` −1000..1000;
`max_attempts` 1..100; `backoff.base_seconds` 1..3600; `backoff.cap_seconds` ≥ base.
Either backoff field may be omitted and takes the server default. `payload: null` is
treated as absent. `run_at` defaults to now; a past `run_at` is allowed and only
affects ordering.

### 5.4 Worker protocol

| Method & path | Role | Body | Responses |
|---|---|---|---|
| `POST /v1/queues/{queue}/claim` | worker | `{worker_id, names?: [..], lease_seconds?=60, wait_seconds?=0, max?=1}` | `200 {jobs: [{job, attempt, lease_expires_at}, …]}` in claim order · `204` nothing within `wait_seconds` |
| `POST /v1/jobs/{id}/heartbeat` | worker | `{attempt, lease_seconds?}` | `200 {lease_expires_at}` · `409` stale attempt |
| `POST /v1/jobs/{id}/ack` | worker | `{attempt, result?}` (`result` ≤ 16 KiB, informational) | `200 {job}` · `409` · `413` |
| `POST /v1/jobs/{id}/fail` | worker | `{attempt, error: {type, message, traceback?}, retry?=true}` | `200 {job}` (status tells whether it was re-queued or died) · `409` |

Claim semantics:

- Long-poll: when nothing is claimable the request is held up to `wait_seconds`
  (an integer ≥ 0; values above `CLAIM_MAX_WAIT_SECONDS`, default 30, are capped, not
  rejected). While held, the claim is re-tried whenever a wake-up for its queue
  arrives (§7.1) and at least every 1 s regardless — the fallback poll, which also
  picks up jobs that simply became due and covers any missed notification. Returns
  `204` on timeout. A waiting claim holds **no database connection**; only each
  attempt does, for the duration of one statement.
- `max` (1..100) lets a worker take a small batch in one round trip.
- `names` restricts to handlers the worker has registered. Omit it to claim any name;
  an empty list is `422`.
- `worker_id` 1–200 characters; it is recorded on the job and the attempt row.
- Claim uses `SELECT … FOR UPDATE SKIP LOCKED` and excludes keyed jobs whose key has a
  `running` job (P3b).
- `lease_seconds` 5..3600, on claim and on heartbeat; when omitted, both use
  `DEFAULT_LEASE_SECONDS`. A heartbeat sets `lease_expires_at = now + lease_seconds`.
- `fail`: `error.type` and `error.message` are required strings, `error.traceback` an
  optional string; other fields are `400`.

### 5.5 Schedules (admin)

| Method & path | Body | Responses |
|---|---|---|
| `POST /v1/schedules` | `{name, cron, timezone, job: {name, payload?, queue?, key?, priority?, max_attempts?, backoff?}, skip_missed?=false}` | `201 {schedule}` · `409` name taken · `422` |
| `GET /v1/schedules` | | `200 {schedules: [...]}` by name |
| `GET /v1/schedules/{id}` | | `200 {schedule}` · `404` |
| `DELETE /v1/schedules/{id}` | | `204` · `404`. Jobs it already enqueued are untouched. |
| `POST /v1/schedules/{id}/pause` | | `200 {schedule}` with `enabled: false`; idempotent |
| `POST /v1/schedules/{id}/resume` | | `200 {schedule}`; `next_run_at` is the next fire time after now |
| `POST /v1/schedules/{id}/run-now` | | like `POST /v1/jobs`: `201 {job, deduplicated: false}` or `200 {job, deduplicated: true}` |

A schedule: `{id, name, cron, timezone, job, enabled, skip_missed, last_enqueued_at,
next_run_at, created_at, updated_at, next_fire_times}`. `job` is the template with
every default resolved (`{name, payload, queue, key, priority, max_attempts, backoff}`;
`key: null` means the default key). `next_fire_times` holds the next five instants the
expression yields from now, in UTC, so a caller can check the cron and the time zone
mean what was intended; it is computed on every read.

Validation: `name` 1–100 characters of `[A-Za-z0-9_.-]`, unique; `cron` and `timezone`
per §11.1; `job` as the body of `POST /v1/jobs` (§5.3) without `run_at`. All problems
are reported together, the job's under their own field names.

### 5.6 Listeners (admin)

| Method & path | Body / query | Responses |
|---|---|---|
| `POST /v1/subscriptions` | `{events: [...], names?: [...], url, secret, enabled?=true, timeout_seconds?=10, max_attempts?=8}` | `201 {subscription}` · `422` |
| `GET /v1/subscriptions` | | `200 {subscriptions: [...]}` oldest first |
| `GET /v1/subscriptions/{id}` | | `200 {subscription}` · `404` |
| `DELETE /v1/subscriptions/{id}` | | `204` · `404`. Its deliveries go with it. |
| `POST /v1/subscriptions/{id}/pause` | | `200 {subscription}` with `enabled: false`; idempotent |
| `POST /v1/subscriptions/{id}/resume` | | `200 {subscription}` with `enabled: true`; idempotent |
| `GET /v1/subscriptions/{id}/deliveries` | `?status=&limit=100` | `200 {deliveries: [...]}` newest first; `limit` 1..1000 |
| `POST /v1/deliveries/{id}/redeliver` | | `200 {delivery}` now `pending` · `409` while it is being sent · `404` |

A subscription: `{id, events, names, url, enabled, timeout_seconds, max_attempts,
created_at, updated_at}`. **The secret is in no response**, including the one that
answers its creation.

A delivery: `{id, subscription_id, event_id, event, job_id, payload, attempt, status,
next_attempt_at, last_response, created_at, updated_at}`. `payload` is the event body
(§12.1); `status` is `pending` · `delivered` · `failed` (another attempt is scheduled) ·
`dead`; `last_response` is `{status, body}` (the body's first 1024 bytes) or `{error}`.

Validation: `events` at least one of `job.succeeded`, `job.failed`, `job.dead`,
`job.cancelled`; `names` a non-empty list of job names, or absent/`null` for all; `url`
an `http://` or `https://` URL of at most 2000 bytes without credentials; `secret`
16–256 bytes; `timeout_seconds` 1..60; `max_attempts` 1..100. Without `SECRETS_KEY` the
server cannot keep secrets and answers `422`.

### 5.7 Operations

| Path | Auth | Meaning |
|---|---|---|
| `GET /healthz` | none | process is up: `{status: "ok", protocol: "v1", version}` |
| `GET /readyz` | none | `200 {status: "ready"}` when the database answers and has every migration this version needs (a newer schema is fine, so old replicas stay ready during a rollout); otherwise `503` with `migrations_pending` or `database_unreachable`. Nothing else is revealed. |
| `GET /metrics` | none by default; with `METRICS_AUTH=token`, any valid token | Prometheus text format (§13) |
| `GET /v1/stats` | admin | `{stats: [{queue, name, queued, running, dead, oldest_queued_age_seconds}, …]}`, one entry per `(queue, name)` that has a queued, running or dead job. `queued` includes jobs not yet due; `oldest_queued_age_seconds` is how long the oldest **due** queued job has been claimable (`now − run_at`), `null` when none is due. |

---

## 6. Data model (PostgreSQL 16)

Migration `0001_schema.sql` creates everything below; later versions add to it with new
migrations (never edit an applied migration).

### `jobs`

| column | type | notes |
|---|---|---|
| `id` | uuid PK | UUIDv7, generated by the server |
| `name` | text NOT NULL | |
| `queue` | text NOT NULL default `'default'` | |
| `key` | text NULL | |
| `payload` | jsonb NOT NULL default `'{}'` | |
| `priority` | int NOT NULL default 0 | |
| `status` | text NOT NULL, CHECK in (`queued`,`running`,`succeeded`,`dead`,`cancelled`) | |
| `attempt` | int NOT NULL default 0 | number of the latest attempt |
| `max_attempts` | int NOT NULL | |
| `backoff_base_seconds`, `backoff_cap_seconds` | int NOT NULL | |
| `run_at` | timestamptz NOT NULL | not before |
| `created_at`, `updated_at` | timestamptz NOT NULL | |
| `started_at`, `finished_at`, `lease_expires_at` | timestamptz NULL | |
| `worker_id` | text NULL | |
| `last_error`, `result` | jsonb NULL | |

Indexes:

| name | definition | serves |
|---|---|---|
| `jobs_claim_idx` | `(queue, priority DESC, run_at, id) WHERE status = 'queued'` | claim |
| `jobs_key_queued_uidx` | `UNIQUE (key) WHERE status = 'queued' AND key IS NOT NULL` | P3a |
| `jobs_key_running_idx` | `(key) WHERE status = 'running' AND key IS NOT NULL` | P3b |
| `jobs_reaper_idx` | `(lease_expires_at) WHERE status = 'running'` | reaper |
| `jobs_name_created_idx` | `(name, created_at DESC)` | listing, stats |
| `jobs_status_created_idx` | `(status, created_at DESC)` | listing, retention |

### `job_attempts`

`id bigserial PK`, `job_id uuid FK → jobs ON DELETE CASCADE`, `attempt int`, `worker_id text`,
`started_at`, `finished_at NULL`, `outcome text NULL CHECK in (succeeded, failed, lease_expired)`,
`error jsonb NULL`; `UNIQUE (job_id, attempt)`.

### `schedules`

`id uuid PK`, `name text UNIQUE`, `cron text`, `timezone text`, `job_template jsonb`,
`enabled bool default true`, `skip_missed bool default false`, `last_enqueued_at NULL`,
`next_run_at timestamptz`, `created_at`, `updated_at`. Index `(next_run_at) WHERE enabled`.

### `subscriptions`

`id uuid PK`, `events text[]`, `names text[] NULL`, `url text`, `secret_ciphertext bytea`,
`enabled bool`, `timeout_seconds int`, `max_attempts int`, `created_at`, `updated_at`.

### `deliveries`

`id uuid PK`, `subscription_id uuid FK → subscriptions ON DELETE CASCADE`, `event text`,
`job_id uuid`, `payload jsonb`, `attempt int default 0`, `status text CHECK in (pending,
delivered, failed, dead)`, `next_attempt_at timestamptz`, `last_response jsonb NULL`,
`created_at`, `updated_at`. Migration `0002_events.sql` adds `event_id uuid` (the event's
id, shared by every subscription's delivery of the same event), `seq bigint` identity
(order of occurrence) and `locked_until timestamptz NULL` (the lease of an attempt in
flight). Indexes `(next_attempt_at) WHERE status IN ('pending','failed')` and
`(subscription_id, seq DESC)`. The same migration defines `neeko_job_event(...)`, the
SQL function that builds an event body inside the transition's statement.

### `api_tokens`

Migration `0003_api_tokens.sql`: `id uuid PK`, `name text`, `role text CHECK in (producer,
worker, admin)`, `token_hash bytea UNIQUE` (SHA-256 of the token), `created_at`,
`last_used_at NULL`, `revoked_at NULL`. The same migration adds the partial indexes
retention uses (`jobs_finished_idx`, `deliveries_delivered_idx`); `0004_delivery_indexes.sql`
adds the two the deliverer's lease step uses.

---

## 7. Background tasks

All run inside the server process as tokio tasks. Each takes a Postgres advisory lock
for its tick so several replicas never do the same work twice.

| task | interval (default) | does |
|---|---|---|
| **reaper** | 5 s | `running` jobs with `lease_expires_at < now` → `queued` (backoff, error `lease_expired`) or `dead`; closes the attempt row with outcome `lease_expired`; wakes the queue. Batches of 500 per transaction until none are left. Lock: `pg_try_advisory_xact_lock(0x6e65656b6f000001)`; a replica that does not get it skips the tick. Also runnable by hand: `neeko reap-once`. The process counts the leases it expired (`reaper_expired_total`, §13). |
| **scheduler** | 5 s | enabled schedules with `next_run_at <= now` → enqueue template (key defaults to `schedule:<name>`), advance `next_run_at` to the next fire time strictly after now (one catch-up run, or none with `skip_missed`); §11. One transaction per tick, up to 100 schedules. Lock key `0x6e65656b6f000002`. |
| **deliverer** | 1 s, and again whenever an attempt finishes | pending/failed deliveries due → POST with signature; retry with the job backoff policy; `dead` after `max_attempts`; §12. The lock (`0x6e65656b6f000003`) covers the step that *leases* due deliveries; each is then sent in a task of its own, so the tick never waits for a receiver. Runs only when `SECRETS_KEY` is set. |

### 7.1 Wake-ups for long-poll claims

A wake-up says "a job in queue Q may just have become claimable". It is sent after
the commit of: an enqueue that created a job due now; a fail that re-queued with no
delay left; an operator retry; a reap that re-queued; and any ack, fail or reap of a
**keyed** job (a job waiting behind that key, P3b, may now be free — in the same
queue; one in another queue is found by the fallback poll).

- **Within a server process** waiting claims are woken directly, in memory, the moment
  the transition commits.
- **Across replicas** the process sends `pg_notify('neeko_queue', '<instance> <queue>')`
  — one channel for all queues, the queue name in the payload, prefixed by a random
  per-process id so a process ignores its own echo. (A channel per queue is not
  possible: channel names are limited to 63 bytes, queue names to 100.) Wake-ups are
  collected for 10 ms and sent as one notification per queue from a separate
  connection. Every server process keeps one pool connection on `LISTEN neeko_queue`.
- NOTIFY is deliberately **not** part of the transition's transaction: PostgreSQL
  takes a database-wide lock when a notifying transaction commits, which serialised
  every enqueue (measured: enqueue throughput at 32 concurrent producers doubled when
  it was moved out). The price is that a wake-up can be lost if the process dies
  within those 10 ms, or while a listener is reconnecting.
- That is what the **1 s fallback poll** is for: wake-ups are an optimisation, never
  the only way a waiting claim finds a job.
- The CLI (`jobs retry`, `reap-once`) sends its notifications before it exits.

---

## 8. Configuration (environment variables)

| variable | default | notes |
|---|---|---|
| `DATABASE_URL` | required | `postgres://…` |
| `DATABASE_POOL_SIZE` | 16 | most connections the pool opens (minimum 2). One is the `LISTEN` connection; the rest serve requests, each held for one statement. Waiting long-poll claims hold none, so the pool bounds concurrent *statements*, not connected workers. Raise it only if requests wait for connections; keep the total over all replicas below PostgreSQL's `max_connections`. |
| `DATABASE_STATEMENT_CACHE` | 100 | prepared statements kept per connection. The server uses about 20 distinct statements, so each is parsed and planned once per connection. |
| `DATABASE_ACQUIRE_TIMEOUT_SECONDS` | 5 | how long a request waits for a free connection before it fails with `500` |
| `BIND` | `0.0.0.0:8080` | |
| `LOG_FORMAT` | `json` | `json` or `pretty`; logs go to stderr |
| `LOG_LEVEL` | `info` | |
| `DEFAULT_LEASE_SECONDS` | 60 | |
| `DEFAULT_MAX_ATTEMPTS` | 5 | |
| `BACKOFF_BASE_SECONDS` | 5 | |
| `BACKOFF_CAP_SECONDS` | 600 | |
| `PAYLOAD_LIMIT_BYTES` | 65536 | the raw request body may be this + 4096 (§5.1) |
| `CLAIM_MAX_WAIT_SECONDS` | 30 | longer `wait_seconds` are capped to it |
| `REAPER_INTERVAL_SECONDS` | 5 | |
| `SCHEDULER_INTERVAL_SECONDS` | 5 | |
| `DELIVERER_CONCURRENCY` | 10 | deliveries in flight per subscription (1..1000) |
| `SECRETS_KEY` | required once subscriptions exist | 32 random bytes, base64 (`openssl rand -base64 32`), for subscription secrets at rest (ADR-011). Without it the server starts only while no subscription exists, refuses to create one (`422`), and runs no deliverer. Keep it: without the key the stored secrets cannot be read. |
| `METRICS_AUTH` | `off` | `off`: `/metrics` is open. `token`: it needs a valid token of any role. |
| `MIGRATE_ON_START` | `false` | `true` (or `serve --migrate`): apply pending migrations before serving. The container image's default command does this. |
| `BOOTSTRAP_TOKENS` | empty | `role:token,role:token` — **local development only**: static tokens checked before the managed ones. The server warns at startup when it is set. Real deployments use `neeko tokens` (§9). |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | only in a binary built with the `otel` feature: export request spans over OTLP/HTTP (§13) |

The server fails fast at startup on invalid configuration. Every variable is also a
command-line flag (`neeko serve --help`).

### 8.1 The `neeko` binary

`neeko serve` runs the API and the background tasks; `neeko migrate` applies the
schema. The remaining commands are the operator's tool. They talk to the database
directly (only `DATABASE_URL` is needed), so they work while the server is down, and
they apply exactly the rules of §4:

| command | does |
|---|---|
| `neeko jobs list [--status S] [--name N] [--queue Q] [--key K] [--limit 50] [--cursor ID]` | a table, newest first |
| `neeko jobs show ID` | the job with its attempts, as JSON |
| `neeko jobs cancel ID` · `retry ID` · `delete ID` | the transitions of §4.1; a refused one exits non-zero with the reason |
| `neeko schedules list` · `show ID` · `create --name N --cron C [--timezone UTC] --job-name J [--payload JSON] [--queue Q] [--key K] [--priority P] [--max-attempts M] [--skip-missed]` · `pause ID` · `resume ID` · `run-now ID` · `delete ID` | §11 |
| `neeko subscriptions list` · `show ID` · `create --url U --secret S --events a,b [--names x,y] [--timeout-seconds T] [--max-attempts M]` · `pause ID` · `resume ID` · `delete ID` | §12; `create` needs `SECRETS_KEY`, and takes the secret from `NEEKO_SUBSCRIPTION_SECRET` if `--secret` is not given |
| `neeko deliveries list SUBSCRIPTION_ID [--status S] [--limit 50]` · `redeliver ID` | §12.5 |
| `neeko tokens bootstrap [--name N] [--from-env VAR]` | create the first admin token; refused while a valid admin token exists |
| `neeko tokens generate` | print a new random token without registering it; needs no database |
| `neeko tokens create --name N --role producer\|worker\|admin [--from-env VAR]` · `list` · `revoke ID` | §9. A token is printed once, at creation. With `--from-env` the token is taken from that environment variable instead (it must have the shape `generate` produces) and is never printed; registering one that is already registered with the same role succeeds and changes nothing. |
| `neeko stats` | the table behind `GET /v1/stats` |
| `neeko reap-once` | one reaper run, now |
| `neeko retention --older-than-days N [--dry-run]` | delete `succeeded` and `cancelled` jobs and `delivered` deliveries that finished more than N days ago, in batches of 1,000. `dead` jobs and deliveries are never deleted by it. |
| `neeko healthcheck` | exit 0 if the server on this machine answers `/healthz`; the container image's health check. Needs no database. |

---

## 9. Security

- **Tokens** are `neeko_` followed by 32 random bytes written as 43 URL-safe base64
  characters (49 characters, matching `neeko_[A-Za-z0-9_-]{43}`). The prefix is not
  secret; it lets secret scanners and people recognise a neeko token. Only the
  SHA-256 hash of the whole token is stored (`api_tokens`); the token is shown once, when it is created,
  by the CLI. (Where the CLI's output is logged, the token is instead generated
  separately, kept in a secret store and registered with `--from-env`, so it is never
  printed: §8.1.) Each has a name, one role, and can be revoked. There is no HTTP API for
  managing tokens: `neeko tokens bootstrap | create | list | revoke` works on the
  database directly, which is also how the first admin token comes to exist.
- **Verification is cached.** A server looks a token's hash up in the database and
  remembers the answer for **30 s** (an unknown token: 5 s), so authentication costs
  no query on the hot path. Consequently a revoked token keeps working on a replica
  for up to 30 s. The lookup also sets `last_used_at`, which is therefore accurate to
  within the cache period.
- `BOOTSTRAP_TOKENS` is an optional static list for local development, checked before
  the managed tokens. It is not meant for production.
- Every `/v1` call is authenticated and checked against the role matrix below. A
  missing, unknown or revoked token is `401`; a valid token of the wrong role is `403`.
- `/healthz`, `/readyz` and (by default) `/metrics` need no token. `/readyz` reveals
  only a status word.
- Subscription secrets are stored encrypted with `SECRETS_KEY` (XChaCha20-Poly1305, a
  random nonce per secret, the subscription id as associated data; ADR-011) and are
  never returned, not even on creation.
- Webhooks are signed: `X-Neeko-Signature: v1=<hex HMAC-SHA256(secret, "<timestamp>.<body>")>`
  with `X-Neeko-Timestamp`; receivers reject skew > 300 s (§12.3).
- Webhook URLs are set by admins only, are fetched without following redirects, and
  the response is read only up to 1024 bytes. The server does not restrict which
  hosts an admin may point a subscription at.
- The server speaks plain HTTP; TLS is terminated in front of it.

### 9.1 Role matrix

Which roles may use each route. **The authoritative version is the test
`the_role_matrix`** (`server/crates/neeko-api/tests/api.rs`), which walks every route
with a token of every role and fails if a route exists that it does not list.

| route | producer | worker | admin |
|---|:-:|:-:|:-:|
| `POST /v1/jobs` | ✓ | | ✓ |
| `GET /v1/jobs/{id}` | ✓ | | ✓ |
| `POST /v1/jobs/{id}/cancel` | ✓ | | ✓ |
| `GET /v1/jobs` | | | ✓ |
| `POST /v1/jobs/{id}/retry` | | | ✓ |
| `DELETE /v1/jobs/{id}` | | | ✓ |
| `POST /v1/queues/{queue}/claim` | | ✓ | ✓ |
| `POST /v1/jobs/{id}/heartbeat` | | ✓ | ✓ |
| `POST /v1/jobs/{id}/ack` | | ✓ | ✓ |
| `POST /v1/jobs/{id}/fail` | | ✓ | ✓ |
| `POST /v1/schedules` · `GET /v1/schedules` · `GET`/`DELETE /v1/schedules/{id}` · `POST /v1/schedules/{id}/pause`, `/resume`, `/run-now` | | | ✓ |
| `POST /v1/subscriptions` · `GET /v1/subscriptions` · `GET`/`DELETE /v1/subscriptions/{id}` · `POST /v1/subscriptions/{id}/pause`, `/resume` · `GET /v1/subscriptions/{id}/deliveries` | | | ✓ |
| `POST /v1/deliveries/{id}/redeliver` | | | ✓ |
| `GET /v1/stats` | | | ✓ |
| `GET /healthz` · `GET /readyz` | no token needed | | |
| `GET /metrics` | no token by default; any valid token with `METRICS_AUTH=token` | | |

---

## 10. SDK semantics

What every SDK, in any language, must do, so that an application behaves the same
whichever one it uses. The Python SDK (`sdk/python/`) is the reference;
[`PROTOCOL.md`](PROTOCOL.md) references this section.

### 10.1 Client (producers)

- **Idempotent-retry rule.** A call is repeated automatically only when repeating it
  is harmless, and then **once**, after a short pause, on a connection error, a
  timeout or a `5xx`:

  | call | repeated | reason |
  |---|---|---|
  | `GET` anything | yes | read |
  | enqueue **with** `key` | yes | debounce makes it idempotent; if the first try landed, the repeat returns the same job with `deduplicated: true` |
  | enqueue **without** `key` | **never** | a repeat could create a second job; the error is surfaced and the job may or may not exist |
  | cancel | yes | a `409` whose `details.status` is `cancelled` is success |
  | retry (dead → queued) | never | a second re-queue could run the job once more |

  `4xx` answers are never repeated.
- **Errors** are typed after the server's `error.type` (§5.1) and carry `status`,
  `message` and `details`. Failure to reach the server is a distinct error from a
  refusal by the server.
- The client keeps connections alive and is safe to share.

### 10.2 Worker (consumers)

- **Handler contract.** A handler is registered under a job `name`. The payload's keys
  are passed as named arguments. A returned small map (JSON, ≤ 16 KiB) becomes the
  ack `result`; any other return value is ignored. An error raised by the handler
  fails the attempt with `{type, message, traceback}` and `retry: true`. The SDK
  provides **`Discard`**: raising it fails the attempt with `retry: false`, so the job
  goes straight to `dead`. Where the language distinguishes them, an SDK accepts both
  non-blocking (asynchronous) handlers and blocking ones, and runs a blocking handler
  so that it cannot delay the heartbeats of other running jobs (the Python SDK runs
  plain functions in threads).
- **Names filter.** A worker claims with `names` = exactly the names it has handlers
  for, so deployments with different handlers can share a queue. A worker with no
  handlers does not start.
- **Batch claim.** One long-poll claim at a time per queue, `wait_seconds = 25` (under
  the server's cap of 30), `max` = the free concurrency slots; with several queues the
  free slots are divided between the queues' claims. A worker never claims a job it
  has no free slot for.
- **Heartbeat cadence.** While a handler runs, heartbeat every `lease_seconds / 3`, so
  two heartbeats may be lost before the lease runs out. A heartbeat that fails for
  any reason other than `409`/`404` is simply tried again at the next interval.
- **Attempt liveness.** Every heartbeat, ack and fail carries the claim's `attempt`.
  On `409` (or `404`) from a heartbeat the attempt is no longer the live one: the SDK
  cancels the handler and reports **nothing** for it — no ack, no fail, no outcome
  hooks. On `409` from an ack or fail the outcome is dropped the same way, with one
  exception: heartbeat, ack and fail are repeated once like any idempotent call, and
  when the repeat's `409` shows `current_attempt` = this attempt and the status the
  call was aiming for, the first try had landed and the outcome stands.
- **Claim errors.** `401`, `403`, `400` and `422` on claim stop the worker (they will
  not get better). Anything else is retried with a pause that doubles from 1 s to 30 s.
- **Graceful shutdown.** On SIGINT/SIGTERM: stop claiming; let running handlers finish
  for a grace period (default 30 s) and ack/fail them normally; then cancel what is
  still running and report those attempts as failed with `retry: true`, so they are
  re-queued at once instead of waiting for the lease. A claim that was in flight when
  the signal arrived is abandoned; jobs it had been granted return by lease expiry.
  The deployment's stop timeout must be at least the grace period.
- **`worker_id`** defaults to `<host>:<pid>`.
- **Hooks** (on success / on failure with `will_retry` / on dead) run inside the worker
  process after an outcome was recorded, for logging and metrics. `will_retry` is the
  server's answer (the returned job is `queued`), not the SDK's guess. The on-dead
  hook runs only when the returned job is `dead`; a job the server answers as
  `cancelled` (superseded) is a failure that will not be retried and is not dead. Hooks are not
  a delivery mechanism: telling another service that a job finished is what listeners
  (§12) are for.
- **Idempotency** of handlers is the application's duty (guarantee 2); every SDK's
  documentation says so prominently.

### 10.3 Contract fixtures

`fixtures/v1/*.json` holds one sample of every response shape in §5, produced by the
server's test suite from a fixed scenario. The server's tests fail if a response no
longer has exactly that shape; each SDK's tests parse the same files into its models
and fail if the server sends a field the models do not know. Neither side depends on
the other's code. After an intended change: `make fixtures`, then update the SDKs.

---

## 11. Schedules

A schedule turns a cron expression into enqueues. The server runs it: no external
cron, no separate process. To a worker, a scheduled job is an ordinary job.

### 11.1 Expressions and time zones

- **Syntax:** five fields, `minute hour day-of-month month day-of-week`, with `*`,
  lists (`1,15`), ranges (`1-5`), steps (`*/10`, `8-18/2`) and month and weekday names
  (`JAN`, `MON`; Sunday is `0` or `7`); or one of the aliases `@hourly`, `@daily`,
  `@weekly`, `@monthly`, `@yearly`. There is no seconds field and no year field. An
  expression that can never fire (`0 0 31 2 *`) is rejected.
- **Time zone:** an IANA name (`Europe/Berlin`, `UTC`). Abbreviations (`CEST`) and
  offsets (`+02:00`) are rejected. Fire times are computed on that zone's wall clock
  and stored and returned in UTC.
- **Daylight saving time**, on the day the clocks change:
  - a job at a **fixed time that does not exist** that day (`30 2 * * *` when 02:00
    jumps to 03:00) fires **once, at the first instant after the gap** (03:00);
  - a job at a **fixed time that happens twice** (02:30 when 03:00 falls back to
    02:00) fires **once, the first time**;
  - a job with a wildcard or step in its minute or hour (`*/30 * * * *`) keeps to
    the wall clock: nothing in the skipped hour, both passes of the repeated one.
  So a daily job runs exactly once every calendar day, 23 or 25 hours after the last.

### 11.2 The tick, and the catch-up policy

Every `SCHEDULER_INTERVAL_SECONDS` one replica (advisory lock) takes the enabled
schedules whose `next_run_at <= now` and, for each, in one transaction:

1. decides whether to enqueue (below) and enqueues the template with `run_at = now`;
2. sets `next_run_at` to the next fire time **strictly after now**;
3. sets `last_enqueued_at = now` if a job was created.

**Catch-up:** however many fire times have passed, a tick enqueues **at most one**
run. A server that was down for an hour enqueues one run of a five-minute schedule,
not twelve, and the schedule continues from the next fire time. With
**`skip_missed: true`** a fire time that is more than **60 s** in the past enqueues
nothing: the schedule just moves on. (60 s is far more than a tick's delay, so a fire
time noticed a few seconds late is never treated as missed.)

A schedule whose expression no longer yields a next fire time is paused and logged.

### 11.3 Keys: no piling up

The job is enqueued with the template's `key`, or with **`schedule:<name>`** when the
template has none. The per-key rules (P3) then apply as to any job: while the previous
run is still **queued**, the tick's enqueue is deduplicated and creates nothing
(`last_enqueued_at` does not change); while it is **running**, one more run may queue
behind it, and only one, and it does not start until the first has finished.

### 11.4 Pause, resume, run-now

- **pause** sets `enabled: false`; the schedule does not fire and is not caught up.
- **resume** sets `enabled: true` and `next_run_at` to the next fire time after now.
- **run-now** enqueues the template immediately with the same key rule and leaves
  `next_run_at` alone. It works on a paused schedule. It answers like an enqueue,
  including `deduplicated: true` when a run was already queued.

---

## 12. Listeners

A listener lets the system that enqueued a job react when it finishes, without
polling. Per ADR-006 an event carries status and metadata and the small informational
`result`; handlers persist their real output before acking.

### 12.1 Events

| type | when |
|---|---|
| `job.succeeded` | ack |
| `job.failed` | an attempt failed (reported by the worker, or its lease expired) **and a retry is scheduled** |
| `job.dead` | an attempt failed and the job is now `dead`: no retry will happen and no other job stands in for it |
| `job.cancelled` | cancel; or an attempt failed and the job was **superseded** by a queued job with the same key (§3, guarantee 3) — then `job.last_error` is set and carries `superseded_by` |

Enqueue, claim, heartbeat and an operator's retry of a dead job are not events.

```json
{
  "id": "0195…",  "type": "job.failed",  "occurred_at": "2026-01-01T00:00:38Z",
  "job": {"id": "0195…", "name": "send_email", "queue": "default", "key": "email:43",
          "payload": {"to": "…"}, "attempt": 1, "max_attempts": 5, "status": "queued",
          "started_at": "…", "finished_at": null,
          "last_error": {"type": "SMTPError", "message": "…"}, "result": null,
          "worker_id": "host:123"},
  "retry": {"will_retry": true, "next_run_at": "2026-01-01T00:00:46.077639Z"}
}
```

`id` is the event's id (UUIDv7), the same in every subscription's delivery of that
event and in every retry. `job` is the job as it was immediately after the transition
(so `status` is `queued` for `job.failed`). `retry.next_run_at` is present only when
`will_retry` is true.

### 12.2 Subscriptions and transactional recording

A subscription names the event types it wants and, optionally, the job names. For
each state change the server writes **one `deliveries` row per matching enabled
subscription in the same SQL statement as the transition**: either both the transition
and its event commit, or neither does. A crash can therefore neither lose an event nor
record one for a transition that did not happen. Events from before a subscription
existed are not delivered to it.

**Pause and resume.** A subscription with `enabled: false` (created that way, or
paused) is sent nothing, and **events that happen while it is paused are not recorded
for it**: they are never delivered, also not after it is resumed. Deliveries that were
already waiting when it was paused (pending, or failed and awaiting a retry) stay as
they are and go out once it is resumed. Pausing is therefore the way to stop bothering
a receiver without losing its delivery history, which deleting the subscription would;
it is not a buffer. A receiver that must not miss events should stay subscribed and
let failed deliveries retry and, if need be, die and be re-sent (§12.5).

### 12.3 Delivery

The deliverer POSTs each delivery's `payload` to the subscription's `url`:

```
Content-Type: application/json
User-Agent: neeko/<version>
X-Neeko-Event: job.succeeded
X-Neeko-Delivery: <delivery id>
X-Neeko-Timestamp: <unix seconds, when this attempt was signed>
X-Neeko-Signature: v1=<hex HMAC-SHA256(secret, "<timestamp>.<raw body>")>
```

The signed string is the decimal timestamp, a full stop, and the exact bytes of the
body. `fixtures/v1/webhook_signature.json` is a test vector every SDK checks.

**Receivers** verify the signature over the *raw* body with a constant-time
comparison, then reject a timestamp more than 300 s from their own clock (the
timestamp is signed, so an old request cannot be given a fresh one). SDKs ship this as
a helper (`neeko.webhooks.verify` in Python) that returns the parsed event.

**Outcome of an attempt:** any `2xx` within the subscription's `timeout_seconds` →
`delivered`. Anything else — another status, including `3xx` (redirects are not
followed), a connection error, a timeout — is a failed attempt, retried with **the job
backoff policy** (§4.2 with the server's `BACKOFF_BASE_SECONDS` / `BACKOFF_CAP_SECONDS`,
full jitter). After `max_attempts` attempts the delivery is `dead` and is left alone.
Each attempt is signed afresh (new timestamp); the delivery id, event id and body
never change.

An attempt in flight is leased for `timeout_seconds + 15 s`. If the server dies
mid-attempt, the delivery becomes due again when the lease runs out, and the lost
attempt counts.

### 12.4 Ordering and duplicates: what a receiver must tolerate

- **Order.** Deliveries of one subscription *leave* in order of occurrence, and at most
  `DELIVERER_CONCURRENCY` (10) are in flight per subscription, but they do not wait for
  each other and a retried one is overtaken by later ones. Events **can arrive out of
  order**. Use `occurred_at`, or the job's `attempt` and `status`, not arrival order.
- **Duplicates.** Delivery is at-least-once: a receiver whose `2xx` was lost, or whose
  delivery an operator re-sent, sees the same event again. **Deduplicate on the event
  `id`.**
- **Isolation.** The cap is per subscription and every attempt runs on its own, so a
  slow or failing receiver delays only its own deliveries.

### 12.5 Inspecting and re-sending

`GET /v1/subscriptions/{id}/deliveries?status=dead` shows what a receiver never
accepted, with `last_response`. `POST /v1/deliveries/{id}/redeliver` (any status
except while an attempt is in flight) sets the delivery back to `pending` with a fresh
set of attempts; it goes out again with the same delivery id, event id and body.

---

## 13. Observability

### 13.1 Metrics

`GET /metrics`, Prometheus text format (version 0.0.4).

| metric | type | labels | meaning |
|---|---|---|---|
| `jobs_queued` | gauge | `queue`, `name` | jobs in `queued`, including ones not yet due |
| `jobs_running` | gauge | `queue`, `name` | jobs in `running` |
| `jobs_dead` | gauge | `queue`, `name` | dead letters |
| `oldest_queued_age_seconds` | gauge | `queue` | how long the oldest **due** job has waited; 0 when none is due |
| `job_attempts_total` | counter | `name`, `outcome` (`succeeded`, `failed`, `lease_expired`) | attempts that ended |
| `job_attempt_duration_seconds` | histogram | `name` | claim to outcome; buckets 0.05 s … 600 s |
| `claims_total` | counter | `queue`, `result` (`job`, `empty`) | claim requests answered |
| `reaper_expired_total` | counter | | leases expired by the reaper |
| `schedule_ticks_total` | counter | `name` | due fire times handled |
| `deliveries_total` | counter | `event`, `result` (`delivered`, `failed`) | webhook attempts |
| `http_request_duration_seconds` | histogram | `route`, `method`, `status` | requests; `route` is the route's pattern (`/v1/jobs/{id}/ack`), never a path, or `unmatched`; buckets 1 ms … 30 s |

- **The gauges are read from the database** when scraped (at most every 5 s), so every
  replica reports the same values: aggregate them across replicas with `max`.
- **Counters and histograms are per process** and start at zero when it starts:
  aggregate with `sum`. A gauge exists for a `(queue, name)` only while it has a
  queued, running or dead job.
- **Autoscale workers** on `oldest_queued_age_seconds{queue}` (the latency jobs are
  seeing) together with `jobs_queued` summed per queue (the backlog). **Alert** on
  `increase(jobs_dead[15m]) > 0`. Examples are in [DEPLOY.md](DEPLOY.md#7-observability).

### 13.2 Logs

Structured events through `tracing`, on stderr. `LOG_FORMAT=json` (the default) writes
one JSON object per line; `LOG_FORMAT=pretty` is for a terminal. `LOG_LEVEL` filters.

Every JSON line has `timestamp`, `level`, `target` and `message`, then the event's own
fields at the top level, and — for anything logged while an HTTP request was being
handled — `span` with `request_id`, `method` and `route`.

**One event per state change of a job**, message `job transition`, with `job_id`,
`name`, `queue`, `attempt`, `from`, `to`, `worker_id` and, when an attempt just ended,
`duration_ms` (plus `reason: "lease_expired"` from the reaper). `from` is `none` for an
enqueue. Heartbeats are not state changes and are not logged. Schedule ticks
(`schedule tick`), delivery attempts (`delivery attempt recorded`) and token changes
are logged the same way.

**Request ids.** Each request has one (§5): the caller's `X-Request-Id` if it sent an
acceptable one, otherwise a UUIDv7. Because a job's transitions are logged inside the
request that caused them, the claim, heartbeats, ack or fail of an attempt each carry
the id of their request: searching the logs for a `job_id` gives every request that
touched the job, and searching for a `request_id` gives everything that request did.
Transitions made by the reaper and the scheduler have no request and no `span`.

### 13.3 Traces (optional)

A binary built with the Cargo feature `otel` exports the request spans over OTLP/HTTP
when `OTEL_EXPORTER_OTLP_ENDPOINT` is set (service name `neeko`, or
`OTEL_SERVICE_NAME`). Without the feature, none of that code or its dependencies is
compiled in; the published image is built without it.

---

## 14. Decision log

| date | decision | where |
|---|---|---|
| 2026-11-28 | Standalone server, HTTP/JSON | ADR-001 |
| 2026-11-28 | Rust / tokio / axum / sqlx | ADR-002 |
| 2026-11-28 | PostgreSQL only; SKIP LOCKED; store behind a trait | ADR-003 |
| 2026-11-28 | At-least-once, leases | ADR-004 |
| 2026-11-28 | Per-key debounce (partial unique index) + mutual exclusion (claim filter) | ADR-005 |
| 2026-11-28 | Listeners carry events, not results | ADR-006 |
| 2026-11-28 | Monorepo: `server/` + `sdk/python/` | ADR-007 |
| 2026-11-28 | Quality gates; real Postgres in tests | ADR-008 |
| 2026-11-28 | SemVer, `/v1` in the path | ADR-009 |
| 2026-11-28 | MIT | ADR-010 |
| 2026-11-28 | Step 2, learned while building: one NOTIFY channel with the queue in the payload (per-queue channels cannot exist: 63-byte names), sent outside the transaction and coalesced (in-transaction NOTIFY halved enqueue throughput); time from the process clock, passed to every statement; a retry that would break debounce goes to `dead` with `superseded_by`; an expired lease stays live until reaped; raw-body limit = payload limit + 4096; `deduplicated` always present; list `limit` ≤ 1000; `DATABASE_STATEMENT_CACHE`, `DATABASE_ACQUIRE_TIMEOUT_SECONDS` | §2, §3, §4.1, §5, §7.1, §8 |
| 2026-11-30 | v0.1.1: `tokens generate` and `--from-env`, so a token can be created where output is logged (a container task) without ever being printed | §8.1, §9 |
| 2026-11-29 | Tokens carry the prefix `neeko_`, so a leaked one can be recognised by pattern | §9 |
| 2026-11-29 | Subscriptions can be paused and resumed. Events during a pause are not recorded (pausing is not a buffer); deliveries already waiting are kept | §5.6, §12.2 |
| 2026-11-29 | A failed job whose retry is superseded by a queued job with the same key ends `cancelled` (event `job.cancelled`), not `dead`: a dead letter means nobody will do the work, which is not true here | §3, §4.1, §12.1 |
| 2026-11-29 | Step 5, operations and release: managed tokens are CLI-only (no token API) and verified through a 30 s cache; `/readyz` accepts a schema newer than the binary, so rollouts have no gap; metrics are a small built-in registry, gauges from the database; the deliverer leases again whenever an attempt finishes (load test: 10 → 650 webhooks/s per subscription); retention keeps dead letters; the image is static, distroless, non-root; OpenTelemetry is a compile-time option | §8, §9, §13, DEPLOY, LOADTEST |
| 2026-11-29 | Step 4, schedules and listeners: subscription secrets encrypted at rest | ADR-011 |
| 2026-11-29 | Step 4, learned while building: events are written by the transition's own SQL statement (stronger than "same transaction"); deliveries carry `event_id`, `seq` and a lease (`locked_until`); `skip_missed` treats a fire time as missed after 60 s; resume does not catch up; a `3xx` is a failed delivery; no `SECRETS_KEY` ⇒ subscriptions refused with `422`; database sessions run in UTC | §5.5, §5.6, §6, §7, §9, §11, §12 |
| 2026-11-29 | Step 3, the Python SDK: SDK semantics fixed (retry rule, heartbeat at a third of the lease, supersession reports nothing, shutdown hands unfinished attempts back); cancel is idempotent in SDKs; contract fixtures under `fixtures/v1/` | §10 |
| 2026-11-28 | Decisions made while writing this spec (not in the brief): UUIDv7 ids; `max` batch claim; `skip_missed` per schedule; `jobs_key_running_idx` for P3b; `DELIVERER_CONCURRENCY` is per subscription; `api_tokens` deferred to step 5 with `BOOTSTRAP_TOKENS` until then; the development Postgres listens on **5433** (5432 is commonly taken) | this file |
