# neeko — specification

**Status:** v0 design, written before the first line of server code. This document is
the source of truth: when code and spec disagree, fix one of them in the same change.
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

Identifiers are **UUIDv7** (time-ordered). Timestamps are RFC 3339 in UTC.

---

## 3. Guarantees

1. **Durability.** A `201`/`200` from enqueue means the job is committed to the
   database.
2. **At-least-once.** A job may run more than once (lease expiry, worker crash after
   the handler finished but before ack). Handlers must be idempotent.
3. **Per-key debounce.** While a job with key K is `queued`, enqueue(K) returns the
   existing job with `deduplicated: true`. A `running` job with key K does not block
   a new one from being queued.
4. **Per-key mutual exclusion.** Claim never returns a keyed job while another job
   with the same key is `running` (in any queue).
5. **Attempt liveness.** Every worker call (heartbeat, ack, fail) carries the attempt
   number; a call for an attempt that is no longer the live one is rejected with
   `409`. A superseded worker can never overwrite a newer attempt's outcome.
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
| fail (retry allowed, attempts left) | `running` → `queued` | worker | attempt is live; `run_at = now + backoff(attempt)`; `last_error` set |
| fail (no retry, or `attempt >= max_attempts`) | `running` → `dead` | worker | attempt is live |
| lease expired | `running` → `queued` or `dead` | reaper | same as a failed attempt with error `{type: "lease_expired"}` |
| cancel | `queued` → `cancelled` | producer/admin | `409` from any other status |
| retry | `dead` → `queued` | admin | `max_attempts = max(max_attempts, attempt + 1)`; `run_at = now` |

Terminal statuses: `succeeded`, `dead`, `cancelled`. `DELETE` is allowed only on terminal jobs.

### 4.2 Backoff

```
delay = random_uniform(0, min(cap, base × 2^(attempt − 1)))     # "full jitter"
```

Defaults: `base = 5 s`, `cap = 600 s`, `max_attempts = 5`. Each is overridable per job at
enqueue; server-wide defaults come from configuration.

### 4.3 Attempt history

`job_attempts` keeps one row per attempt: worker, start, finish, outcome
(`succeeded` | `failed` | `lease_expired`), error. The `jobs` row holds only the latest.

---

## 5. HTTP API v1

Base path `/v1`. Request and response bodies are JSON (`Content-Type: application/json`).
Auth: `Authorization: Bearer <token>`. Roles: **producer**, **worker**, **admin** (an
admin token may do everything). Token management is specified in §9.

### 5.1 Error shape

```json
{ "error": { "type": "conflict", "message": "attempt 2 is not live (current: 3)", "details": {} } }
```

| HTTP | `type` | When |
|---|---|---|
| 400 | `bad_request` | malformed JSON, unknown fields |
| 401 | `unauthorized` | missing/invalid token |
| 403 | `forbidden` | role not allowed |
| 404 | `not_found` | |
| 409 | `conflict` | illegal transition; stale attempt |
| 413 | `payload_too_large` | payload over the limit (checked on the raw body) |
| 422 | `validation` | field constraints (empty name, bad cron, …) |
| 500 | `internal` | |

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
`GET /v1/jobs/{id}` additionally returns `"attempts": [ {attempt, worker_id, started_at, finished_at, outcome, error}, … ]`.

### 5.3 Jobs (producer side)

| Method & path | Role | Body / query | Responses |
|---|---|---|---|
| `POST /v1/jobs` | producer | `{name, payload?={}, queue?="default", key?, priority?=0, run_at?, max_attempts?, backoff?: {base_seconds, cap_seconds}}` | `201 {job}` created · `200 {job, deduplicated: true}` a queued job with the same key exists · `413` · `422` |
| `GET /v1/jobs/{id}` | producer, admin | | `200 {job + attempts}` · `404` |
| `GET /v1/jobs` | admin | `?status=&name=&queue=&key=&limit=100&cursor=` | `200 {jobs: [...], next_cursor}` newest first; cursor = last id |
| `POST /v1/jobs/{id}/cancel` | producer, admin | | `200 {job}` · `409` not queued |
| `POST /v1/jobs/{id}/retry` | admin | | `200 {job}` · `409` not dead |
| `DELETE /v1/jobs/{id}` | admin | | `204` · `409` not terminal |

Validation: `name` 1–200 chars; `queue` 1–100 chars `[A-Za-z0-9_.-]`; `key` ≤ 500 chars;
`payload` a JSON object ≤ `PAYLOAD_LIMIT_BYTES` (default 65536); `priority` −1000..1000;
`max_attempts` 1..100; `backoff.base_seconds` 1..3600; `backoff.cap_seconds` ≥ base.

### 5.4 Worker protocol

| Method & path | Role | Body | Responses |
|---|---|---|---|
| `POST /v1/queues/{queue}/claim` | worker | `{worker_id, names?: [..], lease_seconds?=60, wait_seconds?=0, max?=1}` | `200 {jobs: [{job, attempt, lease_expires_at}, …]}` · `204` nothing within `wait_seconds` |
| `POST /v1/jobs/{id}/heartbeat` | worker | `{attempt, lease_seconds?}` | `200 {lease_expires_at}` · `409` stale attempt |
| `POST /v1/jobs/{id}/ack` | worker | `{attempt, result?}` (`result` ≤ 16 KiB, informational) | `200 {job}` · `409` |
| `POST /v1/jobs/{id}/fail` | worker | `{attempt, error: {type, message, traceback?}, retry?=true}` | `200 {job}` (status tells whether it was re-queued or died) · `409` |

Claim semantics:

- Long-poll: when nothing is claimable the request is held up to `wait_seconds`
  (cap `CLAIM_MAX_WAIT_SECONDS`, default 30), woken by a per-queue notification on
  enqueue / re-queue / reap, with a 1 s fallback poll. Returns `204` on timeout.
- `max` (1..100) lets a worker take a small batch in one round trip.
- `names` restricts to handlers the worker has registered.
- Claim uses `SELECT … FOR UPDATE SKIP LOCKED` and excludes keyed jobs whose key has a
  `running` job (P3b).
- `lease_seconds` 5..3600.

### 5.5 Schedules (admin) — built in step 4

`POST /v1/schedules`, `GET /v1/schedules`, `GET|DELETE /v1/schedules/{id}`,
`POST /v1/schedules/{id}/pause|resume|run-now`.
Body: `{name, cron, timezone, job: {name, payload?, queue?, key?, priority?, max_attempts?}, skip_missed?=false}`.
Responses include `next_fire_times` (the next five). Full semantics in §11.

### 5.6 Listeners (admin) — built in step 4

`POST /v1/subscriptions`, `GET /v1/subscriptions`, `GET|DELETE /v1/subscriptions/{id}`,
`GET /v1/subscriptions/{id}/deliveries`, `POST /v1/deliveries/{id}/redeliver`.
Body: `{events: [...], names?: [...], url, secret, enabled?=true, timeout_seconds?=10, max_attempts?=8}`.
Full semantics in §12.

### 5.7 Operations

| Path | Auth | Meaning |
|---|---|---|
| `GET /healthz` | none | process is up |
| `GET /readyz` | none | database reachable and migrations current; `503` otherwise |
| `GET /metrics` | none by default (`METRICS_AUTH=token` to require a token) | Prometheus text format (§13) |
| `GET /v1/stats` | admin | per `(queue, name)`: `queued`, `running`, `dead`, `oldest_queued_age_seconds` |

---

## 6. Data model (PostgreSQL 16)

Migration `0001_schema.sql` creates everything below; later steps add columns with new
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
`created_at`, `updated_at`. Index `(next_attempt_at) WHERE status IN ('pending','failed')`.

### `api_tokens` — added in step 5

---

## 7. Background tasks

All run inside the server process as tokio tasks. Each takes a Postgres advisory lock
for its tick so several replicas never do the same work twice.

| task | interval (default) | does |
|---|---|---|
| **reaper** | 5 s | `running` jobs with `lease_expires_at < now` → `queued` (backoff, error `lease_expired`) or `dead`; closes the attempt row; notifies the queue |
| **scheduler** | 5 s | enabled schedules with `next_run_at <= now` → enqueue template (key defaults to `schedule:<name>`), advance `next_run_at` to the next fire time strictly after now (one catch-up run, or none with `skip_missed`) |
| **deliverer** | 1 s | pending/failed deliveries due → POST with signature; retry with the job backoff policy; `dead` after `max_attempts` |

Wake-ups: `pg_notify('neeko_queue_<queue>')` on enqueue, re-queue and reap; long-poll
claims `LISTEN` on it with a 1 s fallback poll.

---

## 8. Configuration (environment variables)

| variable | default | notes |
|---|---|---|
| `DATABASE_URL` | required | `postgres://…` |
| `DATABASE_POOL_SIZE` | 16 | |
| `BIND` | `0.0.0.0:8080` | |
| `LOG_FORMAT` | `json` | `json` or `pretty` |
| `LOG_LEVEL` | `info` | |
| `DEFAULT_LEASE_SECONDS` | 60 | |
| `DEFAULT_MAX_ATTEMPTS` | 5 | |
| `BACKOFF_BASE_SECONDS` | 5 | |
| `BACKOFF_CAP_SECONDS` | 600 | |
| `PAYLOAD_LIMIT_BYTES` | 65536 | |
| `CLAIM_MAX_WAIT_SECONDS` | 30 | |
| `REAPER_INTERVAL_SECONDS` | 5 | |
| `SCHEDULER_INTERVAL_SECONDS` | 5 | |
| `DELIVERER_CONCURRENCY` | 10 | per subscription |
| `SECRETS_KEY` | required once subscriptions exist | 32-byte key (base64) for subscription secrets at rest |
| `METRICS_AUTH` | `off` | `off` or `token` |
| `BOOTSTRAP_TOKENS` | empty | `role:token,role:token` — local development only (step 2–4); replaced by `api_tokens` in step 5 |

The server fails fast at startup on invalid configuration.

---

## 9. Security

- Tokens are random 32-byte URL-safe strings; only a SHA-256 hash is stored
  (`api_tokens`, step 5). Roles: producer, worker, admin. Role matrix = the tables in
  §5; a route test walks every route with every role.
- `/internal`-style trust is not assumed: every `/v1` call is authenticated.
- Subscription secrets are stored encrypted (AEAD) with `SECRETS_KEY`; never returned
  after creation.
- Webhooks are signed: `X-Neeko-Signature: v1=<hex HMAC-SHA256(secret, "<timestamp>.<body>")>`
  with `X-Neeko-Timestamp`; receivers reject skew > 300 s (§12).

---

## 10. SDK semantics — filled in step 3

Heartbeat cadence, attempt liveness handling, `Discard`, names filter, batch claim,
graceful shutdown, idempotent-retry rules for clients. Every SDK in any language must
match this section; [`PROTOCOL.md`](PROTOCOL.md) references it.

---

## 11. Schedules — filled in step 4

Cron syntax (five fields + `@hourly/@daily/@weekly`), time-zone handling incl. DST,
catch-up policy, `run-now`, key defaulting.

---

## 12. Listeners — filled in step 4

Event body, headers, signature, retry policy, ordering/duplication contract, redeliver.

---

## 13. Observability — filled in step 5

Metric names are fixed now so dashboards can be prepared:
`jobs_queued{queue,name}`, `jobs_running{queue,name}`, `jobs_dead{queue,name}`,
`oldest_queued_age_seconds{queue}`, `job_attempts_total{name,outcome}`,
`job_attempt_duration_seconds{name}`, `claims_total{queue,result}`,
`reaper_expired_total`, `schedule_ticks_total{name}`, `deliveries_total{event,result}`,
`http_request_duration_seconds{route,method,status}`.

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
| 2026-11-28 | Decisions made while writing this spec (not in the brief): UUIDv7 ids; `max` batch claim; `skip_missed` per schedule; `jobs_key_running_idx` for P3b; `DELIVERER_CONCURRENCY` is per subscription; `api_tokens` deferred to step 5 with `BOOTSTRAP_TOKENS` until then; the development Postgres listens on **5433** (5432 is commonly taken) | this file |
