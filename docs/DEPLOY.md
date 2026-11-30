# Deploying neeko

neeko is **one container image and one PostgreSQL database**. Nothing else: no broker,
no cache, no shared disk. This document is platform-neutral; wherever you run
containers, the same handful of facts apply.

- Image: `ghcr.io/tioteo96/neeko-job-server:<version>` (amd64 and arm64). A static
  binary on a distroless base, about 22 MB, running as a non-root user. It uses a few
  MiB of memory.
- The server is stateless: every replica is the same, and all of them share the
  database.
- Configuration is environment variables ([SPEC §8](SPEC.md#8-configuration-environment-variables)).
  A wrong value stops the process at startup with a message naming the variable.

## 1. Checklist

1. A PostgreSQL 16 database and a user that owns it. `DATABASE_URL` points at it.
2. `SECRETS_KEY`: `openssl rand -base64 32`. Store it where you store secrets. **Back
   it up**: without it, stored webhook secrets cannot be read.
3. Run the migrations (§3).
4. Create the first admin token: `neeko tokens bootstrap` (§4). Do **not** set
   `BOOTSTRAP_TOKENS` in production.
5. Start the server; put TLS in front of it (§5).
6. Point readiness checks at `/readyz` and liveness at `/healthz`; scrape `/metrics` (§7).
7. Give your workers a stop timeout of at least the SDK's grace period (§6).
8. Schedule `neeko retention` (§9) and database backups (§10).

## 2. With Docker Compose

The repository's `docker-compose.yml` is a working development stack. For a small
production deployment the same shape works; change what is marked:

```yaml
services:
  server:
    image: ghcr.io/tioteo96/neeko-job-server:0.1.1
    environment:
      DATABASE_URL: postgres://neeko:${DB_PASSWORD}@db:5432/neeko
      SECRETS_KEY: ${SECRETS_KEY}            # openssl rand -base64 32
      METRICS_AUTH: token                    # unless /metrics is on a private network
    ports: ["127.0.0.1:8080:8080"]           # behind your TLS proxy, not on the internet
    depends_on:
      db: { condition: service_healthy }
    restart: unless-stopped
  db:
    image: postgres:16
    environment: { POSTGRES_USER: neeko, POSTGRES_PASSWORD: "${DB_PASSWORD}", POSTGRES_DB: neeko }
    volumes: ["neeko-db:/var/lib/postgresql/data"]
    healthcheck: { test: ["CMD-SHELL", "pg_isready -U neeko -d neeko"], interval: 5s, retries: 10 }
    restart: unless-stopped
volumes: { neeko-db: {} }
```

The image's default command is `serve --migrate`: it applies pending migrations, then
serves. The image has its own health check (`neeko healthcheck`).

```bash
docker compose up -d
docker compose exec server neeko tokens bootstrap        # prints the admin token once
docker compose exec server neeko tokens create --name web-app --role producer
docker compose exec server neeko tokens create --name workers --role worker
```

## 3. On a container platform

Any platform that runs a container with environment variables and an HTTP health check
will do. What to configure:

| | |
|---|---|
| **Command** | `serve` (migrations as their own step, below), or the default `serve --migrate` |
| **Port** | 8080 (`BIND` to change it) |
| **Liveness** | `GET /healthz` — the process is up. Restart on failure. |
| **Readiness** | `GET /readyz` — the database answers **and has every migration this version needs**. Route traffic only when ready. It reveals nothing but a status word. |
| **Replicas** | Any number. Two give you rolling upgrades without a gap. The reaper, scheduler and deliverer run in every replica and take turns through database locks; nothing needs a leader or a singleton. |
| **Stop timeout** | 10 s is ample for the server: it stops accepting requests and exits. A long-poll claim cut off this way is simply retried by the worker. |
| **Resources** | Start with 0.25 CPU and 64 MiB. See §8. |
| **Connections** | Each replica opens up to `DATABASE_POOL_SIZE` (16). Keep replicas × pool below PostgreSQL's `max_connections`, leaving room for the CLI and your own tools. |
| **TLS** | The server speaks plain HTTP. Terminate TLS at the platform's ingress or load balancer. |
| **Timeouts in front** | Workers long-poll for up to 25 s. Any proxy between workers and the server needs a read timeout above 30 s. |

### Migrations before rollout

Migrations are embedded in the binary. Run them as a one-off job **before** the new
version receives traffic:

```bash
neeko migrate          # exits 0 when the schema is current; safe to run repeatedly
```

`serve --migrate` (the image's default) does the same at startup and is fine for a
single replica or a small deployment: migrations take a database lock, so replicas
starting together do not collide. With several replicas a separate step is cleaner: a
failed migration then fails the rollout instead of crash-looping the new replicas.

A replica whose migrations are not all applied reports **not ready** on `/readyz`, so
a new version never receives traffic before its migrations are in.

### Zero-downtime upgrades

Old and new replicas run side by side during a rollout, on one schema. That works
because of two rules the project keeps ([CONTRIBUTING](../CONTRIBUTING.md)):

- a migration never breaks the previous server version (columns are added, not
  renamed or dropped, within a major version);
- the HTTP protocol within `/v1` only grows.

So: migrate, then roll. The old replicas carry on against the migrated schema, and
stay ready, until they are replaced: `/readyz` asks for a schema *at least* as new as
the binary needs, not exactly as new. To roll back the binary, roll back the image;
the newer schema is compatible with it.

Workers and producers need no coordination: a worker that loses its connection
mid-claim retries with a growing pause, and no claimed job is lost (its lease expires
and it returns to the queue).

## 4. Tokens

```bash
neeko tokens bootstrap                         # the first admin token; refused if one exists
neeko tokens create --name web-app --role producer
neeko tokens create --name worker-pool --role worker
neeko tokens list
neeko tokens revoke <id>                       # effective on every replica within 30 s
```

The CLI needs only `DATABASE_URL`: run it inside the container or anywhere that can
reach the database. A token is printed once and only its hash is stored.

**Where output is logged** — a one-off container task, a CI job — do not let the token
be printed at all. Generate it, put it in your secret store, and register it from
there:

```bash
neeko tokens generate                          # a new token on stdout; needs no database
#   … store it in the secret store, and expose it to a one-off task as NEW_TOKEN …
neeko tokens create --name web-app --role producer --from-env NEW_TOKEN
neeko tokens bootstrap --from-env NEW_TOKEN    # the same, for the first admin token
```

`--from-env` prints the token's id, name and role, never the token. It is idempotent:
registering a token that is already registered with the same role succeeds and changes
nothing, so the task can be retried or run on every deploy. The applications that use
the token read it from the same secret. Give each
application its own token with the least role it needs: `producer` for services that
enqueue, `worker` for worker processes, `admin` for operators and for managing
schedules and subscriptions. To rotate: create the new token, deploy it, revoke the
old one.

## 5. Network

- Producers and workers reach the server over HTTPS through your ingress.
- The server must reach PostgreSQL, and the URLs of webhook subscriptions.
- An admin can subscribe any URL the server can reach. If that matters, restrict the
  server's egress to where your receivers live.
- `/healthz` and `/readyz` are unauthenticated. `/metrics` is too, unless
  `METRICS_AUTH=token` (then it takes any valid token). Keep all three off the public
  internet or protect them at the ingress.

## 6. Workers

Workers are your application's processes running an SDK; they are deployed like any
other service of yours. Two settings matter:

- **Stop timeout ≥ the SDK's grace period** (30 s by default in the Python SDK). On
  SIGTERM a worker stops claiming and lets running handlers finish. If the platform
  kills it sooner, those jobs wait for their leases to expire before another worker
  picks them up. Set the stop timeout a little above the grace period
  (`terminationGracePeriodSeconds: 40`, `stop_grace_period: 40s`, …).
- **Scale on the queue, not on CPU.** The two signals are
  `oldest_queued_age_seconds{queue}` (how long the oldest due job has waited: your
  latency) and `jobs_queued{queue}` (the backlog). Add workers when the age stays
  above what you tolerate; remove them when it is near zero and the backlog is empty.

## 7. Observability

`GET /metrics`, Prometheus text format ([SPEC §13](SPEC.md#13-observability)):

| metric | use |
|---|---|
| `oldest_queued_age_seconds{queue}` | **autoscale workers on this**: seconds the oldest due job has waited |
| `jobs_queued{queue,name}` | backlog; the second autoscaling signal |
| `jobs_running{queue,name}` | work in progress |
| `jobs_dead{queue,name}` | dead letters awaiting an operator — **alert on increase** |
| `job_attempts_total{name,outcome}` | throughput and failure rate per job name |
| `job_attempt_duration_seconds{name}` | how long handlers take |
| `reaper_expired_total` | leases that ran out: workers crashing or handlers outliving their lease |
| `claims_total{queue,result}` | `empty` far above `job` just means idle workers |
| `deliveries_total{event,result}` | webhook attempts; `failed` rising means a receiver is unhappy. `neeko subscriptions pause ID` stops sending to it; note that events during a pause are dropped for that subscription, not queued. |
| `schedule_ticks_total{name}` | a schedule that should fire and does not |
| `http_request_duration_seconds{route,method,status}` | the API itself |

Example alerts:

```yaml
- alert: NeekoDeadLetters
  expr: sum by (queue, name) (increase(jobs_dead[15m])) > 0
  labels: { severity: warning }
  annotations:
    summary: "{{ $labels.name }} has new dead letters in {{ $labels.queue }}"
    description: "Inspect with `neeko jobs list --status dead --name {{ $labels.name }}`."

- alert: NeekoQueueStalled
  expr: max by (queue) (oldest_queued_age_seconds) > 300
  for: 5m
  annotations:
    summary: "Jobs in {{ $labels.queue }} have waited over 5 minutes: are workers running?"

- alert: NeekoLeasesExpiring
  expr: increase(reaper_expired_total[15m]) > 5
  annotations:
    summary: "Workers are losing leases: crashes, or handlers running past their lease."
```

The job gauges are read from the database, so every replica reports the same values:
aggregate them with `max`, not `sum`. Counters and histograms are per replica: `sum`.

**Logs** go to stderr, one JSON object per line (`LOG_FORMAT=json`, the default):
`timestamp`, `level`, `target`, `message`, the event's fields, and `span.request_id`
for anything that happened while handling a request. Every state change of a job is
one line with the message `job transition`. To follow one request, search for its
`request_id`: the server returns it in the `X-Request-Id` response header and accepts
one from the caller.

**Traces** (optional): an image built with `--features otel` exports request spans
over OTLP/HTTP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. The published image does not
include it.

## 8. Sizing

Measured numbers are in [LOADTEST.md](LOADTEST.md). In short, on one small instance
with the default pool of 16 connections:

- about **9,500 transitions per second** (enqueue, claim, ack), each under 1 ms at
  low concurrency — some 2,000 complete jobs per second;
- a job starts running about **2 ms** after it is enqueued when a worker is waiting.

The v0 sizing — tens of thousands of jobs a day — is a few transitions per second, so
the smallest instance your platform offers is enough, and the smallest managed
PostgreSQL is too. What grows with load is the database: its write rate, and the
connection count (replicas × `DATABASE_POOL_SIZE`). Raise the pool only if requests
wait for connections (`http_request_duration_seconds` climbing while the database is
idle). Storage: a job row with a small payload and its attempt row is roughly 1 kB;
with 30 days of retention, 50,000 jobs a day is on the order of 1.5 GB before indexes.

## 9. Database operations

**Retention.** Finished jobs are kept until you delete them. Run daily:

```bash
neeko retention --older-than-days 30            # --dry-run to see the counts first
```

It deletes `succeeded` and `cancelled` jobs (with their attempts) and `delivered`
webhook deliveries older than that, in batches of 1,000. **Dead** jobs and dead
deliveries are never deleted by retention: they are waiting for a person. Delete or
retry those with `neeko jobs` and `neeko deliveries`.

**Bloat and autovacuum.** `jobs` is a queue table: every job is inserted, updated a
few times and eventually deleted, so it produces dead rows quickly, and so do
`job_attempts` and `deliveries`. PostgreSQL's defaults wait for 20% of a table to be
dead before vacuuming, which is late for a table like this. Make autovacuum more
eager on these three:

```sql
ALTER TABLE jobs         SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE job_attempts SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE deliveries   SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
```

What to watch: `n_dead_tup` in `pg_stat_user_tables` for `jobs` staying a small
fraction of `n_live_tup`, and claim latency
(`http_request_duration_seconds{route="/v1/queues/{queue}/claim"}`, ignoring the
long-poll buckets) staying flat. A long-running transaction elsewhere in the same
database stops vacuum from cleaning up and is the usual cause of a queue table that
slows down over days; keep analytics off this database, or on a replica. After a very
large one-off deletion, `VACUUM (ANALYZE) jobs;` by hand is reasonable; `VACUUM FULL`
locks the table and should not be needed.

## 10. Backups and recovery

The database is the only state. Back it up as you would any PostgreSQL: the managed
service's point-in-time recovery, or `pg_dump` / base backups with WAL archiving if
you run it yourself. Keep `SECRETS_KEY` with the backups' other secrets: a restored
database is of no use for webhooks without it.

After a restore to an earlier point in time: jobs enqueued since are gone and must be
re-enqueued by the producers; jobs that had finished since will run again
(at-least-once: handlers are idempotent); schedules catch up with at most one run
each. Workers need no action.

## 11. Managed PostgreSQL

Any managed PostgreSQL 16 or later works; neeko uses nothing exotic: no extensions,
no superuser, ordinary `LISTEN`/`NOTIFY` and advisory locks. Things to check with a
provider:

- **Connection pooling in transaction mode breaks `LISTEN`/`NOTIFY` and session
  settings.** Connect neeko directly to the database, or through a pooler in *session*
  mode. (Without `LISTEN`, waiting workers are still woken within a second by the
  fallback poll, but that is a degraded mode, not a configuration to choose.)
- The smallest instance class is enough for the v0 sizing. Prefer one with real
  disks' worth of IOPS over more memory: the workload is small writes.
- Turn on automated backups with point-in-time recovery.
- Put the database in the same region and network as the server: every request is
  one round trip to it.
