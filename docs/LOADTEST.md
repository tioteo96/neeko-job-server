# Load test results

How the released v0.1.0 behaves under load, set against the sizing in
[SPEC §1.3](SPEC.md#13-sizing-v0-limits-configurable). Two measurements: the server
alone (`make bench`) and the whole stack with the Python SDK (`make loadtest`).

**Setup for both:** one developer laptop (Apple Silicon, Docker Desktop, 8 GB given to
Docker), PostgreSQL 16 in a container with default settings, the server with its
default 16-connection pool. Docker Desktop's storage makes `fsync` cheap, so expect
lower write rates on a server whose disk really flushes; compare runs on the same
machine, and re-run both on yours before trusting the numbers.

## What the sizing asks for

Tens of thousands of jobs a day with 10× headroom: 50,000 jobs a day is **0.6 jobs per
second**; ten times that is **6 per second**. Each job is about four transitions
(enqueue, claim, heartbeats aside, ack), so the server must sustain a few dozen
transitions per second.

## The server alone — `make bench`

Enqueue, claim and ack through the real HTTP router on a loopback socket, 4,000
operations per phase:

| operation | concurrency | p50 | p99 | operations/s |
|---|--:|--:|--:|--:|
| enqueue | 1 | 0.40 ms | 0.66 ms | 2,400 |
| claim | 1 | 0.51 ms | 0.75 ms | 1,900 |
| ack | 1 | 0.47 ms | 0.70 ms | 2,100 |
| enqueue | 8 | 0.94 ms | 1.96 ms | 8,200 |
| claim | 8 | 0.97 ms | 2.18 ms | 7,800 |
| ack | 8 | 0.92 ms | 2.10 ms | 8,300 |
| enqueue | 32 | 3.14 ms | 5.00 ms | 9,800 |
| claim | 32 | 3.30 ms | 5.14 ms | 9,300 |
| ack | 32 | 3.10 ms | 4.77 ms | 9,900 |

One request is one SQL statement; HTTP, JSON and authentication add about 0.05 ms.
At 32 concurrent callers the 16-connection pool is the limit: latency there is mostly
waiting for a connection. **Roughly 9,000–10,000 transitions per second**, which is
2,000–2,500 complete jobs per second.

## The whole stack — `make loadtest`

`docker compose up`, then one Python process playing 32 producers, 4 SDK workers with
32 handlers each, and a webhook receiver that verifies every signature. 23,000 jobs.

| phase | result |
|---|---|
| 1. burst: 20,000 enqueues, no worker running | 844 jobs/s, p50 22.5 ms, p99 190 ms |
| 2. drain: workers claim, run a no-op handler, ack | 650 jobs/s; the backlog of 20,000 gone in 30.8 s |
| 2. webhooks: one `job.succeeded` per job, signed, verified | 648 events/s; the last arrived as the drain ended |
| 3. steady: 100 jobs/s for 30 s into idle workers | enqueue p50 2.6 ms, p99 6.1 ms |
| 3. queue wait (enqueue returned → handler started) | **p50 1.7 ms, p99 4.0 ms** |
| guarantees | all 23,000 jobs ran exactly once and succeeded; 23,000 events, one per job |

While this ran the server used about 5 MiB of memory and PostgreSQL about 280 MiB.

**Read phases 1 and 2 as the load generator's ceiling, not the server's.** A single
Python process manages several hundred requests per second; the server benchmark above
shows an order of magnitude more behind it. The latencies of phase 1 are time spent
queueing inside the client. Phase 3 is the honest picture of latency: at 100 jobs per
second — 160 times the sizing's average rate, 16 times its headroom figure — a job
starts running **under 2 ms** after it was enqueued, because a waiting worker's
long-poll is woken the moment the job commits.

## Against the sizing

| | needed | measured | margin |
|---|--:|--:|--:|
| jobs per second, sustained, end to end | 6 | 650 (generator-bound) | > 100× |
| transitions per second, server alone | ~25 | ~9,500 | > 300× |
| time from enqueue to handler start | "low" | 1.7 ms p50, 4.0 ms p99 at 100 jobs/s | |

One small instance and one small PostgreSQL carry the v0 sizing with more than two
orders of magnitude to spare. The first limit you would meet is the database's
connection pool and write rate, not the server process.

## What the load test found and fixed

- **Webhooks left at 10 per second per subscription.** The deliverer handed out one
  batch of `DELIVERER_CONCURRENCY` per one-second tick, so a burst of 2,000 events
  took 200 s to deliver. It now leases again as soon as an attempt finishes; delivery
  keeps pace with the jobs (648 events/s above, bounded by the generator).
- **The lease query scanned the whole backlog.** It numbered every due delivery on
  each run. It now reads each subscription's oldest due deliveries off an index
  (migration `0004_delivery_indexes.sql`), so its cost no longer grows with the queue.
- Earlier, the benchmark had found that `NOTIFY` inside the enqueue transaction
  halved enqueue throughput under concurrency (SPEC §7.1); wake-ups were moved out of
  the transaction.

## Reproducing

```bash
make db && make bench                 # the server alone
docker compose up -d --build          # the stack
make loadtest                         # LOADTEST_ARGS="--jobs 50000 --rate 200" to vary it
```
