"""A load test for a running neeko server (`make loadtest`, against `docker compose up`).

Three phases, so that the Python load generator distorts the picture as little as
possible:

1. **burst enqueue** — producers enqueue `--jobs` jobs as fast as they can, with no
   worker running: the enqueue rate and latency;
2. **drain** — SDK workers with a no-op handler work the backlog off while a webhook
   receiver in this process takes the job.succeeded events: jobs per second through
   claim, handler and ack, and webhooks per second;
3. **steady** — with the workers idle and waiting, jobs arrive at `--rate` per second
   for `--seconds`: how long a job waits from "enqueue returned" to "handler started".

It also checks the guarantees under load: every job ran, every job ended `succeeded`,
one verified event per job.

Everything on the client side is one Python process, which tops out at a few thousand
requests per second; `make bench` measures the server alone.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import statistics
import threading
import time
from collections import Counter
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import UUID, uuid4

from neeko import Client, Worker, webhooks

SECRET = "whsec_loadtest_secret_0123456789"


def percentile(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * p))]


def ms(seconds: float) -> str:
    return f"{seconds * 1e3:7.1f} ms"


async def until(what: str, done: Callable[[], bool], timeout: float = 600.0) -> None:
    deadline = time.monotonic() + timeout
    while not done():
        if time.monotonic() > deadline:
            raise SystemExit(f"FAILED: timed out waiting for {what}")
        await asyncio.sleep(0.02)


async def main() -> None:
    parser = argparse.ArgumentParser(description="neeko load test")
    parser.add_argument("--url", default="http://localhost:8080")
    parser.add_argument("--admin-token", default="dev-admin")
    parser.add_argument("--worker-token", default="dev-worker")
    parser.add_argument("--jobs", type=int, default=20_000, help="burst size")
    parser.add_argument("--producers", type=int, default=32)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--concurrency", type=int, default=32, help="handlers per worker")
    parser.add_argument("--rate", type=float, default=100.0, help="steady phase, jobs/s")
    parser.add_argument("--seconds", type=float, default=30.0, help="steady phase length")
    parser.add_argument(
        "--receiver-host",
        default="host.docker.internal",
        help="how the server reaches this machine (localhost for `make run`)",
    )
    args = parser.parse_args()
    queue = f"load-{uuid4().hex[:12]}"

    # --- a webhook receiver, verifying every request the way an application would
    events: Counter[str] = Counter()
    rejected: list[str] = []

    class Hook(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers["Content-Length"]))
            try:
                event = webhooks.verify(dict(self.headers.items()), body, SECRET)
                events[str(event.job.id)] += 1
                status = 204
            except webhooks.WebhookVerificationError as error:
                rejected.append(str(error))
                status = 400
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *_: object) -> None:
            pass

    httpd = ThreadingHTTPServer(("0.0.0.0", 0), Hook)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()

    enqueued_at: dict[int, float] = {}
    started_at: dict[int, float] = {}
    runs: Counter[int] = Counter()

    def make_worker(index: int) -> Worker:
        worker = Worker(
            base_url=args.url,
            token=args.worker_token,
            queues=[queue],
            concurrency=args.concurrency,
            worker_id=f"load-{index}",
        )

        @worker.handler("load")
        async def load(*, n: int) -> None:
            runs[n] += 1
            started_at.setdefault(n, time.monotonic())

        return worker

    workers = [make_worker(i) for i in range(args.workers)]
    steady_jobs = int(args.rate * args.seconds)
    total = args.jobs + steady_jobs
    print(
        f"queue {queue}: burst of {args.jobs} from {args.producers} producers; "
        f"{args.workers} workers x {args.concurrency} handlers; "
        f"then {args.rate:g} jobs/s for {args.seconds:g} s\n"
    )

    async with Client(base_url=args.url, token=args.admin_token) as client:
        subscription = await client.create_subscription(
            url=f"http://{args.receiver_host}:{httpd.server_address[1]}/hook",
            secret=SECRET,
            events=["job.succeeded", "job.dead"],
            names=["load"],
        )
        ids: dict[int, UUID] = {}

        async def enqueue(n: int) -> float:
            began = time.monotonic()
            job = await client.enqueue("load", payload={"n": n}, queue=queue)
            done = time.monotonic()
            enqueued_at[n] = done
            ids[n] = job.id
            return done - began

        # --- 1. burst enqueue, no workers
        numbers = iter(range(args.jobs))
        latencies: list[float] = []

        async def producer() -> None:
            for n in numbers:
                latencies.append(await enqueue(n))

        began = time.monotonic()
        await asyncio.gather(*(producer() for _ in range(args.producers)))
        took = time.monotonic() - began
        print(
            f"1 burst enqueue  {args.jobs / took:7.0f} jobs/s    "
            f"p50 {ms(statistics.median(latencies))}  p99 {ms(percentile(latencies, 0.99))}"
        )

        # --- 2. drain the backlog
        began = time.monotonic()
        worker_tasks = [
            asyncio.create_task(w.run(install_signal_handlers=False)) for w in workers
        ]
        await until("the backlog to be worked off", lambda: len(runs) >= args.jobs)
        drained = time.monotonic() - began
        await until("the backlog's webhooks", lambda: len(events) >= args.jobs)
        delivered = time.monotonic() - began
        print(
            f"2 drain          {args.jobs / drained:7.0f} jobs/s    "
            f"(claim, handler, ack; {drained:.1f} s for the backlog)"
        )
        print(
            f"  webhooks       {args.jobs / delivered:7.0f} events/s  "
            f"(all delivered and verified {delivered:.1f} s after the drain began)"
        )

        # --- 3. steady arrivals with idle workers
        steady_latencies: list[float] = []
        pending: list[asyncio.Task[float]] = []
        began = time.monotonic()
        for i in range(steady_jobs):
            delay = began + i / args.rate - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            pending.append(asyncio.create_task(enqueue(args.jobs + i)))
        steady_latencies = list(await asyncio.gather(*pending))
        await until("the steady jobs to run", lambda: len(runs) >= total)
        await until("the steady webhooks", lambda: len(events) >= total)
        waits = [started_at[n] - enqueued_at[n] for n in range(args.jobs, total)]
        print(
            f"3 steady {args.rate:5g}/s  enqueue p50 {ms(statistics.median(steady_latencies))}  "
            f"p99 {ms(percentile(steady_latencies, 0.99))}"
        )
        print(
            f"  queue wait     p50 {ms(statistics.median(waits))}  p99 {ms(percentile(waits, 0.99))}"
            "   (enqueue returned -> handler started)"
        )

        for worker in workers:
            worker.stop()
        await asyncio.gather(*worker_tasks)

        # --- the guarantees, checked against the server's own record
        stats = [s for s in await client.stats() if s.queue == queue]
        left = sum(s.queued + s.running + s.dead for s in stats)
        sample = [ids[n] for n in range(0, total, max(1, total // 200))]
        statuses = Counter([(await client.get_job(i)).status.value for i in sample])
        dead_deliveries = await client.list_deliveries(subscription.id, status="dead")
        await client.delete_subscription(subscription.id)
    httpd.shutdown()

    problems = []
    if len(runs) != total:
        problems.append(f"{total - len(runs)} jobs never ran")
    if repeats := sum(1 for count in runs.values() if count > 1):
        problems.append(f"{repeats} jobs ran more than once (at-least-once allows it; not expected here)")
    if left:
        problems.append(f"{left} jobs are not succeeded: {stats}")
    if set(statuses) != {"succeeded"}:
        problems.append(f"sampled statuses: {dict(statuses)}")
    if duplicates := sum(1 for count in events.values() if count > 1):
        problems.append(f"{duplicates} events were delivered more than once")
    if rejected or dead_deliveries:
        problems.append(f"{len(rejected)} webhooks failed verification, {len(dead_deliveries)} dead")
    print(
        "\nguarantees       "
        + (
            "; ".join(problems)
            if problems
            else f"all {total} jobs ran exactly once and succeeded; "
            f"{len(events)} events, one per job, every signature verified"
        )
    )
    if problems:
        raise SystemExit(1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.ERROR)
    asyncio.run(main())
