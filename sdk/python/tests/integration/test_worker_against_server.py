"""The SDK against a real server and a real PostgreSQL: nothing here is mocked."""

from __future__ import annotations

import asyncio
import os
import signal
from collections import Counter
from datetime import UTC, datetime
from uuid import UUID

import pytest

from neeko import (
    AttemptOutcome,
    Backoff,
    Client,
    ConflictError,
    Discard,
    ForbiddenError,
    Job,
    JobStatus,
    NotFoundError,
    UnauthorizedError,
    ValidationFailedError,
    Worker,
)
from neeko.models import ClaimEnvelope, JobEnvelope

from ..support import eventually
from .conftest import Server

pytestmark = pytest.mark.integration

FAST = Backoff(base_seconds=1, cap_seconds=1)


def worker_on(server: Server, queue: str, **options: object) -> Worker:
    return Worker(base_url=server.url, token=server.worker_token, queues=[queue], **options)  # type: ignore[arg-type]


async def finished(client: Client, job_id: UUID, *, timeout: float = 20.0) -> Job:
    """Wait until the job is terminal and return it."""

    async def terminal() -> bool:
        return (await client.get_job(job_id)).status.is_terminal

    await eventually(terminal, timeout=timeout, what=f"job {job_id} to finish")
    return await client.get_job(job_id)


async def test_client_round_trip(server: Server, client: Client, queue: str) -> None:
    async with Client(base_url=server.url, token=server.producer_token) as producer:
        job = await producer.enqueue(
            "report", payload={"month": "2026-01"}, key=f"{queue}:report", queue=queue, priority=7
        )
        assert (job.status, job.deduplicated, job.priority) == (JobStatus.QUEUED, False, 7)
        again = await producer.enqueue("report", key=f"{queue}:report", queue=queue)
        assert (again.id, again.deduplicated) == (job.id, True)

        fetched = await producer.get_job(job.id)
        assert fetched.payload == {"month": "2026-01"} and fetched.attempts == ()
        assert (await producer.cancel(job.id)).status is JobStatus.CANCELLED
        # cancel is idempotent in the SDK: an already-cancelled job is simply returned
        assert (await producer.cancel(job.id)).status is JobStatus.CANCELLED
        with pytest.raises(ForbiddenError):
            await producer.stats()
        with pytest.raises(ValidationFailedError) as invalid:
            await producer.enqueue("report", queue="not a queue")
        assert invalid.value.details["fields"][0]["field"] == "queue"
        with pytest.raises(NotFoundError):
            await producer.get_job("00000000-0000-7000-8000-000000000000")

    # …but cancelling a job in any other state is a conflict
    running = await client.enqueue("report", queue=queue)
    async with Client(base_url=server.url, token=server.worker_token) as as_worker:
        claim = {"worker_id": "it", "names": ["report"], "max": 1}
        await as_worker._http.call(
            "POST", f"/v1/queues/{queue}/claim", ClaimEnvelope, json=claim, repeatable=False
        )
        with pytest.raises(ConflictError) as conflict:
            await client.cancel(running.id)
        assert conflict.value.details == {"status": "running"}
        done = {"attempt": 1}
        await as_worker._http.call(
            "POST", f"/v1/jobs/{running.id}/ack", JobEnvelope, json=done, repeatable=False
        )

    later = await client.enqueue("report", queue=queue, run_at=datetime(2099, 1, 1, tzinfo=UTC))
    stats = [s for s in await client.stats() if s.queue == queue]
    assert [(s.name, s.queued, s.running, s.oldest_queued_age_seconds) for s in stats] == [
        ("report", 1, 0, None)
    ]
    await client.cancel(later.id)

    async with Client(base_url=server.url, token="not-a-token") as stranger:
        with pytest.raises(UnauthorizedError):
            await stranger.get_job(job.id)


def test_sync_client_round_trip(server: Server, queue: str) -> None:
    with Client(base_url=server.url, token=server.producer_token).sync() as producer:
        job = producer.enqueue("report", queue=queue, key=f"{queue}:sync")
        assert producer.enqueue("report", queue=queue, key=f"{queue}:sync").deduplicated
        assert producer.cancel(job.id).status is JobStatus.CANCELLED
        assert producer.get_job(job.id).status is JobStatus.CANCELLED


async def test_a_handler_that_fails_once_then_succeeds(
    server: Server, client: Client, queue: str
) -> None:
    worker = worker_on(server, queue)
    calls: list[str] = []
    outcomes: list[tuple[str, bool | None]] = []
    worker.on_failure(lambda job, error, will_retry: outcomes.append(("failure", will_retry)))
    worker.on_success(lambda job: outcomes.append(("success", None)))

    @worker.handler("flaky")
    async def flaky(*, order_id: int) -> dict[str, int]:
        calls.append(f"order {order_id}")
        if len(calls) == 1:
            raise ConnectionError("the upstream service is down")
        return {"order_id": order_id, "calls": len(calls)}

    job = await client.enqueue("flaky", payload={"order_id": 12}, queue=queue, backoff=FAST)
    task = asyncio.create_task(worker.run(install_signal_handlers=False))
    try:
        done = await finished(client, job.id)
    finally:
        worker.stop()
        await task

    assert calls == ["order 12", "order 12"]
    assert (done.status, done.attempt) == (JobStatus.SUCCEEDED, 2)
    assert done.result == {"order_id": 12, "calls": 2}
    assert done.attempts is not None
    assert [a.outcome for a in done.attempts] == [AttemptOutcome.FAILED, AttemptOutcome.SUCCEEDED]
    error = done.attempts[0].error
    assert error is not None
    assert (error["type"], error["message"]) == ("ConnectionError", "the upstream service is down")
    assert "Traceback" in error["traceback"]
    assert {a.worker_id for a in done.attempts} == {worker.worker_id}
    assert outcomes == [("failure", True), ("success", None)]


async def test_a_handler_raising_discard_kills_the_job(
    server: Server, client: Client, queue: str
) -> None:
    worker = worker_on(server, queue)
    dead: list[tuple[JobStatus, str]] = []
    worker.on_dead(lambda job, error: dead.append((job.status, str(error))))
    calls = 0

    @worker.handler("import_row")
    async def import_row(**_: object) -> None:
        nonlocal calls
        calls += 1
        raise Discard("row 3 has no customer id")

    job = await client.enqueue("import_row", payload={"row": 3}, queue=queue, backoff=FAST)
    task = asyncio.create_task(worker.run(install_signal_handlers=False))
    try:
        done = await finished(client, job.id)
        await asyncio.sleep(1.5)  # long enough for a retry to have happened, were there one
    finally:
        worker.stop()
        await task

    assert calls == 1, "Discard means no retry"
    assert (done.status, done.attempt, done.max_attempts) == (JobStatus.DEAD, 1, 5)
    assert done.last_error is not None
    assert (done.last_error["type"], done.last_error["message"]) == (
        "Discard",
        "row 3 has no customer id",
    )
    assert dead == [(JobStatus.DEAD, "row 3 has no customer id")]

    # an operator can still re-run a dead letter
    retried = await client.retry(job.id)
    assert (retried.status, retried.max_attempts) == (JobStatus.QUEUED, 5)
    await client.cancel(job.id)


async def test_two_workers_on_one_queue_run_each_job_exactly_once(
    server: Server, client: Client, queue: str
) -> None:
    runs: Counter[int] = Counter()
    by_worker: Counter[str] = Counter()

    def make(name: str) -> Worker:
        worker = worker_on(server, queue, concurrency=3, worker_id=name)

        @worker.handler("count")
        async def count(*, n: int) -> None:
            runs[n] += 1
            by_worker[name] += 1
            await asyncio.sleep(0.02)

        return worker

    workers = [make("worker-a"), make("worker-b")]
    tasks = [asyncio.create_task(w.run(install_signal_handlers=False)) for w in workers]
    jobs = [await client.enqueue("count", payload={"n": n}, queue=queue) for n in range(40)]
    try:
        await eventually(lambda: sum(runs.values()) >= 40, timeout=30, what="40 runs")
        for job in jobs:
            await finished(client, job.id)
    finally:
        for worker in workers:
            worker.stop()
        await asyncio.gather(*tasks)

    assert runs == Counter({n: 1 for n in range(40)}), "every job ran exactly once"
    assert sum(by_worker.values()) == 40 and set(by_worker) == {"worker-a", "worker-b"}
    for job in jobs:
        done = await client.get_job(job.id)
        assert (done.status, done.attempt) == (JobStatus.SUCCEEDED, 1)


async def test_only_registered_names_are_claimed(
    server: Server, client: Client, queue: str
) -> None:
    worker = worker_on(server, queue)

    @worker.handler("mine")
    async def mine() -> None: ...

    other = await client.enqueue("someone_elses", queue=queue)
    job = await client.enqueue("mine", queue=queue)
    task = asyncio.create_task(worker.run(install_signal_handlers=False))
    try:
        await finished(client, job.id)
    finally:
        worker.stop()
        await task
    untouched = await client.get_job(other.id)
    assert (untouched.status, untouched.attempt) == (JobStatus.QUEUED, 0)
    await client.cancel(other.id)


async def test_graceful_shutdown_mid_job_acks_after_the_signal(
    server: Server, client: Client, queue: str
) -> None:
    worker = worker_on(server, queue, grace_seconds=10)
    started = asyncio.Event()
    order: list[str] = []

    @worker.handler("slow")
    async def slow() -> dict[str, bool]:
        started.set()
        await asyncio.sleep(1.0)
        order.append("handler finished")
        return {"finished": True}

    job = await client.enqueue("slow", queue=queue)
    waiting = await client.enqueue("slow", queue=f"{queue}-later")  # nobody serves this queue
    task = asyncio.create_task(worker.run())  # with the real signal handlers
    await asyncio.wait_for(started.wait(), timeout=10)

    signalled_at = datetime.now(UTC)
    os.kill(os.getpid(), signal.SIGTERM)
    order.append("SIGTERM sent")
    await asyncio.wait_for(task, timeout=15)
    order.append("worker exited")

    assert order == ["SIGTERM sent", "handler finished", "worker exited"]
    done = await client.get_job(job.id)
    assert (done.status, done.attempt, done.result) == (JobStatus.SUCCEEDED, 1, {"finished": True})
    assert done.finished_at is not None and done.finished_at > signalled_at
    await client.cancel(waiting.id)


async def test_a_blocking_plain_function_handler_keeps_its_lease(
    server: Server, client: Client, queue: str
) -> None:
    """A plain `def` handler blocks for longer than the 5 s lease; because it runs in
    a thread, the worker keeps heartbeating and the job finishes on its first attempt."""
    import time

    worker = worker_on(server, queue, lease_seconds=5)

    @worker.handler("crunch")
    def crunch(*, seconds: float) -> dict[str, float]:
        time.sleep(seconds)  # blocks, as a long computation would
        return {"crunched": seconds}

    job = await client.enqueue("crunch", payload={"seconds": 8}, queue=queue)
    task = asyncio.create_task(worker.run(install_signal_handlers=False))
    try:
        done = await finished(client, job.id, timeout=30)
    finally:
        worker.stop()
        await task
    assert (done.status, done.attempt, done.result) == (JobStatus.SUCCEEDED, 1, {"crunched": 8})
    assert done.attempts is not None
    assert [a.outcome for a in done.attempts] == [AttemptOutcome.SUCCEEDED]
