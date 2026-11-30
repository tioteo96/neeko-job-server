"""The worker against an in-memory server: the handler contract, heartbeats and
supersession, concurrency, hooks, logging and shutdown."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx
import pytest

from neeko import Discard, Job, JobStatus, UnauthorizedError, Worker
from neeko.worker import LOG_FIELDS

from .support import FakeServer, eventually, fixture, reply


def worker_for(server: FakeServer, **options: Any) -> Worker:
    options.setdefault("heartbeat_interval", 0.02)
    options.setdefault("worker_id", "test-worker")
    return Worker(
        base_url="http://neeko.test", token="secret", transport=server.transport, **options
    )


class Running:
    """Runs a worker in the background for the duration of a ``with`` block and
    shuts it down gracefully at the end."""

    def __init__(self, worker: Worker) -> None:
        self.worker = worker
        self.task: asyncio.Task[None] | None = None

    async def __aenter__(self) -> Worker:
        self.task = asyncio.create_task(self.worker.run(install_signal_handlers=False))
        return self.worker

    async def __aexit__(self, *exc: object) -> None:
        assert self.task is not None
        self.worker.stop()
        await asyncio.wait_for(self.task, timeout=5)


# ---------------------------------------------------------------- handler contract


async def test_payload_becomes_keyword_arguments_and_the_job_is_acked() -> None:
    server = FakeServer()
    worker = worker_for(server, concurrency=3, lease_seconds=45)
    received: list[dict[str, Any]] = []

    @worker.handler("send_email")
    async def send_email(*, to: str, **rest: object) -> None:
        received.append({"to": to, **rest})

    job_id = server.add("send_email", {"to": "ada@example.com", "cc": ["bob@example.com"]})
    server.add("resize_image")  # no handler here: must never be claimed
    async with Running(worker):
        await eventually(lambda: bool(server.acks), what="the ack")

    assert received == [{"to": "ada@example.com", "cc": ["bob@example.com"]}]
    assert server.acks == [(job_id, {"attempt": 1})], "None is not a result"
    assert server.fails == []
    first = server.claims[0]
    assert first == {
        "worker_id": "test-worker",
        "names": ["send_email"],
        "lease_seconds": 45,
        "wait_seconds": 25,
        "max": 3,  # every slot was free
    }
    assert server.jobs[job_id]["status"] == "succeeded"
    assert len(server.waiting) == 1, "the job with no handler is still queued"


@pytest.mark.parametrize(
    ("returned", "stored"),
    [
        ({"sent": True, "ids": [1, 2]}, {"sent": True, "ids": [1, 2]}),
        ({}, {}),
        ("a string", None),
        ([1, 2], None),
        (42, None),
        ({"blob": "x" * 20_000}, None),  # over 16 KiB
        ({"when": object()}, None),  # not JSON
    ],
    ids=["dict", "empty-dict", "str", "list", "int", "too-large", "not-json"],
)
async def test_only_a_small_dict_becomes_the_result(returned: object, stored: object) -> None:
    server = FakeServer()
    worker = worker_for(server)

    @worker.handler("job")
    async def handler() -> object:
        return returned

    server.add("job")
    async with Running(worker):
        await eventually(lambda: bool(server.acks), what="the ack")
    ((_, body),) = server.acks
    assert body == ({"attempt": 1} if stored is None else {"attempt": 1, "result": stored})


async def test_an_exception_fails_the_attempt_with_retry() -> None:
    server = FakeServer()
    worker = worker_for(server)

    @worker.handler("job")
    async def handler(*, n: int) -> None:
        raise ValueError(f"cannot process {n}")

    job_id = server.add("job", {"n": 7})
    async with Running(worker):
        await eventually(lambda: bool(server.fails), what="the fail")

    ((failed_id, body),) = server.fails
    assert failed_id == job_id
    assert (body["attempt"], body["retry"]) == (1, True)
    assert (body["error"]["type"], body["error"]["message"]) == ("ValueError", "cannot process 7")
    assert "Traceback (most recent call last)" in body["error"]["traceback"]
    assert 'raise ValueError(f"cannot process {n}")' in body["error"]["traceback"]
    assert server.acks == []


async def test_discard_fails_without_retry() -> None:
    server = FakeServer()
    worker = worker_for(server)

    @worker.handler("job")
    async def handler(**_: object) -> None:
        raise Discard("not something this handler can ever process")

    job_id = server.add("job", {"n": 1})
    async with Running(worker):
        await eventually(lambda: bool(server.fails), what="the fail")
    ((_, body),) = server.fails
    assert (body["retry"], body["error"]["type"]) == (False, "Discard")
    assert server.jobs[job_id]["status"] == "dead"


async def test_a_payload_the_handler_cannot_accept_is_an_ordinary_failure() -> None:
    server = FakeServer()
    worker = worker_for(server)

    @worker.handler("job")
    async def handler(*, to: str) -> None: ...

    server.add("job", {"unexpected": 1})
    async with Running(worker):
        await eventually(lambda: bool(server.fails), what="the fail")
    assert server.fails[0][1]["error"]["type"] == "TypeError"


def test_registration_rules() -> None:
    worker = worker_for(FakeServer())

    @worker.handler("job")
    async def handler() -> None: ...

    with pytest.raises(ValueError, match="already registered"):
        worker.handler("job")(handler)
    with pytest.raises(TypeError, match="must be a function"):
        worker.handler("not-callable")("a string")  # type: ignore[type-var]

    invalid: list[dict[str, Any]] = [
        {"queues": []},
        {"queues": "default"},
        {"concurrency": 0},
        {"lease_seconds": 4},
    ]
    for bad in invalid:
        with pytest.raises(ValueError):
            worker_for(FakeServer(), **bad)


async def test_run_needs_a_handler() -> None:
    with pytest.raises(RuntimeError, match="at least one handler"):
        await worker_for(FakeServer()).run()


def test_worker_id_defaults_to_host_and_pid() -> None:
    import os
    import socket

    worker = Worker(base_url="http://neeko.test", token="t")
    assert worker.worker_id == f"{socket.gethostname()}:{os.getpid()}"
    assert worker.heartbeat_interval == 20.0, "a third of the 60 s lease"


# ---------------------------------------------------------------- heartbeats


async def test_heartbeats_extend_the_lease_while_the_handler_runs() -> None:
    server = FakeServer()
    worker = worker_for(server, lease_seconds=30)
    release = asyncio.Event()

    @worker.handler("job")
    async def handler() -> None:
        await release.wait()

    job_id = server.add("job")
    async with Running(worker):
        await eventually(lambda: len(server.heartbeats) >= 3, what="three heartbeats")
        release.set()
        await eventually(lambda: bool(server.acks), what="the ack")
        beats = len(server.heartbeats)
        await asyncio.sleep(0.1)
        assert len(server.heartbeats) == beats, "no heartbeat after the handler finished"
    assert server.heartbeats[0] == (job_id, {"attempt": 1, "lease_seconds": 30})


async def test_a_409_heartbeat_cancels_the_handler_and_reports_nothing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="neeko.worker")
    server = FakeServer()
    worker = worker_for(server)
    seen: list[str] = []
    hooks: list[str] = []
    worker.on_success(lambda job: hooks.append("success"))
    worker.on_failure(lambda job, error, will_retry: hooks.append("failure"))

    @worker.handler("job")
    async def handler() -> None:
        seen.append("started")
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            seen.append("cancelled")
            raise

    job_id = server.add("job")
    async with Running(worker):
        await eventually(lambda: bool(server.heartbeats), what="a first heartbeat")
        server.superseded.add(job_id)  # the lease expired and another worker took over
        await eventually(lambda: "cancelled" in seen, what="the handler's cancellation")
        await asyncio.sleep(0.05)

    assert seen == ["started", "cancelled"]
    assert server.acks == [] and server.fails == [], "a superseded attempt reports nothing"
    assert hooks == []
    assert "job.superseded" in [record.event for record in caplog.records]  # type: ignore[attr-defined]


async def test_a_failing_heartbeat_does_not_stop_the_job() -> None:
    server = FakeServer()
    worker = worker_for(server)
    release = asyncio.Event()

    @worker.handler("job")
    async def handler() -> None:
        await release.wait()

    server.add("job")
    # two tries per heartbeat (it is safe to repeat), so four failures are two heartbeats
    server.script("heartbeat", *[httpx.ConnectError("down")] * 4)
    async with Running(worker):
        await eventually(lambda: bool(server.heartbeats), what="a heartbeat that got through")
        release.set()
        await eventually(lambda: bool(server.acks), what="the ack")


# ---------------------------------------------------------------- concurrency


async def test_concurrency_bounds_running_handlers_and_claim_sizes() -> None:
    server = FakeServer()
    worker = worker_for(server, concurrency=2)
    running = 0
    peak = 0
    release = asyncio.Event()

    @worker.handler("job")
    async def handler() -> None:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await release.wait()
        running -= 1

    for _ in range(5):
        server.add("job")
    async with Running(worker):
        await eventually(lambda: running == 2, what="two running handlers")
        await asyncio.sleep(0.1)
        assert len(server.waiting) == 3, "no job is claimed without a free slot"
        release.set()
        await eventually(lambda: len(server.acks) == 5, what="all five acks")
    assert peak == 2
    assert all(1 <= claim["max"] <= 2 for claim in server.claims)
    assert server.claims[0]["max"] == 2


async def test_queues_share_the_slots() -> None:
    server = FakeServer()
    worker = worker_for(server, queues=["a", "b"], concurrency=4)

    @worker.handler("job")
    async def handler() -> None: ...

    async with Running(worker):
        await eventually(lambda: len(server.claims) >= 4, what="claims on both queues")
    # each queue's claim asks for its share of what is free, so neither starves the other
    assert server.claims[0]["max"] == 2
    assert all(1 <= claim["max"] <= 2 for claim in server.claims)


# ---------------------------------------------------------------- hooks


async def test_hooks_see_the_outcome(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="neeko.worker")
    server = FakeServer()
    worker = worker_for(server)
    events: list[tuple[str, str, JobStatus, str | None, bool | None]] = []

    @worker.on_success
    def succeeded(job: Job) -> None:
        events.append(("success", job.name, job.status, None, None))

    @worker.on_failure
    async def failed(job: Job, error: BaseException, will_retry: bool) -> None:  # async hook
        events.append(("failure", job.name, job.status, type(error).__name__, will_retry))

    @worker.on_dead
    def dead(job: Job, error: BaseException) -> None:
        events.append(("dead", job.name, job.status, type(error).__name__, None))

    @worker.on_success
    def broken(job: Job) -> None:
        raise RuntimeError("a hook that raises must not hurt the worker")

    @worker.handler("ok")
    async def ok() -> None: ...

    @worker.handler("flaky")
    async def flaky() -> None:
        raise KeyError("x")

    @worker.handler("last_try")
    async def last_try() -> None:
        raise KeyError("x")

    @worker.handler("hopeless")
    async def hopeless() -> None:
        raise Discard("no")

    server.add("ok")
    server.add("flaky")
    server.add("last_try", max_attempts=1)
    server.add("hopeless")
    async with Running(worker):
        await eventually(lambda: len(server.acks) + len(server.fails) == 4, what="four outcomes")
        await eventually(lambda: len(events) == 6, what="six hook calls")

    assert sorted(events, key=lambda e: (e[1], e[0])) == [
        ("failure", "flaky", JobStatus.QUEUED, "KeyError", True),
        ("dead", "hopeless", JobStatus.DEAD, "Discard", None),
        ("failure", "hopeless", JobStatus.DEAD, "Discard", False),
        ("dead", "last_try", JobStatus.DEAD, "KeyError", None),
        ("failure", "last_try", JobStatus.DEAD, "KeyError", False),
        ("success", "ok", JobStatus.SUCCEEDED, None, None),
    ]
    assert "hook.error" in [record.event for record in caplog.records]  # type: ignore[attr-defined]


async def test_an_outcome_whose_answer_was_lost_still_counts() -> None:
    server = FakeServer()
    worker = worker_for(server)
    succeeded: list[JobStatus] = []
    worker.on_success(lambda job: succeeded.append(job.status))

    @worker.handler("job")
    async def handler() -> None: ...

    job_id = server.add("job")
    # the first ack is recorded but its answer is lost; the repeat gets "already succeeded"
    already = fixture("error_conflict_stale_attempt")
    already["error"]["details"] = {"attempt": 1, "current_attempt": 1, "status": "succeeded"}
    server.script("ack", httpx.ReadTimeout("lost"), reply(409, already))
    async with Running(worker):
        await eventually(lambda: bool(succeeded), what="the success hook")
    assert succeeded == [JobStatus.SUCCEEDED]
    assert job_id in server.jobs


# ---------------------------------------------------------------- logging


async def test_every_record_carries_the_fixed_fields(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="neeko.worker")
    server = FakeServer()
    worker = worker_for(server)

    @worker.handler("ok")
    async def ok() -> None: ...

    @worker.handler("bad")
    async def bad() -> None:
        raise ValueError("boom")

    ok_id = server.add("ok")
    server.add("bad")
    async with Running(worker):
        await eventually(lambda: bool(server.acks) and bool(server.fails), what="both outcomes")

    records = [r for r in caplog.records if r.name == "neeko.worker"]
    for record in records:
        for field in LOG_FIELDS:
            assert hasattr(record, field), f"{record.getMessage()!r} lacks {field}"
        assert record.worker_id == "test-worker"  # type: ignore[attr-defined]
    by_event = {record.event: record for record in records}  # type: ignore[attr-defined]
    assert {"worker.started", "job.started", "job.succeeded", "job.failed", "worker.stopping",
            "worker.stopped"} <= set(by_event)
    done = next(r for r in records if r.event == "job.succeeded")  # type: ignore[attr-defined]
    assert (done.job_id, done.job_name, done.queue, done.attempt) == (ok_id, "ok", "default", 1)  # type: ignore[attr-defined]
    assert isinstance(done.duration_ms, int)  # type: ignore[attr-defined]
    failed = by_event["job.failed"]
    assert (failed.error_type, failed.levelno) == ("ValueError", logging.WARNING)  # type: ignore[attr-defined]


# ---------------------------------------------------------------- shutdown and errors


async def test_graceful_shutdown_lets_the_running_handler_finish() -> None:
    server = FakeServer()
    worker = worker_for(server, grace_seconds=5, concurrency=1)
    started = asyncio.Event()
    order: list[str] = []

    @worker.handler("job")
    async def handler() -> dict[str, bool]:
        started.set()
        await asyncio.sleep(0.2)
        order.append("handler finished")
        return {"done": True}

    job_id = server.add("job")
    server.add("job")  # still queued when the signal arrives: must stay queued
    worker_task = asyncio.create_task(worker.run(install_signal_handlers=False))
    await asyncio.wait_for(started.wait(), timeout=5)
    await asyncio.sleep(0.02)
    claims_before = len(server.claims)
    worker.stop()
    order.append("stop requested")
    await asyncio.wait_for(worker_task, timeout=5)

    assert order == ["stop requested", "handler finished"]
    assert [ack[0] for ack in server.acks][:1] == [job_id], "acked after the stop request"
    assert server.acks[0][1] == {"attempt": 1, "result": {"done": True}}
    assert server.fails == []
    assert len(server.claims) == claims_before, "no new claim once stopping"
    assert len(server.waiting) == 1, "the other job was left for another worker"


async def test_after_the_grace_period_handlers_are_cancelled_and_handed_back() -> None:
    server = FakeServer()
    worker = worker_for(server, grace_seconds=0.1)
    started = asyncio.Event()
    cancelled = asyncio.Event()

    @worker.handler("job")
    async def handler() -> None:
        started.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    job_id = server.add("job")
    worker_task = asyncio.create_task(worker.run(install_signal_handlers=False))
    await asyncio.wait_for(started.wait(), timeout=5)
    worker.stop()
    await asyncio.wait_for(worker_task, timeout=5)

    assert cancelled.is_set()
    ((failed_id, body),) = server.fails
    assert failed_id == job_id
    assert (body["retry"], body["error"]["type"]) == (True, "WorkerShutdown")
    assert server.jobs[job_id]["status"] == "queued", "the next worker gets it without a wait"


async def test_stop_before_run_returns_immediately() -> None:
    server = FakeServer()
    worker = worker_for(server)

    @worker.handler("job")
    async def handler() -> None: ...

    worker.stop()
    await asyncio.wait_for(worker.run(install_signal_handlers=False), timeout=5)
    assert server.acks == []


async def test_a_rejected_token_stops_the_worker() -> None:
    server = FakeServer()
    worker = worker_for(server)

    @worker.handler("job")
    async def handler() -> None: ...

    server.script("claim", reply(401, fixture("error_unauthorized")))
    with pytest.raises(UnauthorizedError):
        await asyncio.wait_for(worker.run(install_signal_handlers=False), timeout=5)


async def test_a_server_outage_is_ridden_out() -> None:
    server = FakeServer()
    worker = worker_for(server)

    @worker.handler("job")
    async def handler() -> None: ...

    server.add("job")
    server.script("claim", httpx.ConnectError("down"), reply(503))
    async with Running(worker):
        # the pause doubles after each failed claim: 1 s, then 2 s
        await eventually(lambda: bool(server.acks), timeout=10, what="the ack after the outage")
    assert len(server.claims) >= 3


async def test_a_superseded_job_is_a_failure_but_not_a_dead_letter() -> None:
    """The server may answer a fail with `cancelled`: a retry was due, but another
    job with the same key is already queued and takes its place."""
    server = FakeServer()
    worker = worker_for(server)
    calls: list[tuple[str, JobStatus, bool | None]] = []
    worker.on_failure(
        lambda job, error, will_retry: calls.append(("failure", job.status, will_retry))
    )
    worker.on_dead(lambda job, error: calls.append(("dead", job.status, None)))

    @worker.handler("job")
    async def handler() -> None:
        raise ValueError("boom")

    job_id = server.add("job")
    superseded = dict(server.jobs[job_id], status="cancelled", attempt=1)
    server.script("fail", reply(200, {"job": superseded}))
    async with Running(worker):
        await eventually(lambda: bool(calls), what="the failure hook")
    assert calls == [("failure", JobStatus.CANCELLED, False)], "no dead-letter hook"


# ---------------------------------------------------------------- plain (sync) handlers


async def test_a_plain_function_handler_runs_in_a_thread_with_the_same_contract() -> None:
    import threading

    server = FakeServer()
    worker = worker_for(server)
    seen: list[tuple[str, dict[str, object]]] = []

    @worker.handler("render")
    def render(*, pages: int, **rest: object) -> dict[str, int]:
        seen.append((threading.current_thread().name, {"pages": pages, **rest}))
        return {"pages": pages}

    @worker.handler("broken")
    def broken() -> None:
        raise ValueError("cannot render")

    @worker.handler("hopeless")
    def hopeless() -> None:
        raise Discard("never")

    render_id = server.add("render", {"pages": 3, "format": "pdf"})
    server.add("broken")
    server.add("hopeless")
    async with Running(worker):
        await eventually(lambda: len(server.acks) + len(server.fails) == 3, what="three outcomes")

    assert seen[0][1] == {"pages": 3, "format": "pdf"}
    assert seen[0][0].startswith("neeko-handler"), "not on the event loop's thread"
    assert server.acks == [(render_id, {"attempt": 1, "result": {"pages": 3}})]
    fails = {body["error"]["type"]: body for _, body in server.fails}
    assert fails["ValueError"]["retry"] is True
    assert fails["ValueError"]["error"]["message"] == "cannot render"
    assert "Traceback" in fails["ValueError"]["error"]["traceback"]
    assert fails["Discard"]["retry"] is False


async def test_a_blocking_handler_does_not_stop_heartbeats_or_other_jobs() -> None:
    import time as clock

    server = FakeServer()
    worker = worker_for(server, concurrency=2)
    finished: list[str] = []

    @worker.handler("crunch")
    def crunch(*, label: str) -> None:
        clock.sleep(0.4)  # blocks its thread, the way a long computation would
        finished.append(label)

    @worker.handler("quick")
    async def quick() -> None:
        finished.append("quick")

    first = server.add("crunch", {"label": "a"})
    server.add("crunch", {"label": "b"})
    started = clock.monotonic()
    async with Running(worker):
        await eventually(lambda: len(server.heartbeats) >= 4, what="heartbeats while blocked")
        assert not server.acks, "the handlers are still blocking"
        await eventually(lambda: len(server.acks) == 2, what="both acks")
        elapsed = clock.monotonic() - started
        server.add("quick")
        await eventually(lambda: len(server.acks) == 3, what="the async job")
    assert sorted(finished) == ["a", "b", "quick"]
    assert elapsed < 0.75, f"two 0.4 s handlers took {elapsed:.2f} s: they did not run in parallel"
    assert {job_id for job_id, _ in server.heartbeats} >= {first}


async def test_a_superseded_blocking_handler_reports_nothing() -> None:
    import threading

    server = FakeServer()
    worker = worker_for(server)
    release = threading.Event()
    ended: list[str] = []

    @worker.handler("crunch")
    def crunch() -> None:
        release.wait(5)
        ended.append("ran to its end")  # a thread cannot be interrupted

    job_id = server.add("crunch")
    async with Running(worker):
        await eventually(lambda: bool(server.heartbeats), what="a first heartbeat")
        server.superseded.add(job_id)  # the server takes the job back
        await asyncio.sleep(0.1)
        release.set()
        await eventually(lambda: bool(ended), what="the function to finish")
        await asyncio.sleep(0.05)
    assert server.acks == [] and server.fails == [], "the stale attempt reports nothing"


async def test_shutdown_waits_for_a_blocking_handler() -> None:
    import threading
    import time as clock

    server = FakeServer()
    worker = worker_for(server, grace_seconds=5)
    started = threading.Event()

    @worker.handler("crunch")
    def crunch() -> dict[str, bool]:
        started.set()
        clock.sleep(0.3)
        return {"done": True}

    job_id = server.add("crunch")
    task = asyncio.create_task(worker.run(install_signal_handlers=False))
    await eventually(started.is_set, what="the handler to start")
    worker.stop()
    await asyncio.wait_for(task, timeout=5)
    assert server.acks == [(job_id, {"attempt": 1, "result": {"done": True}})]
