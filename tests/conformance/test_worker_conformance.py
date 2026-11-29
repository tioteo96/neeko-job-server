"""The worker conformance suite (see README.md): drives the worker under test through
the job lifecycle and checks what the server recorded. Rule numbers refer to
docs/PROTOCOL.md."""

from __future__ import annotations

import signal
import subprocess
import time

from conftest import Api

Worker = subprocess.Popen[bytes]


def outcomes(job: dict[str, object]) -> list[object]:
    attempts = job["attempts"]
    assert isinstance(attempts, list)
    return [attempt["outcome"] for attempt in attempts]


def test_a_returned_map_becomes_the_result(api: Api, worker: Worker) -> None:
    """§4.3: payload keys reach the handler; a returned map is stored as the result."""
    payload = {"text": "héllo", "n": 3, "nested": {"list": [1, 2, 3]}, "flag": True}
    job = api.wait(api.enqueue("conformance.echo", payload))
    assert job["status"] == "succeeded"
    assert job["result"] == payload
    assert (job["attempt"], outcomes(job)) == (1, ["succeeded"])
    assert job["worker_id"], "claims carry a worker_id"
    assert job["attempts"][0]["worker_id"] == job["worker_id"]


def test_returning_nothing_stores_no_result(api: Api, worker: Worker) -> None:
    """§4.3: any return value that is not a map is ignored."""
    job = api.wait(api.enqueue("conformance.none"))
    assert (job["status"], job["result"]) == ("succeeded", None)


def test_an_error_fails_the_attempt_and_is_retried_until_dead(api: Api, worker: Worker) -> None:
    """§4.3: a raised error → fail {type, message, traceback?}, retry: true."""
    job = api.wait(
        api.enqueue(
            "conformance.fail",
            {"message": "the widget is jammed"},
            max_attempts=2,
            backoff={"base_seconds": 1, "cap_seconds": 1},
        )
    )
    assert (job["status"], job["attempt"]) == ("dead", 2)
    assert outcomes(job) == ["failed", "failed"]
    error = job["last_error"]
    assert error["message"] == "the widget is jammed"
    assert isinstance(error["type"], str) and error["type"]
    assert isinstance(error.get("traceback", ""), str)
    assert job["attempts"][0]["error"]["message"] == "the widget is jammed"


def test_a_handler_that_fails_once_succeeds_on_the_retry(api: Api, worker: Worker) -> None:
    """§4.3: the worker keeps claiming after a failure and runs the retry."""
    job = api.wait(
        api.enqueue(
            "conformance.fail_once",
            {"token": api.queue},
            backoff={"base_seconds": 1, "cap_seconds": 1},
        )
    )
    assert (job["status"], job["attempt"]) == ("succeeded", 2)
    assert outcomes(job) == ["failed", "succeeded"]
    assert job["result"] == {"token": api.queue}


def test_discard_kills_the_job_without_retry(api: Api, worker: Worker) -> None:
    """§4.3: Discard → fail with retry: false."""
    job = api.wait(
        api.enqueue(
            "conformance.discard",
            {"message": "not processable"},
            backoff={"base_seconds": 1, "cap_seconds": 1},
        )
    )
    assert (job["status"], job["attempt"], job["max_attempts"]) == ("dead", 1, 5)
    assert job["last_error"]["message"] == "not processable"
    time.sleep(2.5)  # long enough for a retry to have happened, were there one
    assert api.job(str(job["id"]))["attempt"] == 1


def test_only_registered_names_are_claimed(api: Api, worker: Worker) -> None:
    """§4.1: the claim's names filter is the worker's handlers, nothing else."""
    foreign = api.enqueue("conformance.unhandled", priority=1000)  # first in line
    api.wait(api.enqueue("conformance.echo", {"after": "the foreign job"}))
    untouched = api.job(foreign)
    assert (untouched["status"], untouched["attempt"]) == ("queued", 0)


def test_a_job_longer_than_its_lease_finishes_on_its_first_attempt(api: Api, worker: Worker) -> None:
    """§4.2: heartbeats keep extending the 5 s lease of a 9 s job."""
    job_id = api.enqueue("conformance.sleep", {"seconds": 9})
    first = api.wait(job_id, "running", timeout=10)
    time.sleep(6.5)  # past the original lease
    midway = api.job(job_id)
    assert (midway["status"], midway["attempt"]) == ("running", 1), "the lease was not kept alive"
    assert midway["lease_expires_at"] > first["lease_expires_at"], "the lease was never extended"
    job = api.wait(job_id, timeout=15)
    assert (job["status"], job["attempt"], outcomes(job)) == ("succeeded", 1, ["succeeded"])
    assert job["result"] == {"slept": 9}


def test_several_jobs_run_at_once(api: Api, worker: Worker) -> None:
    """§4.1: batch claims fill the worker's concurrency (4 here)."""
    api.wait(api.enqueue("conformance.echo"))  # the worker is up and claiming
    started = time.monotonic()
    jobs = [api.enqueue("conformance.sleep", {"seconds": 2}) for _ in range(8)]
    for job_id in jobs:
        assert api.wait(job_id, timeout=20)["status"] == "succeeded"
    elapsed = time.monotonic() - started
    # one at a time would take 16 s; four at a time, two rounds of 2 s
    assert elapsed < 9, f"eight 2 s jobs took {elapsed:.1f} s: they did not run concurrently"


def test_a_stalled_worker_recovers_and_the_job_still_ends_well(api: Api, worker: Worker) -> None:
    """§4.4: the worker is frozen past its lease, so the server takes the job back.
    When it wakes, its heartbeat or ack for the old attempt is refused (409); it must
    drop that attempt, keep working, and let the job finish on a later attempt."""
    job_id = api.enqueue("conformance.sleep", {"seconds": 2}, backoff={"base_seconds": 1, "cap_seconds": 1})
    api.wait(job_id, "running", timeout=10)
    worker.send_signal(signal.SIGSTOP)
    try:
        expired = api.wait(job_id, "queued", timeout=15)  # the reaper took it back
        assert (expired["attempt"], outcomes(expired)) == (1, ["lease_expired"])
    finally:
        worker.send_signal(signal.SIGCONT)
    job = api.wait(job_id, timeout=30)
    assert job["status"] == "succeeded"
    assert outcomes(job) == ["lease_expired", "succeeded"], "the stale attempt must report nothing"
    assert worker.poll() is None, "the worker died on a 409"
    # and it is still a working worker
    assert api.wait(api.enqueue("conformance.echo", {"still": "alive"}))["status"] == "succeeded"


def test_sigterm_mid_job_acks_the_job_then_exits_cleanly(api: Api, worker: Worker) -> None:
    """§4.5: stop claiming, finish what is running, ack it, exit 0."""
    job_id = api.enqueue("conformance.sleep", {"seconds": 3})
    api.wait(job_id, "running", timeout=10)
    later = api.enqueue("conformance.echo", run_at="2099-01-01T00:00:00Z")
    signalled = time.monotonic()
    worker.send_signal(signal.SIGTERM)
    assert worker.wait(timeout=15) == 0, "a graceful shutdown exits with status 0"
    took = time.monotonic() - signalled
    assert took < 9, f"shutdown took {took:.1f} s for a job with under 3 s left"
    job = api.job(job_id)
    assert (job["status"], job["attempt"], outcomes(job)) == ("succeeded", 1, ["succeeded"])
    assert job["result"] == {"slept": 3}
    assert api.job(later)["attempt"] == 0
