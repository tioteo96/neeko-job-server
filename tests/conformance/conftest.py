"""Fixtures of the conformance suite: a server, and the worker under test as a process."""

from __future__ import annotations

import os
import shlex
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest

REPO = Path(__file__).resolve().parents[2]
BINARY = REPO / "server" / "target" / "debug" / "neeko"
REFERENCE_WORKER = f"{shlex.quote(sys.executable)} {shlex.quote(str(Path(__file__).with_name('reference_worker.py')))}"


def _unavailable(reason: str) -> None:
    if os.environ.get("NEEKO_REQUIRE_SERVER"):
        pytest.fail(f"NEEKO_REQUIRE_SERVER is set but no server is available: {reason}")
    pytest.skip(f"no neeko server: {reason}")


def _ready(url: str, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{url}/readyz", timeout=1.0).status_code == 200:
                return True
        except httpx.HTTPError:
            pass
        time.sleep(0.1)
    return False


@dataclass(frozen=True)
class Server:
    url: str
    worker_token: str
    admin_token: str


@pytest.fixture(scope="session")
def server() -> Iterator[Server]:
    worker_token = os.environ.get("NEEKO_TEST_WORKER_TOKEN", "dev-worker")
    admin_token = os.environ.get("NEEKO_TEST_ADMIN_TOKEN", "dev-admin")
    external = os.environ.get("NEEKO_TEST_URL")
    if external:
        if not _ready(external, timeout=5):
            _unavailable(f"{external} is not ready")
        yield Server(external.rstrip("/"), worker_token, admin_token)
        return
    if not BINARY.exists():
        _unavailable(f"{BINARY} is not built (run `make migrate`)")
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    process = subprocess.Popen(
        [str(BINARY), "serve"],
        env={
            **os.environ,
            "DATABASE_URL": os.environ.get(
                "DATABASE_URL", "postgres://neeko:neeko@localhost:5433/neeko"
            ),
            "BIND": f"127.0.0.1:{port}",
            "BOOTSTRAP_TOKENS": f"worker:{worker_token},admin:{admin_token}",
            "REAPER_INTERVAL_SECONDS": "1",
            "LOG_LEVEL": "warn",
        },
    )
    try:
        if not _ready(url, timeout=20):
            _unavailable("the server did not become ready (is the database up? `make db`)")
        yield Server(url, worker_token, admin_token)
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()


class Api:
    """The handful of producer calls the suite needs, over plain HTTP."""

    def __init__(self, server: Server, queue: str) -> None:
        self.queue = queue
        self._http = httpx.Client(
            base_url=server.url,
            headers={"Authorization": f"Bearer {server.admin_token}"},
            timeout=10.0,
        )

    def enqueue(self, name: str, payload: dict[str, Any] | None = None, **options: Any) -> str:
        body = {"name": name, "queue": self.queue, "payload": payload or {}, **options}
        response = self._http.post("/v1/jobs", json=body)
        assert response.status_code == 201, response.text
        return str(response.json()["job"]["id"])

    def job(self, job_id: str) -> dict[str, Any]:
        response = self._http.get(f"/v1/jobs/{job_id}")
        assert response.status_code == 200, response.text
        job: dict[str, Any] = response.json()["job"]
        return job

    def wait(self, job_id: str, *statuses: str, timeout: float = 30.0) -> dict[str, Any]:
        """Wait until the job has one of `statuses` (default: any terminal one)."""
        wanted = statuses or ("succeeded", "dead", "cancelled")
        deadline = time.monotonic() + timeout
        while True:
            job = self.job(job_id)
            if job["status"] in wanted:
                return job
            if time.monotonic() > deadline:
                raise AssertionError(
                    f"job {job_id} ({job['name']}) is still {job['status']} after {timeout:g} s, "
                    f"attempt {job['attempt']}; expected {' or '.join(wanted)}"
                )
            time.sleep(0.05)

    def cleanup(self) -> None:
        jobs = self._http.get("/v1/jobs", params={"queue": self.queue, "limit": 1000}).json()["jobs"]
        for job in jobs:
            if job["status"] == "queued":
                self._http.post(f"/v1/jobs/{job['id']}/cancel")
            if job["status"] != "running":
                self._http.delete(f"/v1/jobs/{job['id']}")
        self._http.close()


@pytest.fixture
def api(server: Server) -> Iterator[Api]:
    """Producer calls on a queue of this test's own."""
    api = Api(server, f"conformance-{uuid4().hex[:16]}")
    yield api
    api.cleanup()


@pytest.fixture
def worker(server: Server, api: Api) -> Iterator[subprocess.Popen[bytes]]:
    """The worker under test, running on this test's queue."""
    command = os.environ.get("NEEKO_CONFORMANCE_WORKER", REFERENCE_WORKER)
    environment = {
        **os.environ,
        "NEEKO_URL": server.url,
        "NEEKO_TOKEN": server.worker_token,
        "NEEKO_QUEUE": api.queue,
        "NEEKO_LEASE_SECONDS": "5",
        "NEEKO_CONCURRENCY": "4",
        "NEEKO_GRACE_SECONDS": "10",
    }
    if "NEEKO_CONFORMANCE_WORKER" not in os.environ:
        # the reference worker imports the Python SDK from this checkout
        source = str(REPO / "sdk" / "python" / "src")
        environment["PYTHONPATH"] = os.pathsep.join(
            filter(None, [source, os.environ.get("PYTHONPATH")])
        )
    process = subprocess.Popen(shlex.split(command), env=environment)
    yield process
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
