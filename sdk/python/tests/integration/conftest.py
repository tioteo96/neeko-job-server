"""A real neeko server for the integration tests.

By default the tests start the server binary built from this checkout
(``server/target/debug/neeko``, which ``make migrate`` builds) on a free port,
against the development database. To run them against a server that is already up —
for example ``docker compose up`` — set ``NEEKO_TEST_URL=http://localhost:8080``.
(The webhook test then starts a receiver on this machine that the server must reach:
``NEEKO_TEST_RECEIVER_HOST``, default ``host.docker.internal``.)

When no server can be had the tests are skipped, unless ``NEEKO_REQUIRE_SERVER=1``
(set by ``make test`` and CI), in which case that is a failure.
"""

from __future__ import annotations

import os
import socket
import subprocess
import time
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from neeko import Client

REPO = Path(__file__).resolve().parents[4]
BINARY = REPO / "server" / "target" / "debug" / "neeko"
DEFAULT_DATABASE_URL = "postgres://neeko:neeko@localhost:5433/neeko"


@dataclass(frozen=True)
class Server:
    url: str
    producer_token: str
    worker_token: str
    admin_token: str
    #: The host name under which the *server* reaches this test process (a webhook
    #: receiver the tests start). `127.0.0.1` when the server runs on this machine;
    #: `host.docker.internal` when it runs in docker compose.
    receiver_host: str = "127.0.0.1"


def _unavailable(reason: str) -> None:
    if os.environ.get("NEEKO_REQUIRE_SERVER"):
        pytest.fail(f"NEEKO_REQUIRE_SERVER is set but no server is available: {reason}")
    pytest.skip(f"no neeko server: {reason}")


def _wait_until_ready(url: str, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{url}/readyz", timeout=1.0).status_code == 200:
                return True
        except httpx.HTTPError:
            pass
        time.sleep(0.1)
    return False


@pytest.fixture(scope="session")
def server() -> Iterator[Server]:
    tokens = {
        "producer_token": os.environ.get("NEEKO_TEST_PRODUCER_TOKEN", "dev-producer"),
        "worker_token": os.environ.get("NEEKO_TEST_WORKER_TOKEN", "dev-worker"),
        "admin_token": os.environ.get("NEEKO_TEST_ADMIN_TOKEN", "dev-admin"),
    }
    external = os.environ.get("NEEKO_TEST_URL")
    if external:
        if not _wait_until_ready(external, timeout=5):
            _unavailable(f"{external} is not ready")
        receiver_host = os.environ.get("NEEKO_TEST_RECEIVER_HOST", "host.docker.internal")
        yield Server(url=external.rstrip("/"), receiver_host=receiver_host, **tokens)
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
            "DATABASE_URL": os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL),
            "BIND": f"127.0.0.1:{port}",
            "BOOTSTRAP_TOKENS": ",".join(
                f"{role}:{tokens[f'{role}_token']}" for role in ("producer", "worker", "admin")
            ),
            "REAPER_INTERVAL_SECONDS": "1",
            "SCHEDULER_INTERVAL_SECONDS": "1",
            # 32 bytes, base64: lets the server keep subscription secrets
            "SECRETS_KEY": "bmVla28tZGV2ZWxvcG1lbnQta2V5LW5vdC1zZWNyZXQ=",
            "LOG_LEVEL": "warn",
        },
    )
    try:
        if not _wait_until_ready(url, timeout=20):
            _unavailable("the server did not become ready (is the database up? `make db`)")
        yield Server(url=url, **tokens)
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()


@pytest.fixture
def queue(server: Server) -> Iterator[str]:
    """A queue of this test's own, so tests never see each other's jobs. Whatever the
    test leaves in it (and in queues named after it) is removed afterwards, through
    the API."""
    name = f"it-{uuid4().hex[:16]}"
    yield name
    admin = {"Authorization": f"Bearer {server.admin_token}"}
    with httpx.Client(base_url=server.url, headers=admin, timeout=5.0) as http:
        for job in http.get("/v1/jobs", params={"limit": 1000}).json()["jobs"]:
            if not job["queue"].startswith(name):
                continue
            if job["status"] == "queued":
                http.post(f"/v1/jobs/{job['id']}/cancel")
            if job["status"] != "running":
                http.delete(f"/v1/jobs/{job['id']}")


@pytest.fixture
async def client(server: Server) -> AsyncIterator[Client]:
    """An admin client (an admin token may do everything)."""
    async with Client(base_url=server.url, token=server.admin_token) as client:
        yield client
