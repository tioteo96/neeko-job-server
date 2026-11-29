"""Shared test helpers: the repository's fixtures and an in-memory stand-in for the
server, driven through httpx's mock transport."""

from __future__ import annotations

import asyncio
import copy
import json
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx

FIXTURES = Path(__file__).resolve().parents[3] / "fixtures" / "v1"

type Json = dict[str, Any]


def fixture(name: str) -> Json:
    """One of the server's sample responses (``fixtures/v1/<name>.json``)."""
    data: Json = json.loads((FIXTURES / f"{name}.json").read_text())
    return data


def reply(status: int, body: Json | None = None) -> httpx.Response:
    return httpx.Response(status, json=body) if body is not None else httpx.Response(status)


def body_of(request: httpx.Request) -> Json:
    data: Json = json.loads(request.content) if request.content else {}
    return data


class FakeServer:
    """Just enough of the worker protocol to exercise the worker: jobs added with
    :meth:`add` are handed out by claim; heartbeat, ack and fail are recorded and
    answered the way the real server would. Any call can be scripted to misbehave
    with :meth:`script`."""

    def __init__(self) -> None:
        self.jobs: dict[str, Json] = {}
        self.waiting: list[str] = []
        self.claims: list[Json] = []
        self.heartbeats: list[tuple[str, Json]] = []
        self.acks: list[tuple[str, Json]] = []
        self.fails: list[tuple[str, Json]] = []
        self.superseded: set[str] = set()
        self._scripts: dict[str, list[httpx.Response | Exception]] = {}

    def add(self, name: str, payload: Json | None = None, *, max_attempts: int = 5) -> str:
        job = copy.deepcopy(fixture("enqueue_created")["job"])
        job.update(id=str(uuid4()), name=name, payload=payload or {}, key=None)
        job["max_attempts"] = max_attempts
        self.jobs[job["id"]] = job
        self.waiting.append(job["id"])
        return str(job["id"])

    def script(self, action: str, *outcomes: httpx.Response | Exception) -> None:
        """The next calls of ``action`` (claim, heartbeat, ack, fail) get these
        outcomes instead of the normal behaviour, in order."""
        self._scripts.setdefault(action, []).extend(outcomes)

    @property
    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle)

    async def _handle(self, request: httpx.Request) -> httpx.Response:
        parts = request.url.path.strip("/").split("/")
        action = parts[-1]
        body = body_of(request)
        if action == "claim":
            self.claims.append(body)
        scripted = self._scripts.get(action)
        if scripted:
            outcome = scripted.pop(0)
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        if action == "claim":
            return await self._claim(body)
        job = self.jobs[parts[2]]
        stale = job["id"] in self.superseded or body["attempt"] != job["attempt"]
        if stale or job["status"] != "running":
            error = copy.deepcopy(fixture("error_conflict_stale_attempt"))
            error["error"]["details"] = {
                "attempt": body["attempt"],
                "current_attempt": job["attempt"] + (1 if job["id"] in self.superseded else 0),
                "status": job["status"],
            }
            return reply(409, error)
        if action == "heartbeat":
            self.heartbeats.append((job["id"], body))
            return reply(200, fixture("heartbeat"))
        if action == "ack":
            self.acks.append((job["id"], body))
            job.update(status="succeeded", result=body.get("result"))
        else:
            self.fails.append((job["id"], body))
            retried = body.get("retry", True) and job["attempt"] < job["max_attempts"]
            job.update(status="queued" if retried else "dead", last_error=body["error"])
        return reply(200, {"job": job})

    async def _claim(self, body: Json) -> httpx.Response:
        mine = [i for i in self.waiting if self.jobs[i]["name"] in body["names"]][: body["max"]]
        if not mine:
            await asyncio.sleep(0.01)  # a very short long-poll
            return reply(204)
        claimed = []
        for job_id in mine:
            self.waiting.remove(job_id)
            job = self.jobs[job_id]
            job.update(status="running", attempt=job["attempt"] + 1, worker_id=body["worker_id"])
            claimed.append(
                {
                    "attempt": job["attempt"],
                    "lease_expires_at": "2026-01-01T00:01:01Z",
                    "job": copy.deepcopy(job),
                }
            )
        return reply(200, {"jobs": claimed})


async def eventually(
    condition: Callable[[], bool | Awaitable[bool]],
    *,
    timeout: float = 5.0,
    what: str = "condition",
) -> None:
    """Wait until ``condition()`` is true."""
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        outcome = condition()
        if isinstance(outcome, Awaitable):
            outcome = await outcome
        if outcome:
            return
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(f"timed out after {timeout:g} s waiting for {what}")
        await asyncio.sleep(0.01)
