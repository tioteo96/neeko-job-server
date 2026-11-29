"""The conformance worker for the Python SDK (see README.md in this directory).

Every SDK that wants to prove itself ships the same small program in its own language.
"""

from __future__ import annotations

import asyncio
import os

from neeko import Discard, Worker

worker = Worker(
    base_url=os.environ["NEEKO_URL"],
    token=os.environ["NEEKO_TOKEN"],
    queues=[os.environ["NEEKO_QUEUE"]],
    concurrency=int(os.environ.get("NEEKO_CONCURRENCY", "4")),
    lease_seconds=int(os.environ.get("NEEKO_LEASE_SECONDS", "60")),
    grace_seconds=float(os.environ.get("NEEKO_GRACE_SECONDS", "30")),
)
seen: set[str] = set()


@worker.handler("conformance.echo")
async def echo(**payload: object) -> dict[str, object]:
    return payload


@worker.handler("conformance.none")
async def none(**_: object) -> None:
    return None


@worker.handler("conformance.fail")
async def fail(*, message: str, **_: object) -> None:
    raise RuntimeError(message)


@worker.handler("conformance.fail_once")
async def fail_once(*, token: str, **_: object) -> dict[str, str]:
    if token not in seen:
        seen.add(token)
        raise RuntimeError(f"first time for {token}")
    return {"token": token}


@worker.handler("conformance.discard")
async def discard(*, message: str, **_: object) -> None:
    raise Discard(message)


@worker.handler("conformance.sleep")
async def sleep(*, seconds: float, **_: object) -> dict[str, float]:
    await asyncio.sleep(seconds)
    return {"slept": seconds}


if __name__ == "__main__":
    asyncio.run(worker.run())
