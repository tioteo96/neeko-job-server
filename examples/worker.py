"""A worker with four handlers. Stop it with Ctrl+C: it finishes what it is running.

Run the server first (``docker compose up``), then::

    make example-worker

(or, with the ``neeko`` package installed, ``python examples/worker.py``)

and enqueue jobs with ``examples/producer.py`` from another terminal.
``NEEKO_URL`` and ``NEEKO_TOKEN`` override the development defaults.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time

from neeko import Discard, Job, Worker

URL = os.environ.get("NEEKO_URL", "http://localhost:8080")
TOKEN = os.environ.get("NEEKO_TOKEN", "dev-worker")

worker = Worker(base_url=URL, token=TOKEN, queues=["default"], concurrency=4, lease_seconds=30)

charged: set[int] = set()  # stands in for the application's own record of what it did


@worker.handler("send_welcome_email")
async def send_welcome_email(*, user_id: int) -> None:
    await asyncio.sleep(0.2)  # the work


@worker.handler("rebuild_search_index")
def rebuild_search_index(*, collection: str) -> dict[str, object]:
    # A plain function: the worker runs it in a thread, so blocking or CPU-heavy
    # work here does not hold up the other handlers or this job's heartbeats.
    time.sleep(1.0)
    return {"collection": collection, "documents": 1280}  # a small dict becomes the result


@worker.handler("charge_invoice")
async def charge_invoice(*, invoice_id: int) -> dict[str, object]:
    # Handlers must be idempotent: the server guarantees at-least-once, so the same
    # job can arrive twice. Check what was already done before doing it again.
    if invoice_id in charged:
        return {"invoice_id": invoice_id, "charged": True}
    charged.add(invoice_id)
    raise ConnectionError("the payment provider timed out")  # retried with backoff


@worker.handler("import_row")
async def import_row(*, row: dict[str, object]) -> None:
    if row.get("customer_id") is None:
        raise Discard("the row has no customer id")  # retrying cannot help: dead letter


# Hooks run in this process: use them for logs and metrics. To tell another service
# that a job finished, use the server's listeners (webhooks) instead.
@worker.on_dead
def log_dead(job: Job, error: BaseException) -> None:
    logging.getLogger("example").error("dead letter %s (%s): %s", job.id, job.name, error)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # one line per request otherwise
    asyncio.run(worker.run())
