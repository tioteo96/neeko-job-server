"""Enqueue a few jobs and watch them finish.

Run the server first (``docker compose up``), start ``examples/worker.py`` in another
terminal, then::

    make example-producer

(or, with the ``neeko`` package installed, ``python examples/producer.py``)

``NEEKO_URL`` and ``NEEKO_TOKEN`` override the development defaults.
"""

from __future__ import annotations

import asyncio
import os

from neeko import Client, Job, JobStatus

URL = os.environ.get("NEEKO_URL", "http://localhost:8080")
TOKEN = os.environ.get("NEEKO_TOKEN", "dev-producer")


async def main() -> None:
    async with Client(base_url=URL, token=TOKEN) as client:
        jobs: list[Job] = []

        # A plain job: runs once per enqueue.
        jobs.append(await client.enqueue("send_welcome_email", payload={"user_id": 1}))

        # A keyed job: while one is waiting, enqueueing the same key again returns it
        # instead of adding another. Three triggers never become three runs: at most
        # one job waits per key (a worker may already be running the previous one).
        for _ in range(3):
            job = await client.enqueue(
                "rebuild_search_index", payload={"collection": "articles"}, key="index:articles"
            )
            print(f"rebuild_search_index {job.id} deduplicated={job.deduplicated}")
        jobs.append(job)

        # A job whose handler fails the first time and is retried by the server.
        jobs.append(await client.enqueue("charge_invoice", payload={"invoice_id": 42}))

        # A job the handler will refuse for good (it raises Discard): a dead letter.
        jobs.append(await client.enqueue("import_row", payload={"row": {"customer_id": None}}))

        print(f"enqueued {len(jobs)} jobs; waiting for a worker to finish them…")
        pending = {job.id: job.name for job in jobs}
        while pending:
            await asyncio.sleep(0.5)
            for job_id in list(pending):
                job = await client.get_job(job_id)
                if job.status.is_terminal:
                    attempts = len(job.attempts or ())
                    detail: object = job.result
                    if job.status is JobStatus.DEAD and job.last_error:
                        detail = f"{job.last_error['type']}: {job.last_error['message']}"
                    print(f"{job.name:<22} {job.status:<10} after {attempts} attempt(s)  {detail}")
                    del pending[job_id]


if __name__ == "__main__":
    asyncio.run(main())
