"""Schedules and listeners end to end, against a real server: a schedule's job is run
by a worker and the job.succeeded webhook arrives at a receiver, signed."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from neeko import Client, ConflictError, DeliveryStatus, Event, JobStatus, Worker, webhooks
from neeko.webhooks import InvalidSignatureError

from ..support import eventually
from .conftest import Server

pytestmark = pytest.mark.integration

SECRET = "whsec_integration_test_secret"


@dataclass
class Receiver:
    """A webhook receiver in this process: verifies every request with the SDK
    helper, exactly as an application would."""

    url: str
    events: list[Event] = field(default_factory=list)
    deliveries: list[str] = field(default_factory=list)
    rejected: list[str] = field(default_factory=list)
    fail_next: int = 0


@pytest.fixture
def receiver(server: Server) -> Iterator[Receiver]:
    state = Receiver(url="")

    class Hook(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers["Content-Length"]))
            try:
                event = webhooks.verify(dict(self.headers.items()), body, SECRET)
            except webhooks.WebhookVerificationError as error:
                state.rejected.append(str(error))
                self.send_response(400)
                self.end_headers()
                return
            if state.fail_next > 0:
                state.fail_next -= 1
                self.send_response(503)
                self.end_headers()
                self.wfile.write(b"try again later")
                return
            state.events.append(event)
            state.deliveries.append(self.headers[webhooks.HEADER_DELIVERY])
            self.send_response(204)
            self.end_headers()

        def log_message(self, *args: object) -> None:  # keep the test output quiet
            pass

    httpd = ThreadingHTTPServer(("0.0.0.0", 0), Hook)
    state.url = f"http://{server.receiver_host}:{httpd.server_address[1]}/hooks/neeko"
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield state
    httpd.shutdown()
    thread.join(timeout=5)


async def test_schedule_to_job_to_worker_to_webhook(
    server: Server, client: Client, queue: str, receiver: Receiver
) -> None:
    subscription = await client.create_subscription(
        url=receiver.url, secret=SECRET, events=["job.succeeded", "job.failed"], names=[queue]
    )
    schedule = await client.create_schedule(
        queue,  # unique per test, and valid as a schedule name
        cron="0 3 * * *",
        timezone="Europe/Berlin",
        job_name=queue,
        payload={"report": "daily"},
        queue=queue,
    )
    worker = Worker(base_url=server.url, token=server.worker_token, queues=[queue])
    handled: list[dict[str, object]] = []

    @worker.handler(queue)
    async def build_report(**payload: object) -> dict[str, int]:
        handled.append(payload)
        return {"rows": 42}

    task = asyncio.create_task(worker.run(install_signal_handlers=False))
    try:
        # what the server says the expression means
        assert schedule.enabled and len(schedule.next_fire_times) == 5
        assert schedule.next_fire_times[0] == schedule.next_run_at
        with pytest.raises(ConflictError) as taken:
            await client.create_schedule(queue, cron="@daily", job_name="x")
        assert taken.value.details == {"name": queue}

        # schedule → job
        before = time.time()
        job = await client.run_schedule_now(schedule.id)
        assert (job.name, job.key, job.deduplicated) == (queue, f"schedule:{queue}", False)

        # → worker handler → job.succeeded webhook, received and verified
        await eventually(lambda: bool(receiver.events), timeout=20, what="the webhook")
        assert handled == [{"report": "daily"}]
        (event,) = receiver.events
        assert (event.type, event.job.id, event.job.status) == (
            "job.succeeded",
            job.id,
            JobStatus.SUCCEEDED,
        )
        assert event.job.result == {"rows": 42}
        assert event.job.worker_id == worker.worker_id
        assert not event.retry.will_retry
        assert before - 5 <= event.occurred_at.timestamp() <= time.time() + 5
        assert receiver.rejected == []

        # the server's record of that delivery
        async def delivered() -> bool:
            deliveries = await client.list_deliveries(subscription.id)
            return bool(deliveries) and deliveries[0].status is DeliveryStatus.DELIVERED

        await eventually(delivered, timeout=10, what="the delivery to be marked delivered")
        (delivery,) = await client.list_deliveries(subscription.id)
        assert (delivery.event_id, delivery.job_id, delivery.attempt) == (event.id, job.id, 1)
        assert str(delivery.id) == receiver.deliveries[0]
        assert delivery.last_response == {"status": 204, "body": ""}

        # the cadence did not move, and the schedule remembers the run
        after = await client.get_schedule(schedule.id)
        assert after.next_run_at == schedule.next_run_at
        assert after.last_enqueued_at is not None

        # pause / resume / list
        assert not (await client.pause_schedule(schedule.id)).enabled
        assert (await client.resume_schedule(schedule.id)).enabled
        assert schedule.id in {s.id for s in await client.list_schedules()}
        assert subscription.id in {s.id for s in await client.list_subscriptions()}

        # redeliver: the same event arrives a second time — duplicates are by design
        await client.redeliver(delivery.id)
        await eventually(lambda: len(receiver.events) == 2, timeout=10, what="the redelivery")
        assert receiver.events[1].id == event.id
        assert receiver.deliveries[1] == receiver.deliveries[0]
    finally:
        worker.stop()
        await task
        await client.delete_schedule(schedule.id)
        await client.delete_subscription(subscription.id)


async def test_a_receiver_that_fails_is_retried_and_a_forged_request_is_rejected(
    server: Server, client: Client, queue: str, receiver: Receiver
) -> None:
    subscription = await client.create_subscription(
        url=receiver.url, secret=SECRET, events=["job.cancelled"], names=[queue]
    )
    try:
        receiver.fail_next = 1
        job = await client.enqueue(queue, queue=queue)
        await client.cancel(job.id)  # job.cancelled

        # first attempt answered 503, retried after the backoff (at most 5 s)
        await eventually(lambda: bool(receiver.events), timeout=20, what="the retried webhook")
        assert (receiver.events[0].type, receiver.events[0].job.id) == ("job.cancelled", job.id)

        async def settled() -> bool:
            (delivery,) = await client.list_deliveries(subscription.id)
            return delivery.status is DeliveryStatus.DELIVERED

        await eventually(settled, timeout=10, what="the delivery to be marked delivered")
        (delivery,) = await client.list_deliveries(subscription.id)
        assert delivery.attempt == 2

        # someone who does not know the secret cannot make the receiver accept an event
        body = receiver.events[0].model_dump_json()
        forged = {
            webhooks.HEADER_TIMESTAMP: str(int(time.time())),
            webhooks.HEADER_SIGNATURE: webhooks.sign("a guess", int(time.time()), body),
        }
        with pytest.raises(InvalidSignatureError):
            webhooks.verify(forged, body, SECRET)
    finally:
        await client.delete_subscription(subscription.id)
