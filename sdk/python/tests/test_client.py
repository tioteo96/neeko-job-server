"""The client against a mock transport: requests it sends, the retry rule, typed
errors, and the sync facade."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest

from neeko import (
    Backoff,
    Client,
    ConflictError,
    InternalServerError,
    JobStatus,
    NeekoError,
    ProtocolError,
    TransportError,
    ValidationFailedError,
)
from neeko._http import Http

from .support import body_of, fixture, reply

type Outcome = httpx.Response | Exception


class Scripted:
    """A transport that answers from a script and records what it was sent."""

    def __init__(self, *outcomes: Outcome) -> None:
        self.outcomes = list(outcomes)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def client_for(script: Scripted) -> Client:
    client = Client(
        base_url="http://neeko.test/", token="secret", transport=httpx.MockTransport(script)
    )
    client._http._retry_backoff = 0.0
    return client


CREATED = reply(201, fixture("enqueue_created"))
UNAVAILABLE = reply(503, {"error": {"type": "internal", "message": "internal error"}})
REFUSED = httpx.ConnectError("connection refused")
TIMED_OUT = httpx.ReadTimeout("timed out")


async def test_enqueue_sends_the_documented_request() -> None:
    script = Scripted(CREATED)
    async with client_for(script) as client:
        job = await client.enqueue(
            "send_email",
            payload={"to": "ada@example.com"},
            key="email:42",
            queue="mail",
            priority=5,
            run_at=datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC),
            max_attempts=3,
            backoff=Backoff(base_seconds=10, cap_seconds=10),
        )
    (request,) = script.requests
    assert (request.method, str(request.url)) == ("POST", "http://neeko.test/v1/jobs")
    assert request.headers["authorization"] == "Bearer secret"
    assert body_of(request) == {
        "name": "send_email",
        "payload": {"to": "ada@example.com"},
        "key": "email:42",
        "queue": "mail",
        "priority": 5,
        "run_at": "2030-01-02T03:04:05+00:00",
        "max_attempts": 3,
        "backoff": {"base_seconds": 10, "cap_seconds": 10},
    }
    assert (job.name, job.status, job.deduplicated) == ("send_email", JobStatus.QUEUED, False)


async def test_enqueue_omits_what_the_caller_left_out() -> None:
    script = Scripted(CREATED)
    async with client_for(script) as client:
        await client.enqueue("send_email")
        with pytest.raises(ValueError, match="timezone-aware"):
            await client.enqueue("send_email", run_at=datetime(2030, 1, 1))
    assert body_of(script.requests[0]) == {"name": "send_email", "queue": "default", "priority": 0}
    assert len(script.requests) == 1, "the naive run_at never left the process"


async def test_enqueue_reports_deduplication() -> None:
    async with client_for(Scripted(reply(200, fixture("enqueue_deduplicated")))) as client:
        job = await client.enqueue("send_email", key="email:42")
    assert job.deduplicated


@pytest.mark.parametrize(
    "failure", [UNAVAILABLE, REFUSED, TIMED_OUT], ids=["5xx", "refused", "timeout"]
)
async def test_a_keyed_enqueue_is_retried_once(failure: Outcome) -> None:
    script = Scripted(failure, reply(200, fixture("enqueue_deduplicated")))
    async with client_for(script) as client:
        job = await client.enqueue("send_email", key="email:42")
    assert len(script.requests) == 2
    assert body_of(script.requests[0]) == body_of(script.requests[1])
    assert job.deduplicated, "if the first try landed, the repeat returns that job"


@pytest.mark.parametrize(
    ("failure", "raised"),
    [(UNAVAILABLE, InternalServerError), (REFUSED, TransportError), (TIMED_OUT, TransportError)],
    ids=["5xx", "refused", "timeout"],
)
async def test_a_keyless_enqueue_is_never_repeated(
    failure: Outcome, raised: type[NeekoError]
) -> None:
    script = Scripted(failure, CREATED)
    async with client_for(script) as client:
        with pytest.raises(raised):
            await client.enqueue("send_email", payload={"to": "ada@example.com"})
    assert len(script.requests) == 1, "a repeat could have created a second job"


async def test_only_one_retry() -> None:
    script = Scripted(UNAVAILABLE, UNAVAILABLE, CREATED)
    async with client_for(script) as client:
        with pytest.raises(InternalServerError) as caught:
            await client.enqueue("send_email", key="k")
    assert len(script.requests) == 2
    assert (caught.value.status, caught.value.type) == (503, "internal")


async def test_reads_are_retried_and_admin_retry_is_not() -> None:
    detail = reply(200, fixture("job_detail"))
    script = Scripted(REFUSED, detail, UNAVAILABLE, reply(200, fixture("stats")), UNAVAILABLE)
    async with client_for(script) as client:
        job = await client.get_job("0193a5b8-0000-7000-8000-000000000000")
        stats = await client.stats()
        with pytest.raises(InternalServerError):
            await client.retry(job.id)
    assert job.attempts is not None and len(job.attempts) == 2
    assert [s.queue for s in stats] == ["default", "media"]
    paths = [(r.method, r.url.path) for r in script.requests]
    assert paths == [
        ("GET", "/v1/jobs/0193a5b8-0000-7000-8000-000000000000"),
        ("GET", "/v1/jobs/0193a5b8-0000-7000-8000-000000000000"),
        ("GET", "/v1/stats"),
        ("GET", "/v1/stats"),
        ("POST", f"/v1/jobs/{job.id}/retry"),
    ]


async def test_client_errors_are_not_retried() -> None:
    script = Scripted(reply(422, fixture("error_validation")), CREATED)
    async with client_for(script) as client:
        with pytest.raises(ValidationFailedError) as caught:
            await client.enqueue("", key="k")
    assert len(script.requests) == 1
    assert [f["field"] for f in caught.value.details["fields"]] == ["name", "priority"]


async def test_a_repeated_cancel_that_finds_the_job_cancelled_succeeded() -> None:
    cancelled = fixture("cancel")
    already = reply(409, fixture("error_conflict_illegal_transition"))
    script = Scripted(TIMED_OUT, already, reply(200, cancelled))
    async with client_for(script) as client:
        job = await client.cancel(cancelled["job"]["id"])
    assert job.status is JobStatus.CANCELLED
    assert [r.method for r in script.requests] == ["POST", "POST", "GET"]

    # …but a conflict for any other reason is the caller's to handle
    running = fixture("error_conflict_illegal_transition")
    running["error"]["details"]["status"] = "running"
    async with client_for(Scripted(reply(409, running))) as client:
        with pytest.raises(ConflictError):
            await client.cancel(cancelled["job"]["id"])


async def test_exceptions_never_carry_the_http_library() -> None:
    def leaks(error: BaseException) -> bool:
        attached = [error.__cause__, *vars(error).values()]
        return any(type(value).__module__.startswith("httpx") for value in attached)

    script = Scripted(REFUSED, reply(404, fixture("error_not_found")), reply(200), reply(502))
    async with client_for(script) as client:
        for _ in range(4):
            with pytest.raises(NeekoError) as caught:
                await client.retry("0193a5b8-0000-7000-8000-000000000000")
            assert not leaks(caught.value), caught.value
            assert not isinstance(caught.value, httpx.HTTPError)
    assert script.outcomes == []


async def test_unexpected_bodies_are_protocol_errors() -> None:
    not_neeko = httpx.Response(200, text="<html>It works!</html>")
    proxy_error = httpx.Response(502, text="Bad Gateway")
    async with client_for(Scripted(not_neeko, proxy_error, proxy_error)) as client:
        with pytest.raises(ProtocolError):
            await client.stats()
        with pytest.raises(InternalServerError) as caught:
            await client.stats()
    assert caught.value.status == 502


def test_sync_facade_drives_the_same_client() -> None:
    script = Scripted(
        REFUSED,
        reply(200, fixture("enqueue_deduplicated")),
        reply(200, fixture("job_detail")),
        reply(200, fixture("cancel")),
        reply(200, fixture("fail_requeued")),
        reply(200, fixture("stats")),
    )
    with client_for(script).sync() as client:
        job = client.enqueue("send_email", key="email:42")
        assert job.deduplicated, "the async client's retry rule applies"
        assert client.get_job(job.id).status is JobStatus.SUCCEEDED
        assert client.cancel(job.id).status is JobStatus.CANCELLED
        assert client.retry(job.id).status is JobStatus.QUEUED
        assert len(client.stats()) == 2
    assert script.outcomes == []


async def test_sync_facade_refuses_to_run_inside_an_event_loop() -> None:
    client = client_for(Scripted())
    facade = client.sync()
    with pytest.raises(RuntimeError):
        facade.stats()
    await client.aclose()


async def test_one_connection_pool_per_client() -> None:
    http = Http("http://neeko.test", "t")
    assert http._client.headers["authorization"] == "Bearer t"
    assert str(http._client.base_url) == "http://neeko.test"
    await http.aclose()
    assert http._client.is_closed


async def test_schedule_calls() -> None:
    schedule = fixture("schedule")
    schedule_id = schedule["schedule"]["id"]
    script = Scripted(
        reply(201, schedule),
        reply(200, fixture("schedule_list")),
        UNAVAILABLE,  # reads are repeated…
        reply(200, schedule),
        TIMED_OUT,  # …and so are pause, resume and run-now
        reply(200, schedule),
        reply(200, schedule),
        REFUSED,
        reply(200, fixture("enqueue_deduplicated")),
        reply(204),
    )
    async with client_for(script) as client:
        created = await client.create_schedule(
            "nightly-report",
            cron="0 3 * * *",
            timezone="Europe/Berlin",
            job_name="build_report",
            payload={"kind": "daily"},
            queue="reports",
        )
        assert created.name == "nightly-report" and len(created.next_fire_times) == 5
        assert [s.name for s in await client.list_schedules()] == ["nightly-report"]
        assert (await client.get_schedule(schedule_id)).id == created.id
        assert (await client.pause_schedule(schedule_id)).id == created.id
        assert (await client.resume_schedule(schedule_id)).id == created.id
        job = await client.run_schedule_now(schedule_id)
        assert job.deduplicated, "a repeated run-now is deduplicated by the schedule's key"
        assert await client.delete_schedule(schedule_id) is None  # type: ignore[func-returns-value]
    assert script.outcomes == []
    assert body_of(script.requests[0]) == {
        "name": "nightly-report",
        "cron": "0 3 * * *",
        "timezone": "Europe/Berlin",
        "skip_missed": False,
        "job": {
            "name": "build_report",
            "queue": "reports",
            "priority": 0,
            "payload": {"kind": "daily"},
        },
    }
    prefix = f"/v1/schedules/{schedule_id}"
    sent = [(r.method, r.url.path.removeprefix(prefix)) for r in script.requests]
    assert sent == [
        ("POST", "/v1/schedules"),
        ("GET", "/v1/schedules"),
        ("GET", ""),
        ("GET", ""),
        ("POST", "/pause"),
        ("POST", "/pause"),
        ("POST", "/resume"),
        ("POST", "/run-now"),
        ("POST", "/run-now"),
        ("DELETE", ""),
    ]


async def test_creating_and_deleting_are_never_repeated() -> None:
    script = Scripted(UNAVAILABLE, TIMED_OUT, UNAVAILABLE, REFUSED, UNAVAILABLE)
    async with client_for(script) as client:
        with pytest.raises(InternalServerError):
            await client.create_schedule("s", cron="@daily", job_name="j")
        with pytest.raises(TransportError):
            await client.delete_schedule("0193a5b8-0000-7000-8000-000000000000")
        with pytest.raises(InternalServerError):
            await client.create_subscription(
                url="https://example.com/hook", secret="0123456789abcdef", events=["job.dead"]
            )
        with pytest.raises(TransportError):
            await client.delete_subscription("0193a5b8-0000-7000-8000-000000000000")
        with pytest.raises(InternalServerError):
            await client.redeliver("0193a5b8-0000-7000-8000-000000000000")
    assert len(script.requests) == 5


async def test_subscription_and_delivery_calls() -> None:
    subscription = fixture("subscription")
    subscription_id = subscription["subscription"]["id"]
    deliveries = fixture("delivery_list")
    script = Scripted(
        reply(201, subscription),
        reply(200, fixture("subscription_list")),
        reply(200, subscription),
        TIMED_OUT,  # pause and resume are safe to repeat
        reply(200, subscription),
        reply(200, subscription),
        reply(200, deliveries),
        reply(200, fixture("delivery")),
        reply(204),
    )
    async with client_for(script) as client:
        created = await client.create_subscription(
            url="https://example.com/hooks/neeko",
            secret="0123456789abcdef",
            events=["job.succeeded", "job.dead"],
            names=["send_email"],
            timeout_seconds=5,
        )
        assert created.names == ("send_email",) and not hasattr(created, "secret")
        assert len(await client.list_subscriptions()) == 1
        assert (await client.get_subscription(subscription_id)).url == created.url
        assert (await client.pause_subscription(subscription_id)).id == created.id
        assert (await client.resume_subscription(subscription_id)).id == created.id
        listed = await client.list_deliveries(subscription_id, status="dead", limit=2)
        assert [d.event for d in listed] == ["job.cancelled", "job.succeeded"]
        again = await client.redeliver(listed[0].id)
        assert again.status == "pending"
        await client.delete_subscription(subscription_id)
    assert body_of(script.requests[0]) == {
        "url": "https://example.com/hooks/neeko",
        "secret": "0123456789abcdef",
        "events": ["job.succeeded", "job.dead"],
        "enabled": True,
        "names": ["send_email"],
        "timeout_seconds": 5,
    }
    prefix = f"/v1/subscriptions/{subscription_id}"
    paths = [r.url.path.removeprefix(prefix) for r in script.requests]
    assert paths[3:6] == ["/pause", "/pause", "/resume"]
    listing = script.requests[6]
    assert listing.url.path == f"/v1/subscriptions/{subscription_id}/deliveries"
    assert dict(listing.url.params) == {"limit": "2", "status": "dead"}
    assert (script.requests[7].method, script.requests[7].url.path) == (
        "POST",
        f"/v1/deliveries/{listed[0].id}/redeliver",
    )
    assert script.requests[8].method == "DELETE"


def test_sync_facade_covers_schedules_and_listeners() -> None:
    schedule = fixture("schedule")
    subscription = fixture("subscription")
    script = Scripted(
        reply(201, schedule),
        reply(200, fixture("schedule_list")),
        reply(200, schedule),
        reply(200, schedule),
        reply(200, schedule),
        reply(201, fixture("enqueue_created")),
        reply(204),
        reply(201, subscription),
        reply(200, fixture("subscription_list")),
        reply(200, subscription),
        reply(200, subscription),
        reply(200, subscription),
        reply(200, fixture("delivery_list")),
        reply(200, fixture("delivery")),
        reply(204),
    )
    with client_for(script).sync() as client:
        created = client.create_schedule(
            "nightly-report", cron="0 3 * * *", job_name="build_report"
        )
        assert client.list_schedules()[0].id == created.id
        assert client.get_schedule(created.id).id == created.id
        assert client.pause_schedule(created.id).id == created.id
        assert client.resume_schedule(created.id).id == created.id
        assert not client.run_schedule_now(created.id).deduplicated
        client.delete_schedule(created.id)
        hook = client.create_subscription(
            url="https://example.com/hook", secret="0123456789abcdef", events=["job.dead"]
        )
        assert client.list_subscriptions()[0].id == hook.id
        assert client.get_subscription(hook.id).id == hook.id
        assert client.pause_subscription(hook.id).id == hook.id
        assert client.resume_subscription(hook.id).id == hook.id
        delivery = client.list_deliveries(hook.id)[0]
        assert client.redeliver(delivery.id).attempt == 0
        client.delete_subscription(hook.id)
    assert script.outcomes == []
