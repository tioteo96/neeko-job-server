"""The contract with the server: every sample response under ``fixtures/v1/`` parses
into the SDK's models, and the models know every field the server sends. The server's
own tests check that it still produces exactly these shapes."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import BaseModel

from neeko.errors import (
    ApiError,
    BadRequestError,
    ConflictError,
    ForbiddenError,
    NotFoundError,
    PayloadTooLargeError,
    UnauthorizedError,
    ValidationFailedError,
    api_error,
)
from neeko.models import (
    ClaimEnvelope,
    DeliveryEnvelope,
    DeliveryListEnvelope,
    DeliveryStatus,
    ErrorEnvelope,
    Event,
    JobEnvelope,
    JobStatus,
    LeaseEnvelope,
    ScheduleEnvelope,
    ScheduleListEnvelope,
    StatsEnvelope,
    SubscriptionEnvelope,
    SubscriptionListEnvelope,
)

from .support import FIXTURES, fixture

#: fixture → the model that must parse it
SUCCESSES: dict[str, type[BaseModel]] = {
    "enqueue_created": JobEnvelope,
    "enqueue_deduplicated": JobEnvelope,
    "job_detail": JobEnvelope,
    "ack": JobEnvelope,
    "fail_requeued": JobEnvelope,
    "fail_dead": JobEnvelope,
    "cancel": JobEnvelope,
    "claim": ClaimEnvelope,
    "heartbeat": LeaseEnvelope,
    "stats": StatsEnvelope,
    "schedule": ScheduleEnvelope,
    "schedule_list": ScheduleListEnvelope,
    "subscription": SubscriptionEnvelope,
    "subscription_list": SubscriptionListEnvelope,
    "delivery": DeliveryEnvelope,
    "delivery_list": DeliveryListEnvelope,
    "event_job_succeeded": Event,
    "event_job_failed": Event,
    "event_job_dead": Event,
    "event_job_cancelled": Event,
}
#: fixture → (HTTP status, the exception it must become)
ERRORS: dict[str, tuple[int, type[ApiError]]] = {
    "error_bad_request": (400, BadRequestError),
    "error_unauthorized": (401, UnauthorizedError),
    "error_forbidden": (403, ForbiddenError),
    "error_not_found": (404, NotFoundError),
    "error_conflict_stale_attempt": (409, ConflictError),
    "error_conflict_illegal_transition": (409, ConflictError),
    "error_payload_too_large": (413, PayloadTooLargeError),
    "error_validation": (422, ValidationFailedError),
}
#: Shapes the SDK does not parse into a model: it has no call that returns a job
#: list, and the signature vector is checked in test_webhooks.py.
UNUSED = {"job_list", "webhook_signature"}
#: Fields a model has that the server does not send in every place the model is used.
SDK_ONLY = {"attempts", "deduplicated", "details", "next_run_at"}
#: Free-form JSON: whatever is inside is the application's, not the protocol's.
OPAQUE = {"payload", "result", "last_error", "error", "details"}


def unknown_to_model(sent: Any, parsed: Any, path: str = "$") -> list[str]:
    """Paths of fields the server sends that the model dropped."""
    if isinstance(sent, dict) and isinstance(parsed, dict):
        missing = [f"{path}.{key}" for key in sent if key not in parsed]
        for key, value in sent.items():
            if key in parsed and key not in OPAQUE:
                missing += unknown_to_model(value, parsed[key], f"{path}.{key}")
        return missing
    if isinstance(sent, list) and isinstance(parsed, list):
        return [
            problem
            for i, (a, b) in enumerate(zip(sent, parsed, strict=True))
            for problem in unknown_to_model(a, b, f"{path}[{i}]")
        ]
    return []


def test_every_fixture_is_covered() -> None:
    on_disk = {path.stem for path in FIXTURES.glob("*.json")}
    assert on_disk == set(SUCCESSES) | set(ERRORS) | UNUSED


@pytest.mark.parametrize("name", sorted(SUCCESSES))
def test_success_shapes_parse_completely(name: str) -> None:
    sent = fixture(name)
    parsed = SUCCESSES[name].model_validate(sent).model_dump(mode="json")
    assert unknown_to_model(sent, parsed) == []
    extra = {key for key in _keys(parsed) - _keys(sent)}
    assert extra <= SDK_ONLY, f"the model expects fields the server does not send: {extra}"


@pytest.mark.parametrize("name", sorted(ERRORS))
def test_error_shapes_become_typed_exceptions(name: str) -> None:
    status, expected = ERRORS[name]
    sent = fixture(name)
    body = ErrorEnvelope.model_validate(sent).error
    error = api_error(status, body.type, body.message, body.details)
    assert type(error) is expected
    assert error.type == sent["error"]["type"]
    assert error.status == status
    assert str(error) == sent["error"]["message"]
    assert error.details == sent["error"].get("details", {})


def test_values_survive_parsing() -> None:
    created = JobEnvelope.model_validate(fixture("enqueue_created")).unwrap()
    assert (created.status, created.attempt, created.deduplicated) == (JobStatus.QUEUED, 0, False)
    assert created.payload == {"to": "ada@example.com"}
    assert (created.backoff.base_seconds, created.backoff.cap_seconds) == (10, 10)
    assert created.created_at.isoformat() == "2026-01-01T00:00:00+00:00"
    assert created.attempts is None

    assert JobEnvelope.model_validate(fixture("enqueue_deduplicated")).unwrap().deduplicated

    detail = JobEnvelope.model_validate(fixture("job_detail")).unwrap()
    assert detail.status is JobStatus.SUCCEEDED and detail.status.is_terminal
    assert detail.result == {"message_id": "m-1"}
    assert detail.attempts is not None
    assert [(a.attempt, a.outcome) for a in detail.attempts] == [(1, "failed"), (2, "succeeded")]
    assert detail.attempts[0].error is not None
    assert detail.attempts[0].error["type"] == "SMTPError"

    claimed = ClaimEnvelope.model_validate(fixture("claim")).jobs[0]
    assert (claimed.attempt, claimed.job.attempt) == (1, 1)
    assert claimed.lease_expires_at == claimed.job.lease_expires_at

    stats = StatsEnvelope.model_validate(fixture("stats")).stats
    assert [(s.queue, s.queued, s.dead, s.oldest_queued_age_seconds) for s in stats] == [
        ("default", 0, 1, None),
        ("media", 1, 0, 3.0),
    ]


def _keys(value: Any) -> set[str]:
    if isinstance(value, dict):
        found = set(value)
        for key, inner in value.items():
            if key not in OPAQUE:
                found |= _keys(inner)
        return found
    if isinstance(value, list):
        return set().union(*(_keys(item) for item in value)) if value else set()
    return set()


def test_schedule_and_listener_values_survive_parsing() -> None:
    schedule = ScheduleEnvelope.model_validate(fixture("schedule")).schedule
    assert (schedule.name, schedule.cron, schedule.timezone) == (
        "nightly-report",
        "0 3 * * *",
        "Europe/Berlin",
    )
    assert schedule.enabled and not schedule.skip_missed and schedule.last_enqueued_at is None
    assert (schedule.job.name, schedule.job.queue, schedule.job.key) == (
        "build_report",
        "reports",
        None,
    )
    assert len(schedule.next_fire_times) == 5
    assert schedule.next_fire_times[0] == schedule.next_run_at
    assert len(ScheduleListEnvelope.model_validate(fixture("schedule_list")).schedules) == 1

    subscription = SubscriptionEnvelope.model_validate(fixture("subscription")).subscription
    assert subscription.events == ("job.cancelled", "job.dead", "job.failed", "job.succeeded")
    assert subscription.names == ("send_email",)
    assert (subscription.timeout_seconds, subscription.max_attempts) == (10, 8)
    assert "secret" not in fixture("subscription")["subscription"]

    deliveries = DeliveryListEnvelope.model_validate(fixture("delivery_list")).deliveries
    assert [d.event for d in deliveries] == ["job.cancelled", "job.succeeded"], "newest first"
    assert all(d.status is DeliveryStatus.DELIVERED and d.attempt == 1 for d in deliveries)
    assert deliveries[0].last_response == {"status": 200, "body": "receiver says 200"}
    # a delivery's payload is the event a receiver gets
    event = Event.model_validate(deliveries[1].payload)
    assert (event.id, event.type) == (deliveries[1].event_id, "job.succeeded")
    assert event.job.id == deliveries[1].job_id

    redelivered = DeliveryEnvelope.model_validate(fixture("delivery")).delivery
    assert (redelivered.status, redelivered.attempt) == (DeliveryStatus.PENDING, 0)

    failed = Event.model_validate(fixture("event_job_failed"))
    assert failed.retry.will_retry and failed.retry.next_run_at is not None
    assert (failed.job.status, failed.job.attempt) == (JobStatus.QUEUED, 1)
    assert failed.job.last_error == {"type": "SMTPError", "message": "connection refused"}
