"""The receiver helper: signature, timestamp tolerance, and the event it returns."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from neeko import Event, JobStatus, NeekoError, webhooks
from neeko.webhooks import (
    InvalidSignatureError,
    MalformedWebhookError,
    TimestampOutOfToleranceError,
    WebhookVerificationError,
)

from .support import fixture

VECTOR = fixture("webhook_signature")
SECRET: str = VECTOR["secret"]
TIMESTAMP: int = VECTOR["timestamp"]
BODY: str = VECTOR["body"]


def headers(signature: str = VECTOR["signature"], timestamp: object = TIMESTAMP) -> dict[str, str]:
    return {
        "Content-Type": "application/json",
        "X-Neeko-Event": "job.succeeded",
        "X-Neeko-Delivery": "0195c6e0-0000-7000-8000-000000000003",
        "X-Neeko-Timestamp": str(timestamp),
        "X-Neeko-Signature": signature,
    }


def test_the_fixed_test_vector() -> None:
    """The same vector the server's tests sign: both sides agree on the algorithm."""
    assert webhooks.sign(SECRET, TIMESTAMP, BODY) == VECTOR["signature"]
    assert webhooks.sign(SECRET.encode(), TIMESTAMP, BODY.encode()) == VECTOR["signature"]
    event = webhooks.verify(headers(), BODY, SECRET, now=TIMESTAMP)
    assert isinstance(event, Event)
    assert (event.type, event.job.name, event.job.status) == (
        "job.succeeded",
        "send_email",
        JobStatus.SUCCEEDED,
    )
    assert event.occurred_at == datetime(2026, 1, 1, tzinfo=UTC)
    assert event.job.result == {"message_id": "m-1"}
    assert (event.retry.will_retry, event.retry.next_run_at) == (False, None)


def test_headers_are_matched_case_insensitively_and_bodies_may_be_bytes() -> None:
    lowered = {name.lower(): value for name, value in headers().items()}
    shouting = {name.upper(): value for name, value in headers().items()}
    for variant in (lowered, shouting):
        assert webhooks.verify(variant, BODY.encode(), SECRET.encode(), now=TIMESTAMP).id


@pytest.mark.parametrize("name", ["succeeded", "failed", "dead", "cancelled"])
def test_round_trip_of_every_event_the_server_sends(name: str) -> None:
    """Sign a real event body the way the server does and verify it."""
    sent = fixture(f"event_job_{name}")
    body = json.dumps(sent, separators=(",", ":"))
    signature = webhooks.sign("another-secret-0123", 1_800_000_000, body)
    event = webhooks.verify(
        headers(signature, 1_800_000_000), body, "another-secret-0123", now=1_800_000_100
    )
    assert event.type == f"job.{name}"
    assert str(event.id) == sent["id"]
    assert event.retry.will_retry is (name == "failed")
    assert (event.retry.next_run_at is not None) is (name == "failed")
    assert event.job.payload == {"to": "ada@example.com"}


@pytest.mark.parametrize(
    "tamper",
    [
        lambda h, b: (h, b.replace("ada@", "eve@")),
        lambda h, b: (h, b + " "),
        lambda h, b: ({**h, "X-Neeko-Timestamp": str(TIMESTAMP + 1)}, b),
        lambda h, b: ({**h, "X-Neeko-Signature": h["X-Neeko-Signature"][:-1] + "0"}, b),
        lambda h, b: ({**h, "X-Neeko-Signature": h["X-Neeko-Signature"][3:]}, b),
        lambda h, b: ({**h, "X-Neeko-Signature": "v2=" + h["X-Neeko-Signature"][3:]}, b),
        lambda h, b: ({**h, "X-Neeko-Signature": ""}, b),
    ],
    ids=["body", "whitespace", "timestamp", "signature", "no-scheme", "other-scheme", "empty"],
)
def test_anything_altered_fails_the_signature(tamper: Any) -> None:
    altered_headers, altered_body = tamper(headers(), BODY)
    with pytest.raises(InvalidSignatureError):
        webhooks.verify(altered_headers, altered_body, SECRET, now=TIMESTAMP)


def test_the_wrong_secret_fails() -> None:
    with pytest.raises(InvalidSignatureError):
        webhooks.verify(headers(), BODY, "not the secret", now=TIMESTAMP)


def test_timestamp_tolerance() -> None:
    for skew in (0, 300, -300):
        webhooks.verify(headers(), BODY, SECRET, now=TIMESTAMP + skew)
    for skew in (301, -301, 86_400):
        with pytest.raises(TimestampOutOfToleranceError):
            webhooks.verify(headers(), BODY, SECRET, now=TIMESTAMP + skew)
    webhooks.verify(headers(), BODY, SECRET, tolerance_seconds=86_400, now=TIMESTAMP + 86_400)
    with pytest.raises(TimestampOutOfToleranceError):
        webhooks.verify(headers(), BODY, SECRET, tolerance_seconds=10, now=TIMESTAMP + 11)
    # without `now`, the real clock: a vector from 2026-01-01 is long out of tolerance
    with pytest.raises(TimestampOutOfToleranceError):
        webhooks.verify(headers(), BODY, SECRET)


def test_a_replayed_request_with_a_fresh_timestamp_header_fails_the_signature() -> None:
    """The timestamp is signed, so an attacker cannot refresh an old request."""
    with pytest.raises(InvalidSignatureError):
        webhooks.verify(headers(timestamp=TIMESTAMP + 9_999), BODY, SECRET, now=TIMESTAMP + 9_999)


def test_missing_or_unreadable_headers() -> None:
    for missing in ("X-Neeko-Signature", "X-Neeko-Timestamp"):
        incomplete = {k: v for k, v in headers().items() if k != missing}
        with pytest.raises(MalformedWebhookError, match="missing"):
            webhooks.verify(incomplete, BODY, SECRET, now=TIMESTAMP)
    with pytest.raises(MalformedWebhookError, match="Unix timestamp"):
        webhooks.verify(headers(timestamp="yesterday"), BODY, SECRET, now=TIMESTAMP)


def test_a_correctly_signed_body_that_is_not_an_event() -> None:
    body = '{"hello": "world"}'
    signed = headers(webhooks.sign(SECRET, TIMESTAMP, body))
    with pytest.raises(MalformedWebhookError, match="not a neeko event"):
        webhooks.verify(signed, body, SECRET, now=TIMESTAMP)


def test_errors_are_typed() -> None:
    for error in (InvalidSignatureError, TimestampOutOfToleranceError, MalformedWebhookError):
        assert issubclass(error, WebhookVerificationError)
    assert issubclass(WebhookVerificationError, NeekoError)
