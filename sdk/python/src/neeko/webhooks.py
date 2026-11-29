"""For webhook **receivers**: check that a request really is an event from your neeko
server, and get the event out of it.

::

    from neeko import webhooks

    event = webhooks.verify(request.headers, raw_body, secret)
    if event.type == "job.succeeded":
        ...

Call :func:`verify` with the **raw request body**, exactly as received — not a
re-serialised copy of the parsed JSON, which would not match the signature.

Deliveries are at-least-once and concurrent: a receiver must tolerate the same event
arriving twice (deduplicate on ``event.id``) and events arriving out of order (compare
``event.occurred_at``, or look at ``event.job.attempt``).
"""

from __future__ import annotations

import hashlib
import hmac
import time
from collections.abc import Mapping

from pydantic import ValidationError as PydanticValidationError

from neeko.errors import NeekoError
from neeko.models import Event

HEADER_EVENT = "X-Neeko-Event"
HEADER_DELIVERY = "X-Neeko-Delivery"
HEADER_TIMESTAMP = "X-Neeko-Timestamp"
HEADER_SIGNATURE = "X-Neeko-Signature"
#: A timestamp further than this from the receiver's clock is rejected, in seconds.
DEFAULT_TOLERANCE_SECONDS = 300

_SCHEME = "v1="


class WebhookVerificationError(NeekoError):
    """The request is not an acceptable neeko webhook. Answer it with a 4xx."""


class MalformedWebhookError(WebhookVerificationError):
    """A signature header is missing or unreadable, or the signed body is not an event."""


class InvalidSignatureError(WebhookVerificationError):
    """The signature does not match: wrong secret, or the body or timestamp was altered."""


class TimestampOutOfToleranceError(WebhookVerificationError):
    """The signature is right but too old (or from the future): possibly a replay."""


def sign(secret: str | bytes, timestamp: int, body: str | bytes) -> str:
    """The ``X-Neeko-Signature`` value for ``body`` sent at ``timestamp``:
    ``"v1=" + hex(HMAC-SHA256(secret, "<timestamp>.<body>"))``."""
    message = str(timestamp).encode() + b"." + _bytes(body)
    return _SCHEME + hmac.new(_bytes(secret), message, hashlib.sha256).hexdigest()


def verify(
    headers: Mapping[str, str],
    body: str | bytes,
    secret: str | bytes,
    tolerance_seconds: int = DEFAULT_TOLERANCE_SECONDS,
    *,
    now: float | None = None,
) -> Event:
    """Verify a webhook request and return its event.

    Checks, in this order: the signature headers are present; the signature matches
    ``secret`` over the timestamp and the raw ``body`` (compared in constant time);
    the timestamp is within ``tolerance_seconds`` of ``now`` (default: the current
    time); the body is a neeko event. Header names are matched case-insensitively.

    Raises a :class:`WebhookVerificationError` subclass otherwise.
    """
    found = {name.lower(): value for name, value in headers.items()}
    signature = found.get(HEADER_SIGNATURE.lower())
    raw_timestamp = found.get(HEADER_TIMESTAMP.lower())
    if signature is None or raw_timestamp is None:
        raise MalformedWebhookError(f"missing {HEADER_SIGNATURE} or {HEADER_TIMESTAMP} header")
    try:
        timestamp = int(raw_timestamp)
    except ValueError:
        raise MalformedWebhookError(f"{HEADER_TIMESTAMP} is not a Unix timestamp") from None

    if not hmac.compare_digest(sign(secret, timestamp, body).encode(), signature.encode()):
        raise InvalidSignatureError("the signature does not match the body and timestamp")

    skew = abs((time.time() if now is None else now) - timestamp)
    if skew > tolerance_seconds:
        raise TimestampOutOfToleranceError(
            f"the timestamp is {skew:.0f} s from this clock; the tolerance is {tolerance_seconds} s"
        )
    try:
        return Event.model_validate_json(body)
    except PydanticValidationError as invalid:
        raise MalformedWebhookError(
            f"correctly signed, but not a neeko event ({invalid.error_count()} problems)"
        ) from None


def _bytes(value: str | bytes) -> bytes:
    return value.encode() if isinstance(value, str) else value
