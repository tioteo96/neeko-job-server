"""Exceptions raised by the SDK.

Every failure of a call to the server is a :class:`NeekoError`. The underlying HTTP
library never shows through: no exception carries a response or request object.
"""

from __future__ import annotations

from typing import Any


class NeekoError(Exception):
    """Base class of everything the SDK raises for a failed call."""


class TransportError(NeekoError):
    """The server could not be reached, or did not answer in time.

    Whether the request took effect is unknown. The SDK has already retried once if
    the call was safe to repeat.
    """


class ProtocolError(NeekoError):
    """The server answered with something that is not the documented protocol."""


class ApiError(NeekoError):
    """The server refused the request. Subclasses mirror the server's error types."""

    #: The server's ``error.type`` this class stands for.
    type: str = "unknown"

    def __init__(self, status: int, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.message = message
        self.details: dict[str, Any] = details or {}


class BadRequestError(ApiError):
    """400 — malformed request (a bug in the caller or the SDK)."""

    type = "bad_request"


class UnauthorizedError(ApiError):
    """401 — missing or unknown token."""

    type = "unauthorized"


class ForbiddenError(ApiError):
    """403 — the token's role may not do this."""

    type = "forbidden"


class NotFoundError(ApiError):
    """404 — no such job."""

    type = "not_found"


class ConflictError(ApiError):
    """409 — the job is not in a state that allows the request (for a worker call:
    the attempt is no longer the live one)."""

    type = "conflict"


class PayloadTooLargeError(ApiError):
    """413 — the payload or result is over the server's limit."""

    type = "payload_too_large"


class ValidationFailedError(ApiError):
    """422 — a field violates its constraints; ``details["fields"]`` lists them."""

    type = "validation"


class InternalServerError(ApiError):
    """5xx — the server failed. Whether the request took effect is unknown."""

    type = "internal"


_BY_TYPE: dict[str, type[ApiError]] = {
    cls.type: cls
    for cls in (
        BadRequestError,
        UnauthorizedError,
        ForbiddenError,
        NotFoundError,
        ConflictError,
        PayloadTooLargeError,
        ValidationFailedError,
        InternalServerError,
    )
}


def api_error(status: int, kind: str, message: str, details: dict[str, Any]) -> ApiError:
    """Build the exception for a server error response."""
    cls = _BY_TYPE.get(kind)
    if cls is None:
        cls = InternalServerError if status >= 500 else ApiError
    return cls(status, message, details)


class Discard(Exception):
    """Raise from a handler to fail the attempt **without retry**: the job goes
    straight to ``dead``. For payloads the handler can never process."""
