"""The one place the SDK touches HTTP: a pooled connection to the server, the retry
rule, and the translation of responses into models and typed errors."""

from __future__ import annotations

import asyncio
import random
from typing import Any

import httpx
from pydantic import BaseModel
from pydantic import ValidationError as PydanticValidationError

from neeko.errors import NeekoError, ProtocolError, TransportError, api_error
from neeko.models import ErrorEnvelope

DEFAULT_TIMEOUT = 10.0
#: Pause before the single retry; the actual pause is 50 to 100 % of this.
RETRY_BACKOFF = 0.2


class Http:
    """A keep-alive connection pool to one server, with bearer authentication."""

    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        transport: httpx.AsyncBaseTransport | None = None,
        retry_backoff: float = RETRY_BACKOFF,
    ) -> None:
        self._client = httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            timeout=timeout,
            transport=transport,
        )
        self._retry_backoff = retry_backoff

    async def aclose(self) -> None:
        await self._client.aclose()

    async def call[M: BaseModel](
        self,
        method: str,
        path: str,
        model: type[M],
        *,
        json: dict[str, Any] | None = None,
        params: dict[str, str | int] | None = None,
        repeatable: bool,
        timeout: float | None = None,
    ) -> M | None:
        """Send one request and parse the answer into ``model`` (``None`` for 204).

        ``repeatable`` says whether sending the request twice is harmless. Only then
        is it retried — once, after a short pause — on a connection error, a timeout
        or a 5xx answer.
        """
        attempts = 2 if repeatable else 1
        for attempt in range(1, attempts + 1):
            last = attempt == attempts
            try:
                response = await self._client.request(
                    method,
                    path,
                    json=json,
                    params=params,
                    timeout=httpx.USE_CLIENT_DEFAULT if timeout is None else timeout,
                )
            except httpx.HTTPError as error:
                if last:
                    # `from None`: the HTTP library's exception carries its request.
                    raise TransportError(
                        f"{method} {path}: {type(error).__name__}: {error}"
                    ) from None
            else:
                if response.status_code < 500 or last:
                    return self._parse(response, model, method, path)
            await asyncio.sleep(self._retry_backoff * (0.5 + random.random() / 2))
        raise AssertionError("unreachable")  # pragma: no cover

    @staticmethod
    def _parse[M: BaseModel](
        response: httpx.Response, model: type[M], method: str, path: str
    ) -> M | None:
        status = response.status_code
        try:
            if status == 204:
                return None
            if 200 <= status < 300:
                return model.model_validate_json(response.content)
            error = ErrorEnvelope.model_validate_json(response.content).error
        except PydanticValidationError as invalid:
            if status >= 500:
                message = f"HTTP {status} from {method} {path}"
                raise api_error(status, "internal", message, {}) from None
            raise ProtocolError(
                f"{method} {path}: HTTP {status} with an unexpected body ({invalid.error_count()} "
                "problems); is this a neeko server of a compatible version?"
            ) from None
        raise api_error(status, error.type, error.message, error.details)


__all__ = ["DEFAULT_TIMEOUT", "Http", "NeekoError"]
