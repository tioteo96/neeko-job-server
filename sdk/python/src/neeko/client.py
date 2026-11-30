"""The producer side: enqueue jobs and look at them."""

from __future__ import annotations

import asyncio
from collections.abc import Coroutine, Sequence
from datetime import datetime
from types import TracebackType
from typing import Any, Self
from uuid import UUID

import httpx

from neeko._http import DEFAULT_TIMEOUT, Http
from neeko.errors import ConflictError, ProtocolError
from neeko.models import (
    Backoff,
    Delivery,
    DeliveryEnvelope,
    DeliveryListEnvelope,
    DeliveryStatus,
    Job,
    JobEnvelope,
    JobStatus,
    QueueStats,
    Schedule,
    ScheduleEnvelope,
    ScheduleListEnvelope,
    StatsEnvelope,
    Subscription,
    SubscriptionEnvelope,
    SubscriptionListEnvelope,
)


class Client:
    """Asynchronous client for producers.

    One instance holds one keep-alive connection pool; create it once and share it.
    Use it as an async context manager, or call :meth:`aclose` when done::

        async with Client(base_url="http://localhost:8080", token="…") as client:
            job = await client.enqueue("send_email", payload={"to": "ada@example.com"})

    **Retries.** A call that is safe to repeat is retried once, after a short pause,
    on a connection error, a timeout or a 5xx answer: every read, ``cancel``,
    ``enqueue`` *with a key*, the ``pause_*`` and ``resume_*`` calls and
    ``run_schedule_now``. ``enqueue`` without a key, ``retry``, the ``create_*`` and
    ``delete_*`` calls and ``redeliver`` are never repeated; see those methods.
    """

    def __init__(
        self,
        *,
        base_url: str,
        token: str,
        timeout: float = DEFAULT_TIMEOUT,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._http = Http(base_url, token, timeout=timeout, transport=transport)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Close the connection pool."""
        await self._http.aclose()

    def sync(self) -> SyncClient:
        """A blocking facade over this client, for scripts and synchronous code."""
        return SyncClient(self)

    async def enqueue(
        self,
        name: str,
        *,
        payload: dict[str, Any] | None = None,
        key: str | None = None,
        queue: str = "default",
        priority: int = 0,
        run_at: datetime | None = None,
        max_attempts: int | None = None,
        backoff: Backoff | None = None,
    ) -> Job:
        """Enqueue a job. Returns it; ``job.deduplicated`` tells whether a queued job
        with the same ``key`` already existed and was returned instead.

        **With a key** the call is safe to repeat — the server keeps at most one
        queued job per key — so it is retried once on a connection error, a timeout
        or a 5xx. If the first try did reach the server, the retry returns that same
        job with ``deduplicated=True``.

        **Without a key** it is never retried: a repeat could create a second job.
        A timeout then raises :class:`~neeko.TransportError` and the job may or may
        not exist. Give the job a key if that ambiguity matters.

        ``run_at`` must be timezone-aware.
        """
        if run_at is not None and run_at.tzinfo is None:
            raise ValueError("run_at must be timezone-aware")
        body: dict[str, Any] = {"name": name, "queue": queue, "priority": priority}
        if payload is not None:
            body["payload"] = payload
        if key is not None:
            body["key"] = key
        if run_at is not None:
            body["run_at"] = run_at.isoformat()
        if max_attempts is not None:
            body["max_attempts"] = max_attempts
        if backoff is not None:
            body["backoff"] = backoff.model_dump()
        envelope = await self._http.call(
            "POST", "/v1/jobs", JobEnvelope, json=body, repeatable=key is not None
        )
        return _required(envelope).unwrap()

    async def get_job(self, job_id: UUID | str) -> Job:
        """Fetch a job with its attempt history (``job.attempts``)."""
        envelope = await self._http.call("GET", f"/v1/jobs/{job_id}", JobEnvelope, repeatable=True)
        return _required(envelope).unwrap()

    async def cancel(self, job_id: UUID | str) -> Job:
        """Cancel a queued job. Idempotent: a job that is already cancelled is
        returned as it is. Raises :class:`~neeko.ConflictError` if the job is running
        or has finished some other way."""
        try:
            envelope = await self._http.call(
                "POST", f"/v1/jobs/{job_id}/cancel", JobEnvelope, repeatable=True
            )
        except ConflictError as conflict:
            # Already cancelled — by an earlier call, or by this one when its first
            # try was recorded and only the answer was lost.
            if conflict.details.get("status") == JobStatus.CANCELLED:
                return await self.get_job(job_id)
            raise
        return _required(envelope).unwrap()

    async def retry(self, job_id: UUID | str) -> Job:
        """Re-queue a dead job (needs an admin token). Never repeated automatically:
        a second re-queue could run the job once more than intended."""
        envelope = await self._http.call(
            "POST", f"/v1/jobs/{job_id}/retry", JobEnvelope, repeatable=False
        )
        return _required(envelope).unwrap()

    async def stats(self) -> list[QueueStats]:
        """Counts per queue and job name (needs an admin token)."""
        envelope = await self._http.call("GET", "/v1/stats", StatsEnvelope, repeatable=True)
        return list(_required(envelope).stats)

    # ------------------------------------------------------------------ schedules

    async def create_schedule(
        self,
        name: str,
        *,
        cron: str,
        job_name: str,
        timezone: str = "UTC",
        payload: dict[str, Any] | None = None,
        queue: str = "default",
        key: str | None = None,
        priority: int = 0,
        max_attempts: int | None = None,
        backoff: Backoff | None = None,
        skip_missed: bool = False,
    ) -> Schedule:
        """Create a cron schedule that enqueues the job ``job_name`` (admin token).

        ``cron`` is a five-field expression or ``@hourly`` / ``@daily`` / ``@weekly``,
        evaluated on the wall clock of ``timezone`` (an IANA name). Check
        ``schedule.next_fire_times`` to see that it means what you intended.

        Without a ``key`` the jobs get ``schedule:<name>``, so a run that is still
        queued absorbs the next tick instead of piling up. After downtime the server
        catches up with **one** run, however many fire times passed; with
        ``skip_missed`` it catches up with none.

        Not repeated automatically: names are unique, so a repeat of a call that did
        land would be a :class:`~neeko.ConflictError`.
        """
        job: dict[str, Any] = {"name": job_name, "queue": queue, "priority": priority}
        if payload is not None:
            job["payload"] = payload
        if key is not None:
            job["key"] = key
        if max_attempts is not None:
            job["max_attempts"] = max_attempts
        if backoff is not None:
            job["backoff"] = backoff.model_dump()
        body = {
            "name": name,
            "cron": cron,
            "timezone": timezone,
            "skip_missed": skip_missed,
            "job": job,
        }
        envelope = await self._http.call(
            "POST", "/v1/schedules", ScheduleEnvelope, json=body, repeatable=False
        )
        return _required(envelope).schedule

    async def list_schedules(self) -> list[Schedule]:
        """Every schedule, by name (admin token)."""
        envelope = await self._http.call(
            "GET", "/v1/schedules", ScheduleListEnvelope, repeatable=True
        )
        return list(_required(envelope).schedules)

    async def get_schedule(self, schedule_id: UUID | str) -> Schedule:
        """One schedule (admin token)."""
        envelope = await self._http.call(
            "GET", f"/v1/schedules/{schedule_id}", ScheduleEnvelope, repeatable=True
        )
        return _required(envelope).schedule

    async def delete_schedule(self, schedule_id: UUID | str) -> None:
        """Delete a schedule (admin token). Jobs it already enqueued are untouched."""
        await self._http.call(
            "DELETE", f"/v1/schedules/{schedule_id}", ScheduleEnvelope, repeatable=False
        )

    async def pause_schedule(self, schedule_id: UUID | str) -> Schedule:
        """Stop a schedule from firing until it is resumed (admin token)."""
        envelope = await self._http.call(
            "POST", f"/v1/schedules/{schedule_id}/pause", ScheduleEnvelope, repeatable=True
        )
        return _required(envelope).schedule

    async def resume_schedule(self, schedule_id: UUID | str) -> Schedule:
        """Resume a paused schedule from its next fire time; nothing is caught up for
        the time it was paused (admin token)."""
        envelope = await self._http.call(
            "POST", f"/v1/schedules/{schedule_id}/resume", ScheduleEnvelope, repeatable=True
        )
        return _required(envelope).schedule

    async def run_schedule_now(self, schedule_id: UUID | str) -> Job:
        """Enqueue the schedule's job now, without moving its cadence (admin token).
        ``job.deduplicated`` is ``True`` when a run was already queued. Safe to
        repeat, like any keyed enqueue."""
        envelope = await self._http.call(
            "POST", f"/v1/schedules/{schedule_id}/run-now", JobEnvelope, repeatable=True
        )
        return _required(envelope).unwrap()

    # ------------------------------------------------------------------ listeners

    async def create_subscription(
        self,
        *,
        url: str,
        secret: str,
        events: Sequence[str],
        names: Sequence[str] | None = None,
        enabled: bool = True,
        timeout_seconds: int | None = None,
        max_attempts: int | None = None,
    ) -> Subscription:
        """Subscribe ``url`` to job events (admin token).

        ``events``: any of ``job.succeeded``, ``job.failed``, ``job.dead``,
        ``job.cancelled``. ``names`` limits it to jobs with those names. ``secret``
        (16 to 256 bytes) signs every delivery; the receiver checks it with
        :func:`neeko.webhooks.verify`. The server never returns the secret again, so
        keep it.
        """
        body: dict[str, Any] = {
            "url": url,
            "secret": secret,
            "events": list(events),
            "enabled": enabled,
        }
        if names is not None:
            body["names"] = list(names)
        if timeout_seconds is not None:
            body["timeout_seconds"] = timeout_seconds
        if max_attempts is not None:
            body["max_attempts"] = max_attempts
        envelope = await self._http.call(
            "POST", "/v1/subscriptions", SubscriptionEnvelope, json=body, repeatable=False
        )
        return _required(envelope).subscription

    async def list_subscriptions(self) -> list[Subscription]:
        """Every subscription, oldest first (admin token)."""
        envelope = await self._http.call(
            "GET", "/v1/subscriptions", SubscriptionListEnvelope, repeatable=True
        )
        return list(_required(envelope).subscriptions)

    async def get_subscription(self, subscription_id: UUID | str) -> Subscription:
        """One subscription (admin token)."""
        envelope = await self._http.call(
            "GET", f"/v1/subscriptions/{subscription_id}", SubscriptionEnvelope, repeatable=True
        )
        return _required(envelope).subscription

    async def pause_subscription(self, subscription_id: UUID | str) -> Subscription:
        """Stop sending to a subscription (admin token). Events that happen while it
        is paused are **not** kept for it: they are never delivered. Deliveries that
        were already waiting stay, and go out when it is resumed."""
        envelope = await self._http.call(
            "POST",
            f"/v1/subscriptions/{subscription_id}/pause",
            SubscriptionEnvelope,
            repeatable=True,
        )
        return _required(envelope).subscription

    async def resume_subscription(self, subscription_id: UUID | str) -> Subscription:
        """Send to a paused subscription again, from now on (admin token)."""
        envelope = await self._http.call(
            "POST",
            f"/v1/subscriptions/{subscription_id}/resume",
            SubscriptionEnvelope,
            repeatable=True,
        )
        return _required(envelope).subscription

    async def delete_subscription(self, subscription_id: UUID | str) -> None:
        """Delete a subscription and its deliveries (admin token)."""
        await self._http.call(
            "DELETE",
            f"/v1/subscriptions/{subscription_id}",
            SubscriptionEnvelope,
            repeatable=False,
        )

    async def list_deliveries(
        self,
        subscription_id: UUID | str,
        *,
        status: DeliveryStatus | str | None = None,
        limit: int = 100,
    ) -> list[Delivery]:
        """A subscription's deliveries, newest first (admin token). ``status="dead"``
        shows what the receiver never accepted, with its last response."""
        params: dict[str, str | int] = {"limit": limit}
        if status is not None:
            params["status"] = str(status)
        envelope = await self._http.call(
            "GET",
            f"/v1/subscriptions/{subscription_id}/deliveries",
            DeliveryListEnvelope,
            params=params,
            repeatable=True,
        )
        return list(_required(envelope).deliveries)

    async def redeliver(self, delivery_id: UUID | str) -> Delivery:
        """Send a delivery again from scratch (admin token): the same event id and
        delivery id, a fresh set of attempts."""
        envelope = await self._http.call(
            "POST", f"/v1/deliveries/{delivery_id}/redeliver", DeliveryEnvelope, repeatable=False
        )
        return _required(envelope).delivery


class SyncClient:
    """Blocking twin of :class:`Client`, from :meth:`Client.sync`.

    It drives the asynchronous client on a private event loop — one implementation,
    two faces — so it must not be used from inside a running event loop (use
    :class:`Client` there). Close it, or use it as a context manager::

        with Client(base_url=…, token=…).sync() as client:
            client.enqueue("send_email", payload={"to": "ada@example.com"})
    """

    def __init__(self, client: Client) -> None:
        self._client = client
        self._runner = asyncio.Runner()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def _run[T](self, call: Coroutine[Any, Any, T]) -> T:
        try:
            return self._runner.run(call)
        except RuntimeError:
            call.close()  # e.g. called from inside a running event loop
            raise

    def close(self) -> None:
        """Close the connection pool and the private event loop."""
        try:
            self._runner.run(self._client.aclose())
        finally:
            self._runner.close()

    def enqueue(
        self,
        name: str,
        *,
        payload: dict[str, Any] | None = None,
        key: str | None = None,
        queue: str = "default",
        priority: int = 0,
        run_at: datetime | None = None,
        max_attempts: int | None = None,
        backoff: Backoff | None = None,
    ) -> Job:
        """See :meth:`Client.enqueue`."""
        return self._run(
            self._client.enqueue(
                name,
                payload=payload,
                key=key,
                queue=queue,
                priority=priority,
                run_at=run_at,
                max_attempts=max_attempts,
                backoff=backoff,
            )
        )

    def get_job(self, job_id: UUID | str) -> Job:
        """See :meth:`Client.get_job`."""
        return self._run(self._client.get_job(job_id))

    def cancel(self, job_id: UUID | str) -> Job:
        """See :meth:`Client.cancel`."""
        return self._run(self._client.cancel(job_id))

    def retry(self, job_id: UUID | str) -> Job:
        """See :meth:`Client.retry`."""
        return self._run(self._client.retry(job_id))

    def stats(self) -> list[QueueStats]:
        """See :meth:`Client.stats`."""
        return self._run(self._client.stats())

    def create_schedule(
        self,
        name: str,
        *,
        cron: str,
        job_name: str,
        timezone: str = "UTC",
        payload: dict[str, Any] | None = None,
        queue: str = "default",
        key: str | None = None,
        priority: int = 0,
        max_attempts: int | None = None,
        backoff: Backoff | None = None,
        skip_missed: bool = False,
    ) -> Schedule:
        """See :meth:`Client.create_schedule`."""
        return self._run(
            self._client.create_schedule(
                name,
                cron=cron,
                job_name=job_name,
                timezone=timezone,
                payload=payload,
                queue=queue,
                key=key,
                priority=priority,
                max_attempts=max_attempts,
                backoff=backoff,
                skip_missed=skip_missed,
            )
        )

    def list_schedules(self) -> list[Schedule]:
        """See :meth:`Client.list_schedules`."""
        return self._run(self._client.list_schedules())

    def get_schedule(self, schedule_id: UUID | str) -> Schedule:
        """See :meth:`Client.get_schedule`."""
        return self._run(self._client.get_schedule(schedule_id))

    def delete_schedule(self, schedule_id: UUID | str) -> None:
        """See :meth:`Client.delete_schedule`."""
        self._run(self._client.delete_schedule(schedule_id))

    def pause_schedule(self, schedule_id: UUID | str) -> Schedule:
        """See :meth:`Client.pause_schedule`."""
        return self._run(self._client.pause_schedule(schedule_id))

    def resume_schedule(self, schedule_id: UUID | str) -> Schedule:
        """See :meth:`Client.resume_schedule`."""
        return self._run(self._client.resume_schedule(schedule_id))

    def run_schedule_now(self, schedule_id: UUID | str) -> Job:
        """See :meth:`Client.run_schedule_now`."""
        return self._run(self._client.run_schedule_now(schedule_id))

    def create_subscription(
        self,
        *,
        url: str,
        secret: str,
        events: Sequence[str],
        names: Sequence[str] | None = None,
        enabled: bool = True,
        timeout_seconds: int | None = None,
        max_attempts: int | None = None,
    ) -> Subscription:
        """See :meth:`Client.create_subscription`."""
        return self._run(
            self._client.create_subscription(
                url=url,
                secret=secret,
                events=events,
                names=names,
                enabled=enabled,
                timeout_seconds=timeout_seconds,
                max_attempts=max_attempts,
            )
        )

    def list_subscriptions(self) -> list[Subscription]:
        """See :meth:`Client.list_subscriptions`."""
        return self._run(self._client.list_subscriptions())

    def get_subscription(self, subscription_id: UUID | str) -> Subscription:
        """See :meth:`Client.get_subscription`."""
        return self._run(self._client.get_subscription(subscription_id))

    def pause_subscription(self, subscription_id: UUID | str) -> Subscription:
        """See :meth:`Client.pause_subscription`."""
        return self._run(self._client.pause_subscription(subscription_id))

    def resume_subscription(self, subscription_id: UUID | str) -> Subscription:
        """See :meth:`Client.resume_subscription`."""
        return self._run(self._client.resume_subscription(subscription_id))

    def delete_subscription(self, subscription_id: UUID | str) -> None:
        """See :meth:`Client.delete_subscription`."""
        self._run(self._client.delete_subscription(subscription_id))

    def list_deliveries(
        self,
        subscription_id: UUID | str,
        *,
        status: DeliveryStatus | str | None = None,
        limit: int = 100,
    ) -> list[Delivery]:
        """See :meth:`Client.list_deliveries`."""
        return self._run(self._client.list_deliveries(subscription_id, status=status, limit=limit))

    def redeliver(self, delivery_id: UUID | str) -> Delivery:
        """See :meth:`Client.redeliver`."""
        return self._run(self._client.redeliver(delivery_id))


def _required[T](value: T | None) -> T:
    if value is None:
        raise ProtocolError("the server answered 204 where a body was expected")
    return value
