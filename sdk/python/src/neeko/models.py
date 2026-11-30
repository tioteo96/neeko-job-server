"""The server's response shapes as Pydantic models (``docs/SPEC.md`` §5).

Unknown fields are ignored, so a newer server that adds a field does not break an
older SDK. ``fixtures/v1/`` in the repository holds one sample of every shape; the
server's tests produce them and this package's tests parse them.
"""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class _Model(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)


class JobStatus(StrEnum):
    """Where a job is in its lifecycle."""

    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    DEAD = "dead"
    CANCELLED = "cancelled"

    @property
    def is_terminal(self) -> bool:
        """Succeeded, dead or cancelled: the job will not run again by itself."""
        return self in (JobStatus.SUCCEEDED, JobStatus.DEAD, JobStatus.CANCELLED)


class AttemptOutcome(StrEnum):
    """How one attempt ended."""

    SUCCEEDED = "succeeded"
    FAILED = "failed"
    LEASE_EXPIRED = "lease_expired"


class Backoff(_Model):
    """Per-job retry backoff: the delay ceiling starts at ``base_seconds`` and
    doubles per failed attempt up to ``cap_seconds``."""

    base_seconds: int
    cap_seconds: int


class JobAttempt(_Model):
    """One row of a job's attempt history."""

    attempt: int
    worker_id: str
    started_at: datetime
    finished_at: datetime | None
    outcome: AttemptOutcome | None
    error: dict[str, Any] | None


class Job(_Model):
    """A job as the server represents it."""

    id: UUID
    name: str
    queue: str
    key: str | None
    payload: dict[str, Any]
    priority: int
    status: JobStatus
    attempt: int
    max_attempts: int
    backoff: Backoff
    run_at: datetime
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    lease_expires_at: datetime | None
    worker_id: str | None
    last_error: dict[str, Any] | None
    result: Any | None
    #: The attempt history, oldest first. Only :meth:`Client.get_job` fills it.
    attempts: tuple[JobAttempt, ...] | None = None
    #: Set by :meth:`Client.enqueue`: ``True`` when a queued job with the same key
    #: already existed and was returned instead of a new one.
    deduplicated: bool = False


class ClaimedJob(_Model):
    """A job handed to a worker, with the attempt number every later call must carry."""

    attempt: int
    lease_expires_at: datetime
    job: Job


class QueueStats(_Model):
    """Counts for one ``(queue, name)`` pair."""

    queue: str
    name: str
    queued: int
    running: int
    dead: int
    #: How long the oldest due queued job has been claimable; ``None`` when none is due.
    oldest_queued_age_seconds: float | None


class JobTemplate(_Model):
    """The job a schedule enqueues, with every default resolved."""

    name: str
    payload: dict[str, Any]
    queue: str
    #: ``None`` means the default key ``schedule:<schedule name>``.
    key: str | None
    priority: int
    max_attempts: int
    backoff: Backoff


class Schedule(_Model):
    """A cron schedule."""

    id: UUID
    name: str
    cron: str
    timezone: str
    job: JobTemplate
    #: ``False`` while paused.
    enabled: bool
    skip_missed: bool
    last_enqueued_at: datetime | None
    #: The fire time the scheduler is waiting for.
    next_run_at: datetime
    created_at: datetime
    updated_at: datetime
    #: What the expression yields next, to check that it means what was intended.
    next_fire_times: tuple[datetime, ...]


class Subscription(_Model):
    """A webhook subscription. The secret is never returned."""

    id: UUID
    events: tuple[str, ...]
    #: Only jobs with these names; ``None`` means all.
    names: tuple[str, ...] | None
    url: str
    #: ``False`` while paused: nothing is sent, and new events are not recorded.
    enabled: bool
    timeout_seconds: int
    max_attempts: int
    created_at: datetime
    updated_at: datetime


class DeliveryStatus(StrEnum):
    """Where a webhook delivery stands."""

    PENDING = "pending"
    DELIVERED = "delivered"
    FAILED = "failed"
    DEAD = "dead"


class Delivery(_Model):
    """One event addressed to one subscription."""

    id: UUID
    subscription_id: UUID
    event_id: UUID
    event: str
    job_id: UUID
    #: The request body: the event.
    payload: dict[str, Any]
    attempt: int
    status: DeliveryStatus
    next_attempt_at: datetime
    #: What the last attempt got back: ``{status, body}`` or ``{error}``.
    last_response: dict[str, Any] | None
    created_at: datetime
    updated_at: datetime


class EventJob(_Model):
    """The job an event is about, as it was right after the transition."""

    id: UUID
    name: str
    queue: str
    key: str | None
    payload: dict[str, Any]
    attempt: int
    max_attempts: int
    status: JobStatus
    started_at: datetime | None
    finished_at: datetime | None
    last_error: dict[str, Any] | None
    result: Any | None
    worker_id: str | None


class EventRetry(_Model):
    """Whether the server will run the job again."""

    will_retry: bool
    #: When, for ``job.failed``.
    next_run_at: datetime | None = None


class Event(_Model):
    """A job event, the body of a webhook (see :mod:`neeko.webhooks`)."""

    #: The event's id. Deduplicate on it: deliveries are at-least-once.
    id: UUID
    #: ``job.succeeded``, ``job.failed`` (a retry is scheduled), ``job.dead`` or
    #: ``job.cancelled``.
    type: str
    occurred_at: datetime
    job: EventJob
    retry: EventRetry


# --- response envelopes (internal) -------------------------------------------------


class JobEnvelope(_Model):
    job: Job
    deduplicated: bool = False

    def unwrap(self) -> Job:
        if self.deduplicated:
            return self.job.model_copy(update={"deduplicated": True})
        return self.job


class ClaimEnvelope(_Model):
    jobs: tuple[ClaimedJob, ...]


class LeaseEnvelope(_Model):
    lease_expires_at: datetime


class StatsEnvelope(_Model):
    stats: tuple[QueueStats, ...]


class ErrorBody(_Model):
    type: str
    message: str
    details: dict[str, Any] = {}


class ErrorEnvelope(_Model):
    error: ErrorBody


class ScheduleEnvelope(_Model):
    schedule: Schedule


class ScheduleListEnvelope(_Model):
    schedules: tuple[Schedule, ...]


class SubscriptionEnvelope(_Model):
    subscription: Subscription


class SubscriptionListEnvelope(_Model):
    subscriptions: tuple[Subscription, ...]


class DeliveryEnvelope(_Model):
    delivery: Delivery


class DeliveryListEnvelope(_Model):
    deliveries: tuple[Delivery, ...]
