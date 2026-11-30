"""neeko — Python client and worker SDK for the neeko job server.

Producers use :class:`Client` (or its blocking twin from :meth:`Client.sync`) to
enqueue and inspect jobs. Consumers register handlers on a :class:`Worker` and call
:meth:`Worker.run`. Both speak only the server's HTTP/JSON protocol; the behaviour
every SDK must share is ``docs/SPEC.md`` §10 in the repository. Webhook receivers
verify incoming events with :func:`neeko.webhooks.verify`.
"""

from neeko.client import Client, SyncClient
from neeko.errors import (
    ApiError,
    BadRequestError,
    ConflictError,
    Discard,
    ForbiddenError,
    InternalServerError,
    NeekoError,
    NotFoundError,
    PayloadTooLargeError,
    ProtocolError,
    TransportError,
    UnauthorizedError,
    ValidationFailedError,
)
from neeko.models import (
    AttemptOutcome,
    Backoff,
    ClaimedJob,
    Delivery,
    DeliveryStatus,
    Event,
    EventJob,
    EventRetry,
    Job,
    JobAttempt,
    JobStatus,
    JobTemplate,
    QueueStats,
    Schedule,
    Subscription,
)
from neeko.worker import Worker

__all__ = [
    "ApiError",
    "AttemptOutcome",
    "Backoff",
    "BadRequestError",
    "ClaimedJob",
    "Client",
    "ConflictError",
    "Delivery",
    "DeliveryStatus",
    "Discard",
    "Event",
    "EventJob",
    "EventRetry",
    "ForbiddenError",
    "InternalServerError",
    "Job",
    "JobAttempt",
    "JobStatus",
    "JobTemplate",
    "NeekoError",
    "NotFoundError",
    "PayloadTooLargeError",
    "ProtocolError",
    "QueueStats",
    "Schedule",
    "Subscription",
    "SyncClient",
    "TransportError",
    "UnauthorizedError",
    "ValidationFailedError",
    "Worker",
    "__version__",
]

__version__ = "0.1.1"
