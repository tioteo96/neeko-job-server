"""The consumer side: claim jobs, run handlers, heartbeat, report the outcome.

The behaviour here is ``docs/SPEC.md`` §10; a worker SDK in any language does the same.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import inspect
import json
import logging
import os
import signal
import socket
import time
import traceback
from collections.abc import Awaitable, Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import httpx

from neeko._http import Http
from neeko.errors import (
    BadRequestError,
    ConflictError,
    Discard,
    ForbiddenError,
    NeekoError,
    NotFoundError,
    UnauthorizedError,
    ValidationFailedError,
)
from neeko.models import ClaimedJob, ClaimEnvelope, Job, JobEnvelope, JobStatus, LeaseEnvelope

logger = logging.getLogger("neeko.worker")

#: Every log record from the worker carries exactly these attributes (``None`` when
#: one does not apply), so a JSON formatter can rely on them.
LOG_FIELDS = (
    "event",
    "worker_id",
    "queue",
    "job_id",
    "job_name",
    "attempt",
    "duration_ms",
    "error_type",
)

#: The server keeps an ack ``result`` only up to this size (16 KiB).
RESULT_LIMIT_BYTES = 16 * 1024
_TRACEBACK_LIMIT_CHARS = 16_000
_MESSAGE_LIMIT_CHARS = 2_000
#: Errors that will not get better by asking again: stop the worker.
_FATAL = (UnauthorizedError, ForbiddenError, BadRequestError, ValidationFailedError)

#: A handler: ``async def`` (runs on the event loop) or plain ``def`` (runs in a thread).
type Handler = Callable[..., object]
type SuccessHook = Callable[[Job], Awaitable[None] | None]
type FailureHook = Callable[[Job, BaseException, bool], Awaitable[None] | None]
type DeadHook = Callable[[Job, BaseException], Awaitable[None] | None]


class _WorkerShutdown(Exception):
    """Reported as the error of an attempt cut short by the end of the grace period."""


@dataclass
class _Running:
    """What the heartbeat loop tells the task that runs the handler."""

    superseded: bool = False


class _Slots:
    """The worker's free concurrency slots."""

    def __init__(self, total: int) -> None:
        self._free = total
        self._available = asyncio.Event()
        self._available.set()

    async def reserve(self, share: int) -> int:
        """Wait until a slot is free, then take ``1/share`` of the free ones (at
        least one). Returns how many were taken."""
        while self._free == 0:
            self._available.clear()
            await self._available.wait()
        taken = max(1, self._free // share)
        self._free -= taken
        return taken

    def release(self, count: int) -> None:
        if count > 0:
            self._free += count
            self._available.set()


class Worker:
    """Runs handlers for jobs claimed from one or more queues.

    ::

        worker = Worker(base_url="http://localhost:8080", token="…", queues=["default"])

        @worker.handler("send_email")
        async def send_email(*, to: str, **_: object) -> None:
            ...

        await worker.run()      # until SIGINT / SIGTERM

    **Handlers** are ``async def`` functions, or plain ``def`` functions. An async
    handler runs on the worker's event loop and must not block it: no long
    computation, no blocking I/O. A plain function runs in a thread (the worker keeps
    one per concurrency slot), so it may block — use it for CPU-heavy or blocking
    code — and heartbeats keep flowing meanwhile. A thread cannot be interrupted:
    when the server gives up on such a job, or the grace period ends, the worker
    stops waiting and reports as usual, but the function itself runs to its end.

    The job's payload keys arrive as keyword arguments. Returning a small ``dict``
    (JSON, at most 16 KiB) stores it as the job's informational result; any other
    return value is ignored. Raising marks
    the attempt failed and the server retries it with backoff until the job's
    attempts run out; raising :class:`~neeko.Discard` fails it without retry.
    The server guarantees *at-least-once* execution, so handlers must be idempotent.

    **Shutdown.** On SIGINT/SIGTERM (or :meth:`stop`) the worker stops claiming and
    lets running handlers finish for up to ``grace_seconds``; handlers still running
    then are cancelled and their attempts reported as failed (retry allowed). Give
    the process at least ``grace_seconds`` between the signal and a hard kill.

    **Hooks** (:meth:`on_success`, :meth:`on_failure`, :meth:`on_dead`) run inside
    this process, for logging and metrics. To tell *another service* that a job
    finished, use the server's listeners (webhooks): they are delivered even when
    this process dies right after the job.
    """

    def __init__(
        self,
        *,
        base_url: str,
        token: str,
        queues: Sequence[str] = ("default",),
        concurrency: int = 4,
        lease_seconds: int = 60,
        worker_id: str | None = None,
        grace_seconds: float = 30.0,
        claim_wait_seconds: int = 25,
        heartbeat_interval: float | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if isinstance(queues, str) or not queues:
            raise ValueError("queues must be a non-empty list of queue names")
        if concurrency < 1:
            raise ValueError("concurrency must be at least 1")
        if not 5 <= lease_seconds <= 3600:
            raise ValueError("lease_seconds must be between 5 and 3600")
        self.queues = tuple(queues)
        self.concurrency = concurrency
        self.lease_seconds = lease_seconds
        self.worker_id = worker_id or f"{socket.gethostname()}:{os.getpid()}"
        self.grace_seconds = grace_seconds
        self.claim_wait_seconds = claim_wait_seconds
        #: A third of the lease: two heartbeats may be lost before the lease runs out.
        self.heartbeat_interval = (
            lease_seconds / 3 if heartbeat_interval is None else heartbeat_interval
        )
        self._base_url = base_url
        self._token = token
        self._transport = transport
        self._handlers: dict[str, Handler] = {}
        self._success_hooks: list[SuccessHook] = []
        self._failure_hooks: list[FailureHook] = []
        self._dead_hooks: list[DeadHook] = []
        self._stopping: asyncio.Event | None = None
        self._stop_requested = False
        self._jobs: set[asyncio.Task[None]] = set()
        self._threads: ThreadPoolExecutor | None = None

    # ------------------------------------------------------------------ registration

    def handler[H: Handler](self, name: str) -> Callable[[H], H]:
        """Register the decorated function as the handler for jobs named ``name``.
        It may be ``async def`` or a plain ``def`` (see the class docstring). The
        worker claims only the names it has handlers for."""

        def register(function: H) -> H:
            if not callable(function):
                raise TypeError(f"the handler for {name!r} must be a function")
            if name in self._handlers:
                raise ValueError(f"a handler for {name!r} is already registered")
            self._handlers[name] = function
            return function

        return register

    def on_success(self, hook: SuccessHook) -> SuccessHook:
        """Call ``hook(job)`` after a job was acked. In-process only (see the class
        docstring)."""
        self._success_hooks.append(hook)
        return hook

    def on_failure(self, hook: FailureHook) -> FailureHook:
        """Call ``hook(job, exception, will_retry)`` after a failed attempt was
        reported. ``will_retry`` is the server's decision. When it is ``False`` the
        job is usually dead (:meth:`on_dead` runs too); it is ``cancelled`` instead
        when another queued job with the same key has taken its place."""
        self._failure_hooks.append(hook)
        return hook

    def on_dead(self, hook: DeadHook) -> DeadHook:
        """Call ``hook(job, exception)`` when a failed attempt left the job dead."""
        self._dead_hooks.append(hook)
        return hook

    # ------------------------------------------------------------------ lifecycle

    def stop(self) -> None:
        """Begin a graceful shutdown: what a signal does. Call it from the event
        loop that runs :meth:`run`."""
        self._stop_requested = True
        if self._stopping is not None:
            self._stopping.set()

    async def run(self, *, install_signal_handlers: bool = True) -> None:
        """Claim and run jobs until SIGINT/SIGTERM or :meth:`stop`, then shut down
        gracefully. Raises if the server rejects the worker outright (bad token,
        wrong role, invalid queue name)."""
        if not self._handlers:
            raise RuntimeError("register at least one handler before calling run()")
        self._stopping = asyncio.Event()
        if self._stop_requested:
            self._stopping.set()
        loop = asyncio.get_running_loop()
        signals: list[signal.Signals] = []
        if install_signal_handlers:
            for sig in (signal.SIGINT, signal.SIGTERM):
                with contextlib.suppress(NotImplementedError, RuntimeError, ValueError):
                    loop.add_signal_handler(sig, self.stop)
                    signals.append(sig)

        http = Http(self._base_url, self._token, transport=self._transport)
        slots = _Slots(self.concurrency)
        self._threads = ThreadPoolExecutor(
            self.concurrency, thread_name_prefix="neeko-handler"
        )
        self._log(
            logging.INFO,
            "worker.started",
            f"claiming {sorted(self._handlers)} from {list(self.queues)}",
        )
        pollers = [
            asyncio.create_task(self._poll(http, slots, queue), name=f"neeko-poll-{queue}")
            for queue in self.queues
        ]
        stopped = asyncio.create_task(self._stopping.wait())
        try:
            await asyncio.wait([stopped, *pollers], return_when=asyncio.FIRST_COMPLETED)
            self._stopping.set()
            self._log(
                logging.INFO,
                "worker.stopping",
                f"no longer claiming; {len(self._jobs)} job(s) running, "
                f"grace {self.grace_seconds:g} s",
            )
            for poller in pollers:
                poller.cancel()
            fatal = [
                result
                for result in await asyncio.gather(*pollers, return_exceptions=True)
                if isinstance(result, Exception)
            ]
            if self._jobs:
                _, unfinished = await asyncio.wait(self._jobs, timeout=self.grace_seconds)
                for task in unfinished:
                    task.cancel()
                if unfinished:
                    await asyncio.gather(*unfinished, return_exceptions=True)
            if fatal:
                raise fatal[0]
        finally:
            stopped.cancel()
            for poller in pollers:
                poller.cancel()
            for sig in signals:
                loop.remove_signal_handler(sig)
            await http.aclose()
            # Do not wait here for a plain-function handler that is still running: a
            # thread cannot be interrupted. (The interpreter waits for it at exit.)
            self._threads.shutdown(wait=False, cancel_futures=True)
            self._threads = None
            self._stopping = None
            self._stop_requested = False
            self._log(logging.INFO, "worker.stopped", "stopped")

    # ------------------------------------------------------------------ claim loop

    async def _poll(self, http: Http, slots: _Slots, queue: str) -> None:
        """One long-poll claim after another for ``queue``, each asking for as many
        jobs as this queue's share of the free slots."""
        pause = 1.0
        body: dict[str, Any] = {
            "worker_id": self.worker_id,
            "names": sorted(self._handlers),
            "lease_seconds": self.lease_seconds,
            "wait_seconds": self.claim_wait_seconds,
        }
        while True:
            reserved = await slots.reserve(len(self.queues))
            claimed: tuple[ClaimedJob, ...] = ()
            try:
                envelope = await http.call(
                    "POST",
                    f"/v1/queues/{queue}/claim",
                    ClaimEnvelope,
                    json={**body, "max": reserved},
                    # A claim that is sent twice simply claims different jobs, but the
                    # loop below retries anyway, with a longer pause.
                    repeatable=False,
                    timeout=self.claim_wait_seconds + 10.0,
                )
                claimed = envelope.jobs if envelope is not None else ()
                pause = 1.0
            except _FATAL:
                raise
            except NeekoError as error:
                self._log(
                    logging.WARNING,
                    "claim.error",
                    f"claim failed, retrying in {pause:g} s: {error}",
                    queue=queue,
                    error_type=type(error).__name__,
                )
                slots.release(reserved)
                reserved = 0
                await asyncio.sleep(pause)
                pause = min(pause * 2, 30.0)
                continue
            finally:
                # Also when cancelled mid-request by a shutdown. Jobs the server
                # handed over in an answer we never read come back by lease expiry.
                slots.release(reserved - len(claimed))
            for item in claimed:
                task = asyncio.create_task(
                    self._run_job(http, slots, item), name=f"neeko-job-{item.job.id}"
                )
                self._jobs.add(task)
                task.add_done_callback(self._jobs.discard)

    # ------------------------------------------------------------------ one job

    async def _run_job(self, http: Http, slots: _Slots, claimed: ClaimedJob) -> None:
        job, attempt = claimed.job, claimed.attempt
        started = time.monotonic()
        state = _Running()
        self._log(logging.INFO, "job.started", "started", job=job, attempt=attempt)
        try:
            handler = self._handlers.get(job.name)
            if handler is None:  # cannot happen: we only claim registered names
                raise LookupError(f"no handler registered for {job.name!r}")
            handler_task = self._start(handler, job.payload)
            heartbeat = asyncio.create_task(
                self._heartbeat(http, job, attempt, handler_task, state)
            )
            try:
                result = await handler_task
            finally:
                heartbeat.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await heartbeat
        except asyncio.CancelledError:
            if state.superseded:
                # The server has moved on (lease expired, or the job was taken over):
                # this attempt's outcome is nobody's business any more.
                self._log(
                    logging.WARNING,
                    "job.superseded",
                    "attempt is no longer live; handler cancelled, nothing reported",
                    job=job,
                    attempt=attempt,
                    started=started,
                )
            else:
                # The grace period ran out. Hand the job back now rather than making
                # the next worker wait for the lease to expire.
                error = _WorkerShutdown("the worker shut down before the handler finished")
                await self._report_failure(http, job, attempt, error, retry=True, started=started)
        except Discard as error:
            await self._report_failure(http, job, attempt, error, retry=False, started=started)
        except Exception as error:
            await self._report_failure(http, job, attempt, error, retry=True, started=started)
        else:
            await self._report_success(http, job, attempt, result, started)
        finally:
            slots.release(1)

    def _start(self, handler: Handler, payload: dict[str, Any]) -> asyncio.Future[object]:
        """Start a handler: a coroutine function on the event loop, a plain function
        in one of the worker's threads (one per concurrency slot), so that it cannot
        stall the loop — and with it the heartbeats of every running job."""
        if inspect.iscoroutinefunction(handler):
            return asyncio.ensure_future(handler(**payload))
        assert self._threads is not None, "run() creates the thread pool"
        call = functools.partial(handler, **payload)
        return asyncio.get_running_loop().run_in_executor(self._threads, call)

    async def _heartbeat(
        self,
        http: Http,
        job: Job,
        attempt: int,
        handler_task: asyncio.Future[object],
        state: _Running,
    ) -> None:
        """Extend the lease every ``heartbeat_interval`` while the handler runs. A 409
        (or 404) means this attempt is no longer the live one: cancel the handler."""
        while True:
            await asyncio.sleep(self.heartbeat_interval)
            try:
                await http.call(
                    "POST",
                    f"/v1/jobs/{job.id}/heartbeat",
                    LeaseEnvelope,
                    json={"attempt": attempt, "lease_seconds": self.lease_seconds},
                    repeatable=True,
                )
            except (ConflictError, NotFoundError):
                state.superseded = True
                handler_task.cancel()
                return
            except NeekoError as error:
                # Keep trying: the lease lasts three intervals.
                self._log(
                    logging.WARNING,
                    "heartbeat.error",
                    f"heartbeat failed: {error}",
                    job=job,
                    attempt=attempt,
                    error_type=type(error).__name__,
                )

    async def _report_success(
        self, http: Http, job: Job, attempt: int, result: object, started: float
    ) -> None:
        body: dict[str, Any] = {"attempt": attempt}
        small = _small_dict(result)
        if small is not None:
            body["result"] = small
        elif isinstance(result, dict):
            self._log(
                logging.WARNING,
                "result.ignored",
                "the handler's dict is not JSON or is over 16 KiB; acking without a result",
                job=job,
                attempt=attempt,
            )
        finished = await self._report(http, job, attempt, "ack", body, JobStatus.SUCCEEDED, started)
        if finished is None:
            return
        self._log(
            logging.INFO, "job.succeeded", "succeeded", job=job, attempt=attempt, started=started
        )
        await self._fire(self._success_hooks, finished)

    async def _report_failure(
        self,
        http: Http,
        job: Job,
        attempt: int,
        error: BaseException,
        *,
        retry: bool,
        started: float,
    ) -> None:
        trace = "".join(traceback.format_exception(error))
        body = {
            "attempt": attempt,
            "retry": retry,
            "error": {
                "type": type(error).__name__.lstrip("_"),
                "message": str(error)[:_MESSAGE_LIMIT_CHARS],
                # the end of a traceback is the part that says what went wrong
                "traceback": trace[-_TRACEBACK_LIMIT_CHARS:],
            },
        }
        expected = JobStatus.QUEUED if retry else JobStatus.DEAD
        finished = await self._report(http, job, attempt, "fail", body, expected, started)
        if finished is None:
            return
        will_retry = finished.status == JobStatus.QUEUED
        dead = finished.status == JobStatus.DEAD
        # Neither: the server cancelled the job because another one with the same key
        # is already queued and will do the work (it superseded this one).
        note = " (will be retried)" if will_retry else "" if dead else " (superseded)"
        self._log(
            logging.ERROR if dead else logging.WARNING,
            "job.dead" if dead else "job.failed",
            f"{type(error).__name__}: {error}{note}",
            job=job,
            attempt=attempt,
            started=started,
            error_type=type(error).__name__,
        )
        await self._fire(self._failure_hooks, finished, error, will_retry)
        if dead:
            await self._fire(self._dead_hooks, finished, error)

    async def _report(
        self,
        http: Http,
        job: Job,
        attempt: int,
        action: str,
        body: dict[str, Any],
        expected: JobStatus,
        started: float,
    ) -> Job | None:
        """Send ack or fail. Returns the job as the server now has it, or ``None``
        when the outcome could not be recorded (already logged)."""
        try:
            envelope = await http.call(
                "POST", f"/v1/jobs/{job.id}/{action}", JobEnvelope, json=body, repeatable=True
            )
        except ConflictError as conflict:
            status = conflict.details.get("status")
            ours = conflict.details.get("current_attempt") == attempt
            landed = (
                (JobStatus.QUEUED, JobStatus.DEAD, JobStatus.CANCELLED)
                if action == "fail"
                else (expected,)
            )
            if ours and status in landed:
                # Our first try was recorded and only its answer was lost.
                return job.model_copy(update={"status": JobStatus(str(status))})
            self._log(
                logging.WARNING,
                "job.superseded",
                f"{action} rejected, the attempt is no longer live: {conflict}",
                job=job,
                attempt=attempt,
                started=started,
            )
            return None
        except NeekoError as error:
            self._log(
                logging.ERROR,
                "report.error",
                f"could not {action}; the server will retry the job when its lease expires: "
                f"{error}",
                job=job,
                attempt=attempt,
                started=started,
                error_type=type(error).__name__,
            )
            return None
        return envelope.job if envelope is not None else None

    async def _fire(
        self, hooks: Sequence[Callable[..., Awaitable[None] | None]], *args: object
    ) -> None:
        for hook in hooks:
            try:
                outcome = hook(*args)
                if inspect.isawaitable(outcome):
                    await outcome
            except Exception:
                logger.exception("a worker hook raised", extra=self._fields("hook.error"))

    # ------------------------------------------------------------------ logging

    def _fields(
        self,
        event: str,
        *,
        queue: str | None = None,
        job_id: UUID | None = None,
        job_name: str | None = None,
        attempt: int | None = None,
        duration_ms: int | None = None,
        error_type: str | None = None,
    ) -> dict[str, object]:
        return {
            "event": event,
            "worker_id": self.worker_id,
            "queue": queue,
            "job_id": str(job_id) if job_id else None,
            "job_name": job_name,
            "attempt": attempt,
            "duration_ms": duration_ms,
            "error_type": error_type,
        }

    def _log(
        self,
        level: int,
        event: str,
        message: str,
        *,
        job: Job | None = None,
        queue: str | None = None,
        attempt: int | None = None,
        started: float | None = None,
        error_type: str | None = None,
    ) -> None:
        fields = self._fields(
            event,
            queue=job.queue if job else queue,
            job_id=job.id if job else None,
            job_name=job.name if job else None,
            attempt=attempt,
            duration_ms=None if started is None else round((time.monotonic() - started) * 1000),
            error_type=error_type,
        )
        prefix = f"{job.name} {job.id} attempt {attempt}: " if job else ""
        logger.log(level, "%s%s", prefix, message, extra=fields)


def _small_dict(value: object) -> dict[str, Any] | None:
    """``value`` if it is a dict that is valid JSON of at most 16 KiB, else ``None``."""
    if not isinstance(value, dict):
        return None
    try:
        encoded = json.dumps(value)
    except (TypeError, ValueError):
        return None
    return value if len(encoded.encode()) <= RESULT_LIMIT_BYTES else None
