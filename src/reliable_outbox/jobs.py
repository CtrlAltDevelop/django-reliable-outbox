"""Background jobs: functions whose calls are recorded in the outbox.

A job is just a message whose payload is the call's arguments. That gives jobs
the same guarantee as events for free: ``enqueue`` inside a transaction that
rolls back leaves nothing behind, so a job can never run against data that was
never committed.
"""

from __future__ import annotations

import functools
import hashlib
import json
import math
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any, overload

from asgiref.sync import iscoroutinefunction, sync_to_async
from django.core.serializers.json import DjangoJSONEncoder

from .awaiting import resolve
from .conf import BACKOFF_STRATEGIES, Backoff, OnConflict, check_priority
from .envelope import Envelope
from .exceptions import JobTimeout, PermanentError, RetryLater

# Holds the jobs still to come of a chain (``then=``).
CHAIN_HEADER = "outbox_then"


class UnknownJob(LookupError):
    """The worker found a job name nothing has registered, usually a deploy in progress."""


_registry: dict[str, Job[..., Any]] = {}


class Job[**P, R]:
    """A registered job. Calling it runs the function inline; ``enqueue`` defers it."""

    def __init__(
        self,
        fn: Callable[P, R],
        *,
        name: str,
        retries: int,
        backoff: Backoff,
        timeout: float | None = None,
        retry_on: tuple[type[BaseException], ...] = (),
        dont_retry_on: tuple[type[BaseException], ...] = (),
        priority: int = 0,
        expires_in: timedelta | None = None,
        unique: bool = False,
        retry_delays: Sequence[float] = (),
        store_result: bool = False,
    ) -> None:
        _check_retries(retries)
        if expires_in is not None and not (
            isinstance(expires_in, timedelta) and expires_in > timedelta()
        ):
            raise ValueError(f"expires_in must be a positive timedelta, got {expires_in!r}.")
        if not all(
            isinstance(d, int | float) and math.isfinite(d) and d >= 0 for d in retry_delays
        ):
            raise ValueError(f"retry_delays must be seconds, got {retry_delays!r}.")
        if backoff not in BACKOFF_STRATEGIES:
            raise ValueError(f"backoff must be one of {BACKOFF_STRATEGIES}, got {backoff!r}.")
        if timeout is not None and (
            isinstance(timeout, bool) or not isinstance(timeout, int | float) or timeout <= 0
        ):
            raise ValueError(f"timeout must be a positive number of seconds, got {timeout!r}.")
        self.fn = fn
        self.name = name
        self.retries = retries
        self.backoff: Backoff = backoff
        self.timeout = timeout
        self.retry_on = _exception_types("retry_on", retry_on)
        self.dont_retry_on = _exception_types("dont_retry_on", dont_retry_on)
        self.priority = check_priority(priority)
        self.expires_in = expires_in
        self.unique = unique
        self.retry_delays = tuple(retry_delays)
        self.store_result = store_result
        functools.update_wrapper(self, fn)

    @property
    def is_async(self) -> bool:
        return iscoroutinefunction(self.fn)

    @property
    def max_attempts(self) -> int:
        return self.retries + 1

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        return self.fn(*args, **kwargs)

    def is_permanent(self, exc: BaseException) -> bool:
        """True when retrying ``exc`` cannot help, so the message goes straight to dead.

        ``PermanentError`` and ``dont_retry_on`` always win; ``JobTimeout`` and
        ``RetryLater`` are always retried; otherwise, if ``retry_on`` is set, anything
        outside it
        is permanent too.
        """
        if isinstance(exc, (PermanentError, *self.dont_retry_on)):
            return True
        if isinstance(exc, (JobTimeout, RetryLater)):
            return False  # an outage, or an explicit ask, whatever retry_on lists
        return bool(self.retry_on) and not isinstance(exc, self.retry_on)

    def __repr__(self) -> str:
        return f"<Job {self.name} retries={self.retries} backoff={self.backoff}>"

    def enqueue(self, *args: P.args, **kwargs: P.kwargs) -> uuid.UUID:
        """Run later, once the surrounding transaction commits. Arguments must be JSON-able."""
        return self.enqueue_with(args=args, kwargs=kwargs)

    def enqueue_with(
        self,
        *,
        args: Sequence[Any] = (),
        kwargs: Mapping[str, Any] | None = None,
        key: str | None = None,
        run_at: datetime | None = None,
        delay: timedelta | None = None,
        priority: int | None = None,
        unique_key: str | None = None,
        on_conflict: OnConflict = "skip",
        expires_at: datetime | None = None,
        headers: Mapping[str, Any] | None = None,
        retries: int | None = None,
        then: Sequence[Mapping[str, Any]] = (),
        using: str | None = None,
    ) -> uuid.UUID:
        """``enqueue`` with scheduling and ordering options that can't share its signature.

        ``unique_key`` allows one pending copy of this job per key. A second
        call while one is pending (or running) returns the existing message id
        and does nothing; with ``on_conflict="replace"`` it instead swaps in the
        new arguments and schedule, unless the first is already running.

        ``retries`` overrides the job's own for this message, and ``headers``
        travel with it (see ``current_message()``). ``then`` lists jobs to run
        after this one, each enqueued in the transaction that completes the one
        before: ``then=[resize.call(7), notify.call(7)]``.
        """
        from .publishing import write_message  # noqa: PLC0415

        message = self._message(
            args=args,
            kwargs=kwargs,
            key=key,
            run_at=run_at,
            delay=delay,
            priority=priority,
            unique_key=unique_key,
            on_conflict=on_conflict,
            expires_at=expires_at,
            headers=headers,
            retries=retries,
            then=then,
        )
        return write_message(**message, using=using)

    async def aenqueue(self, *args: P.args, **kwargs: P.kwargs) -> uuid.UUID:
        """``enqueue`` from async code. Commits on its own, like ``apublish``."""
        return await self.aenqueue_with(args=args, kwargs=kwargs)

    async def aenqueue_with(self, **options: Any) -> uuid.UUID:
        message_id: uuid.UUID = await sync_to_async(self.enqueue_with)(**options)
        return message_id

    def call(self, *args: P.args, **kwargs: P.kwargs) -> dict[str, Any]:
        """This call as an item for ``then=``."""
        return {"job": self.name, "args": list(args), "kwargs": dict(kwargs)}

    def enqueue_many(
        self, calls: Iterable[Mapping[str, Any]], *, using: str | None = None
    ) -> list[uuid.UUID]:
        """Enqueue many runs in one go: all are written or none.

        Each item holds ``enqueue_with``'s arguments except ``using``, e.g.
        ``{"args": [1], "unique_key": "a"}``. ``unique_key`` behaves exactly as
        for calls made one after another, including between items. Returns a
        ``message_id`` per item, in order.
        """
        from .publishing import write_many  # noqa: PLC0415

        return write_many([self._message(**call) for call in calls], using=using)

    def _message(
        self,
        *,
        args: Sequence[Any] = (),
        kwargs: Mapping[str, Any] | None = None,
        key: str | None = None,
        run_at: datetime | None = None,
        delay: timedelta | None = None,
        priority: int | None = None,
        unique_key: str | None = None,
        on_conflict: OnConflict = "skip",
        expires_at: datetime | None = None,
        headers: Mapping[str, Any] | None = None,
        retries: int | None = None,
        then: Sequence[Mapping[str, Any]] = (),
    ) -> dict[str, Any]:
        from .models import Kind  # noqa: PLC0415 - models load after app registry

        payload = {"args": list(args), "kwargs": dict(kwargs or {})}
        if unique_key is None and self.unique:
            unique_key = _digest(payload)
        headers = dict(headers or {})
        if CHAIN_HEADER in headers:
            raise ValueError(f"The {CHAIN_HEADER!r} header is reserved; use then=.")
        if then:
            headers[CHAIN_HEADER] = [_link(call) for call in then]
        return {
            "kind": Kind.JOB,
            "name": self.name,
            "payload": payload,
            "key": key,
            "destination": "",
            "headers": headers,
            "run_at": run_at,
            "delay": delay,
            "max_attempts": self.max_attempts if retries is None else _check_retries(retries) + 1,
            "backoff": self.backoff,
            "priority": self.priority if priority is None else priority,
            "unique_key": unique_key,
            "on_conflict": on_conflict,
            "expires_at": expires_at,
            "expires_in": self.expires_in,
        }

    def run(self, payload: Mapping[str, Any]) -> Any:
        """Invoke the function with the arguments stored by ``enqueue``.

        An ``async def`` job is run to completion, its ``timeout`` enforced by
        cancelling the coroutine.
        """
        result = self.fn(*payload.get("args", ()), **payload.get("kwargs", {}))
        return resolve(result, timeout=self.timeout, label=f"Job {self.name}")


def _check_retries(retries: int) -> int:
    if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
        raise ValueError(f"retries must be a non-negative integer, got {retries!r}.")
    return retries


def _digest(payload: Mapping[str, Any]) -> str:
    """The same for equal arguments, however long they are."""
    text = json.dumps(payload, cls=DjangoJSONEncoder, sort_keys=True)
    return hashlib.sha256(text.encode()).hexdigest()


def _link(call: Mapping[str, Any]) -> dict[str, Any]:
    """Check one item of ``then`` now, while the caller can still see the error."""
    if not isinstance(call, Mapping) or set(call) != {"job", "args", "kwargs"}:
        raise ValueError(f"then= takes items made by Job.call(), got {call!r}.")
    get_job(call["job"])
    return dict(call)


def enqueue_next(envelope: Envelope, alias: str) -> None:
    """Write the next job of a chain, in the transaction that completes this one."""
    from .publishing import write_message  # noqa: PLC0415

    chain = envelope.headers.get(CHAIN_HEADER)
    if not chain:
        return
    following, *rest = chain
    entry = get_job(following["job"])
    message = entry._message(args=following["args"], kwargs=following["kwargs"], then=rest)
    write_message(**message, using=alias)


def _exception_types(
    name: str, value: type[BaseException] | Iterable[type[BaseException]]
) -> tuple[type[BaseException], ...]:
    types = (value,) if isinstance(value, type) else tuple(value)
    if not all(isinstance(t, type) and issubclass(t, BaseException) for t in types):
        raise ValueError(f"{name} must be exception classes, got {value!r}.")
    return types


def _register[**P, R](entry: Job[P, R]) -> Job[P, R]:
    existing = _registry.get(entry.name)
    # Importing the same module twice re-registers the same function, which is
    # harmless. Two different functions claiming one name is a bug.
    if existing is not None and (
        (existing.fn.__module__, existing.fn.__qualname__)
        != (entry.fn.__module__, entry.fn.__qualname__)
    ):
        raise ValueError(
            f"Job name {entry.name!r} is already taken by "
            f"{existing.fn.__module__}.{existing.fn.__qualname__}."
        )
    _registry[entry.name] = entry
    return entry


@overload
def job[**P, R](fn: Callable[P, R], /) -> Job[P, R]: ...


@overload
def job[**P, R](
    *,
    name: str | None = None,
    retries: int = 3,
    backoff: Backoff = "exponential",
    timeout: float | None = None,
    retry_on: tuple[type[BaseException], ...] = (),
    dont_retry_on: tuple[type[BaseException], ...] = (),
    priority: int = 0,
    expires_in: timedelta | None = None,
    unique: bool = False,
    retry_delays: Sequence[float] = (),
    store_result: bool = False,
) -> Callable[[Callable[P, R]], Job[P, R]]: ...


def job[**P, R](
    fn: Callable[P, R] | None = None,
    /,
    *,
    name: str | None = None,
    retries: int = 3,
    backoff: Backoff = "exponential",
    timeout: float | None = None,
    retry_on: tuple[type[BaseException], ...] = (),
    dont_retry_on: tuple[type[BaseException], ...] = (),
    priority: int = 0,
    expires_in: timedelta | None = None,
    unique: bool = False,
    retry_delays: Sequence[float] = (),
    store_result: bool = False,
) -> Job[P, R] | Callable[[Callable[P, R]], Job[P, R]]:
    """Register a function as a background job.

    ``retries`` counts retries after the first attempt, so ``retries=5`` means
    up to six runs before the message is dead-lettered. The registered name
    defaults to ``module.qualname``; set ``name`` explicitly if you might move
    the function while messages for it are still queued.

    ``timeout`` (seconds) raises ``JobTimeout`` in a run that overstays; it is
    enforced on a worker's main thread only. ``retry_on`` limits retries to the
    listed exceptions and ``dont_retry_on`` dead-letters on them at once, like
    ``PermanentError``. ``priority`` (higher runs first) is the default for
    this job's messages.

    ``retry_delays`` replaces ``backoff`` with a wait in seconds per retry; the
    last one repeats. ``expires_in`` cancels a message not run that long after
    it was due. ``unique=True`` allows one pending message per distinct set of
    arguments. ``store_result=True`` keeps the return value, which must be
    JSON-able, for ``operations.outcome()``.
    """

    def decorate(func: Callable[P, R]) -> Job[P, R]:
        job_name = name or f"{func.__module__}.{func.__qualname__}"
        return _register(
            Job(
                func,
                name=job_name,
                retries=retries,
                backoff=backoff,
                timeout=timeout,
                retry_on=retry_on,
                dont_retry_on=dont_retry_on,
                priority=priority,
                expires_in=expires_in,
                unique=unique,
                retry_delays=retry_delays,
                store_result=store_result,
            )
        )

    return decorate(fn) if fn is not None else decorate


def get_job(name: str) -> Job[..., Any]:
    try:
        return _registry[name]
    except KeyError:
        raise UnknownJob(f"No job registered under {name!r}.") from None
