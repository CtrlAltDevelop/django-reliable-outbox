"""The worker loop: claim a batch, run each message, record the outcome."""

from __future__ import annotations

import functools
import logging
import math
import os
import random
import socket
import threading
import time
import traceback
from collections import deque
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from typing import Any

from django.db import Error, connections, transaction
from django.utils import timezone

from . import limits, operations, queries, schedules
from .awaiting import resolve
from .backoff import retry_delay
from .breaker import get_breaker, open_destinations
from .conf import get_settings
from .destinations import get_destination, is_transactional
from .envelope import Envelope, running
from .exceptions import CancelMessage, LeaseLost, PermanentError, RetryLater, WorkerLost
from .execution import execute
from .jobs import UnknownJob, get_job
from .leases import Delivery, current_delivery
from .middleware import load_middleware
from .models import Kind
from .publishing import _event, write_message
from .queries import Claim, ClaimFilter
from .signals import message_dead_lettered, message_delivered, message_failed
from .timeouts import deadline
from .tracing import delivery_span
from .waiting import make_waiter

logger = logging.getLogger(__name__)

_TRACEBACK_LIMIT = 20_000
_ERROR_LIMIT = 1_000  # in the dead-letter event
_NAME_LIMIT = 100  # OutboxMessage.locked_by


@functools.cache
def _warn_timeout_beyond_lease(name: str, timeout: float, lease: float) -> None:
    logger.warning(
        "Job %s has timeout=%gs but the lease is %gs: another worker may claim it mid-run.",
        name,
        timeout,
        lease,
    )


def default_worker_name(index: int = 0) -> str:
    return f"{socket.gethostname()}:{os.getpid()}:{index}"[:_NAME_LIMIT]


def _describe(exc: BaseException) -> str:
    try:
        return f"{type(exc).__name__}: {exc}"
    except Exception:  # its __str__ is broken too
        return f"{type(exc).__name__}: (unprintable)"


class Worker:
    """Processes outbox messages until told to stop.

    One ``Worker`` is one sequential consumer with its own database connection.
    Run several (threads or processes) for parallelism; they coordinate through
    row locks alone, so there is no leader and nothing to configure.
    """

    def __init__(
        self,
        *,
        name: str | None = None,
        using: str | None = None,
        batch_size: int | None = None,
        lease_seconds: float | None = None,
        poll_interval: float | None = None,
        notify: bool | None = None,
        stop_event: threading.Event | None = None,
        names: Iterable[str] | None = None,
        destinations: Iterable[str] | None = None,
        exclude: Iterable[str] | None = None,
        kind: str | None = None,
        min_priority: int | None = None,
        max_messages: int | None = None,
        max_runtime: float | None = None,
        heartbeat_file: str | Path | None = None,
    ) -> None:
        config = get_settings()
        self.name = name or default_worker_name()
        self.alias = using or config.DATABASE
        self.batch_size = config.BATCH_SIZE if batch_size is None else batch_size
        self.lease_seconds = config.LEASE_SECONDS if lease_seconds is None else lease_seconds
        self.poll_interval = config.POLL_INTERVAL if poll_interval is None else poll_interval
        if len(self.name) > _NAME_LIMIT:
            raise ValueError(f"Worker name must be at most {_NAME_LIMIT} characters.")
        if self.batch_size < 1 or not all(
            math.isfinite(value) and value > 0 for value in (self.lease_seconds, self.poll_interval)
        ):
            raise ValueError("batch_size, lease_seconds and poll_interval must be positive.")
        if max_messages is not None and max_messages < 1:
            raise ValueError("max_messages must be positive.")
        if max_runtime is not None and not max_runtime > 0:
            raise ValueError("max_runtime must be positive.")
        self.max_messages = max_messages
        self.max_runtime = max_runtime
        self.heartbeat_file = None if heartbeat_file is None else Path(heartbeat_file)
        self._handled = 0
        self._stop_at: float | None = None
        self.only = ClaimFilter(
            tuple(names or ()),
            tuple(destinations or ()),
            tuple(exclude or ()),
            kind=kind,
            min_priority=min_priority,
        )
        if unknown := sorted(set(self.only.destinations) - set(config.DESTINATIONS)):
            raise ValueError(f"Unknown outbox destination(s): {', '.join(unknown)}.")
        self.stop_event = stop_event or threading.Event()
        self._next_expiry_sweep = 0.0
        self._cleanup_interval = config.CLEANUP_INTERVAL
        self._retention = timedelta(hours=config.RETENTION_HOURS)
        self._next_cleanup = 0.0
        self._turn = 0
        self._waiter = make_waiter(
            self.alias, self.stop_event, notify=config.NOTIFY if notify is None else notify
        )
        self._block_on_dead = config.BLOCK_KEY_ON_DEAD_LETTER
        self._backoff_base = config.BACKOFF_BASE_SECONDS
        self._backoff_cap = config.BACKOFF_MAX_SECONDS
        self._dead_letter_event = config.DEAD_LETTER_EVENT
        load_middleware()  # a bad path must stop the worker, not fail every message
        self._rng = random.Random()  # noqa: S311 - jitter, not cryptography

    def stop(self) -> None:
        self.stop_event.set()

    def run(self, *, burst: bool = False) -> None:
        """Loop until stopped. With ``burst``, return as soon as nothing is due.

        Reaching ``max_messages`` or ``max_runtime`` sets ``stop_event``, so
        workers sharing it stop too and the whole process can be replaced.
        """
        logger.info("Worker %s started", self.name)
        self._handled = 0
        if self.max_runtime is not None:
            self._stop_at = time.monotonic() + self.max_runtime
        try:
            while not self.stop_event.is_set():
                try:
                    processed = self.run_once()
                except Error:
                    # A dropped connection or failover must not kill the worker.
                    logger.exception("Worker %s lost the database; retrying", self.name)
                    connections[self.alias].close()
                    self.stop_event.wait(self.poll_interval)
                    continue
                self.beat()
                if self._spent():
                    logger.info("Worker %s reached its limit; recycling", self.name)
                    self.stop_event.set()
                    break
                if processed:
                    continue
                if burst:
                    break
                wait = self.poll_interval
                if self._stop_at is not None:
                    wait = min(wait, max(self._stop_at - time.monotonic(), 0))
                self._waiter.wait(wait)
        finally:
            self._waiter.close()
            connections[self.alias].close()
            logger.info("Worker %s stopped", self.name)

    def beat(self) -> None:
        """Touch the heartbeat file, which ``outbox_health`` checks."""
        if self.heartbeat_file is None:
            return
        try:
            self.heartbeat_file.touch()
        except OSError:
            logger.warning("Cannot write %s", self.heartbeat_file, exc_info=True)

    def _spent(self) -> bool:
        if self.max_messages is not None and self._handled >= self.max_messages:
            return True
        return self._stop_at is not None and time.monotonic() >= self._stop_at

    def run_once(self) -> int:
        """Claim one batch and process it. Returns how many messages were run."""
        self._housekeeping()
        # Measured from before the claim, so our idea of the deadline is never
        # later than the database's.
        deadline = time.monotonic() + self.lease_seconds
        self._turn += 1
        limit = self.batch_size
        if self.max_messages is not None:
            limit = max(min(limit, self.max_messages - self._handled), 0)
        batch = limits.claim_batch(
            self.alias,
            turn=self._turn,
            worker=self.name,
            limit=limit,
            lease_seconds=self.lease_seconds,
            block_on_dead=self._block_on_dead,
            only=self.only,
            skip_destinations=open_destinations(),
        )
        room = limit - len(batch)
        queue = deque((claim, deadline) for claim in batch)
        done = 0
        while queue:
            claim, deadline = queue[0]
            # Don't start a message on a lease that is about to lapse: another
            # worker could claim it mid-run. Give the rest back instead.
            if (
                self.stop_event.is_set()
                or deadline - time.monotonic() < self.lease_seconds / 2
                or self._spent()
            ):
                queries.release(self.alias, [c for c, _ in queue], worker=self.name)
                return done
            queue.popleft()
            done += 1
            # The deadline less a whole lease is when the batch was claimed.
            waited = time.monotonic() - (deadline - self.lease_seconds)
            if claim.expires_in is not None and claim.expires_in <= waited:
                queries.release(self.alias, [claim], worker=self.name)
                continue  # the next sweep cancels it
            if claim.destination and claim.destination in open_destinations():
                # It opened while this one waited its turn: keep the attempt.
                queries.release(self.alias, [claim], worker=self.name)
                continue
            started = time.monotonic()
            following = self.process(claim, follow=room > 0)
            self._handled += 1
            self.beat()
            if following is not None:
                room -= 1
                queue.append((following, started + self.lease_seconds))
        return done

    def _housekeeping(self) -> None:
        # Claims already skip expired rows; this only records them as cancelled,
        # so once per poll interval is plenty.
        if time.monotonic() < self._next_expiry_sweep:
            return
        self._next_expiry_sweep = time.monotonic() + self.poll_interval
        if count := queries.expire(self.alias):
            logger.info("Cancelled %d expired message(s)", count)
        schedules.run_due(self.alias)
        if self._cleanup_interval is None or time.monotonic() < self._next_cleanup:
            return
        # One batch per sweep, so a large backlog never holds up the queue.
        if not operations.cleanup_batch(older_than=self._retention, using=self.alias):
            self._next_cleanup = time.monotonic() + self._cleanup_interval

    @contextmanager
    def _transaction(self, claim: Claim, committed: list[bool]) -> Iterator[bool]:
        """One transaction around the run and its acknowledgement, if it needs one.

        The handler's own writes and the acknowledgement then either both commit
        or neither does. A destination that writes nothing to this database gets
        none (False): its acknowledgement is a statement of its own.
        """
        external = claim.kind == Kind.EVENT and not is_transactional(
            get_destination(claim.destination)
        )
        if external and not load_middleware():  # middleware may write to the database
            yield False
            return
        with transaction.atomic(using=self.alias):
            # Registered first, so it runs before any hook of the handler's.
            transaction.on_commit(lambda: committed.append(True), using=self.alias)
            yield True

    def _next_of_key(self, claim: Claim, started: float) -> Claim | None:
        """Lease the message this acknowledgement has just made the head of its key.

        In the acknowledging transaction, so it costs no commit of its own. The
        lease runs from that transaction's start, hence not after a long run.
        """
        if self.stop_event.is_set() or time.monotonic() - started > self.lease_seconds / 4:
            return None
        found = queries.claim(
            self.alias,
            worker=self.name,
            limit=1,
            lease_seconds=self.lease_seconds,
            block_on_dead=self._block_on_dead,
            only=self.only,
            skip=list(get_settings().LIMITS),  # those are claimed under their lock
            skip_destinations=open_destinations(),
            head_of=claim.envelope.key,
        )
        return found[0] if found else None

    def process(self, claim: Claim, *, follow: bool = False) -> Claim | None:
        """Run one claimed message and record the outcome.

        With ``follow``, a delivered message with a ``key`` also returns the next
        message of that key, already leased, if this worker may run it now.
        """
        with running(claim.envelope):
            if claim.lapsed and not self._resume(claim):
                return None
            return self._run(claim, follow=follow)

    def _run(self, claim: Claim, *, follow: bool) -> Claim | None:
        following: Claim | None = None
        started = time.monotonic()
        queued_for = (timezone.now() - claim.envelope.created_at).total_seconds()
        token = current_delivery.set(
            Delivery(self.alias, claim, self.name, self.lease_seconds, self.beat)
        )
        committed: list[bool] = []
        try:
            with delivery_span(claim.envelope), self._transaction(claim, committed) as shared:
                result = execute(
                    claim.envelope, functools.partial(self._dispatch, claim), self.alias
                )
                if not queries.mark_delivered(self.alias, claim, worker=self.name, result=result):
                    raise LeaseLost
                if not shared:
                    committed.append(True)
                if follow and claim.envelope.key is not None:
                    following = self._next_of_key(claim, started)
        except LeaseLost:
            # Rolling back undoes this run's database writes; the worker that
            # took over will produce them. Side effects outside the database
            # have happened twice, which is what at-least-once means.
            logger.warning(
                "Lease on %s %s expired mid-run; rolled back",
                claim.envelope.name,
                claim.envelope.message_id,
            )
        except CancelMessage as exc:
            if queries.mark_cancelled(self.alias, claim, worker=self.name, reason=exc.reason):
                logger.info(
                    "%s %s cancelled itself: %s",
                    claim.envelope.name,
                    claim.envelope.message_id,
                    exc.reason,
                )
        except KeyboardInterrupt:
            raise  # a second shutdown signal: stop now, the lease will expire
        except BaseException as exc:
            # BaseException, or sys.exit() in a handler would take the worker
            # down with it, again on every redelivery.
            if not committed:
                self._handle_failure(claim, exc)
                return None
            logger.exception(
                "%s %s was delivered, but an on_commit hook or a later step failed",
                claim.envelope.name,
                claim.envelope.message_id,
            )
            self._delivered(claim, started, queued_for)
        else:
            self._delivered(claim, started, queued_for)
        finally:
            current_delivery.reset(token)
        return following

    def _delivered(self, claim: Claim, started: float, queued_for: float) -> None:
        if (breaker := get_breaker(claim.destination)) is not None:
            breaker.succeeded()
        logger.debug("Delivered %s %s", claim.envelope.name, claim.envelope.message_id)
        message_delivered.send_robust(
            sender=type(self),
            envelope=claim.envelope,
            duration=time.monotonic() - started,
            queued_for=max(queued_for, 0.0),
        )

    def _resume(self, claim: Claim) -> bool:
        """Whether to run a message whose last claim lapsed. False: out of attempts."""
        if claim.lost_run and claim.attempts > claim.envelope.max_attempts:
            last = claim.attempts - 1
            self._handle_failure(claim, WorkerLost(f"no run finished; the last was number {last}"))
            return False
        return queries.mark_started(self.alias, claim, worker=self.name)

    def _dispatch(self, claim: Claim, envelope: Envelope) -> Any:
        if claim.kind == Kind.JOB:
            entry = get_job(envelope.name)
            if entry.timeout is not None and entry.timeout >= self.lease_seconds:
                _warn_timeout_beyond_lease(entry.name, entry.timeout, self.lease_seconds)
            # SIGALRM cannot stop a coroutine; Job.run cancels those itself.
            limit = None if entry.is_async else entry.timeout
            with deadline(limit, label=f"Job {entry.name}"):
                return entry.run(envelope.payload)
        destination = get_destination(claim.destination)
        return resolve(destination.deliver(envelope))  # type: ignore[func-returns-value]

    @staticmethod
    def _is_permanent(claim: Claim, exc: BaseException) -> bool:
        if claim.kind == Kind.JOB:
            try:
                return get_job(claim.envelope.name).is_permanent(exc)
            except UnknownJob:
                pass  # a deploy in progress: fall through and let it retry
        return isinstance(exc, PermanentError)

    @staticmethod
    def _chosen_delay(claim: Claim) -> float | None:
        """The wait a job lists in ``retry_delays`` for this attempt; the last repeats."""
        if claim.kind != Kind.JOB:
            return None
        try:
            delays = get_job(claim.envelope.name).retry_delays
        except UnknownJob:
            return None
        return delays[min(claim.attempts, len(delays)) - 1] if delays else None

    def _bury(self, claim: Claim, error: str, trace: str) -> bool:
        """Dead-letter a message and, if asked for, publish that in the same transaction."""
        event = self._dead_letter_event
        with transaction.atomic(using=self.alias):
            recorded = queries.mark_dead(
                self.alias, claim, worker=self.name, error=error, traceback=trace
            )
            # Its own failure must not set off another one.
            if not recorded or event is None or claim.envelope.name == event:
                return recorded
            try:
                with transaction.atomic(using=self.alias):
                    self._announce_dead(event, claim, error)
            except Exception:  # a bad event must not keep the message alive
                logger.exception("Could not publish %s", event)
            return recorded

    def _announce_dead(self, event: str, claim: Claim, error: str) -> None:
        envelope = claim.envelope
        payload = {
            "id": claim.id,
            "message_id": envelope.message_id,
            "kind": envelope.kind,
            "name": envelope.name,
            "key": envelope.key,
            "destination": claim.destination,
            "attempts": claim.attempts,
            "error": queries._storable(error)[:_ERROR_LIMIT],
        }
        write_message(**_event(event, payload), using=self.alias)

    def _handle_failure(self, claim: Claim, exc: BaseException) -> None:
        envelope = claim.envelope
        permanent = self._is_permanent(claim, exc)
        # A permanent failure is about the message; the destination did answer.
        if not permanent and (breaker := get_breaker(claim.destination)) is not None:
            breaker.failed()
        error = _describe(exc)
        trace = "".join(traceback.format_exception(exc))[-_TRACEBACK_LIMIT:]
        if permanent or claim.attempts >= envelope.max_attempts:
            recorded = self._bury(claim, error, trace)
            outcome = "dead-lettered"
            retry_in = None
        else:
            if isinstance(exc, RetryLater):
                delay = min(exc.delay, self._backoff_cap)
            elif (chosen := self._chosen_delay(claim)) is not None:
                delay = chosen
            else:
                delay = retry_delay(
                    claim.backoff,
                    claim.attempts,
                    base=self._backoff_base,
                    cap=self._backoff_cap,
                    rng=self._rng,
                )
            recorded = queries.schedule_retry(
                self.alias, claim, worker=self.name, delay=delay, error=error, traceback=trace
            )
            outcome = f"retrying in {delay:.2f}s"
            retry_in = delay
        if not recorded:
            logger.warning("Lease on %s expired before its failure was recorded", envelope.name)
            return
        logger.warning(
            "%s %s failed on attempt %d/%d, %s",
            envelope.name,
            envelope.message_id,
            claim.attempts,
            envelope.max_attempts,
            outcome,
            exc_info=exc,
        )
        if retry_in is None:
            message_dead_lettered.send_robust(sender=type(self), envelope=envelope, error=exc)
        else:
            message_failed.send_robust(
                sender=type(self), envelope=envelope, error=exc, retry_in=retry_in
            )
