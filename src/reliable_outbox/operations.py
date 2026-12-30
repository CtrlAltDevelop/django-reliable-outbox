"""Operator actions shared by the management commands and the admin."""

from __future__ import annotations

import time
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from django.db import connections
from django.db.models import Q, QuerySet
from django.db.models.functions import Now

from .conf import get_settings
from .models import ClaimPause, InboxMessage, OutboxMessage, Status
from .waiting import notify

_OUTCOME_POLL = 0.1
_STEP_ROWS = 1_000  # of cleanup_batch: small enough to fit between two claims


def requeueable(rows: QuerySet[OutboxMessage]) -> QuerySet[OutboxMessage]:
    """Dead rows that have not expired."""
    unexpired = Q(expires_at__isnull=True) | Q(expires_at__gt=Now())
    return rows.filter(unexpired, status=Status.DEAD)


def requeue(messages: QuerySet[OutboxMessage] | Iterable[int], *, using: str | None = None) -> int:
    """Give dead messages a fresh set of attempts, due immediately.

    Only dead rows that have not expired are touched, so requeueing a selection that also holds
    pending or delivered messages is safe. ``last_error`` is kept so the reason
    for the previous failure is still visible after the retry.
    """
    alias = using or get_settings().DATABASE
    if isinstance(messages, QuerySet):
        rows = messages.using(alias)
    else:
        rows = OutboxMessage.objects.using(alias).filter(pk__in=list(messages))
    count = requeueable(rows).update(
        status=Status.PENDING,
        attempts=0,
        run_at=Now(),
        locked_until=None,
        locked_by="",
        completed_at=None,
    )
    if count:
        notify(alias)
    return count


def replayable(
    *,
    name: str | None = None,
    key: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    using: str | None = None,
) -> QuerySet[OutboxMessage]:
    """Delivered rows matching every filter given; at least one is required.

    ``since`` (inclusive) and ``until`` (exclusive) bound the delivery time.
    """
    if name is None and key is None and since is None and until is None:
        raise ValueError("Say what to replay: name, key, since or until.")
    for label, value in (("since", since), ("until", until)):
        if value is not None and value.tzinfo is None:
            raise ValueError(f"{label} must be timezone-aware.")
    filters = {
        "name": name,
        "key": key,
        "completed_at__gte": since,
        "completed_at__lt": until,
    }
    return OutboxMessage.objects.using(using or get_settings().DATABASE).filter(
        status=Status.DELIVERED, **{k: v for k, v in filters.items() if v is not None}
    )


def replay(
    *,
    name: str | None = None,
    key: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    using: str | None = None,
) -> int:
    """Send delivered messages again, as new copies at the back of the queue.

    The originals are untouched. Copies keep their relative order, so per-key
    order holds, but get new ``message_id``s (an inbox will not treat them as
    duplicates); the original id is in the ``replay_of`` header. Expiry and
    ``unique_key`` are not copied. Returns how many were queued.
    """
    alias = using or get_settings().DATABASE
    rows = replayable(name=name, key=key, since=since, until=until, using=alias)
    selected, params = rows.values("pk").query.get_compiler(alias).as_sql()
    table = OutboxMessage._meta.db_table
    with connections[alias].cursor() as cursor:
        cursor.execute(
            f"""
            INSERT INTO {table} (message_id, kind, name, payload, headers, key, destination,
                priority, status, attempts, max_attempts, backoff, locked_by,
                last_error, last_traceback)
            SELECT gen_random_uuid(), kind, name, payload,
                headers || jsonb_build_object('replay_of', message_id), key, destination,
                priority, 'pending', 0, max_attempts, backoff, '', '', ''
            FROM {table}
            WHERE id IN ({selected})
            ORDER BY id
            """,
            params,
        )
        return int(cursor.rowcount)


def cancellable(rows: QuerySet[OutboxMessage]) -> QuerySet[OutboxMessage]:
    """Dead rows, and pending rows no worker holds a live lease on."""
    unleased = Q(locked_until__isnull=True) | Q(locked_until__lt=Now())
    return rows.filter(Q(status=Status.DEAD) | Q(status=Status.PENDING) & unleased)


def cancel(
    messages: QuerySet[OutboxMessage] | Iterable[int | UUID | str],
    *,
    reason: str = "",
    by: str = "",
    using: str | None = None,
) -> int:
    """Never deliver these messages. Takes a queryset, row ids or ``message_id`` UUIDs.

    Rows are kept, as ``cancelled``, with who and why. Only pending and dead
    rows change: a message a worker is running is skipped, so the count can be
    smaller than the selection. A cancelled message no longer holds its ``key``.
    """
    alias = using or get_settings().DATABASE
    everything = OutboxMessage.objects.using(alias)
    if isinstance(messages, QuerySet):
        selected = everything.filter(pk__in=messages.using(alias).values_list("pk", flat=True))
    else:
        items = list(messages)
        pks = [i for i in items if isinstance(i, int)]
        # UUID() raises on anything else, so a typo cannot pass as "nothing to do".
        uuids = [i if isinstance(i, UUID) else UUID(i) for i in items if not isinstance(i, int)]
        selected = everything.filter(Q(pk__in=pks) | Q(message_id__in=uuids))
    # The conditions sit on the UPDATE itself, so PostgreSQL rechecks them
    # after waiting for a concurrent claim to commit.
    count = cancellable(selected).update(
        status=Status.CANCELLED,
        completed_at=Now(),
        locked_until=None,
        locked_by="",
        cancelled_by=by[:150],
        cancel_reason=reason,
    )
    if count:
        notify(alias)  # later messages of a cancelled key may now be due
    return count


def cancel_unique(
    name: str, unique_key: str, *, reason: str = "", by: str = "", using: str | None = None
) -> bool:
    """Withdraw the pending message holding this ``unique_key``, e.g. a debounced job.

    False if there is none, or if a worker is already running it.
    """
    if not name or not unique_key:
        raise ValueError("name and unique_key must not be empty.")
    alias = using or get_settings().DATABASE
    rows = OutboxMessage.objects.using(alias).filter(
        name=name, unique_key=unique_key, status=Status.PENDING
    )
    return bool(cancel(rows, reason=reason, by=by, using=alias))


@dataclass(frozen=True, slots=True)
class Outcome:
    """How a message stands: its ``status`` and what its last run left behind."""

    status: str
    attempts: int
    error: str
    result: Any
    """The return value of a job with ``store_result=True``, once delivered."""

    @property
    def finished(self) -> bool:
        return self.status != Status.PENDING


def outcome(message_id: UUID | str, *, wait: float = 0.0, using: str | None = None) -> Outcome:
    """Look up a message by the id ``publish`` or ``enqueue`` returned.

    With ``wait``, polls for up to that many seconds until it is finished; check
    ``finished``, since it may not be. Raises ``OutboxMessage.DoesNotExist`` for
    an unknown id, or one ``outbox_cleanup`` has removed.
    """
    if not wait >= 0:
        raise ValueError(f"wait must not be negative, got {wait!r}.")
    rows = OutboxMessage.objects.using(using or get_settings().DATABASE).filter(
        message_id=message_id
    )
    deadline = time.monotonic() + wait
    while True:
        found = Outcome(*rows.values_list("status", "attempts", "last_error", "result").get())
        remaining = deadline - time.monotonic()
        if found.finished or remaining <= 0:
            return found
        time.sleep(min(remaining, _OUTCOME_POLL))


def _pause_target(name: str | None, destination: str | None) -> tuple[str, str]:
    if (name is None) == (destination is None):
        raise ValueError("Pass exactly one of name or destination.")
    if name is not None:
        if not name or len(name) > 255:
            raise ValueError("name must be 1 to 255 characters.")
        return ClaimPause.Scope.NAME, name
    return ClaimPause.Scope.DESTINATION, destination or ""


def pause(
    *,
    name: str | None = None,
    destination: str | None = None,
    by: str = "",
    reason: str = "",
    using: str | None = None,
) -> None:
    """Stop workers claiming this exact name or destination, until ``resume``.

    Messages keep arriving and waiting; a paused one still holds its ``key``.
    A batch already claimed finishes. Pausing twice is harmless.
    """
    scope, value = _pause_target(name, destination)
    if destination is not None and destination not in get_settings().DESTINATIONS:
        raise ValueError(f"Unknown outbox destination {destination!r}.")
    ClaimPause.objects.using(using or get_settings().DATABASE).get_or_create(
        scope=scope, value=value, defaults={"paused_by": by[:150], "reason": reason}
    )


def resume(
    *, name: str | None = None, destination: str | None = None, using: str | None = None
) -> bool:
    """Undo ``pause``. False if it was not paused."""
    scope, value = _pause_target(name, destination)
    alias = using or get_settings().DATABASE
    count, _ = ClaimPause.objects.using(alias).filter(scope=scope, value=value).delete()
    if count:
        notify(alias)
    return bool(count)


def paused(*, using: str | None = None) -> list[ClaimPause]:
    """Everything currently paused."""
    alias = using or get_settings().DATABASE
    return list(ClaimPause.objects.using(alias).order_by("scope", "value"))


@dataclass(frozen=True, slots=True)
class OutboxStats:
    ready: int
    """Due now and waiting for a worker. A number that keeps growing is backlog."""
    in_flight: int
    scheduled: int
    """Pending but not due yet: scheduled with ``run_at``/``delay`` or backing off."""
    retrying: int
    """Pending messages that have failed at least once."""
    dead: int
    delivered: int
    oldest_ready_seconds: float | None
    """How long the oldest due message has been waiting: the queue's lag."""
    cancelled: int = 0


def stats(*, using: str | None = None) -> OutboxStats:
    """A snapshot of the queue in one statement, cheap enough for a metrics scrape.

    Each status is counted through its own index, so finished rows are never
    read from the table (the ``delivered`` count is still linear in them).
    """
    alias = using or get_settings().DATABASE
    unleased = (
        "(locked_until IS NULL OR locked_until < now()) "
        "AND (expires_at IS NULL OR expires_at > now())"
    )
    table = OutboxMessage._meta.db_table
    with connections[alias].cursor() as cursor:
        cursor.execute(
            f"""
            SELECT
                count(*) FILTER (WHERE run_at <= now() AND {unleased}),
                count(*) FILTER (WHERE locked_until >= now()),
                count(*) FILTER (WHERE run_at > now() AND {unleased}),
                count(*) FILTER (WHERE last_error <> ''),
                (SELECT count(*) FROM {table} WHERE status = 'dead'),
                (SELECT count(*) FROM {table} WHERE status = 'delivered'),
                extract(epoch FROM now() - min(run_at)
                        FILTER (WHERE run_at <= now() AND {unleased})),
                (SELECT count(*) FROM {table} WHERE status = 'cancelled')
            FROM {table}
            WHERE status = 'pending'
            """
        )
        # An aggregate without GROUP BY always returns exactly one row.
        ready, in_flight, scheduled, retrying, dead, delivered, lag, cancelled = cursor.fetchone()
    return OutboxStats(
        ready=ready,
        in_flight=in_flight,
        scheduled=scheduled,
        retrying=retrying,
        dead=dead,
        delivered=delivered,
        oldest_ready_seconds=None if lag is None else float(lag),
        cancelled=cancelled,
    )


def cleanup(
    *,
    older_than: timedelta,
    include_dead: bool = False,
    inbox: bool = False,
    include_cancelled: bool = False,
    batch_size: int = 5_000,
    using: str | None = None,
) -> int:
    """Delete finished rows older than ``older_than``, in batches.

    Small batches keep each DELETE's locks and WAL burst short, so cleanup can
    run next to live workers. Dead and cancelled rows are kept unless asked
    for: they are the evidence and audit trail someone may still need. With ``inbox``, dedup records
    past the same age go too; a duplicate arriving after that is no longer
    recognised, so pick an age well beyond your longest redelivery window.
    """
    alias = using or get_settings().DATABASE
    statuses = ["delivered"]
    if include_dead:
        statuses.append("dead")
    if include_cancelled:
        statuses.append("cancelled")
    deleted = _delete_in_batches(
        alias,
        OutboxMessage._meta.db_table,
        "status = ANY(%s) AND completed_at < now() - %s",
        [statuses, older_than],
        batch_size,
    )
    if inbox:
        deleted += _delete_in_batches(
            alias,
            InboxMessage._meta.db_table,
            "received_at < now() - %s",
            [older_than],
            batch_size,
        )
    return deleted


def cleanup_batch(*, older_than: timedelta, using: str | None = None) -> bool:
    """Delete one small batch of old delivered rows. True if there may be more."""
    alias = using or get_settings().DATABASE
    sql, params = _delete_sql(
        OutboxMessage._meta.db_table,
        "status = 'delivered' AND completed_at < now() - %s",
        [older_than],
        _STEP_ROWS,
    )
    with connections[alias].cursor() as cursor:
        cursor.execute(sql, params)
        return bool(cursor.rowcount == _STEP_ROWS)


def _delete_sql(
    table: str, condition: str, params: list[Any], batch_size: int
) -> tuple[str, list[Any]]:
    # SKIP LOCKED, so two cleanups running at once share the work instead of
    # waiting for each other's batches.
    return (
        f"DELETE FROM {table} WHERE id IN "
        f"(SELECT id FROM {table} WHERE {condition} LIMIT %s FOR UPDATE SKIP LOCKED)",
        [*params, batch_size],
    )


def _delete_in_batches(
    alias: str, table: str, condition: str, params: list[Any], batch_size: int
) -> int:
    deleted: int = 0
    with connections[alias].cursor() as cursor:
        while True:
            cursor.execute(*_delete_sql(table, condition, params, batch_size))
            batch = int(cursor.rowcount)
            deleted += batch
            if batch < batch_size:
                return deleted
