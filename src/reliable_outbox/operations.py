"""Operator actions shared by the management commands and the admin."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from uuid import UUID

from django.db import connections
from django.db.models import Q, QuerySet
from django.db.models.functions import Now

from .conf import get_settings
from .models import InboxMessage, OutboxMessage, Status
from .waiting import notify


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


def _delete_in_batches(
    alias: str, table: str, condition: str, params: list[Any], batch_size: int
) -> int:
    deleted: int = 0
    with connections[alias].cursor() as cursor:
        while True:
            cursor.execute(
                f"DELETE FROM {table} WHERE id IN "
                f"(SELECT id FROM {table} WHERE {condition} LIMIT %s)",
                [*params, batch_size],
            )
            batch = int(cursor.rowcount)
            deleted += batch
            if batch < batch_size:
                return deleted
