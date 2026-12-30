"""The SQL the worker runs. Kept in one place because the guarantees live here.

Raw SQL rather than the ORM for two reasons: the claim has to be a single
``UPDATE ... FROM (SELECT ... FOR UPDATE SKIP LOCKED)`` round trip, and every
timestamp must come from the database clock (``now()``), not from Python.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from django.db import connections
from django.db.backends.base.base import BaseDatabaseWrapper

from .conf import check_priority
from .envelope import Envelope
from .models import ClaimPause, Kind, OutboxMessage

TABLE = OutboxMessage._meta.db_table
PAUSES = ClaimPause._meta.db_table


@dataclass(frozen=True, slots=True)
class Claim:
    """A message leased to one worker. ``attempts`` doubles as the fencing token."""

    id: int
    attempts: int
    kind: str
    destination: str
    backoff: str
    envelope: Envelope
    expires_in: float | None = None
    """Seconds left, by the database clock, when the message was claimed."""
    priority: int = 0
    lapsed: bool = False
    """The previous claim ended with its lease running out: a crash, or a slow run."""
    lost_run: bool = False
    """Lapsed, and that attempt had been marked by ``mark_started``: it did run."""


# A keyed message is claimable only while no older message with the same key
# is unfinished. That one condition gives per-key FIFO across any number of
# workers: the head of each key is the only candidate, so two workers can never
# hold messages of one key at once, while different keys proceed in parallel.
# "Unfinished" includes dead rows when BLOCK_KEY_ON_DEAD_LETTER is on. Priority
# only orders the candidates: it cannot lift a message past an older one of its key.
_CLAIM = """
WITH claimable AS (
    SELECT m.id, m.locked_until IS NOT NULL AS lapsed
    FROM {table} AS m
    WHERE m.status = 'pending'
      AND m.run_at <= now()
      AND (m.expires_at IS NULL OR m.expires_at > now())
      AND (m.locked_until IS NULL OR m.locked_until < now()){filters}
      -- Arrays, so the pauses are read once rather than joined per row.
      AND m.name <> ALL (ARRAY(SELECT value FROM {pauses} WHERE scope = 'name'))
      AND m.destination <> ALL (ARRAY(SELECT value FROM {pauses} WHERE scope = 'destination'))
      AND (m.key IS NULL OR NOT EXISTS (
            SELECT 1 FROM {table} AS e
            WHERE e.key = m.key AND e.id < m.id AND e.status IN ({blocking})
              -- An expired message holds its key only while it is still running.
              AND (e.expires_at IS NULL OR e.expires_at > now() OR e.locked_until >= now())
      ))
    ORDER BY m.priority DESC, m.id
    LIMIT %(limit)s
    FOR UPDATE OF m SKIP LOCKED
)
UPDATE {table} AS u
SET locked_until = now() + make_interval(secs => %(lease)s),
    locked_by = %(worker)s,
    attempts = u.attempts + 1
FROM claimable
WHERE u.id = claimable.id
RETURNING u.id, u.attempts, u.kind, u.destination, u.backoff, u.message_id, u.name,
          u.payload::text, u.headers::text, u.key, u.max_attempts, u.created_at, u.priority,
          extract(epoch FROM u.expires_at - now())::float8, claimable.lapsed,
          starts_with(u.last_error, '{started}' || (u.attempts - 1) || ' ')
"""

_HEAD_OF = """
      AND m.id = (
            SELECT h.id FROM {table} AS h
            WHERE h.key = %(head_of)s AND h.status IN ({blocking})
              AND (h.expires_at IS NULL OR h.expires_at > now() OR h.locked_until >= now())
            ORDER BY h.id LIMIT 1
      )"""

# Followed by the attempt's number and a space, in last_error.
_STARTED = "WorkerLost: attempt "

# Literal status lists, not parameters, so the planner can match the partial
# index on (key, id) WHERE status IN ('pending', 'dead').
_BLOCK_ON_DEAD = "'pending', 'dead'"
_SKIP_DEAD = "'pending'"


@dataclass(frozen=True, slots=True)
class ClaimFilter:
    """Which messages a worker takes. ``*`` and ``?`` are wildcards in names.

    Filters only choose among claimable messages; an older message that this
    worker does not take still holds its key.
    """

    names: tuple[str, ...] = ()
    destinations: tuple[str, ...] = ()
    exclude: tuple[str, ...] = ()
    kind: str | None = None
    min_priority: int | None = None

    def __post_init__(self) -> None:
        if self.kind is not None and self.kind not in Kind.values:
            raise ValueError(f"kind must be one of {Kind.values}, got {self.kind!r}.")
        if self.min_priority is not None:
            check_priority(self.min_priority)
        for pattern in (*self.names, *self.exclude):
            if not pattern or "[" in pattern:
                raise ValueError(
                    f"Name filter {pattern!r} must be non-empty; only * and ? are wildcards."
                )

    def sql(self) -> tuple[str, dict[str, Any]]:
        """The extra WHERE conditions and their parameters."""
        conditions: list[str] = []
        params: dict[str, Any] = {}
        if self.names:
            exact = [n for n in self.names if "*" not in n and "?" not in n]
            globs = [_like(n) for n in self.names if "*" in n or "?" in n]
            either: list[str] = []
            if exact:
                either.append("m.name = ANY(%(names)s)")
                params["names"] = exact
            if globs:
                either.append("m.name LIKE ANY(%(globs)s)")
                params["globs"] = globs
            conditions.append(f"({' OR '.join(either)})")
        if self.destinations:
            conditions.append("m.destination = ANY(%(destinations)s)")
            params["destinations"] = list(self.destinations)
        if self.exclude:
            conditions.append("NOT (m.name LIKE ANY(%(exclude)s))")
            params["exclude"] = [_like(n) for n in self.exclude]
        if self.kind is not None:
            conditions.append("m.kind = %(kind)s")
            params["kind"] = self.kind
        if self.min_priority is not None:
            conditions.append("m.priority >= %(min_priority)s")
            params["min_priority"] = self.min_priority
        return "".join(f"\n      AND {c}" for c in conditions), params


def _like(pattern: str) -> str:
    escaped = pattern.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return escaped.replace("*", "%").replace("?", "_")


NO_FILTER = ClaimFilter()


def claim(
    alias: str,
    *,
    worker: str,
    limit: int,
    lease_seconds: float,
    block_on_dead: bool = True,
    only: ClaimFilter = NO_FILTER,
    name: str | None = None,
    skip: list[str] | None = None,
    skip_destinations: list[str] | None = None,
    head_of: str | None = None,
) -> list[Claim]:
    """Lease up to ``limit`` due messages to ``worker``: highest priority, then oldest.

    ``SKIP LOCKED`` lets concurrent workers run this at the same time without
    waiting on, or double-claiming, each other's rows. The attempt counter goes
    up at claim time, not on failure, so a message that kills its worker every
    time still runs out of attempts instead of looping forever.

    ``head_of`` limits the claim to the oldest unfinished message of that key,
    found by its index rather than by walking the backlog.
    """
    filters, params = only.sql()
    if name is not None:
        filters += "\n      AND m.name = %(one_name)s"
        params["one_name"] = name
    if skip:
        filters += "\n      AND m.name <> ALL(%(skip)s)"
        params["skip"] = skip
    if skip_destinations:
        filters += "\n      AND m.destination <> ALL(%(skip_destinations)s)"
        params["skip_destinations"] = skip_destinations
    blocking = _BLOCK_ON_DEAD if block_on_dead else _SKIP_DEAD
    if head_of is not None:
        filters += _HEAD_OF.format(table=TABLE, blocking=blocking)
        params["head_of"] = head_of
    sql = _CLAIM.format(
        table=TABLE, pauses=PAUSES, blocking=blocking, filters=filters, started=_STARTED
    )
    params.update(limit=limit, lease=lease_seconds, worker=worker)
    with connections[alias].cursor() as cursor:
        cursor.execute(sql, params)
        rows = cursor.fetchall()
    # RETURNING has no defined order; hand them back in run order. Sorting by
    # priority first keeps a high-priority message from waiting behind its
    # batch. Per-key order is safe: the claim never selects two of one key.
    rows.sort(key=lambda row: (-row[12], row[0]))
    return [
        Claim(
            id=row[0],
            attempts=row[1],
            kind=row[2],
            destination=row[3],
            backoff=row[4],
            expires_in=row[13],
            priority=row[12],
            lapsed=row[14],
            lost_run=row[14] and row[15],
            envelope=Envelope(
                message_id=row[5],
                kind=row[2],
                name=row[6],
                payload=json.loads(row[7]),
                headers=json.loads(row[8]),
                key=row[9],
                attempt=row[1],
                max_attempts=row[10],
                created_at=row[11],
            ),
        )
        for row in rows
    ]


# Every write-back is fenced on (id, attempts, locked_by). If this worker's
# lease expired and another worker re-claimed the row, attempts has moved on,
# the UPDATE matches nothing, and the stale worker learns it no longer owns it.
_FENCE = "id = %(id)s AND attempts = %(attempts)s AND locked_by = %(worker)s AND status = 'pending'"


# An expired message with a lapsed lease no longer holds its key, so a later one
# may already have run: a late ack or heartbeat must not count. clock_timestamp(),
# because the ack runs in the handler's transaction, where now() is its start.
_HOLDS_KEY = (
    "(key IS NULL OR expires_at IS NULL OR expires_at > clock_timestamp() "
    "OR locked_until >= clock_timestamp())"
)


def _fence(claim: Claim, worker: str) -> dict[str, Any]:
    return {"id": claim.id, "attempts": claim.attempts, "worker": worker}


def _storable(text: str) -> str:
    """PostgreSQL text holds neither NUL nor lone surrogates; error messages may."""
    return text.replace("\x00", "\\x00").encode(errors="backslashreplace").decode()


def mark_started(alias: str, claim: Claim, *, worker: str) -> bool:
    """Record, before a run that follows a lapsed lease, that this attempt began.

    A batch's other messages lapse with the one that killed the worker. Only
    this mark tells them apart, so only a message that keeps killing workers
    runs out of attempts for it.
    """
    with connections[alias].cursor() as cursor:
        cursor.execute(
            f"UPDATE {TABLE} SET last_error = %(error)s WHERE {_FENCE}",
            {
                "error": f"{_STARTED}{claim.attempts} began after one that never finished",
                **_fence(claim, worker),
            },
        )
        return bool(cursor.rowcount == 1)


def mark_delivered(alias: str, claim: Claim, *, worker: str, result: str | None = None) -> bool:
    """Acknowledge a message. False means the lease was lost to another worker.

    ``result`` is a JSON text to keep, for jobs with ``store_result``.
    """
    # Named only when used, so events never depend on the column.
    keep = "" if result is None else ", result = %(result)s::jsonb"
    with connections[alias].cursor() as cursor:
        cursor.execute(
            f"""
            UPDATE {TABLE}
            SET status = 'delivered', completed_at = now(), locked_until = NULL{keep}
            WHERE {_FENCE} AND {_HOLDS_KEY}
            """,
            {"result": result, **_fence(claim, worker)},
        )
        return bool(cursor.rowcount == 1)


def expire(alias: str, *, limit: int = 1000) -> int:
    """Cancel pending messages past ``expires_at`` that nobody is running."""
    with connections[alias].cursor() as cursor:
        cursor.execute(
            f"""
            UPDATE {TABLE}
            SET status = 'cancelled', completed_at = now(), locked_until = NULL,
                locked_by = '', cancelled_by = 'expiry', cancel_reason = 'expired'
            WHERE id IN (
                SELECT id FROM {TABLE}
                WHERE status = 'pending' AND expires_at <= now()
                  AND (locked_until IS NULL OR locked_until < now())
                LIMIT %(limit)s
                FOR UPDATE SKIP LOCKED
            )
            """,
            {"limit": limit},
        )
        return int(cursor.rowcount)


def extend_lease(
    connection: BaseDatabaseWrapper, claim: Claim, *, worker: str, seconds: float
) -> bool:
    """Push ``locked_until`` out, on a connection outside the handler's transaction."""
    with connection.cursor() as cursor:
        cursor.execute(
            f"""
            UPDATE {TABLE}
            SET locked_until = now() + make_interval(secs => %(lease)s)
            WHERE {_FENCE} AND {_HOLDS_KEY}
            """,
            {"lease": seconds, **_fence(claim, worker)},
        )
        return bool(cursor.rowcount == 1)


def schedule_retry(
    alias: str, claim: Claim, *, worker: str, delay: float, error: str, traceback: str
) -> bool:
    """Put a failed message back in the queue, not to be claimed for ``delay`` seconds."""
    with connections[alias].cursor() as cursor:
        cursor.execute(
            f"""
            UPDATE {TABLE}
            SET run_at = now() + make_interval(secs => %(delay)s),
                locked_until = NULL,
                locked_by = '',
                last_error = %(error)s,
                last_traceback = %(traceback)s
            WHERE {_FENCE}
            """,
            {
                "delay": delay,
                "error": _storable(error),
                "traceback": _storable(traceback),
                **_fence(claim, worker),
            },
        )
        return bool(cursor.rowcount == 1)


def mark_dead(alias: str, claim: Claim, *, worker: str, error: str, traceback: str) -> bool:
    """Park a message that has run out of attempts; only a requeue brings it back.

    Clears ``unique_key``: a dead row must not hold the key against a fresh
    enqueue, nor collide with it when requeued.
    """
    with connections[alias].cursor() as cursor:
        cursor.execute(
            f"""
            UPDATE {TABLE}
            SET status = 'dead',
                unique_key = NULL,
                completed_at = now(),
                locked_until = NULL,
                locked_by = '',
                last_error = %(error)s,
                last_traceback = %(traceback)s
            WHERE {_FENCE}
            """,
            {
                "error": _storable(error),
                "traceback": _storable(traceback),
                **_fence(claim, worker),
            },
        )
        return bool(cursor.rowcount == 1)


def mark_cancelled(alias: str, claim: Claim, *, worker: str, reason: str) -> bool:
    """End a message whose own run raised ``CancelMessage``."""
    with connections[alias].cursor() as cursor:
        cursor.execute(
            f"""
            UPDATE {TABLE}
            SET status = 'cancelled', completed_at = now(), locked_until = NULL,
                locked_by = '', cancelled_by = 'handler', cancel_reason = %(reason)s
            WHERE {_FENCE}
            """,
            {"reason": _storable(reason), **_fence(claim, worker)},
        )
        return bool(cursor.rowcount == 1)


def release(alias: str, claims: list[Claim], *, worker: str) -> int:
    """Hand back claimed messages that were never started, refunding the attempt."""
    if not claims:
        return 0
    with connections[alias].cursor() as cursor:
        cursor.execute(
            f"""
            UPDATE {TABLE} AS u
            SET locked_until = NULL, locked_by = '', attempts = u.attempts - 1
            FROM unnest(%(ids)s::bigint[], %(attempts)s::integer[]) AS r(id, attempts)
            WHERE u.id = r.id AND u.attempts = r.attempts
              AND u.locked_by = %(worker)s AND u.status = 'pending'
            """,
            {
                "ids": [c.id for c in claims],
                "attempts": [c.attempts for c in claims],
                "worker": worker,
            },
        )
        return int(cursor.rowcount)
