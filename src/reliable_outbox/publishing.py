"""Writing messages into the outbox.

There is no clever machinery here, and that is the point: the row is inserted
through the same connection, inside the same transaction, as the caller's own
writes. If that transaction rolls back, the message never existed. If it
commits, the message is durable before ``COMMIT`` returns, and a worker will
pick it up even if this process dies on the next line.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Iterable, Mapping
from datetime import datetime, timedelta
from fnmatch import fnmatchcase
from typing import Any

from asgiref.sync import sync_to_async
from django.core.exceptions import ImproperlyConfigured
from django.core.serializers.json import DjangoJSONEncoder
from django.db import models, transaction
from django.db.models.functions import Now

from .conf import ON_CONFLICT_CHOICES, Backoff, OnConflict, check_priority, get_settings
from .envelope import current_message
from .exceptions import PayloadTooLarge
from .models import Kind, OutboxMessage, Status
from .tracing import inject_headers
from .validation import validate_payload


class NotInTransaction(RuntimeError):
    """Raised when ``REQUIRE_TRANSACTION`` is on and there is no transaction to join."""


def resolve_destination(event_type: str) -> str:
    """Pick a destination for an event type from ``ROUTES``; first match wins."""
    for pattern, destination in get_settings().ROUTES:
        if fnmatchcase(event_type, pattern):
            return destination
    return "default"


def write_message(*, using: str | None, **message: Any) -> uuid.UUID:
    """Insert one row on the caller's connection. Shared by ``publish`` and jobs.

    With ``unique_key``, a pending row of the same ``name`` and key is reused
    instead: its id is returned and, for ``on_conflict="replace"``, its payload
    and schedule are overwritten (unless a worker has it leased).
    """
    alias = _join(using, message["name"])
    fields, on_conflict = _row(**message)
    manager = OutboxMessage.objects.using(alias)
    if fields["unique_key"] is None:
        return _write_one(manager, fields)
    return _write_unique(manager, fields, on_conflict=on_conflict)


_BULK_BATCH = 1000


def write_many(messages: list[dict[str, Any]], *, using: str | None) -> list[uuid.UUID]:
    """Insert many rows, all or none, ids ascending in the order given.

    Rows share one INSERT, except those with ``on_conflict="replace"``.
    """
    if not messages:
        return []
    alias = _join(using, messages[0]["name"])
    rows = [_row(**message) for message in messages]  # reject before writing any
    manager = OutboxMessage.objects.using(alias)
    ids: list[uuid.UUID] = []
    batch: list[dict[str, Any]] = []
    with transaction.atomic(using=alias):
        for fields, on_conflict in rows:
            if fields["unique_key"] is None or on_conflict == "skip":
                batch.append(fields)
                continue
            # Flush first: per-key order is id order.
            ids += _write_batch(manager, batch)
            batch = []
            ids.append(_write_unique(manager, fields, on_conflict=on_conflict))
        ids += _write_batch(manager, batch)
    return ids


class _Unsettled(Exception):
    """A twin finished between the insert and the lookup."""


def _write_batch(
    manager: models.QuerySet[OutboxMessage], rows: list[dict[str, Any]]
) -> list[uuid.UUID]:
    """Insert rows together, each keeping an existing pending twin instead of itself."""
    pairs = [(r["name"], r["unique_key"]) for r in rows if r["unique_key"] is not None]
    if not pairs:
        manager.bulk_create([OutboxMessage(**r) for r in rows], batch_size=_BULK_BATCH)
        return [r["message_id"] for r in rows]
    # A repeat within the call replaces an already expired first one.
    repeats = len(set(pairs)) < len(pairs) and any(r["expires_at"] is not None for r in rows)
    try:
        if repeats:
            raise _Unsettled
        ids: list[uuid.UUID] = []
        # A savepoint, so falling back writes the whole batch again, in order.
        with transaction.atomic(using=manager.db):
            for start in range(0, len(rows), _BULK_BATCH):
                ids += _insert_or_find(manager, rows[start : start + _BULK_BATCH])
        return ids
    except _Unsettled:
        return [_write_one(manager, r) for r in rows]


def _insert_or_find(
    manager: models.QuerySet[OutboxMessage], rows: list[dict[str, Any]]
) -> list[uuid.UUID]:
    keys: dict[str, list[str]] = {}
    for row in rows:
        if row["unique_key"] is not None:
            keys.setdefault(row["name"], []).append(row["unique_key"])
    if not keys:
        manager.bulk_create([OutboxMessage(**r) for r in rows])
        return [r["message_id"] for r in rows]
    twins = models.Q()
    for name, unique_keys in keys.items():
        twins |= models.Q(name=name, unique_key__in=unique_keys)
    pending = manager.filter(twins, status=Status.PENDING)
    _cancel_expired(pending)
    manager.bulk_create([OutboxMessage(**r) for r in rows], ignore_conflicts=True)
    found = {
        (name, unique_key): message_id
        for name, unique_key, message_id in pending.values_list("name", "unique_key", "message_id")
    }
    try:
        return [
            r["message_id"] if r["unique_key"] is None else found[r["name"], r["unique_key"]]
            for r in rows
        ]
    except KeyError:
        raise _Unsettled from None


def _write_one(manager: models.QuerySet[OutboxMessage], fields: dict[str, Any]) -> uuid.UUID:
    if fields["unique_key"] is not None:
        return _write_unique(manager, fields, on_conflict="skip")
    manager.create(**fields)
    message_id: uuid.UUID = fields["message_id"]
    return message_id


def _join(using: str | None, name: str) -> str:
    """The alias to write to, refusing autocommit under ``REQUIRE_TRANSACTION``."""
    config = get_settings()
    alias = using or config.DATABASE
    if config.REQUIRE_TRANSACTION and not transaction.get_connection(alias).in_atomic_block:
        raise NotInTransaction(
            f"{name!r} was sent outside transaction.atomic() while REQUIRE_TRANSACTION is on."
        )
    return alias


def _row(
    *,
    kind: Kind,
    name: str,
    payload: Any,
    key: str | None,
    destination: str,
    headers: Mapping[str, Any] | None,
    run_at: datetime | None,
    delay: timedelta | None,
    max_attempts: int,
    backoff: Backoff,
    priority: int = 0,
    unique_key: str | None = None,
    on_conflict: OnConflict = "skip",
    expires_at: datetime | None = None,
    expires_in: timedelta | None = None,
) -> tuple[dict[str, Any], OnConflict]:
    """Validate one message and turn it into model fields."""
    if run_at is not None and delay is not None:
        raise ValueError("Pass run_at or delay, not both.")
    if run_at is not None and run_at.tzinfo is None:
        raise ValueError("run_at must be timezone-aware.")
    if expires_at is not None and expires_at.tzinfo is None:
        raise ValueError("expires_at must be timezone-aware.")
    if key == "":
        raise ValueError("key must be a non-empty string or None.")
    if unique_key == "":
        raise ValueError("unique_key must be a non-empty string or None.")
    if on_conflict not in ON_CONFLICT_CHOICES:
        raise ValueError(f"on_conflict must be one of {ON_CONFLICT_CHOICES}, got {on_conflict!r}.")
    check_priority(priority)
    _check_size(name, payload)

    # A relative delay is added to the database clock, like every other time
    # the worker compares against, so app-server skew can't shift it.
    scheduled: datetime | models.Expression | None = run_at
    if delay is not None:
        scheduled = models.ExpressionWrapper(
            Now() + models.Value(delay), output_field=models.DateTimeField()
        )

    expiry: datetime | models.Expression | None = expires_at
    if expires_at is None and expires_in is not None:
        # Counted from when it is due, or a long delay would expire it first.
        expiry = (
            run_at + expires_in
            if run_at is not None
            else models.ExpressionWrapper(
                Now() + models.Value((delay or timedelta()) + expires_in),
                output_field=models.DateTimeField(),
            )
        )

    message_id = uuid.uuid4()
    fields: dict[str, Any] = {
        "message_id": message_id,
        "kind": kind,
        "name": name,
        "payload": payload,
        "headers": inject_headers({**_correlation(message_id), **(headers or {})}),
        "key": key,
        "destination": destination,
        "max_attempts": max_attempts,
        "backoff": backoff,
        "priority": priority,
        "unique_key": unique_key,
        "expires_at": expiry,
    }
    if scheduled is not None:
        fields["run_at"] = scheduled
    return fields, on_conflict


def _check_size(name: str, payload: Any) -> None:
    limit = get_settings().MAX_PAYLOAD_BYTES
    if limit is None:
        return
    size = len(json.dumps(payload, cls=DjangoJSONEncoder).encode())
    if size > limit:
        raise PayloadTooLarge(f"The payload of {name!r} is {size} bytes; the limit is {limit}.")


def _correlation(message_id: uuid.UUID) -> dict[str, str]:
    if not get_settings().CORRELATION:
        return {}
    cause = current_message()
    if cause is None:
        return {"correlation_id": str(message_id)}
    return {
        "correlation_id": str(cause.headers.get("correlation_id", cause.message_id)),
        "causation_id": str(cause.message_id),
    }


_UNIQUE_ATTEMPTS = 3


def _write_unique(
    manager: models.QuerySet[OutboxMessage], fields: dict[str, Any], *, on_conflict: OnConflict
) -> uuid.UUID:
    """Insert unless a pending twin exists (``ON CONFLICT DO NOTHING``), then settle which won."""
    message_id: uuid.UUID = fields["message_id"]
    twin = {"name": fields["name"], "unique_key": fields["unique_key"], "status": "pending"}
    # An expired twin must not hold the key against a fresh call.
    _cancel_expired(manager.filter(**twin))
    # The twin can be delivered between our failed insert and the lookup, so
    # try again; the next insert then succeeds.
    for _ in range(_UNIQUE_ATTEMPTS):
        manager.bulk_create([OutboxMessage(**fields)], ignore_conflicts=True)
        existing = manager.filter(**twin).values_list("message_id", flat=True).first()
        if existing is None:
            continue
        if existing != message_id and on_conflict == "replace":
            # Only a still-pending, unleased row may be rewritten. `key` stays:
            # the row keeps its id, so moving it to another key would reorder it.
            replaced = (
                manager.filter(message_id=existing, status="pending")
                .filter(_unleased())
                .update(
                    payload=fields["payload"],
                    destination=fields["destination"],
                    headers=fields["headers"],
                    priority=fields["priority"],
                    run_at=fields.get("run_at", Now()),
                    expires_at=fields["expires_at"],
                    # A new call: it must not inherit the old one's failures. Clearing
                    # the lapsed lease fences out a stale run of the old arguments,
                    # which attempts alone no longer would once reset.
                    attempts=0,
                    max_attempts=fields["max_attempts"],
                    backoff=fields["backoff"],
                    locked_until=None,
                    locked_by="",
                    last_error="",
                    last_traceback="",
                )
            )
            if not replaced and not manager.filter(message_id=existing, status="pending").exists():
                continue  # delivered in the meantime: insert a fresh row
        return existing
    raise RuntimeError(f"Could not settle unique message {fields['name']!r}; try again.")


def _cancel_expired(rows: models.QuerySet[OutboxMessage]) -> None:
    rows.filter(_unleased(), expires_at__lte=Now()).update(
        status=Status.CANCELLED,
        completed_at=Now(),
        cancelled_by="expiry",
        cancel_reason="expired",
    )


def _unleased() -> models.Q:
    return models.Q(locked_until__isnull=True) | models.Q(locked_until__lt=Now())


def publish(
    event_type: str,
    payload: Any,
    *,
    key: str | None = None,
    destination: str | None = None,
    headers: Mapping[str, Any] | None = None,
    run_at: datetime | None = None,
    delay: timedelta | None = None,
    max_attempts: int | None = None,
    priority: int = 0,
    expires_at: datetime | None = None,
    unique_key: str | None = None,
    on_conflict: OnConflict = "skip",
    using: str | None = None,
) -> uuid.UUID:
    """Record an event, to be delivered only if the surrounding transaction commits.

    ``payload`` must be JSON-serialisable (Django's encoder, so dates, UUIDs and
    decimals are accepted and arrive as strings). Messages that share a ``key``
    are delivered one at a time in insertion order; a higher ``priority`` is
    claimed first, but never ahead of an older message of its own key. A message
    not delivered by ``expires_at`` is cancelled instead. Returns the ``message_id``
    consumers can deduplicate on.

    ``unique_key`` allows one pending event of this type per key: a second call
    returns the first one's id, or with ``on_conflict="replace"`` swaps in the
    new payload and schedule (pass ``delay`` to debounce), unless it is running.
    """
    message = _event(
        event_type,
        payload,
        key=key,
        destination=destination,
        headers=headers,
        run_at=run_at,
        delay=delay,
        max_attempts=max_attempts,
        priority=priority,
        expires_at=expires_at,
        unique_key=unique_key,
        on_conflict=on_conflict,
    )
    return write_message(**message, using=using)


async def apublish(event_type: str, payload: Any, **options: Any) -> uuid.UUID:
    """``publish`` from async code, with the same options.

    Django has no async ``transaction.atomic()``, so this commits on its own. To
    publish together with other writes, put both in one ``sync_to_async`` function.
    """
    message_id: uuid.UUID = await sync_to_async(publish)(event_type, payload, **options)
    return message_id


def publish_fanout(
    event_type: str,
    payload: Any,
    *,
    destinations: Iterable[str],
    key: str | None = None,
    headers: Mapping[str, Any] | None = None,
    run_at: datetime | None = None,
    delay: timedelta | None = None,
    max_attempts: int | None = None,
    priority: int = 0,
    expires_at: datetime | None = None,
    using: str | None = None,
) -> dict[str, uuid.UUID]:
    """``publish`` one event to several destinations: all rows are written or none.

    Each destination gets its own row, retried and dead-lettered on its own,
    with its own ``message_id``. A ``key`` is shared, so the rows run one at a
    time and a destination that is stuck holds the key for the others too.
    Returns ``{destination: message_id}``.
    """
    if isinstance(destinations, str):
        raise ValueError("destinations must be a list of names, not a string.")
    targets = list(dict.fromkeys(destinations))
    if not targets or not all(targets):
        raise ValueError("destinations must be a non-empty list of names.")
    events = [
        _event(
            event_type,
            payload,
            destination=target,
            key=key,
            headers=headers,
            run_at=run_at,
            delay=delay,
            max_attempts=max_attempts,
            priority=priority,
            expires_at=expires_at,
        )
        for target in targets
    ]
    return dict(zip(targets, write_many(events, using=using), strict=True))


def publish_many(
    events: Iterable[Mapping[str, Any]], *, using: str | None = None
) -> list[uuid.UUID]:
    """``publish`` many events in one go: all are written or none.

    Each item holds ``publish``'s arguments (``event_type``, ``payload`` and any
    keyword but ``using``). Returns their ``message_id``s in the order given,
    which is also their order within a ``key``.
    """
    return write_many([_event(**event) for event in events], using=using)


def _event(
    event_type: str,
    payload: Any,
    *,
    key: str | None = None,
    destination: str | None = None,
    headers: Mapping[str, Any] | None = None,
    run_at: datetime | None = None,
    delay: timedelta | None = None,
    max_attempts: int | None = None,
    priority: int = 0,
    expires_at: datetime | None = None,
    unique_key: str | None = None,
    on_conflict: OnConflict = "skip",
) -> dict[str, Any]:
    if not event_type:
        raise ValueError("event_type must be a non-empty string.")
    config = get_settings()
    target = destination or resolve_destination(event_type)
    if target not in config.DESTINATIONS:
        raise ImproperlyConfigured(f"Unknown outbox destination {target!r}.")
    if max_attempts is not None and max_attempts < 1:
        raise ValueError("max_attempts must be at least 1.")
    validate_payload(event_type, payload)
    return {
        "kind": Kind.EVENT,
        "name": event_type,
        "payload": payload,
        "key": key,
        "destination": target,
        "headers": headers,
        "run_at": run_at,
        "delay": delay,
        "max_attempts": max_attempts or config.MAX_ATTEMPTS,
        "backoff": config.BACKOFF,
        "priority": priority,
        "expires_at": expires_at,
        "unique_key": unique_key,
        "on_conflict": on_conflict,
    }
