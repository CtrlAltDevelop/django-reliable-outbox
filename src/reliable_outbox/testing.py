"""Helpers for your tests: see what was published, then run it in-process.

    with capture_messages() as outbox:
        place_order(cart)
    assert [m.name for m in outbox.messages] == ["order.created"]
    outbox.run()     # handlers and jobs run here, in the test's transaction

No worker and no commit are needed, so it works in a plain ``TestCase``. It
reads the rows themselves, so a rolled-back ``atomic()`` block captures nothing.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from django.db import transaction
from django.db.models import Max, Q, QuerySet
from django.db.models.functions import Now
from django.utils.module_loading import import_string

from .conf import get_settings
from .destinations import get_destination
from .destinations.local import LocalHandlers
from .envelope import Envelope
from .jobs import get_job
from .models import Kind, OutboxMessage, Status


class CapturedMessages:
    def __init__(self, alias: str) -> None:
        self._alias = alias
        self._after = self._last_id()
        self._ids: list[int] | None = None  # fixed when the block ends

    def _last_id(self) -> int:
        rows = OutboxMessage.objects.using(self._alias)
        return int(rows.aggregate(last=Max("id"))["last"] or 0)

    def _since(self, after: int) -> list[int]:
        rows = OutboxMessage.objects.using(self._alias).filter(pk__gt=after)
        return list(rows.values_list("pk", flat=True))

    def _rows(self) -> QuerySet[OutboxMessage]:
        ids = self._since(self._after) if self._ids is None else self._ids
        return OutboxMessage.objects.using(self._alias).filter(pk__in=ids)

    def _close(self) -> None:
        self._ids = self._since(self._after)

    @property
    def messages(self) -> list[OutboxMessage]:
        """The captured rows, fresh from the database, in the order they were sent."""
        return list(self._rows().order_by("id"))

    def run(self, *, limit: int = 1000) -> list[OutboxMessage]:
        """Run the captured jobs and local events, and whatever they send in turn.

        Order is the worker's: priority, then age, never past an older message
        of the same key. ``delay``/``run_at`` are ignored; expired messages are
        skipped. The first exception propagates, with that run rolled back.
        Events for other destinations (webhook, Kafka, Redis) are never sent.
        Returns the messages that ran.
        """
        ran: list[OutboxMessage] = []
        while (message := self._next()) is not None:
            if len(ran) >= limit:
                raise RuntimeError(f"Ran {limit} messages (the limit) and more keep arriving.")
            before = self._last_id()
            with transaction.atomic(using=self._alias):
                _deliver(message)
                OutboxMessage.objects.using(self._alias).filter(pk=message.pk).update(
                    status=Status.DELIVERED, attempts=1, completed_at=Now()
                )
            if self._ids is not None:
                self._ids += self._since(before)
            ran.append(message)
        return ran

    def _next(self) -> OutboxMessage | None:
        unexpired = Q(expires_at__isnull=True) | Q(expires_at__gt=Now())
        waiting = self._rows().filter(unexpired, status=Status.PENDING).order_by("id")
        heads: list[OutboxMessage] = []
        keys: set[str] = set()
        for message in waiting:
            if message.key is not None:
                if message.key in keys:
                    continue
                keys.add(message.key)
            if _runs_here(message):
                heads.append(message)
        return min(heads, key=lambda m: (-m.priority, m.pk), default=None)


def _runs_here(message: OutboxMessage) -> bool:
    if message.kind == Kind.JOB:
        return True
    config = get_settings().DESTINATIONS[message.destination]
    # Decided from the class, so an external client is never even built.
    backend = import_string(config.backend)
    return isinstance(backend, type) and issubclass(backend, LocalHandlers)


def _deliver(message: OutboxMessage) -> None:
    if message.kind == Kind.JOB:
        get_job(message.name).run(message.payload)
        return
    envelope = Envelope(
        message_id=message.message_id,
        kind=message.kind,
        name=message.name,
        payload=message.payload,
        key=message.key,
        headers=message.headers,
        attempt=1,
        max_attempts=message.max_attempts,
        created_at=message.created_at,
    )
    get_destination(message.destination).deliver(envelope)


@contextmanager
def capture_messages(*, using: str | None = None) -> Iterator[CapturedMessages]:
    """Collect the messages written while the block runs. Needs database access."""
    captured = CapturedMessages(using or get_settings().DATABASE)
    try:
        yield captured
    finally:
        captured._close()
