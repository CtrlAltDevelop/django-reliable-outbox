"""Try several destinations in turn until one takes the event."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from contextlib import nullcontext

from django.db import transaction

from reliable_outbox.awaiting import resolve
from reliable_outbox.conf import SETTING_NAME, get_settings
from reliable_outbox.envelope import Envelope
from reliable_outbox.exceptions import CancelMessage, LeaseLost, PermanentError
from reliable_outbox.leases import current_delivery

from . import get_destination

logger = logging.getLogger(__name__)


class FallbackDestination:
    """``OPTIONS``: ``destinations``, two or more names from ``DESTINATIONS``, in order.

    The next one is tried when the one before raises. ``PermanentError`` means
    the message itself is bad, so it goes straight to dead. If all fail, the last
    error counts as the attempt's failure and the next attempt starts over with
    the first. A destination that failed late may still have taken the event.
    """

    def __init__(self, *, destinations: Sequence[str]) -> None:
        names = [] if isinstance(destinations, str) else list(destinations)
        configured = get_settings().DESTINATIONS
        if len(names) < 2 or len(set(names)) < len(names):
            raise ValueError("FallbackDestination needs two or more different 'destinations'.")
        for name in names:
            if name not in configured:
                raise ValueError(f"{SETTING_NAME}['DESTINATIONS'] has no {name!r} entry.")
            if configured[name].backend.rpartition(".")[2] == type(self).__name__:
                raise ValueError("A FallbackDestination cannot contain another one.")
        self._targets = [(name, get_destination(name)) for name in names]
        self.transactional = any(_transactional(target) for _, target in self._targets)

    def deliver(self, envelope: Envelope) -> None:
        delivery = current_delivery.get()
        alias = get_settings().DATABASE if delivery is None else delivery.alias
        last = len(self._targets) - 1
        for index, (name, target) in enumerate(self._targets):
            # A savepoint, so what a failed one wrote does not commit with the next.
            block = transaction.atomic(using=alias) if _transactional(target) else nullcontext()
            try:
                with block:
                    resolve(target.deliver(envelope))  # type: ignore[func-returns-value]
                return
            except (PermanentError, CancelMessage, LeaseLost):
                raise
            except Exception:
                if index == last:
                    raise
                logger.warning(
                    "Destination %s failed for %s; trying the next",
                    name,
                    envelope.message_id,
                    exc_info=True,
                )


def _transactional(target: object) -> bool:
    return bool(getattr(target, "transactional", True))
