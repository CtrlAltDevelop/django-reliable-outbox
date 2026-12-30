"""Stop sending to a destination that keeps failing, for a while.

Without it every waiting message spends attempts on a dead endpoint, each one
perhaps a timeout long. While a breaker is open its events simply wait, their
attempts untouched. The state is per process: each worker process finds out for
itself, so nothing has to be shared or cleaned up.
"""

from __future__ import annotations

import logging
import threading
import time
from functools import cache

from django.core.signals import setting_changed
from django.dispatch import receiver

from .conf import SETTING_NAME, get_settings

logger = logging.getLogger(__name__)


class Breaker:
    def __init__(self, name: str, *, failures: int, reset: float) -> None:
        self._name = name
        self._limit = failures
        self._reset = reset
        self._lock = threading.Lock()
        self._failed = 0
        self._open_until = 0.0

    def is_open(self) -> bool:
        return time.monotonic() < self._open_until

    def succeeded(self) -> None:
        with self._lock:
            self._failed = 0

    def failed(self) -> None:
        with self._lock:
            self._failed += 1
            if self._failed < self._limit or self.is_open():
                return
            # The count stays, so one failure after the pause opens it again.
            self._open_until = time.monotonic() + self._reset
        logger.warning(
            "Destination %s failed %d times in a row; pausing it for %gs",
            self._name,
            self._failed,
            self._reset,
        )


@cache
def get_breaker(destination: str) -> Breaker | None:
    """The breaker of a destination, or None if it has no ``BREAKER``."""
    entry = get_settings().DESTINATIONS.get(destination)
    if entry is None or entry.breaker is None:
        return None
    return Breaker(destination, failures=entry.breaker.failures, reset=entry.breaker.reset)


def open_destinations() -> list[str]:
    """The destinations not to claim for right now."""
    return [
        name
        for name in get_settings().DESTINATIONS
        if (breaker := get_breaker(name)) is not None and breaker.is_open()
    ]


@receiver(setting_changed)
def _reset(*, setting: str, **kwargs: object) -> None:
    if setting == SETTING_NAME:
        get_breaker.cache_clear()
