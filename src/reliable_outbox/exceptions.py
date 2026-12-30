import math
from datetime import timedelta


class PermanentError(Exception):
    """Raise from a handler or job when retrying cannot help.

    The message goes straight to the dead-letter state with this error as its
    reason, instead of burning through its remaining attempts. Use it for input
    that will never be valid (a 404 for a deleted customer, a schema mismatch),
    not for outages, which are exactly what retries are for.
    """


class CancelMessage(Exception):
    """Raise from a handler or job when the work is no longer wanted.

    The message ends as ``cancelled`` with ``reason``, not dead: nobody has to
    look at it, and it stops holding its ``key``. The run's database writes roll
    back.
    """

    def __init__(self, reason: str = "") -> None:
        self.reason = reason
        super().__init__(reason)


class PayloadTooLarge(ValueError):
    """The payload is over ``MAX_PAYLOAD_BYTES``."""


class LeaseLost(Exception):
    """Our lease expired and another worker re-claimed the message mid-run."""


class WorkerLost(Exception):
    """Every attempt ended with the worker dying or losing its lease mid-run."""


class JobTimeout(TimeoutError):
    """A job ran past its ``timeout``. Retried like any other failure."""


class RetryLater(Exception):
    """Raise from a handler or job to choose when the next attempt happens.

    ``delay`` is a ``timedelta`` or seconds, capped at ``BACKOFF_MAX_SECONDS``.
    The run counts as an attempt and its database writes roll back, so the
    message is dead-lettered once ``max_attempts`` is used up.
    """

    def __init__(self, delay: timedelta | float, message: str = "") -> None:
        seconds = delay.total_seconds() if isinstance(delay, timedelta) else float(delay)
        if math.isnan(seconds) or seconds < 0:
            raise ValueError(f"delay must not be negative, got {delay!r}.")
        self.delay = seconds
        super().__init__(message or f"retry in {seconds:g}s")
