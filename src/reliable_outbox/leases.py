"""Extending the lease of the message being run."""

from __future__ import annotations

import math
from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import dataclass

from django.db import connections

from .exceptions import LeaseLost
from .queries import Claim, extend_lease


@dataclass(frozen=True, slots=True)
class Delivery:
    alias: str
    claim: Claim
    worker: str
    lease_seconds: float
    alive: Callable[[], None] = lambda: None


# A context variable, so it follows the code into async handlers and jobs.
current_delivery: ContextVar[Delivery | None] = ContextVar("outbox_delivery", default=None)


def heartbeat(lease_seconds: float | None = None) -> bool:
    """Keep the running message leased for ``lease_seconds`` from now.

    Call it from inside a long handler or job, more often than the lease
    expires; the default is the worker's ``LEASE_SECONDS``. The extension is
    committed at once, over a separate connection, so other workers see it even
    though the handler's transaction is still open.

    Returns False, doing nothing, outside a worker (an inline call, a test).
    Raises ``LeaseLost`` if the message is no longer ours (another worker
    claimed it): let it propagate, the run's database writes are rolled back.
    From ``async def`` code use ``await sync_to_async(heartbeat)()``.
    """
    if lease_seconds is not None and not (math.isfinite(lease_seconds) and lease_seconds > 0):
        raise ValueError(f"lease_seconds must be a positive number, got {lease_seconds!r}.")
    delivery = current_delivery.get()
    if delivery is None:
        return False
    # shortcut: one connection per call, so nothing needs a lifecycle; cache it
    # per worker if someone needs to beat many times a second.
    connection = connections.create_connection(delivery.alias)
    try:
        extended = extend_lease(
            connection,
            delivery.claim,
            worker=delivery.worker,
            seconds=lease_seconds or delivery.lease_seconds,
        )
    finally:
        connection.close()
    if not extended:
        raise LeaseLost(f"Lease on {delivery.claim.envelope.name} was lost.")
    delivery.alive()  # a long handler is still a healthy worker
    return True
