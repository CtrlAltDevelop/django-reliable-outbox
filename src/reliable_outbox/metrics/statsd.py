"""StatsD metrics over UDP, from the process that runs the worker.

    from reliable_outbox.metrics import statsd
    statsd.install("127.0.0.1", 8125)

Sends ``outbox.delivered``, ``outbox.failed`` and ``outbox.dead_lettered``
counters and ``outbox.run`` and ``outbox.queued`` timers. Kind and name are
part of the metric's name (``outbox.delivered.event.order_created``), or tags
with ``tags=True`` (DogStatsD, Telegraf, statsd_exporter). Queue depth is not
sent: it belongs to the database, not to a worker.
"""

from __future__ import annotations

import logging
import re
import socket
from typing import Any

from reliable_outbox.signals import message_dead_lettered, message_delivered, message_failed

logger = logging.getLogger(__name__)

_UID = "reliable_outbox.metrics.statsd"
# Separators in the protocol, or in metric names on the server.
_UNSAFE = re.compile(r"[^A-Za-z0-9_-]+")


def install(
    host: str = "127.0.0.1", port: int = 8125, *, prefix: str = "outbox", tags: bool = False
) -> None:
    """Connect the signal receivers. Calling it again changes nothing."""
    family, kind, protocol, _, address = socket.getaddrinfo(host, port, type=socket.SOCK_DGRAM)[0]
    sock = socket.socket(family, kind, protocol)
    sock.setblocking(False)

    def send(envelope: Any, *metrics: tuple[str, str]) -> None:
        name = _UNSAFE.sub("_", envelope.name)
        path = "" if tags else f".{envelope.kind}.{name}"
        suffix = f"|#kind:{envelope.kind},name:{name}" if tags else ""
        lines = [f"{prefix}.{metric}{path}:{value}{suffix}" for metric, value in metrics]
        try:
            sock.sendto("\n".join(lines).encode(), address)
        except OSError:  # metrics are best effort
            logger.debug("Could not send StatsD metrics", exc_info=True)

    def on_delivered(*, envelope: Any, duration: float, queued_for: float, **_: Any) -> None:
        send(
            envelope,
            ("delivered", "1|c"),
            ("run", f"{duration * 1000:.3f}|ms"),
            ("queued", f"{queued_for * 1000:.3f}|ms"),
        )

    def on_failed(*, envelope: Any, **_: Any) -> None:
        send(envelope, ("failed", "1|c"))

    def on_dead(*, envelope: Any, **_: Any) -> None:
        send(envelope, ("dead_lettered", "1|c"))

    message_delivered.connect(on_delivered, weak=False, dispatch_uid=f"{_UID}.delivered")
    message_failed.connect(on_failed, weak=False, dispatch_uid=f"{_UID}.failed")
    message_dead_lettered.connect(on_dead, weak=False, dispatch_uid=f"{_UID}.dead")
