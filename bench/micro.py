"""Single-process measurements of one code path each, for before/after comparisons.

    uv run python bench/micro.py                 # all of them
    uv run python bench/micro.py hot_key

Unlike ``run.py`` these run the worker inline, so they show the cost of a path,
not what a fleet of workers reaches.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "bench.settings")

import django  # noqa: E402

django.setup()

from django.core.management import call_command  # noqa: E402
from django.db import connection  # noqa: E402
from django.test import override_settings  # noqa: E402
from django.test.utils import CaptureQueriesContext  # noqa: E402

from reliable_outbox import Envelope, handler, heartbeat, job, publish, publish_many  # noqa: E402
from reliable_outbox.models import OutboxMessage, Status  # noqa: E402
from reliable_outbox.worker import Worker  # noqa: E402

logging.disable(logging.CRITICAL)


@job(name="bench.job")
def noop(n: int) -> None: ...


@handler("bench.beat")
def beat(envelope: Envelope) -> None:
    for _ in range(envelope.payload["beats"]):
        heartbeat()


def drain() -> None:
    Worker(notify=False).run(burst=True)
    if OutboxMessage.objects.filter(status=Status.PENDING).exists():
        raise RuntimeError("messages were left behind")


def timed(work: Callable[[], object]) -> str:
    started = time.perf_counter()
    work()
    return f"{time.perf_counter() - started:.2f} s"


def hot_key() -> str:
    """Drain 2,000 messages that all share one key."""
    publish_many({"event_type": "bench.noop", "payload": {}, "key": "hot"} for _ in range(2_000))
    return timed(drain)


def unkeyed() -> str:
    """Drain 5,000 messages without a key."""
    publish_many({"event_type": "bench.noop", "payload": {}} for _ in range(5_000))
    return timed(drain)


def bulk_unique() -> str:
    """``enqueue_many`` of 2,000 jobs, each with a ``unique_key``."""
    calls = [{"args": [n], "unique_key": str(n)} for n in range(2_000)]
    with CaptureQueriesContext(connection) as queries:
        took = timed(lambda: noop.enqueue_many(calls))
    return f"{took}, {len(queries)} queries"


def limits() -> str:
    """300 claims with 20 idle names in LIMITS."""
    names = {f"idle.{n}": {"rate": "10/s"} for n in range(20)}
    with override_settings(RELIABLE_OUTBOX={"LIMITS": names}):
        worker = Worker(notify=False)
        return timed(lambda: [worker.run_once() for _ in range(300)])


def heartbeats() -> str:
    """One handler calling ``heartbeat()`` 200 times."""
    publish("bench.beat", {"beats": 200})
    return timed(drain)


class Discard:
    """An external destination that costs nothing, leaving only the outbox's own work."""

    transactional = False

    def deliver(self, envelope: Envelope) -> None: ...


def external() -> str:
    """Drain 5,000 messages to a destination outside the database."""
    destination = {"default": {"BACKEND": f"{__name__}.Discard"}}
    with override_settings(RELIABLE_OUTBOX={"DESTINATIONS": destination}):
        publish_many({"event_type": "bench.noop", "payload": {}} for _ in range(5_000))
        return timed(drain)


BENCHES = {b.__name__: b for b in (unkeyed, hot_key, external, bulk_unique, limits, heartbeats)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("names", nargs="*", choices=[*BENCHES, []], metavar="NAME")
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()
    call_command("migrate", verbosity=0)
    for name in args.names or BENCHES:
        for _ in range(args.repeat):
            with connection.cursor() as cursor:
                cursor.execute("TRUNCATE reliable_outbox_outboxmessage")
                cursor.execute("ANALYZE reliable_outbox_outboxmessage")
            print(f"{name:>12}: {BENCHES[name]()}", flush=True)


if __name__ == "__main__":
    main()
