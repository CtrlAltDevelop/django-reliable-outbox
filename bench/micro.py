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

from reliable_outbox import Envelope, job, publish_many  # noqa: E402
from reliable_outbox.models import OutboxMessage, Status  # noqa: E402
from reliable_outbox.worker import Worker  # noqa: E402

logging.disable(logging.CRITICAL)


@job(name="bench.job")
def noop(n: int) -> None: ...


def drain() -> None:
    Worker(notify=False).run(burst=True)
    if OutboxMessage.objects.filter(status=Status.PENDING).exists():
        raise RuntimeError("messages were left behind")


def history(rows: int = 100_000) -> None:
    """Delivered rows awaiting cleanup, as any live table has."""
    with connection.cursor() as cursor:
        cursor.execute(
            "INSERT INTO reliable_outbox_outboxmessage (message_id, kind, name, payload, headers, "
            "key, destination, status, attempts, max_attempts, backoff, locked_by, last_error, "
            "last_traceback, completed_at) "
            "SELECT gen_random_uuid(), 'event', 'bench.noop', '{}', '{}', 'k' || mod(n, 1000), "
            "'default', 'delivered', 1, 5, 'fixed', '', '', '', now() "
            "FROM generate_series(1, %s) AS n",
            [rows],
        )


def analyze() -> None:
    with connection.cursor() as cursor:
        cursor.execute("ANALYZE reliable_outbox_outboxmessage")


def timed(work: Callable[[], object]) -> str:
    started = time.perf_counter()
    work()
    return f"{time.perf_counter() - started:.2f} s"


def hot_key() -> str:
    """Drain 2,000 messages that all share one key."""
    history()
    publish_many({"event_type": "bench.noop", "payload": {}, "key": "hot"} for _ in range(2_000))
    return timed(drain)


def unkeyed() -> str:
    """Drain 5,000 messages without a key."""
    history()
    publish_many({"event_type": "bench.noop", "payload": {}} for _ in range(5_000))
    analyze()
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


class Discard:
    """An external destination that costs nothing, leaving only the outbox's own work."""

    transactional = False

    def deliver(self, envelope: Envelope) -> None: ...


def external() -> str:
    """Drain 5,000 messages to a destination outside the database."""
    destination = {"default": {"BACKEND": f"{__name__}.Discard"}}
    with override_settings(RELIABLE_OUTBOX={"DESTINATIONS": destination}):
        publish_many({"event_type": "bench.noop", "payload": {}} for _ in range(5_000))
        analyze()
        return timed(drain)


BENCHES = {b.__name__: b for b in (unkeyed, hot_key, external, bulk_unique, limits)}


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
            print(f"{name:>12}: {BENCHES[name]()}", flush=True)


if __name__ == "__main__":
    main()
