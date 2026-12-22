"""Schedules, pauses and limits: everything workers have to agree on."""

import threading
import time
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest
from django.core.exceptions import ImproperlyConfigured
from django.core.management import CommandError, call_command
from django.db import connections
from django.db.models.functions import Now
from django.test import override_settings

from reliable_outbox import publish, schedules
from reliable_outbox.conf import load
from reliable_outbox.limits import claim_batch
from reliable_outbox.models import OutboxMessage, ScheduleState, Status
from reliable_outbox.operations import pause, paused, resume
from reliable_outbox.queries import NO_FILTER, Claim
from reliable_outbox.worker import Worker
from tests.helpers import drain, make_messages, statuses

pytestmark = pytest.mark.django_db(transaction=True)


def together(count: int, target: Callable[[int], Any]) -> list[Any]:
    """Run ``target`` in ``count`` threads that start at the same moment."""
    barrier = threading.Barrier(count)
    results: list[Any] = []
    errors: list[BaseException] = []

    def run(index: int) -> None:
        try:
            barrier.wait()
            results.append(target(index))
        except BaseException as exc:
            errors.append(exc)
        finally:
            connections.close_all()

    threads = [threading.Thread(target=run, args=(i,)) for i in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    return results


def claim(worker: str = "w", limit: int = 10) -> list[Claim]:
    return claim_batch(
        "default", turn=1, limit=limit, only=NO_FILTER, worker=worker, lease_seconds=60
    )


def make_due() -> None:
    ScheduleState.objects.update(next_run_at=Now() - timedelta(seconds=1))


SCHEDULED = {
    "SCHEDULES": {
        "beat": {"event": "test.record", "every": 60, "payload": {"seq": 1}},
        "nightly": {"job": "tests.noted", "cron": "0 3 * * *", "args": [1]},
    }
}


@override_settings(RELIABLE_OUTBOX=SCHEDULED)
def test_due_schedule_is_enqueued_once_across_workers() -> None:
    assert schedules.run_due("default") == 0  # first sight only records the time
    assert not OutboxMessage.objects.exists()

    for _ in range(5):
        make_due()
        OutboxMessage.objects.all().delete()
        fired = together(8, lambda i: schedules.run_due("default"))
        assert sum(fired) == 2
        assert sorted(OutboxMessage.objects.values_list("name", flat=True)) == [
            "test.record",
            "tests.noted",
        ]
    assert schedules.run_due("default") == 0


@override_settings(RELIABLE_OUTBOX=SCHEDULED)
def test_missed_runs_collapse_and_keep_the_beat() -> None:
    schedules.run_due("default")
    ScheduleState.objects.filter(name="beat").update(next_run_at=Now() - timedelta(seconds=605))

    assert schedules.run_due("default") == 1

    state = ScheduleState.objects.get(name="beat")
    assert state.last_run_at is not None
    ahead = (state.next_run_at - state.last_run_at).total_seconds()
    assert 50 < ahead < 56


@override_settings(
    RELIABLE_OUTBOX={"SCHEDULES": {"gone": {"job": "no.such.job", "every": 1}}},
)
def test_a_broken_schedule_is_logged_and_left_due(caplog: pytest.LogCaptureFixture) -> None:
    schedules.run_due("default")
    make_due()

    Worker().run(burst=True)

    assert "could not be enqueued" in caplog.text
    assert not OutboxMessage.objects.exists()


@pytest.mark.parametrize(
    "entry",
    [
        {"every": 5},
        {"job": "a", "event": "b", "every": 5},
        {"job": "a"},
        {"job": "a", "every": 0},
        {"job": "a", "cron": "nope"},
        {"job": "a", "every": 5, "extra": 1},
        {"job": "a", "every": 5, "args": "x"},
    ],
)
def test_bad_schedule_settings(entry: dict[str, Any]) -> None:
    with pytest.raises(ImproperlyConfigured, match="SCHEDULES"):
        load({"SCHEDULES": {"s": entry}})


@pytest.mark.parametrize("entry", [{}, {"rate": "0/s"}, {"rate": "5/w"}, {"concurrency": 0}])
def test_bad_limit_settings(entry: dict[str, Any]) -> None:
    with pytest.raises(ImproperlyConfigured, match="LIMITS"):
        load({"LIMITS": {"a": entry}})


def test_paused_name_waits_and_still_holds_its_key() -> None:
    publish("test.record", {"seq": 1}, key="k")
    publish("audit.x", {}, key="k")
    publish("audit.y", {})
    pause(name="test.record", by="me")
    pause(name="test.record")  # harmless

    drain()

    assert statuses() == {"pending": 2, "delivered": 1}
    assert [(p.value, p.paused_by) for p in paused()] == [("test.record", "me")]
    assert resume(name="test.record")
    assert not resume(name="test.record")
    drain()
    assert statuses() == {"delivered": 3}


def test_paused_destination_and_commands(capsys: pytest.CaptureFixture[str]) -> None:
    publish("test.record", {"seq": 1})
    call_command("outbox_pause", "--destination", "default")
    call_command("outbox_pause")
    assert "destination default" in capsys.readouterr().out

    Worker().run(burst=True)
    assert statuses() == {"pending": 1}

    call_command("outbox_resume", "--destination", "default")
    Worker().run(burst=True)
    assert statuses() == {"delivered": 1}
    for command, args in (
        ("outbox_resume", ["--destination", "default"]),
        ("outbox_pause", ["--destination", "nope"]),
        ("outbox_pause", ["--name", "a", "--destination", "default"]),
    ):
        with pytest.raises(CommandError):
            call_command(command, *args)


@override_settings(RELIABLE_OUTBOX={"LIMITS": {"test.record": {"concurrency": 3}}})
def test_concurrency_cap_holds_across_racing_workers() -> None:
    make_messages(60)
    for _ in range(5):
        batches = together(8, lambda i: claim(f"w{i}"))
        assert sum(map(len, batches)) == 3
        OutboxMessage.objects.filter(locked_until__isnull=False).update(
            status=Status.DELIVERED, locked_until=None
        )


@override_settings(RELIABLE_OUTBOX={"LIMITS": {"test.record": {"rate": "4/h"}}})
def test_rate_limit_holds_across_racing_workers() -> None:
    make_messages(60)

    batches = together(8, lambda i: claim(f"w{i}"))

    assert sum(map(len, batches)) == 4
    assert claim() == []


@override_settings(RELIABLE_OUTBOX={"LIMITS": {"test.record": {"rate": "20/s"}}})
def test_rate_limit_refills() -> None:
    make_messages(60)
    assert len(claim(limit=50)) == 20
    time.sleep(0.25)
    assert 4 <= len(claim(limit=50)) <= 10


@override_settings(RELIABLE_OUTBOX={"LIMITS": {"test.record": {"concurrency": 1}}})
def test_limited_and_unlimited_names_share_a_batch_by_priority() -> None:
    make_messages(3)
    publish("audit.x", {}, priority=5)

    batch = claim()

    assert [c.envelope.name for c in batch] == ["audit.x", "test.record"]


@override_settings(RELIABLE_OUTBOX={"LIMITS": {"test.record": {"concurrency": 1}}})
def test_key_order_holds_between_limited_and_unlimited_names() -> None:
    publish("audit.x", {}, key="k")
    publish("test.record", {"seq": 1}, key="k")

    assert [c.envelope.name for c in claim()] == ["audit.x"]
