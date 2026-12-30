"""Time zones, overlap, names and macros in SCHEDULES, and running one by hand."""

from __future__ import annotations

from datetime import UTC, datetime
from io import StringIO
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from django.core.exceptions import ImproperlyConfigured
from django.core.management import call_command
from django.db.models.functions import Now
from django.test import override_settings

from reliable_outbox import schedules
from reliable_outbox.conf import get_settings
from reliable_outbox.cron import Cron
from reliable_outbox.models import OutboxMessage, ScheduleState
from reliable_outbox.operations import trigger_schedule
from tests.helpers import drain

START = datetime(2026, 1, 1, 10, 30, 15, tzinfo=UTC)  # a Thursday
BERLIN = ZoneInfo("Europe/Berlin")  # clocks move at 01:00 UTC on 29 March and 25 October


def runs(expression: str, start: datetime, count: int, zone: ZoneInfo = BERLIN) -> list[str]:
    cron = Cron.parse(expression, tz=zone)
    found = []
    for _ in range(count):
        start = cron.next_after(start)
        assert start.utcoffset() == UTC.utcoffset(None)
        found.append(start.strftime("%d %H:%M"))
    return found


@pytest.mark.parametrize(
    ("expression", "same_as"),
    [
        ("0 9 * * mon-fri", "0 9 * * 1-5"),
        ("0 9 * * FRI-SUN", "0 9 * * 5-7"),
        ("0 9 * * sun", "0 9 * * 0"),
        ("0 9 * * sun-tue", "0 9 * * 0-2"),
        ("0 0 1 jan,Jul *", "0 0 1 1,7 *"),
        ("@hourly", "0 * * * *"),
        ("@Daily", "0 0 * * *"),
        ("@weekly", "0 0 * * 0"),
        ("@monthly", "0 0 1 * *"),
        ("@yearly", "0 0 1 1 *"),
    ],
)
def test_names_and_macros(expression: str, same_as: str) -> None:
    assert Cron.parse(expression) == Cron.parse(same_as)


@pytest.mark.parametrize("bad", ["@often", "0 0 * * noday", "jan 0 * * *", "0 0 * mon *"])
def test_unknown_names_are_refused(bad: str) -> None:
    with pytest.raises(ValueError, match="cron"):
        Cron.parse(bad)


def test_local_time_follows_daylight_saving() -> None:
    assert runs("0 9 * * *", datetime(2026, 3, 27, 12, tzinfo=UTC), 3) == [
        "28 08:00",
        "29 07:00",
        "30 07:00",
    ]


def test_a_skipped_time_runs_once_and_later() -> None:
    # 02:30 does not exist on the 29th; it runs at 03:30 local.
    start = datetime(2026, 3, 28, 12, tzinfo=UTC)
    assert runs("30 2 * * *", start, 2) == ["29 01:30", "30 00:30"]


def test_a_repeated_time_runs_once() -> None:
    start = datetime(2026, 10, 24, 12, tzinfo=UTC)
    assert runs("30 2 * * *", start, 2) == ["25 00:30", "26 01:30"]


def test_every_hour_means_every_hour_through_both_changes() -> None:
    spring = datetime(2026, 3, 29, 0, 0, tzinfo=UTC)
    assert runs("30 * * * *", spring, 3) == ["29 00:30", "29 01:30", "29 02:30"]
    autumn = datetime(2026, 10, 24, 23, 45, tzinfo=UTC)
    assert runs("30 * * * *", autumn, 3) == ["25 00:30", "25 01:30", "25 02:30"]


def configured(**entry: Any) -> Any:
    return override_settings(RELIABLE_OUTBOX={"SCHEDULES": {"s": entry}})


def test_the_time_zone_is_part_of_the_schedule() -> None:
    with configured(event="a", cron="0 9 * * *", timezone="Europe/Berlin"):
        config = get_settings().SCHEDULES["s"]
        assert config.spec == "cron=0 9 * * * tz=Europe/Berlin"
        assert config.cron is not None
        assert config.cron.next_after(START) == datetime(2026, 1, 2, 8, tzinfo=UTC)
    with configured(event="a", cron="0 9 * * *"):
        assert get_settings().SCHEDULES["s"].spec == "cron=0 9 * * *"


@pytest.mark.parametrize(
    "entry",
    [
        {"cron": "0 9 * * *", "timezone": "Mars/Base"},
        {"cron": "0 9 * * *", "timezone": "../etc/passwd"},
        {"every": 5, "timezone": "UTC"},
        {"every": 5, "overlap": "no"},
    ],
)
def test_bad_options_are_refused(entry: dict[str, Any]) -> None:
    with configured(event="a", **entry), pytest.raises(ImproperlyConfigured, match="SCHEDULES"):
        get_settings()


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(("overlap", "expected"), [(True, 2), (False, 1)])
def test_a_schedule_can_wait_for_its_previous_run(overlap: bool, expected: int) -> None:
    with configured(job="tests.noted", args=[1], every=60, overlap=overlap):
        schedules.run_due("default")
        for _ in range(2):
            ScheduleState.objects.update(next_run_at=Now())
            assert schedules.run_due("default") == 1
        assert OutboxMessage.objects.count() == expected
        drain()
        ScheduleState.objects.update(next_run_at=Now())
        schedules.run_due("default")
        assert OutboxMessage.objects.count() == expected + 1


@pytest.mark.django_db(transaction=True)
@override_settings(
    RELIABLE_OUTBOX={
        "REQUIRE_TRANSACTION": True,
        "SCHEDULES": {"s": {"event": "test.record", "every": 60}},
    }
)
def test_a_schedule_can_be_run_where_code_must_use_a_transaction() -> None:
    trigger_schedule("s")
    assert OutboxMessage.objects.count() == 1


@pytest.mark.django_db(transaction=True)
def test_a_schedule_can_be_listed_and_run_by_hand() -> None:
    def command(*args: str) -> str:
        out = StringIO()
        call_command("outbox_schedules", *args, stdout=out)
        return out.getvalue()

    with configured(event="test.record", payload={"seq": 1}, cron="@daily"):
        assert "last never, next when a worker starts" in command()
        schedules.run_due("default")
        due = ScheduleState.objects.get().next_run_at
        assert f"next {due.isoformat()}" in command()
        message_id = command("--run=s").strip()
        assert ScheduleState.objects.get().next_run_at == due
        with pytest.raises(LookupError, match="nope"):
            trigger_schedule("nope")
    row = OutboxMessage.objects.get()
    assert (str(row.message_id), row.payload) == (message_id, {"seq": 1})
