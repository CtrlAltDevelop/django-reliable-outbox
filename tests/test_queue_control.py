"""Editing and inspecting the queue: the operations and their commands."""

from __future__ import annotations

import json
import stat
import uuid
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path
from typing import Any

import pytest
from django.core.management import CommandError, call_command
from django.db.models.functions import Now
from django.test import override_settings

from reliable_outbox import publish, queries
from reliable_outbox.models import OutboxMessage
from reliable_outbox.operations import (
    cleanup,
    redirect,
    reschedule,
    set_priority,
    stats_by_name,
)
from reliable_outbox.worker import Worker
from tests.helpers import drain, make_messages, statuses
from tests.testapp.jobs import noted
from tests.testapp.models import Handled

pytestmark = pytest.mark.django_db(transaction=True)

LOCAL = {"BACKEND": "reliable_outbox.destinations.local.LocalHandlers"}
TWO = {"DESTINATIONS": {"default": LOCAL, "other": LOCAL}}


def output(*args: str) -> str:
    out = StringIO()
    call_command(*args, stdout=out)
    return out.getvalue()


def lease_one() -> int:
    (claim,) = queries.claim("default", worker="w", limit=1, lease_seconds=60)
    return claim.id


def test_reschedule_brings_a_message_forward_and_puts_it_off() -> None:
    message_id = publish("test.record", {}, delay=timedelta(days=1))
    assert Worker().run_once() == 0
    assert reschedule([message_id], delay=timedelta(hours=1)) == 1
    assert Worker().run_once() == 0
    assert reschedule([message_id]) == 1
    assert Worker().run_once() == 1
    assert reschedule([message_id]) == 0  # delivered


def test_running_messages_are_not_edited() -> None:
    make_messages(2)
    leased = lease_one()
    later = datetime(2100, 1, 1, tzinfo=UTC)
    rows = OutboxMessage.objects.all()
    assert reschedule(rows, run_at=later) == 1
    assert set_priority(rows, 5) == 1
    with override_settings(RELIABLE_OUTBOX=TWO):
        assert redirect(rows, "other") == 1
    kept = OutboxMessage.objects.get(pk=leased)
    assert (kept.priority, kept.destination, kept.run_at < later) == (0, "default", True)


def test_edits_are_checked() -> None:
    now = datetime.now(UTC)
    with pytest.raises(ValueError, match="not both"):
        reschedule([1], run_at=now, delay=timedelta(1))
    with pytest.raises(ValueError, match="timezone-aware"):
        reschedule([1], run_at=now.replace(tzinfo=None))
    with pytest.raises(ValueError, match="priority"):
        set_priority([1], 99_999)
    with pytest.raises(ValueError, match="Unknown outbox destination"):
        redirect([1], "nope")


def test_set_priority_changes_who_goes_first() -> None:
    first, second = make_messages(2)
    set_priority([second.pk], 9)
    assert lease_one() == second.pk
    assert first.pk < second.pk


@override_settings(RELIABLE_OUTBOX=TWO)
def test_redirect_moves_pending_and_dead_events_but_not_jobs() -> None:
    publish("test.record", {})
    publish("test.permanent", {})
    noted.enqueue(1)
    OutboxMessage.objects.filter(name="test.permanent").update(status="dead")
    assert redirect(OutboxMessage.objects.all(), "other") == 2
    rows = OutboxMessage.objects.order_by("id").values_list("destination", "status")
    assert list(rows) == [("other", "pending"), ("other", "dead"), ("", "pending")]


@override_settings(RELIABLE_OUTBOX=TWO)
def test_edit_commands() -> None:
    make_messages(3)
    pks = [str(pk) for pk in OutboxMessage.objects.order_by("id").values_list("pk", flat=True)]
    assert "Would reschedule 3" in output("outbox_reschedule", "--all", "--dry-run")
    assert "Rescheduled 1" in output("outbox_reschedule", pks[0], "--delay=3600")
    assert "Would change 3" in output("outbox_prioritize", "--all", "--priority=1", "--dry-run")
    assert "Changed 3" in output("outbox_prioritize", "--name=test.record", "--priority=7")
    assert "Would redirect 3" in output("outbox_redirect", "--all", "--to=other", "--dry-run")
    assert "Redirected 3" in output("outbox_redirect", "--from=default", "--to=other")
    assert "Redirected 0" in output("outbox_redirect", "--from=default", "--to=other")
    assert OutboxMessage.objects.filter(priority=7, destination="other").count() == 3
    assert OutboxMessage.objects.filter(run_at__gt=Now()).count() == 1


@pytest.mark.parametrize(
    "args",
    [
        ("outbox_reschedule",),
        ("outbox_reschedule", "1", "--at=2030-01-01"),
        ("outbox_reschedule", "1", "--delay=nan"),
        ("outbox_reschedule", "1", "--delay=1e300"),
        ("outbox_prioritize", "--priority=1"),
        ("outbox_prioritize", "1", "--priority=99999"),
        ("outbox_redirect", "--to=default"),
        ("outbox_redirect", "1", "--to=nope"),
        ("outbox_list", "--limit=0"),
        ("outbox_show", "nope"),
        ("outbox_show", "123456"),
        ("outbox_send", "a", "{"),
        ("outbox_send", "a", "{}", "--destination=nope"),
        ("outbox_send", "a", "{}", "--priority=99999"),
        ("outbox_send", "nope", "--job"),
        ("outbox_send", "tests.noted", "3", "--job"),
        ("outbox_send", "tests.noted", "[1]", "--job", "--destination=default"),
        ("outbox_schedules", "--run=nope"),
    ],
)
def test_bad_command_lines_are_refused(args: tuple[str, ...]) -> None:
    with pytest.raises(CommandError):
        output(*args)
    assert not OutboxMessage.objects.exists()


def test_list_filters_and_leaves_out_payloads() -> None:
    publish("test.record", {"secret": "hunter2"}, key="k")
    publish("test.permanent", {})
    drain()
    listed = output("outbox_list")
    assert listed.index("test.permanent") < listed.index("test.record")  # newest first
    assert "no longer exists" in listed
    assert "hunter2" not in listed
    dead = output("outbox_list", "--status=dead")
    assert "test.permanent" in dead
    assert "test.record" not in dead
    assert "test.record" in output("outbox_list", "--key=k", "--name=test.record", "--limit=1")


def test_show_prints_everything_by_either_id() -> None:
    message_id = publish("test.record", {"seq": 1}, headers={"a": "b"})
    row = OutboxMessage.objects.get()
    shown = json.loads(output("outbox_show", str(message_id)))
    assert (shown["payload"], shown["headers"], shown["id"]) == ({"seq": 1}, {"a": "b"}, row.pk)
    assert json.loads(output("outbox_show", str(row.pk))) == shown


def test_send_publishes_events_and_enqueues_jobs() -> None:
    message_id = output("outbox_send", "test.record", '{"seq": 4}', "--key=k", "--priority=3")
    event = OutboxMessage.objects.get(message_id=uuid.UUID(message_id.strip()))
    assert (event.payload, event.key, event.priority) == ({"seq": 4}, "k", 3)
    output("outbox_send", "tests.noted", "[7]", "--job")
    output("outbox_send", "tests.noted", '{"value": 8}', "--job", "--delay=3600")
    drain()
    assert sorted(Handled.objects.values_list("name", "seq")) == [("noted", 7), ("test.record", 4)]
    assert OutboxMessage.objects.get(status="pending").priority == 5  # the job's own default


@override_settings(RELIABLE_OUTBOX={"REQUIRE_TRANSACTION": True})
def test_send_works_where_code_must_use_a_transaction() -> None:
    output("outbox_send", "test.record", "{}")
    assert OutboxMessage.objects.count() == 1


def test_stats_can_be_broken_down_by_name() -> None:
    make_messages(3)
    publish("test.permanent", {}, max_attempts=1)
    noted.enqueue_with(args=[1], delay=timedelta(hours=1))
    OutboxMessage.objects.filter(name="test.permanent").update(status="dead")
    OutboxMessage.objects.filter(name="test.record").update(run_at=Now() - timedelta(seconds=90))
    lease_one()

    record, dead, job = stats_by_name()
    assert (record.name, record.ready, record.in_flight) == ("test.record", 2, 1)
    assert record.oldest_ready_seconds is not None
    assert record.oldest_ready_seconds >= 90
    assert (dead.name, dead.dead, dead.ready) == ("test.permanent", 1, 0)
    assert (job.kind, job.scheduled, job.oldest_ready_seconds) == ("job", 1, None)

    assert "test.permanent" in output("outbox_stats", "--by-name")
    names = json.loads(output("outbox_stats", "--by-name", "--json"))["by_name"]
    assert [n["name"] for n in names] == ["test.record", "test.permanent", "tests.noted"]


def test_cleanup_can_archive_what_it_deletes(tmp_path: Path) -> None:
    make_messages(5)
    OutboxMessage.objects.filter(payload__seq__lt=4).update(
        status="delivered", completed_at=Now() - timedelta(hours=2)
    )
    file = tmp_path / "outbox.jsonl"
    file_args = (f"--archive={file}", "--older-than=1", "--batch-size=3")
    assert "Deleted 4" in output("outbox_cleanup", *file_args)
    assert "Deleted 0" in output("outbox_cleanup", *file_args)
    rows = [json.loads(line) for line in file.read_text().splitlines()]
    assert sorted(row["payload"]["seq"] for row in rows) == [0, 1, 2, 3]
    assert rows[0]["message_id"]
    assert stat.S_IMODE(file.stat().st_mode) == 0o600
    assert statuses() == {"pending": 1}


def test_nothing_is_deleted_when_the_archive_cannot_be_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_messages(1)
    OutboxMessage.objects.update(status="delivered", completed_at=Now() - timedelta(hours=2))
    with pytest.raises(CommandError, match="archive"):
        output("outbox_cleanup", f"--archive={tmp_path}/missing/x", "--older-than=1")

    def full(fd: int) -> Any:
        raise OSError("No space left on device")

    monkeypatch.setattr("os.fsync", full)
    with pytest.raises(OSError, match="No space"):
        cleanup(older_than=timedelta(hours=1), archive=tmp_path / "x")
    assert statuses() == {"delivered": 1}
