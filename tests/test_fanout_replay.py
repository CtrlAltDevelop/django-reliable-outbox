from datetime import timedelta

import pytest
from django.core.management import CommandError, call_command
from django.db import transaction
from django.test import override_settings
from django.utils import timezone

from reliable_outbox import publish, publish_fanout
from reliable_outbox.models import OutboxMessage, Status
from reliable_outbox.operations import replay
from tests.helpers import drain
from tests.testapp.models import Handled

pytestmark = pytest.mark.django_db(transaction=True)

TWO = {
    "DESTINATIONS": {
        name: {"BACKEND": "reliable_outbox.destinations.local.LocalHandlers"}
        for name in ("default", "other")
    }
}


@override_settings(RELIABLE_OUTBOX=TWO)
def test_fanout_writes_one_row_per_destination() -> None:
    ids = publish_fanout("test.record", {"seq": 1}, destinations=["default", "other", "default"])

    rows = dict(OutboxMessage.objects.values_list("destination", "message_id"))
    assert rows == ids
    assert set(ids) == {"default", "other"}


@pytest.mark.parametrize("destinations", [[], "default", [""], ["default", "nope"]])
def test_fanout_rejects_bad_destinations_and_writes_nothing(destinations: list[str]) -> None:
    with pytest.raises(Exception, match=r"destination"):
        publish_fanout("test.record", {}, destinations=destinations)
    assert not OutboxMessage.objects.exists()


def test_event_unique_key_skips_and_debounces() -> None:
    first = publish("test.record", {"seq": 1}, unique_key="u", delay=timedelta(hours=1))
    assert publish("test.record", {"seq": 2}, unique_key="u") == first
    assert OutboxMessage.objects.get().payload == {"seq": 1}

    again = publish(
        "test.record",
        {"seq": 3},
        unique_key="u",
        on_conflict="replace",
        delay=timedelta(hours=1),
    )

    assert again == first
    assert OutboxMessage.objects.get().payload == {"seq": 3}


def test_replay_queues_ordered_copies_of_delivered_messages() -> None:
    with transaction.atomic():
        originals = [publish("test.record", {"seq": i}, key="k") for i in range(3)]
    drain()
    publish("test.record", {"seq": 99}, delay=timedelta(hours=1))

    assert replay(key="k") == 3

    copies = list(OutboxMessage.objects.filter(headers__has_key="replay_of").order_by("id"))
    assert [c.headers["replay_of"] for c in copies] == [str(i) for i in originals]
    assert all(c.status == Status.PENDING and c.attempts == 0 for c in copies)
    drain()
    assert list(Handled.objects.order_by("id").values_list("seq", flat=True)) == [0, 1, 2] * 2


def test_replay_filters_by_time_and_needs_a_filter() -> None:
    publish("test.record", {"seq": 1})
    drain()

    assert replay(since=timezone.now() + timedelta(minutes=1)) == 0
    assert replay(name="test.record", until=timezone.now() + timedelta(minutes=1)) == 1
    with pytest.raises(ValueError, match="what to replay"):
        replay()
    with pytest.raises(ValueError, match="timezone-aware"):
        replay(since=timezone.now().replace(tzinfo=None))
    with pytest.raises(CommandError):
        call_command("outbox_replay")


def test_replay_command_dry_run_writes_nothing(capsys: pytest.CaptureFixture[str]) -> None:
    publish("test.record", {"seq": 1})
    drain()

    call_command("outbox_replay", "--name", "test.record", "--dry-run")

    assert "Would replay 1" in capsys.readouterr().out
    assert OutboxMessage.objects.count() == 1
