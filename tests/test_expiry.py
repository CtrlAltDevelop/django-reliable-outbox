"""``expires_at``: never delivered after it, and never in anyone's way."""

import time
from datetime import UTC, datetime, timedelta

import pytest
from django.db import connections
from django.db.models.functions import Now

from reliable_outbox import publish, queries
from reliable_outbox.models import OutboxMessage, Status
from reliable_outbox.operations import requeue, stats
from reliable_outbox.worker import Worker
from tests.testapp.jobs import noted
from tests.testapp.models import Handled

pytestmark = pytest.mark.django_db(transaction=True)


def in_seconds(seconds: float) -> datetime:
    return datetime.now(UTC) + timedelta(seconds=seconds)


def work() -> None:
    Worker().run(burst=True)


def handled() -> list[int | None]:
    return list(Handled.objects.order_by("id").values_list("seq", flat=True))


def expire_all() -> None:
    OutboxMessage.objects.update(expires_at=Now() - timedelta(seconds=1))


def test_an_unexpired_message_is_delivered() -> None:
    publish("test.record", {"seq": 1}, expires_at=in_seconds(60))
    noted.enqueue_with(args=[2], expires_at=in_seconds(60))
    work()
    assert set(handled()) == {1, 2}


def test_an_expired_message_is_cancelled_instead_of_delivered() -> None:
    publish("test.record", {"seq": 1}, expires_at=in_seconds(-1))
    work()

    message = OutboxMessage.objects.get()
    assert (message.status, message.cancel_reason, message.cancelled_by) == (
        Status.CANCELLED,
        "expired",
        "expiry",
    )
    assert message.completed_at is not None
    assert handled() == []


@pytest.mark.parametrize("status", [Status.PENDING, Status.DEAD])
def test_an_expired_head_does_not_block_its_key_even_before_the_sweep(status: str) -> None:
    publish("test.record", {"seq": 1}, key="k")
    OutboxMessage.objects.update(status=status)
    expire_all()
    publish("test.record", {"seq": 2}, key="k")

    claims = queries.claim("default", worker="w", limit=5, lease_seconds=60)

    assert [c.envelope.payload["seq"] for c in claims] == [2]


def test_an_expired_message_still_running_keeps_its_key() -> None:
    publish("test.record", {"seq": 1}, key="k")
    queries.claim("default", worker="w", limit=1, lease_seconds=60)
    expire_all()
    publish("test.record", {"seq": 2}, key="k")

    assert queries.claim("default", worker="x", limit=5, lease_seconds=60) == []
    work()
    assert OutboxMessage.objects.filter(status=Status.CANCELLED).count() == 0


def test_expiry_during_backoff_stops_the_retries() -> None:
    publish("test.record", {"seq": 1, "fail_attempts": 99}, expires_at=in_seconds(0.4))
    Worker().run_once()
    time.sleep(0.5)
    work()
    message = OutboxMessage.objects.get()
    assert (message.status, message.attempts) == (Status.CANCELLED, 1)


def test_a_claimed_message_that_expires_before_its_turn_is_not_started() -> None:
    publish("test.record", {"seq": 1, "sleep": 0.5})
    publish("test.record", {"seq": 2}, expires_at=in_seconds(0.3))

    Worker(batch_size=2).run_once()

    assert handled() == [1]
    second = OutboxMessage.objects.get(payload__seq=2)
    assert (second.status, second.attempts, second.locked_until) == (Status.PENDING, 0, None)


def test_an_expired_twin_does_not_swallow_a_new_unique_job() -> None:
    first = noted.enqueue_with(args=[1], unique_key="u", expires_at=in_seconds(-1))
    second = noted.enqueue_with(args=[2], unique_key="u")

    assert second != first
    assert OutboxMessage.objects.get(message_id=first).status == Status.CANCELLED


def test_replace_takes_the_new_expiry() -> None:
    noted.enqueue_with(args=[1], unique_key="u", expires_at=in_seconds(60))
    noted.enqueue_with(args=[2], unique_key="u", on_conflict="replace")
    assert OutboxMessage.objects.get().expires_at is None


def test_expired_rows_are_neither_backlog_nor_requeueable() -> None:
    publish("test.record", {}, expires_at=in_seconds(-1))
    assert (stats().ready, stats().oldest_ready_seconds) == (0, None)

    OutboxMessage.objects.update(status=Status.DEAD)
    assert requeue(OutboxMessage.objects.all()) == 0


def test_expires_at_must_be_aware() -> None:
    with pytest.raises(ValueError, match="expires_at"):
        publish("test.record", {}, expires_at=datetime(2030, 1, 1))


@pytest.mark.parametrize("key", ["k", None])
def test_an_expired_run_that_outlived_its_lease_only_commits_if_nothing_could_pass_it(
    key: str | None,
) -> None:
    # Wide margins: on a busy machine the run itself may start half a second late.
    publish("test.record", {"seq": 1, "sleep": 2.5}, key=key, expires_at=in_seconds(2))

    Worker(lease_seconds=2).run_once()

    # Keyed: the next of its key was free to start, so this late write must not land.
    assert handled() == ([] if key else [1])


def test_a_late_ack_or_heartbeat_cannot_follow_a_successor_of_its_key() -> None:
    publish("test.record", {"seq": 1}, key="k")
    [stale] = queries.claim("default", worker="w", limit=1, lease_seconds=60)
    OutboxMessage.objects.update(locked_until=Now() - timedelta(seconds=1))
    expire_all()
    publish("test.record", {"seq": 2}, key="k")
    assert len(queries.claim("default", worker="x", limit=1, lease_seconds=60)) == 1

    assert not queries.extend_lease(connections["default"], stale, worker="w", seconds=60)
    assert not queries.mark_delivered("default", stale, worker="w")
