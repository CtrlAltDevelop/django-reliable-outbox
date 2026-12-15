"""``heartbeat()`` extends a running message's lease over its own connection."""

from datetime import timedelta

import pytest
from asgiref.sync import sync_to_async
from django.db import connections
from django.db.models.functions import Now

from reliable_outbox import Envelope, LeaseLost, handlers, heartbeat, publish
from reliable_outbox.models import OutboxMessage, Status
from reliable_outbox.worker import Worker
from tests.testapp.models import Handled

pytestmark = pytest.mark.django_db(transaction=True)


def leased_beyond(seconds: float) -> bool:
    """Seen from another worker's point of view: a fresh query, committed state."""
    return OutboxMessage.objects.filter(
        locked_until__gt=Now() + timedelta(seconds=seconds)
    ).exists()


def use(monkeypatch: pytest.MonkeyPatch, fn: object) -> None:
    monkeypatch.setitem(handlers._exact, "beat", [fn])


def test_heartbeat_commits_the_extension_while_the_handler_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[object] = []

    def long_running(envelope: Envelope) -> None:
        Handled.objects.create(name="before")
        seen.append(leased_beyond(100))
        seen.append(heartbeat(300))
        # A second connection sees it, so it is committed, not just ours.
        other = connections.create_connection("default")
        try:
            with other.cursor() as cursor:
                cursor.execute(
                    "SELECT locked_until > now() + interval '100 s' "
                    "FROM reliable_outbox_outboxmessage"
                )
                seen.append(cursor.fetchone()[0])
        finally:
            other.close()

    use(monkeypatch, long_running)
    publish("beat", {})
    assert Worker(lease_seconds=30).run_once() == 1

    assert seen == [False, True, True]
    assert OutboxMessage.objects.get().status == Status.DELIVERED


def test_the_extension_survives_a_failed_run_and_the_retry_clears_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fails(envelope: Envelope) -> None:
        heartbeat(300)
        raise RuntimeError("after the beat")

    use(monkeypatch, fails)
    publish("beat", {})
    Worker().run_once()

    message = OutboxMessage.objects.get()
    assert (message.status, message.locked_until) == (Status.PENDING, None)


def test_heartbeat_after_the_lease_was_taken_over_raises_and_rolls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raised: list[bool] = []

    def superseded(envelope: Envelope) -> None:
        Handled.objects.create(name="stale")
        other = connections.create_connection("default")
        try:
            with other.cursor() as cursor:
                cursor.execute("UPDATE reliable_outbox_outboxmessage SET attempts = attempts + 1")
        finally:
            other.close()
        try:
            heartbeat()
        except LeaseLost:
            raised.append(True)
            raise

    use(monkeypatch, superseded)
    publish("beat", {})
    Worker().run_once()

    assert raised == [True]
    assert not Handled.objects.exists()
    assert OutboxMessage.objects.get().status == Status.PENDING


def test_heartbeat_works_from_an_async_handler(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[bool] = []

    async def beats(envelope: Envelope) -> None:
        seen.append(await sync_to_async(heartbeat)(300))

    use(monkeypatch, beats)
    publish("beat", {})
    Worker().run_once()

    assert seen == [True]


def test_heartbeat_outside_a_delivery_does_nothing() -> None:
    assert heartbeat() is False


@pytest.mark.parametrize("seconds", [0, -1, float("nan"), float("inf")])
def test_heartbeat_rejects_a_useless_extension(seconds: float) -> None:
    with pytest.raises(ValueError, match="lease_seconds"):
        heartbeat(seconds)
