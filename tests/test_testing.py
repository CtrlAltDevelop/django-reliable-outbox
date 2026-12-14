"""``reliable_outbox.testing``: assert on what was sent, then run it in the test."""

from datetime import UTC, datetime, timedelta

import pytest
from django.db import transaction

from reliable_outbox import Envelope, handlers, job, publish
from reliable_outbox.models import OutboxMessage, Status
from reliable_outbox.testing import capture_messages
from tests.testapp.jobs import noted
from tests.testapp.models import Handled

# No transaction=True: the helpers must work inside an ordinary TestCase.
pytestmark = pytest.mark.django_db


def handled() -> list[int | None]:
    return list(Handled.objects.order_by("id").values_list("seq", flat=True))


def test_captures_only_what_the_block_sent_and_runs_it_in_process() -> None:
    publish("test.record", {"seq": 0})
    with capture_messages() as outbox:
        publish("test.record", {"seq": 1}, delay=timedelta(hours=1))
        noted.enqueue(2)
        with pytest.raises(RuntimeError), transaction.atomic():
            publish("test.record", {"seq": 99})
            raise RuntimeError("rolled back")
    publish("test.record", {"seq": 3})

    assert [m.name for m in outbox.messages] == ["test.record", "tests.noted"]
    assert outbox.messages[0].payload == {"seq": 1}
    assert handled() == []

    ran = outbox.run()

    assert len(ran) == 2
    assert handled() == [2, 1]  # priority first, delays ignored
    assert [m.status for m in outbox.messages] == [Status.DELIVERED] * 2
    assert OutboxMessage.objects.filter(status=Status.PENDING).count() == 2
    assert outbox.run() == []


@job(name="tests.chain")
def chain(n: int) -> None:
    Handled.objects.create(name="chain", seq=n)
    if n:
        chain.enqueue(n - 1)


def test_follow_up_messages_run_too() -> None:
    with capture_messages() as outbox:
        chain.enqueue(2)
    assert len(outbox.run()) == 3
    assert handled() == [2, 1, 0]


@job(name="tests.forever")
def forever() -> None:
    forever.enqueue()


def test_a_self_perpetuating_job_is_stopped() -> None:
    with capture_messages() as outbox:
        forever.enqueue()
    with pytest.raises(RuntimeError, match="limit"):
        outbox.run(limit=5)


def test_errors_surface_and_the_failed_run_rolls_back() -> None:
    with capture_messages() as outbox:
        publish("test.record", {"seq": 1, "fail_attempts": 9})
    with pytest.raises(RuntimeError, match="planned failure"):
        outbox.run()
    assert handled() == []
    assert outbox.messages[0].status == Status.PENDING


def test_key_order_beats_priority_and_expired_messages_are_skipped() -> None:
    with capture_messages() as outbox:
        publish("test.record", {"seq": 1}, key="k")
        publish("test.record", {"seq": 2}, key="k", priority=9)
        publish("test.record", {"seq": 3}, expires_at=datetime.now(UTC) - timedelta(seconds=1))
    outbox.run()
    assert handled() == [1, 2]


def test_async_handlers_run(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    async def handle(envelope: Envelope) -> None:
        seen.append(envelope.name)

    monkeypatch.setitem(handlers._exact, "a", [handle])
    with capture_messages() as outbox:
        publish("a", {})
    outbox.run()
    assert seen == ["a"]


def test_events_for_external_destinations_are_captured_but_never_sent(
    settings: pytest.FixtureRequest,
) -> None:
    settings.RELIABLE_OUTBOX = {  # type: ignore[attr-defined]
        "DESTINATIONS": {
            "default": {"BACKEND": "reliable_outbox.destinations.local.LocalHandlers"},
            "hook": {
                "BACKEND": "reliable_outbox.destinations.webhook.WebhookDestination",
                "OPTIONS": {"url": "http://192.0.2.1/", "secret": "test"},
            },
        }
    }
    with capture_messages() as outbox:
        publish("partner.event", {}, destination="hook")
    assert outbox.run() == []
    assert outbox.messages[0].status == Status.PENDING
