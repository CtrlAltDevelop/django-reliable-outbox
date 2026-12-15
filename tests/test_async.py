"""``async def`` handlers, jobs and destinations run, inside the ack transaction."""

import asyncio
import threading

import pytest

from reliable_outbox import Envelope, PermanentError, handlers, inbox, job, publish
from reliable_outbox.models import InboxMessage, OutboxMessage, Status
from reliable_outbox.worker import Worker
from tests.helpers import drain
from tests.testapp.models import Handled

pytestmark = pytest.mark.django_db(transaction=True)


async def record_async(envelope: Envelope) -> None:
    await asyncio.sleep(0)
    await Handled.objects.acreate(name="async", seq=envelope.attempt)
    if envelope.attempt <= envelope.payload.get("fail_attempts", 0):
        raise RuntimeError("planned")
    if envelope.payload.get("permanent"):
        raise PermanentError("nope")


@pytest.fixture(autouse=True)
def registry(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(handlers._exact, "async.event", [record_async])


@job(name="tests.async_job", retries=1, backoff="fixed")
async def async_job(value: int, fail: bool = False) -> None:
    await Handled.objects.acreate(name="async_job", seq=value)
    if fail:
        raise RuntimeError("planned")


@job(name="tests.async_slow", retries=0, timeout=0.2)
async def async_slow() -> None:
    await Handled.objects.acreate(name="async_slow")
    await asyncio.sleep(5)


@job(name="tests.async_cancels", retries=0)
async def cancels_itself() -> None:
    task = asyncio.ensure_future(asyncio.sleep(5))
    task.cancel()
    await task


def test_async_handler_is_awaited_and_commits_with_the_ack() -> None:
    publish("async.event", {})
    drain()
    assert Handled.objects.get().name == "async"
    assert OutboxMessage.objects.get().status == Status.DELIVERED


def test_a_failing_async_handler_rolls_back_and_retries() -> None:
    publish("async.event", {"fail_attempts": 2})
    drain()
    assert list(Handled.objects.values_list("seq", flat=True)) == [3]


def test_permanent_error_from_async_handler_dead_letters() -> None:
    publish("async.event", {"permanent": True})
    drain()
    assert OutboxMessage.objects.get().status == Status.DEAD
    assert not Handled.objects.exists()


def test_async_job_runs_and_failure_rolls_back() -> None:
    async_job.enqueue(1)
    async_job.enqueue(2, fail=True)
    drain()
    assert list(Handled.objects.values_list("seq", flat=True)) == [1]
    assert sorted(OutboxMessage.objects.values_list("status", flat=True)) == ["dead", "delivered"]


def test_async_job_timeout_applies_on_any_thread() -> None:
    async_slow.enqueue()
    thread = threading.Thread(target=Worker().run, kwargs={"burst": True})
    thread.start()
    thread.join(timeout=10)
    message = OutboxMessage.objects.get()
    assert message.status == Status.DEAD
    assert message.last_error.startswith("JobTimeout")
    assert not Handled.objects.exists()


class AsyncDestination:
    async def deliver(self, envelope: Envelope) -> None:
        await Handled.objects.acreate(name="destination")


def test_async_destination_is_awaited(settings: pytest.FixtureRequest) -> None:
    settings.RELIABLE_OUTBOX = {  # type: ignore[attr-defined]
        "DESTINATIONS": {"default": {"BACKEND": "tests.test_async.AsyncDestination"}}
    }
    publish("x", {})
    drain()
    assert Handled.objects.get().name == "destination"


def test_idempotent_async_handler_runs_inside_the_inbox_transaction() -> None:
    wrapped = inbox.idempotent("c")(record_async)
    envelope = Envelope(
        message_id=publish("async.event", {}),
        kind="event",
        name="async.event",
        payload={"fail_attempts": 1},
        key=None,
        headers={},
        attempt=1,
        max_attempts=1,
        created_at=OutboxMessage.objects.get().created_at,
    )
    with pytest.raises(RuntimeError, match="planned"):
        wrapped(envelope)
    assert not InboxMessage.objects.exists()
    assert not Handled.objects.exists()


def test_a_cancelled_error_is_an_ordinary_failure_not_the_death_of_the_worker() -> None:
    cancels_itself.enqueue()

    Worker().run(burst=True)

    message = OutboxMessage.objects.get()
    assert (message.status, message.attempts) == (Status.DEAD, 1)
    assert "CancelledError" in message.last_error
