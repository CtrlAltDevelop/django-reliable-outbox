"""Options of ``@job`` and ``enqueue_with``, and what a run may leave behind."""

from __future__ import annotations

import uuid
from datetime import timedelta
from typing import Any

import pytest
from asgiref.sync import async_to_sync
from django.test import override_settings

from reliable_outbox import CancelMessage, current_message
from reliable_outbox.jobs import job
from reliable_outbox.models import OutboxMessage, Status
from reliable_outbox.operations import outcome
from reliable_outbox.testing import capture_messages
from reliable_outbox.worker import Worker
from tests.helpers import drain, statuses
from tests.testapp.jobs import noted
from tests.testapp.models import Handled

pytestmark = pytest.mark.django_db(transaction=True)

seen: list[Any] = []


@pytest.fixture(autouse=True)
def _forget() -> None:
    seen.clear()


@job(name="options.look")
def look() -> None:
    message = current_message()
    assert message is not None
    seen.append((message.name, message.attempt, dict(message.headers)))


@job(name="options.look_async")
async def look_async() -> None:
    message = current_message()
    assert message is not None
    seen.append(message.name)


@job(name="options.fail", retries=3, retry_delays=(5, 60))
def fail() -> None:
    raise RuntimeError("no")


@job(name="options.short_lived", expires_in=timedelta(minutes=10))
def short_lived() -> None: ...


@job(name="options.once", unique=True)
def once(value: int, *, label: str = "") -> None: ...


@job(name="options.add", store_result=True)
def add(a: int, b: int) -> dict[str, int]:
    return {"sum": a + b}


@job(name="options.odd", store_result=True)
def odd(kind: str) -> Any:
    return {"object": object(), "nan": float("nan")}[kind]


@job(name="options.step", retries=0)
def step(value: int) -> None:
    Handled.objects.create(name="step", seq=value)
    if value < 0:
        raise RuntimeError("broken step")


@job(name="options.give_up", store_result=True)
def give_up() -> None:
    Handled.objects.create(name="undone")
    raise CancelMessage("the order was deleted")


def test_a_job_sees_the_message_it_runs_for() -> None:
    look.enqueue_with(headers={"tenant": "a"})
    look_async.enqueue()
    drain()
    assert seen == [("options.look", 1, {"tenant": "a"}), "options.look_async"]
    assert current_message() is None


def test_retries_can_be_overridden_per_call() -> None:
    fail.enqueue_with(retries=0)
    drain()
    assert statuses() == {"dead": 1}


@pytest.mark.parametrize("retries", [-1, True, 1.5])
def test_retries_per_call_are_checked(retries: Any) -> None:
    with pytest.raises(ValueError, match="retries"):
        fail.enqueue_with(retries=retries)


def test_retry_delays_are_followed_and_the_last_one_repeats() -> None:
    fail.enqueue()
    waits = []
    for _ in range(3):
        Worker().run_once()
        row = OutboxMessage.objects.get()
        waits.append(round((row.run_at - row.created_at).total_seconds()))
        OutboxMessage.objects.update(run_at=row.created_at)
    # BACKOFF_MAX_SECONDS (0.05 here) does not cut an explicit wait short.
    assert waits == [5, 60, 60]


@pytest.mark.parametrize("delays", [(-1,), (float("inf"),), ("1",)])
def test_retry_delays_are_checked(delays: Any) -> None:
    with pytest.raises(ValueError, match="retry_delays"):
        job(name="options.bad", retry_delays=delays)(lambda: None)


def test_expires_in_counts_from_when_the_job_is_due() -> None:
    short_lived.enqueue()
    short_lived.enqueue_with(delay=timedelta(hours=1))
    rows = OutboxMessage.objects.order_by("id")
    lives = [r.expires_at - r.run_at for r in rows if r.expires_at is not None]
    assert lives == [timedelta(minutes=10)] * 2


def test_expires_in_must_be_positive() -> None:
    with pytest.raises(ValueError, match="expires_in"):
        job(name="options.bad", expires_in=timedelta(0))(lambda: None)


def test_unique_jobs_collapse_equal_arguments_only() -> None:
    first = once.enqueue(1, label="x")
    assert once.enqueue(1, label="x") == first
    assert once.enqueue(1, label="y") != first
    # An explicit key still wins.
    assert once.enqueue_with(args=[1], kwargs={"label": "x"}, unique_key="mine") != first
    assert OutboxMessage.objects.count() == 3


def test_a_stored_result_can_be_read_and_waited_for() -> None:
    message_id = add.enqueue(2, 3)
    waiting = outcome(message_id, wait=0.05)
    assert (waiting.finished, waiting.result) == (False, None)
    drain()
    done = outcome(message_id, wait=5)
    assert (done.status, done.finished, done.result) == ("delivered", True, {"sum": 5})


def test_a_result_is_kept_only_when_asked_for() -> None:
    message_id = noted.enqueue(1)
    drain()
    assert outcome(message_id).result is None


@pytest.mark.parametrize("kind", ["object", "nan"])
def test_a_result_that_is_not_json_is_dead_lettered_at_once(kind: str) -> None:
    message_id = odd.enqueue(kind)
    drain()
    found = outcome(message_id)
    assert (found.status, found.attempts) == ("dead", 1)
    assert "is not JSON" in found.error


def test_outcome_of_an_unknown_message() -> None:
    with pytest.raises(OutboxMessage.DoesNotExist):
        outcome(uuid.uuid4())
    with pytest.raises(ValueError, match="wait"):
        outcome(uuid.uuid4(), wait=float("nan"))


def test_a_chain_runs_each_job_after_the_one_before() -> None:
    step.enqueue_with(args=[1], then=[step.call(2), step.call(3)])
    assert OutboxMessage.objects.count() == 1
    Worker().run_once()
    assert list(Handled.objects.values_list("seq", flat=True)) == [1]
    drain()
    assert list(Handled.objects.order_by("id").values_list("seq", flat=True)) == [1, 2, 3]


def test_a_failed_job_does_not_continue_its_chain() -> None:
    step.enqueue_with(args=[-1], then=[step.call(2)])
    drain()
    assert statuses() == {"dead": 1}
    assert not Handled.objects.exists()


def test_a_chain_is_checked_when_enqueued() -> None:
    with pytest.raises(ValueError, match="then="):
        step.enqueue_with(args=[1], then=[{"job": "options.step"}])
    with pytest.raises(LookupError):
        step.enqueue_with(args=[1], then=[{"job": "nope", "args": [], "kwargs": {}}])
    with pytest.raises(ValueError, match="reserved"):
        step.enqueue_with(args=[1], headers={"outbox_then": []})


def test_a_job_can_cancel_itself() -> None:
    message_id = give_up.enqueue()
    drain()
    row = OutboxMessage.objects.get(message_id=message_id)
    assert (row.status, row.cancelled_by, row.cancel_reason) == (
        Status.CANCELLED,
        "handler",
        "the order was deleted",
    )
    assert not Handled.objects.exists()


def test_capture_messages_runs_chains_results_and_cancellations_alike() -> None:
    with capture_messages() as outbox:
        step.enqueue_with(args=[1], then=[step.call(2)])
        add.enqueue(1, 1)
        give_up.enqueue()
    outbox.run()
    assert [(m.name, m.status, m.result) for m in outbox.messages] == [
        ("options.step", "delivered", None),
        ("options.add", "delivered", {"sum": 2}),
        ("options.give_up", "cancelled", None),
        ("options.step", "delivered", None),
    ]


def test_enqueue_from_async_code() -> None:
    async def view() -> tuple[uuid.UUID, uuid.UUID]:
        return await noted.aenqueue(7), await noted.aenqueue_with(args=[8], key="k")

    message_id, other = async_to_sync(view)()
    rows = {r.message_id: r.key for r in OutboxMessage.objects.all()}
    assert rows == {message_id: None, other: "k"}


@override_settings(RELIABLE_OUTBOX={"MAX_PAYLOAD_BYTES": 40})
def test_a_chain_link_that_cannot_be_written_undoes_the_run_before_it() -> None:
    step.enqueue_with(args=[1], retries=0, then=[step.call(10**40)])
    Worker().run(burst=True)
    assert statuses() == {"dead": 1}
    assert not Handled.objects.exists()
