"""What surrounds a run: middleware, log context, timeouts, dead-letter events."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

import pytest
from django.core.exceptions import ImproperlyConfigured
from django.test import override_settings

from reliable_outbox import Envelope, handler, publish
from reliable_outbox.logs import MessageContextFilter
from reliable_outbox.models import OutboxMessage
from reliable_outbox.testing import capture_messages
from reliable_outbox.worker import Worker
from tests.helpers import drain, statuses
from tests.testapp.jobs import noted
from tests.testapp.models import Handled

pytestmark = pytest.mark.django_db(transaction=True)

events: list[str] = []


@pytest.fixture(autouse=True)
def _forget() -> None:
    events.clear()


def outer(next_run: Callable[[Envelope], Any]) -> Callable[[Envelope], Any]:
    def run(envelope: Envelope) -> Any:
        events.append(f"outer {envelope.name}")
        try:
            return next_run(envelope)
        finally:
            events.append("outer done")

    return run


def skip_tests(next_run: Callable[[Envelope], Any]) -> Callable[[Envelope], Any]:
    def run(envelope: Envelope) -> Any:
        events.append("skip_tests")
        return None if envelope.headers.get("test") else next_run(envelope)

    return run


@override_settings(RELIABLE_OUTBOX={"MIDDLEWARE": [f"{__name__}.outer", f"{__name__}.skip_tests"]})
@pytest.mark.parametrize("in_tests", [False, True])
def test_middleware_wraps_every_run_in_order(in_tests: bool) -> None:
    with capture_messages() as outbox:
        publish("test.record", {}, headers={"test": True})
        noted.enqueue(1)
    if in_tests:
        outbox.run()
    else:
        drain()
    assert sorted(events) == sorted(
        ["outer test.record", "outer tests.noted"] + ["skip_tests", "outer done"] * 2
    )
    assert events[1] == "skip_tests"
    assert list(Handled.objects.values_list("name", flat=True)) == ["noted"]
    assert statuses() == {"delivered": 2}


@pytest.mark.parametrize("value", ["nope.missing", "tests.test_running.events", 3])
def test_bad_middleware_stops_the_worker_at_startup(value: Any) -> None:
    with (
        override_settings(RELIABLE_OUTBOX={"MIDDLEWARE": [value]}),
        pytest.raises(ImproperlyConfigured, match="MIDDLEWARE"),
    ):
        Worker()


@handler("running.log")
def log_something(envelope: Envelope) -> None:
    logging.getLogger("running").warning("working")


def test_log_lines_name_the_message_they_belong_to(caplog: pytest.LogCaptureFixture) -> None:
    caplog.handler.addFilter(context := MessageContextFilter())
    try:
        message_id = publish("running.log", {}, key="k")
        drain()
        logging.getLogger("running").warning("idle")
    finally:
        caplog.handler.removeFilter(context)
    working, idle = (r.__dict__ for r in caplog.records if r.name == "running")
    fields = ("outbox_id", "outbox_name", "outbox_key", "outbox_attempt")
    assert [working[f] for f in fields] == [str(message_id), "running.log", "k", 1]
    assert [idle[f] for f in fields] == ["-"] * 4


@handler("running.slow", timeout=0.1)
def slow(envelope: Envelope) -> None:
    time.sleep(5)


@handler("running.slow_async", timeout=0.1)
async def slow_async(envelope: Envelope) -> None:
    import asyncio  # noqa: PLC0415

    await asyncio.sleep(5)


@pytest.mark.parametrize("name", ["running.slow", "running.slow_async"])
def test_a_handler_with_a_timeout_is_stopped(name: str) -> None:
    publish(name, {}, max_attempts=1)
    started = time.monotonic()
    drain()
    assert time.monotonic() - started < 3
    row = OutboxMessage.objects.get()
    assert row.status == "dead"
    assert "JobTimeout" in row.last_error


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf")])
def test_a_handler_timeout_is_checked(timeout: float) -> None:
    with pytest.raises(ValueError, match="timeout"):
        handler("running.bad", timeout=timeout)


@override_settings(RELIABLE_OUTBOX={"DEAD_LETTER_EVENT": "audit.dead"})
def test_a_dead_letter_is_announced_once() -> None:
    message_id = publish("test.permanent", {}, key="k")
    drain()
    event = OutboxMessage.objects.get(name="audit.dead")
    assert event.payload["message_id"] == str(message_id)
    assert (event.payload["name"], event.payload["key"]) == ("test.permanent", "k")
    assert "no longer exists" in event.payload["error"]
    assert Handled.objects.get().name == "audit:audit.dead"


@override_settings(RELIABLE_OUTBOX={"DEAD_LETTER_EVENT": "test.permanent"})
def test_a_dead_dead_letter_event_does_not_announce_itself() -> None:
    publish("test.permanent", {})
    drain()
    assert statuses() == {"dead": 1}


@override_settings(RELIABLE_OUTBOX={"DEAD_LETTER_EVENT": "audit.dead", "MAX_PAYLOAD_BYTES": 10})
def test_a_dead_letter_event_that_cannot_be_written_still_buries_the_message() -> None:
    publish("test.permanent", {})
    drain()
    assert statuses() == {"dead": 1}
