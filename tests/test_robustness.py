"""Handlers and hooks that misbehave must cost one message, never the worker."""

import threading
import time
from datetime import timedelta
from typing import Any

import pytest
from django.core.exceptions import ImproperlyConfigured
from django.core.management import CommandError, call_command
from django.db import transaction
from django.db.models.functions import Now

from reliable_outbox import Envelope, handlers, publish, queries
from reliable_outbox.conf import load
from reliable_outbox.destinations.webhook import verify_signature
from reliable_outbox.models import OutboxMessage, Status
from reliable_outbox.signals import message_delivered
from reliable_outbox.waiting import NotifyWaiter
from reliable_outbox.worker import Worker
from tests.testapp.models import Handled

pytestmark = pytest.mark.django_db(transaction=True)


def use(monkeypatch: pytest.MonkeyPatch, fn: object, name: str = "bad") -> None:
    monkeypatch.setitem(handlers._exact, name, [fn])


def crash_while_holding(limit: int = 10) -> None:
    """What a killed worker leaves behind: claims whose lease has run out."""
    queries.claim("default", worker="killed", limit=limit, lease_seconds=60)
    lapse()


def lapse() -> None:
    OutboxMessage.objects.filter(locked_until__isnull=False).update(
        locked_until=Now() - timedelta(seconds=1)
    )


class Killed(KeyboardInterrupt):
    """Escapes the worker the way a SIGKILL would: nothing gets recorded."""


def test_a_message_that_kills_its_worker_every_time_is_dead_lettered(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runs: list[int] = []

    def killer(envelope: Envelope) -> None:
        runs.append(envelope.attempt)
        raise Killed

    use(monkeypatch, killer)
    publish("bad", {}, max_attempts=3)
    for _ in range(8):
        try:
            Worker().run_once()
        except Killed:
            lapse()

    message = OutboxMessage.objects.get()
    assert message.status == Status.DEAD
    assert message.last_error.startswith("WorkerLost")
    assert runs == [1, 2, 3]


def test_messages_batched_with_a_killer_still_get_their_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def killer(envelope: Envelope) -> None:
        raise Killed

    use(monkeypatch, killer)
    publish("bad", {}, max_attempts=2)
    publish("test.record", {"seq": 1}, max_attempts=2)
    for _ in range(8):
        try:
            Worker().run_once()
        except Killed:
            lapse()

    # Claimed in every one of those batches, but never started until the last.
    assert list(Handled.objects.values_list("seq", flat=True)) == [1]
    assert OutboxMessage.objects.get(name="bad").status == Status.DEAD


def test_a_handler_calling_sys_exit_fails_its_message_not_the_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def exits(envelope: Envelope) -> None:
        raise SystemExit(1)

    use(monkeypatch, exits)
    publish("bad", {}, max_attempts=1)
    publish("test.record", {"seq": 1})

    Worker().run_once()

    assert OutboxMessage.objects.get(name="bad").last_error == "SystemExit: 1"
    assert Handled.objects.count() == 1


def test_an_exception_that_cannot_be_printed_is_still_recorded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Unprintable(Exception):
        def __str__(self) -> str:
            raise ValueError("no text")

    def fails(envelope: Envelope) -> None:
        raise Unprintable

    use(monkeypatch, fails)
    publish("bad", {}, max_attempts=1)

    Worker().run_once()

    message = OutboxMessage.objects.get()
    assert message.status == Status.DEAD
    assert message.last_error.startswith("Unprintable")


def test_a_failing_on_commit_hook_does_not_undo_a_delivery(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def hooks(envelope: Envelope) -> None:
        transaction.on_commit(lambda: 1 / 0)

    delivered: list[Any] = []

    def count(**kwargs: Any) -> None:
        delivered.append(kwargs["envelope"])

    use(monkeypatch, hooks)
    publish("bad", {})
    message_delivered.connect(count)
    try:
        Worker().run_once()
    finally:
        message_delivered.disconnect(count)

    assert OutboxMessage.objects.get().status == Status.DELIVERED
    assert len(delivered) == 1
    assert "on_commit" in caplog.text
    assert "Lease" not in caplog.text


def test_a_crashed_worker_thread_stops_the_process_with_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real = Worker.run_once

    def run_once(self: Worker) -> int:
        if self.name.endswith(":1"):
            raise RuntimeError("bug in the worker")
        return real(self)

    monkeypatch.setattr(Worker, "run_once", run_once)
    monkeypatch.setattr(threading, "excepthook", lambda args: None)
    with pytest.raises(CommandError, match="bug in the worker"):
        call_command("outbox_worker", "--concurrency", "2", "--poll-interval", "0.05")


def test_a_message_committed_before_the_first_listen_does_not_wait_out_the_poll() -> None:
    waiter = NotifyWaiter("default", threading.Event())
    try:
        publish("test.record", {"seq": 1})  # after an empty claim, before LISTEN
        started = time.monotonic()
        waiter.wait(5)
        assert time.monotonic() - started < 2
        started = time.monotonic()
        waiter.wait(0.3)  # listening by now: an idle wait is a wait
        assert time.monotonic() - started >= 0.25
    finally:
        waiter.close()


def test_a_huge_signature_timestamp_is_rejected_not_raised() -> None:
    assert not verify_signature(b"{}", f"t={'9' * 400},v1=00", "secret")


@pytest.mark.parametrize("name", ["LEASE_SECONDS", "POLL_INTERVAL", "BACKOFF_MAX_SECONDS"])
@pytest.mark.parametrize("value", [float("nan"), float("inf")])
def test_settings_must_be_finite(name: str, value: float) -> None:
    with pytest.raises(ImproperlyConfigured, match=name):
        load({name: value})


@pytest.mark.parametrize("option", ["lease_seconds", "poll_interval"])
def test_worker_options_must_be_finite(option: str) -> None:
    with pytest.raises(ValueError, match="positive"):
        Worker(**{option: float("nan")})  # type: ignore[arg-type]
