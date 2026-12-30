"""The per-destination circuit breaker, and falling back to another destination."""

from __future__ import annotations

import time
from typing import Any

import pytest
from django.core.exceptions import ImproperlyConfigured
from django.test import override_settings

from reliable_outbox import Envelope, PermanentError, publish
from reliable_outbox.breaker import get_breaker, open_destinations
from reliable_outbox.models import OutboxMessage
from reliable_outbox.worker import Worker
from tests.helpers import drain, statuses
from tests.testapp.jobs import noted
from tests.testapp.models import Handled

pytestmark = pytest.mark.django_db(transaction=True)

calls: list[str] = []


class Flaky:
    """Fails while ``down``; ``writes`` leaves a row behind first."""

    down: dict[str, type[Exception]] = {}

    def __init__(self, *, name: str, transactional: bool = False) -> None:
        self.name = name
        self.transactional = transactional

    def deliver(self, envelope: Envelope) -> None:
        calls.append(self.name)
        if self.transactional:
            Handled.objects.create(name=self.name)
        if self.name in self.down:
            raise self.down[self.name]("down")


@pytest.fixture(autouse=True)
def _reset() -> None:
    calls.clear()
    Flaky.down = {}


def entry(name: str, **extra: Any) -> dict[str, Any]:
    options = {"name": name, "transactional": extra.pop("transactional", False)}
    return {"BACKEND": f"{__name__}.Flaky", "OPTIONS": options, **extra}


BREAKER = {"failures": 2, "reset": 0.6}
WITH_BREAKER = {
    "DESTINATIONS": {
        "default": {"BACKEND": "reliable_outbox.destinations.local.LocalHandlers"},
        "partner": entry("partner", BREAKER=BREAKER),
    },
    "ROUTES": {"partner.*": "partner"},
    "BACKOFF_BASE_SECONDS": 0.01,
    "BACKOFF_MAX_SECONDS": 0.02,
}


@override_settings(RELIABLE_OUTBOX=WITH_BREAKER)
def test_an_open_breaker_spares_the_waiting_messages() -> None:
    Flaky.down = {"partner": ConnectionError}
    for _ in range(5):
        publish("partner.ping", {})
    noted.enqueue(1)

    Worker(batch_size=10).run_once()

    assert calls == ["partner"] * 2
    assert open_destinations() == ["partner"]
    # Three were claimed and handed back with their attempts; the job still ran.
    attempts = OutboxMessage.objects.filter(kind="event").order_by("id")
    assert list(attempts.values_list("attempts", flat=True)) == [1, 1, 0, 0, 0]
    assert not OutboxMessage.objects.filter(locked_until__isnull=False).exists()
    assert Handled.objects.get().name == "noted"

    Worker().run(burst=True)
    assert len(calls) == 2


@override_settings(RELIABLE_OUTBOX=WITH_BREAKER)
def test_a_breaker_closes_after_a_success_and_reopens_on_one_failure() -> None:
    Flaky.down = {"partner": ConnectionError}
    publish("partner.ping", {})
    publish("partner.ping", {})
    Worker().run_once()
    assert open_destinations() == ["partner"]

    time.sleep(0.7)
    assert open_destinations() == []
    Worker().run_once()
    assert len(calls) == 3  # one more try, and it is open again
    assert open_destinations() == ["partner"]

    Flaky.down = {}
    time.sleep(0.7)
    drain()
    assert statuses() == {"delivered": 2}
    breaker = get_breaker("partner")
    assert breaker is not None
    breaker.failed()
    assert not breaker.is_open()


@override_settings(RELIABLE_OUTBOX=WITH_BREAKER)
def test_a_rejected_message_does_not_count_against_the_destination() -> None:
    Flaky.down = {"partner": PermanentError}
    for _ in range(3):
        publish("partner.ping", {})
    drain()
    assert statuses() == {"dead": 3}
    assert open_destinations() == []


@pytest.mark.parametrize(
    "breaker",
    [{}, {"failures": 0, "reset": 1}, {"failures": 1, "reset": -1}, {"failures": 1}, 5],
)
def test_a_bad_breaker_is_refused(breaker: Any) -> None:
    config = {"DESTINATIONS": {"default": entry("a", BREAKER=breaker)}}
    with (
        override_settings(RELIABLE_OUTBOX=config),
        pytest.raises(ImproperlyConfigured, match="BREAKER"),
    ):
        Worker()


def fallback(*names: str) -> dict[str, Any]:
    return {
        "DESTINATIONS": {
            "default": {
                "BACKEND": "reliable_outbox.destinations.fallback.FallbackDestination",
                "OPTIONS": {"destinations": list(names)},
            },
            "first": entry("first", transactional=True),
            "second": entry("second", transactional=True),
        },
        "BACKOFF_BASE_SECONDS": 0.01,
        "BACKOFF_MAX_SECONDS": 0.02,
    }


@override_settings(RELIABLE_OUTBOX=fallback("first", "second"))
def test_the_next_destination_is_tried_and_the_failed_ones_writes_are_undone() -> None:
    Flaky.down = {"first": ConnectionError}
    publish("a", {})
    Worker().run_once()
    assert calls == ["first", "second"]
    assert list(Handled.objects.values_list("name", flat=True)) == ["second"]
    assert statuses() == {"delivered": 1}


@override_settings(RELIABLE_OUTBOX=fallback("first", "second"))
def test_all_failing_is_one_failed_attempt() -> None:
    Flaky.down = {"first": ConnectionError, "second": TimeoutError}
    publish("a", {}, max_attempts=1)
    drain()
    assert calls == ["first", "second"]
    row = OutboxMessage.objects.get()
    assert (row.status, row.last_error) == ("dead", "TimeoutError: down")


@override_settings(RELIABLE_OUTBOX=fallback("first", "second"))
def test_a_permanent_error_does_not_fall_back() -> None:
    Flaky.down = {"first": PermanentError}
    publish("a", {})
    drain()
    assert calls == ["first"]
    assert statuses() == {"dead": 1}


@pytest.mark.parametrize(
    "names", [["first"], ["first", "first"], ["first", "nope"], ["default", "first"]]
)
def test_a_bad_fallback_is_refused(names: list[str]) -> None:
    from reliable_outbox.destinations import get_destination  # noqa: PLC0415

    with override_settings(RELIABLE_OUTBOX=fallback(*names)), pytest.raises(ValueError):  # noqa: PT011
        get_destination("default")
