"""``RetryLater`` and webhook ``Retry-After`` choose the retry time, within bounds."""

import threading
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from django.db.models.functions import Now

from reliable_outbox import Envelope, RetryLater, handlers, job, publish
from reliable_outbox.destinations.webhook import DeliveryError, WebhookDestination
from reliable_outbox.models import OutboxMessage, Status
from reliable_outbox.worker import Worker
from tests.testapp.models import Handled

pytestmark = pytest.mark.django_db(transaction=True)

WITH_CAP = {"BACKOFF_BASE_SECONDS": 1, "BACKOFF_MAX_SECONDS": 1000}


@pytest.fixture(autouse=True)
def cap(settings: pytest.FixtureRequest) -> None:
    settings.RELIABLE_OUTBOX = WITH_CAP  # type: ignore[attr-defined]


def due_between(low: float, high: float) -> bool:
    return OutboxMessage.objects.filter(
        run_at__gt=Now() + timedelta(seconds=low), run_at__lt=Now() + timedelta(seconds=high)
    ).exists()


def defer(monkeypatch: pytest.MonkeyPatch, delay: float | timedelta) -> None:
    def handle(envelope: Envelope) -> None:
        Handled.objects.create(name="deferred")
        raise RetryLater(delay)

    monkeypatch.setitem(handlers._exact, "later", [handle])


@pytest.mark.parametrize("delay", [500, timedelta(seconds=500)])
def test_retry_later_sets_the_next_run_and_uses_an_attempt(
    delay: float | timedelta, monkeypatch: pytest.MonkeyPatch
) -> None:
    defer(monkeypatch, delay)
    publish("later", {})
    Worker().run_once()

    message = OutboxMessage.objects.get()
    assert (message.status, message.attempts) == (Status.PENDING, 1)
    assert due_between(490, 510)
    assert message.last_error.startswith("RetryLater")
    assert not Handled.objects.exists()  # the deferred run rolled back


def test_the_delay_is_capped_at_backoff_max(monkeypatch: pytest.MonkeyPatch) -> None:
    defer(monkeypatch, timedelta(days=30))
    publish("later", {})
    Worker().run_once()
    assert due_between(990, 1010)


def test_the_last_attempt_dead_letters(monkeypatch: pytest.MonkeyPatch) -> None:
    defer(monkeypatch, 5)
    publish("later", {}, max_attempts=1)
    Worker().run_once()
    assert OutboxMessage.objects.get().status == Status.DEAD


@job(name="tests.deferring", retries=2, retry_on=(ConnectionError,))
def deferring() -> None:
    raise RetryLater(300)


def test_retry_later_is_retried_whatever_the_job_retries_on() -> None:
    deferring.enqueue()
    Worker().run_once()
    assert OutboxMessage.objects.get().status == Status.PENDING
    assert due_between(290, 310)


@pytest.mark.parametrize("delay", [-1, float("nan"), timedelta(seconds=-1)])
def test_retry_later_rejects_nonsense(delay: float | timedelta) -> None:
    with pytest.raises(ValueError, match="delay"):
        RetryLater(delay)


class Receiver(BaseHTTPRequestHandler):
    status = 429
    retry_after: str | None = None

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers["Content-Length"]))
        self.send_response(self.status)
        if self.retry_after is not None:
            self.send_header("Retry-After", self.retry_after)
        self.end_headers()

    def log_message(self, *args: object) -> None:
        pass


@pytest.fixture
def server() -> Iterator[str]:
    httpd = HTTPServer(("127.0.0.1", 0), Receiver)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_port}/"
    httpd.shutdown()
    httpd.server_close()


def post(url: str) -> None:
    destination = WebhookDestination(url=url, secret="test")  # noqa: S106
    destination.deliver(
        Envelope(
            message_id=publish("x", {}),
            kind="event",
            name="x",
            payload={},
            key=None,
            headers={},
            attempt=1,
            max_attempts=2,
            created_at=datetime.now(UTC),
        )
    )


@pytest.mark.parametrize("status", [429, 503])
def test_webhook_honours_retry_after_seconds(
    server: str, status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(Receiver, "status", status)
    monkeypatch.setattr(Receiver, "retry_after", "120")
    with pytest.raises(RetryLater) as raised:
        post(server)
    assert isinstance(raised.value, DeliveryError)
    assert raised.value.delay == 120


def test_webhook_honours_retry_after_date(server: str, monkeypatch: pytest.MonkeyPatch) -> None:
    later = datetime.now(UTC) + timedelta(seconds=600)
    monkeypatch.setattr(Receiver, "retry_after", format_datetime(later, usegmt=True))
    with pytest.raises(RetryLater) as raised:
        post(server)
    assert 590 < raised.value.delay <= 600


@pytest.mark.parametrize(
    "header", [None, "soon", "-5", "0", "1.5", "Wed, 21 Oct 2015 07:28:00 GMT"]
)
def test_unusable_retry_after_falls_back_to_backoff(
    server: str, header: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(Receiver, "retry_after", header)
    with pytest.raises(DeliveryError) as raised:
        post(server)
    assert not isinstance(raised.value, RetryLater)
