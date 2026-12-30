"""Standard Webhooks, CloudEvents, and the view that receives webhooks."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from typing import Any
from unittest import mock

import pytest
from django.http import HttpResponse
from django.test import Client, RequestFactory, override_settings
from django.urls import path

from reliable_outbox import Envelope, PermanentError
from reliable_outbox.destinations import webhook
from reliable_outbox.destinations.cloudevents import to_cloudevent
from reliable_outbox.destinations.kafka import KafkaDestination
from reliable_outbox.destinations.standard_webhooks import sign_standard, verify_standard
from reliable_outbox.destinations.webhook import SIGNATURE_HEADER, WebhookDestination, sign
from reliable_outbox.models import InboxMessage
from reliable_outbox.receivers import webhook_receiver
from tests.testapp.models import Handled

STANDARD = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
SECRET = "receiver-test-secret"


def envelope(**overrides: Any) -> Envelope:
    fields: dict[str, Any] = {
        "message_id": uuid.uuid4(),
        "kind": "event",
        "name": "order.created",
        "payload": {"id": 7},
        "key": "order-7",
        "headers": {"traceparent": "00-ab", "X-Env": "test", "id": "spoofed"},
        "attempt": 2,
        "max_attempts": 2,
        "created_at": datetime(2026, 1, 1, tzinfo=UTC),
    }
    return Envelope(**{**fields, **overrides})


def sent(destination: WebhookDestination, message: Envelope) -> tuple[bytes, dict[str, str]]:
    """The body and headers ``destination`` would POST."""
    with mock.patch.object(webhook._opener, "open") as opened:
        destination.deliver(message)
    request = opened.call_args.args[0]
    return request.data, {k.lower(): v for k, v in request.header_items()}


# --- Standard Webhooks -----------------------------------------------------


def test_standard_signature_matches_the_published_example() -> None:
    headers = sign_standard(
        b'{"test": 2432232314}',
        STANDARD,
        message_id="msg_p5jXN8AQM9LWM0D4loKWxJek",
        timestamp=1614265330,
    )
    assert headers["webhook-signature"] == "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="


def test_a_webhook_can_be_signed_the_standard_way() -> None:
    message = envelope()
    old = "whsec_b2xkLXNlY3JldA=="
    destination = WebhookDestination(
        url="https://x.example", secret=[STANDARD, old], signature="standard"
    )
    body, headers = sent(destination, message)
    assert headers["webhook-id"] == str(message.message_id)
    assert SIGNATURE_HEADER.lower() not in headers
    assert verify_standard(body, headers, STANDARD)
    assert verify_standard(body, headers, old)
    assert not verify_standard(body, headers, "whsec_b3RoZXI=")
    assert not verify_standard(body + b" ", headers, STANDARD)
    assert not verify_standard(body, headers, STANDARD, now=9e9)
    assert not verify_standard(body, {**headers, "webhook-id": "other"}, STANDARD)
    assert not verify_standard(body, {**headers, "webhook-signature": "v1,\u00e9"}, STANDARD)
    assert not verify_standard(body, {}, STANDARD)


@pytest.mark.parametrize("secret", ["", "whsec_", "not base64!", []])
def test_a_standard_secret_must_be_base64(secret: Any) -> None:
    with pytest.raises(ValueError, match=r"base64|empty"):
        WebhookDestination(url="https://x.example", secret=secret, signature="standard")


def test_an_unknown_signature_scheme_is_refused() -> None:
    with pytest.raises(ValueError, match="signature"):
        WebhookDestination(url="https://x.example", secret=SECRET, signature="md5")  # type: ignore[arg-type]


# --- CloudEvents -----------------------------------------------------------


def test_an_event_as_a_cloudevent() -> None:
    message = envelope()
    assert to_cloudevent(message, "/shop") == {
        "specversion": "1.0",
        "id": str(message.message_id),
        "source": "/shop",
        "type": "order.created",
        "time": "2026-01-01T00:00:00+00:00",
        "datacontenttype": "application/json",
        "data": {"id": 7},
        "partitionkey": "order-7",
        "traceparent": "00-ab",
    }


def test_a_webhook_and_kafka_can_send_cloudevents() -> None:
    message = envelope()
    expected = to_cloudevent(message, "/shop")
    destination = WebhookDestination(
        url="https://x.example", secret=SECRET, cloudevents_source="/shop"
    )
    body, headers = sent(destination, message)
    assert json.loads(body) == expected
    assert headers["content-type"] == "application/cloudevents+json"

    producer = mock.Mock()
    producer.produce.side_effect = lambda *a, on_delivery, **k: on_delivery(None, None)
    KafkaDestination(producer=producer, cloudevents_source="/shop").deliver(message)
    options = producer.produce.call_args.kwargs
    assert json.loads(options["value"]) == expected
    assert options["headers"]["content-type"] == "application/cloudevents+json"


def test_a_cloudevents_source_must_not_be_empty() -> None:
    with pytest.raises(ValueError, match="cloudevents_source"):
        KafkaDestination(producer=mock.Mock(), cloudevents_source="")


# --- receiving -------------------------------------------------------------


@webhook_receiver(SECRET, consumer="tests")
def receive(message: Envelope) -> None:
    Handled.objects.create(name=message.name, message_id=message.message_id)
    if message.payload == "refuse":
        raise PermanentError("no such order")
    if message.payload == "fail":
        raise RuntimeError("try again")


@webhook_receiver(STANDARD, consumer="tests", signature="standard")
async def receive_standard(message: Envelope) -> None:
    await Handled.objects.acreate(name=message.name)


urlpatterns = [path("hook", receive), path("standard", receive_standard)]


def post(body: bytes, header: str | None = None) -> HttpResponse:
    client = Client(enforce_csrf_checks=True, raise_request_exception=False)
    headers = {SIGNATURE_HEADER: sign(body, SECRET) if header is None else header}
    response: Any = client.post(
        "/hook", data=body, content_type="application/json", headers=headers
    )
    return response  # type: ignore[no-any-return]


def body_of(message: Envelope) -> bytes:
    return json.dumps(message.to_dict()).encode()


@pytest.mark.django_db
@override_settings(ROOT_URLCONF=__name__)
def test_a_received_message_runs_once() -> None:
    message = envelope()
    assert post(body_of(message)).status_code == 204
    assert post(body_of(message)).status_code == 204
    assert Handled.objects.get().message_id == message.message_id


@pytest.mark.django_db
@override_settings(ROOT_URLCONF=__name__)
@pytest.mark.parametrize(("payload", "status"), [("refuse", 422), ("fail", 500)])
def test_a_failed_message_leaves_nothing_behind(payload: str, status: int) -> None:
    assert post(body_of(envelope(payload=payload))).status_code == status
    assert not Handled.objects.exists()
    assert not InboxMessage.objects.exists()  # so a retry is not taken for a duplicate


@pytest.mark.django_db
@override_settings(ROOT_URLCONF=__name__)
def test_bad_requests_never_reach_the_function() -> None:
    good = body_of(envelope())
    assert Client().get("/hook").status_code == 405
    assert post(good, header="").status_code == 401
    assert post(good, header=sign(good, "other")).status_code == 401
    assert post(good, header=sign(good, SECRET, timestamp=1)).status_code == 401
    for body in (b"", b"{", b"[]", b"{}", b"3", b"\xff", good.replace(b'"order.created"', b"5")):
        assert post(body).status_code == 400
    assert not Handled.objects.exists()


@pytest.mark.django_db
def test_a_standard_webhook_can_be_received_by_an_async_function() -> None:
    destination = WebhookDestination(url="https://x.example", secret=STANDARD, signature="standard")
    body, headers = sent(destination, envelope())
    factory = RequestFactory()
    request = factory.post(
        "/standard",
        data=body,
        content_type="application/json",
        headers={k: v for k, v in headers.items() if k.startswith("webhook-")},
    )
    assert receive_standard(request).status_code == 204
    assert Handled.objects.count() == 1


@pytest.mark.parametrize(
    "options", [{"secret": ""}, {"consumer": ""}, {"signature": "md5"}, {"signature": "standard"}]
)
def test_receiver_options_are_checked_at_import(options: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match=r"."):
        webhook_receiver(**{"secret": "not base64!", "consumer": "c", **options})


def test_an_envelope_survives_the_round_trip() -> None:
    message = envelope()
    assert Envelope.from_dict(message.to_dict()) == message
