"""Checks, correlation, model events and the async entry point of ``publish``."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest
from asgiref.sync import async_to_sync
from django.core.exceptions import ImproperlyConfigured
from django.db import transaction
from django.test import override_settings

from reliable_outbox import (
    Envelope,
    apublish,
    handler,
    payload_validator,
    publish,
    publish_many,
    validation,
)
from reliable_outbox.exceptions import PayloadTooLarge
from reliable_outbox.model_events import publish_model_events
from reliable_outbox.models import OutboxMessage
from reliable_outbox.operations import cancel_unique
from reliable_outbox.publishing import NotInTransaction
from tests.helpers import drain, statuses
from tests.testapp.jobs import noted
from tests.testapp.models import Invoice

pytestmark = pytest.mark.django_db(transaction=True)


@handler("options.first")
def first(envelope: Envelope) -> None:
    publish("options.second", {})


@handler("options.second")
def second(envelope: Envelope) -> None:
    noted.enqueue(1)


@override_settings(RELIABLE_OUTBOX={"CORRELATION": True})
def test_messages_carry_the_chain_they_belong_to() -> None:
    root = publish("options.first", {})
    drain()
    one, two, three = OutboxMessage.objects.order_by("id")
    assert one.headers == {"correlation_id": str(root)}
    assert two.headers == {"correlation_id": str(root), "causation_id": str(root)}
    assert three.headers == {"correlation_id": str(root), "causation_id": str(two.message_id)}


@override_settings(RELIABLE_OUTBOX={"CORRELATION": True})
def test_an_explicit_correlation_id_is_kept() -> None:
    publish("test.record", {}, headers={"correlation_id": "request-9"})
    assert OutboxMessage.objects.get().headers == {"correlation_id": "request-9"}


@override_settings(RELIABLE_OUTBOX={"MAX_PAYLOAD_BYTES": 20})
def test_an_oversized_payload_is_refused_in_bytes() -> None:
    publish("test.record", {"v": "x" * 10})
    with pytest.raises(PayloadTooLarge, match="limit is 20"):
        publish("test.record", {"v": "\u00e9" * 10})  # stored as \\u00e9, 6 bytes each
    with pytest.raises(PayloadTooLarge):
        noted.enqueue(10**20)
    assert OutboxMessage.objects.count() == 1


@pytest.mark.parametrize("value", [0, -1, True, "1"])
def test_max_payload_bytes_is_checked(value: Any) -> None:
    with (
        override_settings(RELIABLE_OUTBOX={"MAX_PAYLOAD_BYTES": value}),
        pytest.raises(ImproperlyConfigured, match="MAX_PAYLOAD_BYTES"),
    ):
        publish("test.record", {})


@pytest.fixture
def _own_validators(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(validation, "_validators", [])


@pytest.mark.usefixtures("_own_validators")
def test_a_payload_validator_stops_a_bad_event() -> None:
    @payload_validator("order.*")
    def has_an_id(payload: Any) -> None:
        if "id" not in payload:
            raise ValueError("an order event needs an id")

    publish("order.created", {"id": 1})
    publish("invoice.created", {})
    with pytest.raises(ValueError, match="needs an id"):
        publish("order.created", {})
    with pytest.raises(ValueError, match="needs an id"):
        publish_many([{"event_type": "order.a", "payload": p} for p in ({"id": 1}, {})])
    assert OutboxMessage.objects.count() == 2


def test_publish_from_async_code() -> None:
    message_id = async_to_sync(apublish)("test.record", {"seq": 1}, key="k")
    row = OutboxMessage.objects.get()
    assert (row.message_id, row.key) == (message_id, "k")


def test_cancel_unique_withdraws_the_pending_message() -> None:
    publish("test.record", {}, unique_key="user-7")
    publish("test.record", {}, unique_key="user-8")
    assert cancel_unique("test.record", "user-7", reason="unsubscribed")
    assert not cancel_unique("test.record", "user-7")
    assert statuses() == {"cancelled": 1, "pending": 1}
    with pytest.raises(ValueError, match="empty"):
        cancel_unique("test.record", "")


@pytest.fixture
def invoice_events() -> Iterator[None]:
    from django.db.models import signals  # noqa: PLC0415

    publish_model_events(Invoice, payload=lambda i: {"number": i.number})
    yield
    uid = "reliable_outbox.testapp.invoice"
    for signal in (signals.pre_save, signals.post_save, signals.post_delete):
        assert signal.disconnect(sender=Invoice, dispatch_uid=uid)


@pytest.mark.usefixtures("invoice_events")
def test_model_changes_are_published_with_the_row() -> None:
    with transaction.atomic():
        invoice = Invoice.objects.create(number="A1")
    pk = invoice.pk
    with transaction.atomic():
        invoice.number = "A2"
        invoice.save()
    with pytest.raises(RuntimeError), transaction.atomic():
        invoice.save()
        raise RuntimeError("rolled back")
    invoice.delete()

    rows = OutboxMessage.objects.order_by("id").values_list("name", "payload", "key")
    assert list(rows) == [
        ("testapp.invoice.created", {"number": "A1"}, f"testapp.invoice:{pk}"),
        ("testapp.invoice.updated", {"number": "A2"}, f"testapp.invoice:{pk}"),
        ("testapp.invoice.deleted", {"number": "A2"}, f"testapp.invoice:{pk}"),
    ]


@pytest.mark.usefixtures("invoice_events")
def test_saving_outside_a_transaction_is_refused_before_the_write() -> None:
    with pytest.raises(NotInTransaction, match="Invoice"):
        Invoice.objects.create(number="A1")
    assert not Invoice.objects.exists()


def test_unknown_model_events_are_refused() -> None:
    with pytest.raises(ValueError, match="events must be some of"):
        publish_model_events(Invoice, events=["renamed"])
