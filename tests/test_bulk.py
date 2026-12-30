"""``publish_many`` and ``Job.enqueue_many``: one call, same semantics, in order."""

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from django.db import connection, transaction
from django.db.models import QuerySet
from django.db.models.functions import Now
from django.test import override_settings
from django.test.utils import CaptureQueriesContext

from reliable_outbox import publish_many, publishing
from reliable_outbox.models import OutboxMessage
from reliable_outbox.publishing import NotInTransaction
from tests.helpers import drain
from tests.testapp.jobs import noted
from tests.testapp.models import Handled

pytestmark = pytest.mark.django_db(transaction=True)


def payload_args() -> list[object]:
    return [m.payload["args"] for m in OutboxMessage.objects.order_by("id")]


def test_publish_many_inserts_in_order_with_one_statement() -> None:
    events = [{"event_type": "test.record", "payload": {"seq": i}, "key": "k"} for i in range(50)]
    with CaptureQueriesContext(connection) as queries:
        ids = publish_many(events)

    assert sum("INSERT" in q["sql"] for q in queries) == 1
    assert ids == list(OutboxMessage.objects.order_by("id").values_list("message_id", flat=True))
    drain()
    assert list(Handled.objects.order_by("id").values_list("seq", flat=True)) == list(range(50))


def test_publish_many_takes_every_publish_option() -> None:
    later = datetime.now(UTC) + timedelta(days=2)
    publish_many(
        [
            {"event_type": "a", "payload": {}},
            {"event_type": "b", "payload": {}, "delay": timedelta(hours=1), "priority": 3},
            {"event_type": "c", "payload": {}, "run_at": later, "expires_at": later},
        ]
    )
    scheduled = OutboxMessage.objects.filter(run_at__gt=Now() + timedelta(minutes=30))
    assert set(scheduled.values_list("name", flat=True)) == {"b", "c"}
    assert OutboxMessage.objects.get(name="b").priority == 3
    assert OutboxMessage.objects.get(name="c").expires_at == later


def test_one_bad_item_writes_nothing() -> None:
    bad = [{"event_type": "a", "payload": {}}, {"event_type": "", "payload": {}}]
    with pytest.raises(ValueError, match="event_type"):
        publish_many(bad)
    unserialisable: list[dict[str, object]] = [
        {"event_type": "a", "payload": {}},
        {"event_type": "b", "payload": object()},
    ]
    with pytest.raises(TypeError), transaction.atomic():
        publish_many(unserialisable)
    assert not OutboxMessage.objects.exists()


def test_publish_many_of_nothing() -> None:
    assert publish_many([]) == []
    assert noted.enqueue_many([]) == []


@override_settings(RELIABLE_OUTBOX={"REQUIRE_TRANSACTION": True})
def test_require_transaction_applies_to_the_caller() -> None:
    with pytest.raises(NotInTransaction):
        publish_many([{"event_type": "a", "payload": {}}])
    with transaction.atomic():
        publish_many([{"event_type": "a", "payload": {}}])


def test_enqueue_many_dedupes_within_the_call_and_against_pending_rows() -> None:
    existing = noted.enqueue_with(args=[0], unique_key="old")

    ids = noted.enqueue_many(
        [
            {"args": [1]},
            {"args": [2], "unique_key": "u"},
            {"args": [3], "unique_key": "u"},
            {"args": [4], "unique_key": "old"},
            {"args": [5]},
        ]
    )

    assert ids[2] == ids[1]
    assert ids[3] == existing
    assert len(set(ids)) == 4
    assert payload_args() == [[0], [1], [2], [5]]  # ids follow the order given


def test_enqueue_many_with_unique_keys_takes_a_fixed_number_of_queries() -> None:
    with CaptureQueriesContext(connection) as queries:
        noted.enqueue_many([{"args": [i], "unique_key": str(i)} for i in range(200)])
    assert OutboxMessage.objects.count() == 200
    assert len(queries) <= 7


def test_enqueue_many_falls_back_when_a_twin_finishes_meanwhile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    noted.enqueue_with(args=[0], unique_key="u")
    real = publishing._cancel_expired
    calls: list[int] = []

    def deliver_twin(rows: Any) -> None:
        real(rows)
        calls.append(1)
        if len(calls) == 1:  # after the insert would conflict, before the lookup
            monkeypatch.setattr(QuerySet, "bulk_create", insert_then_deliver)

    bulk_create = QuerySet.bulk_create

    def insert_then_deliver(self: Any, *args: Any, **kwargs: Any) -> Any:
        monkeypatch.setattr(QuerySet, "bulk_create", bulk_create)
        created = bulk_create(self, *args, **kwargs)
        OutboxMessage.objects.filter(payload__args=[0]).update(status="delivered")
        return created

    monkeypatch.setattr(publishing, "_cancel_expired", deliver_twin)
    # The fallback rolls the delivery back with its savepoint, so the twin holds again.
    ids = noted.enqueue_many([{"args": [1], "unique_key": "u"}, {"args": [2]}])

    assert len(set(ids)) == 2
    assert payload_args() == [[0], [2]]


def test_enqueue_many_repeat_of_an_expired_item_is_written_afresh() -> None:
    past = datetime.now(UTC) - timedelta(seconds=1)
    first, second = noted.enqueue_many(
        [
            {"args": [1], "unique_key": "u", "expires_at": past},
            {"args": [2], "unique_key": "u"},
        ]
    )
    assert first != second
    assert OutboxMessage.objects.get(message_id=second).status == "pending"


def test_enqueue_many_replace_keeps_the_last() -> None:
    first, second = noted.enqueue_many(
        [
            {"args": [1], "unique_key": "u", "on_conflict": "replace"},
            {"args": [2], "unique_key": "u", "on_conflict": "replace"},
        ]
    )
    assert first == second
    assert payload_args() == [[2]]
