"""Cancelling pending or dead messages keeps the row, and never races a running worker."""

import threading
from datetime import timedelta
from io import StringIO

import pytest
from django.contrib.auth.models import User
from django.core.management import CommandError, call_command
from django.db import connections, transaction
from django.db.models.functions import Now
from django.test import Client
from django.urls import reverse

from reliable_outbox import publish, queries
from reliable_outbox.models import OutboxMessage, Status
from reliable_outbox.operations import cancel, cleanup, requeue, stats
from reliable_outbox.worker import Worker
from tests.helpers import drain, statuses
from tests.testapp.jobs import noted
from tests.testapp.models import Handled

pytestmark = pytest.mark.django_db(transaction=True)


def test_cancel_by_message_id_records_who_and_why() -> None:
    message_id = publish("test.record", {"seq": 1})
    assert cancel([message_id], reason="duplicate order", by="alice") == 1
    drain()

    row = OutboxMessage.objects.get()
    assert (row.status, row.cancelled_by, row.cancel_reason) == (
        Status.CANCELLED,
        "alice",
        "duplicate order",
    )
    assert row.completed_at is not None
    assert not Handled.objects.exists()
    assert stats().cancelled == 1


def test_only_pending_and_dead_are_cancelled_and_dead_keeps_its_error() -> None:
    publish("test.record", {"seq": 1})
    publish("test.permanent", {})
    drain()
    publish("test.record", {"seq": 2})

    assert cancel(OutboxMessage.objects.all()) == 2
    assert statuses() == {"delivered": 1, "cancelled": 2}
    dead = OutboxMessage.objects.get(name="test.permanent")
    assert "customer 42" in dead.last_error
    assert requeue(OutboxMessage.objects.all()) == 0  # cancellation is final


@pytest.mark.parametrize("dead", [False, True])
def test_a_cancelled_message_releases_its_key(dead: bool) -> None:
    publish("test.permanent" if dead else "test.record", {}, key="k")
    if dead:
        drain()
    else:
        OutboxMessage.objects.update(run_at=Now() + timedelta(hours=1))
    head = OutboxMessage.objects.get()
    publish("test.record", {"seq": 2}, key="k")
    Worker().run(burst=True)
    assert not Handled.objects.exists()

    cancel([head.pk])
    Worker().run(burst=True)
    assert Handled.objects.get().seq == 2


def test_a_cancelled_job_frees_its_unique_key() -> None:
    first = noted.enqueue_with(args=[1], unique_key="u")
    cancel([first])
    assert noted.enqueue_with(args=[2], unique_key="u") != first


def test_a_leased_message_is_left_to_its_worker() -> None:
    message_id = publish("test.record", {"seq": 1})
    [claim] = queries.claim("default", worker="w", limit=1, lease_seconds=60)

    assert cancel([message_id]) == 0
    assert queries.mark_delivered("default", claim, worker="w")


def test_cancelling_an_expired_lease_fences_off_the_stale_worker() -> None:
    message_id = publish("test.record", {"seq": 1})
    [claim] = queries.claim("default", worker="w", limit=1, lease_seconds=60)
    OutboxMessage.objects.update(locked_until=Now() - timedelta(seconds=1))

    assert cancel([message_id]) == 1
    assert not queries.mark_delivered("default", claim, worker="w")


def test_cancel_racing_a_claim_sees_the_lease() -> None:
    message_id = publish("test.record", {"seq": 1})
    claimed = threading.Event()
    outcome: list[int] = []

    def cancelling() -> None:
        claimed.wait(5)
        try:
            outcome.append(cancel([message_id]))  # blocks on the claim's row lock
        finally:
            connections["default"].close()

    thread = threading.Thread(target=cancelling)
    thread.start()
    with transaction.atomic():
        assert queries.claim("default", worker="w", limit=1, lease_seconds=60)
        claimed.set()
        thread.join(0.3)
        assert thread.is_alive()
    thread.join(5)

    assert outcome == [0]
    assert OutboxMessage.objects.get().status == Status.PENDING


def test_cleanup_keeps_cancelled_rows_unless_asked() -> None:
    cancel([publish("test.record", {})])
    OutboxMessage.objects.update(completed_at=Now() - timedelta(days=2))

    assert cleanup(older_than=timedelta(days=1), include_dead=True) == 0
    out = StringIO()
    call_command("outbox_cleanup", "--older-than", "24", "--cancelled", stdout=out)
    assert "Deleted 1 row(s)" in out.getvalue()


def test_command() -> None:
    publish("test.record", {})
    publish("test.record", {}, key="k")
    publish("reminder.due", {})
    with pytest.raises(CommandError, match="what to cancel"):
        call_command("outbox_cancel")

    out = StringIO()
    call_command("outbox_cancel", "--name", "test.record", "--dry-run", stdout=out)
    assert "Would cancel 2" in out.getvalue()
    assert statuses() == {"pending": 3}

    out = StringIO()
    call_command("outbox_cancel", "--key", "k", "--reason", "bad data", stdout=out)
    assert "Cancelled 1" in out.getvalue()
    call_command("outbox_cancel", "--all", stdout=StringIO())
    assert statuses() == {"cancelled": 3}
    assert OutboxMessage.objects.get(key="k").cancel_reason == "bad data"


def test_admin_action() -> None:
    client = Client()
    client.force_login(User.objects.create_superuser("root", "r@example.com", "pw-test-only"))
    publish("test.record", {"seq": 1})
    drain()
    publish("test.record", {"seq": 2})
    ids = [str(pk) for pk in OutboxMessage.objects.values_list("pk", flat=True)]

    response = client.post(
        reverse("admin:reliable_outbox_outboxmessage_changelist"),
        {"action": "cancel_selected", "_selected_action": ids},
        follow=True,
    )

    assert b"Cancelled 1 message(s). Skipped 1" in response.content
    assert OutboxMessage.objects.get(status=Status.CANCELLED).cancelled_by == "root"


def test_cancel_accepts_a_message_id_string_and_rejects_junk() -> None:
    message_id = publish("test.record", {})
    with pytest.raises(ValueError, match="UUID"):
        cancel(["not-an-id"])
    assert cancel([str(message_id)]) == 1
