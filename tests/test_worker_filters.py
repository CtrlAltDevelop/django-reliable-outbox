"""``outbox_worker --name/--destination/--exclude`` narrow what a worker claims."""

import pytest
from django.core.management import CommandError, call_command
from django.test import override_settings

from reliable_outbox import handlers, publish
from reliable_outbox.models import OutboxMessage, Status
from reliable_outbox.worker import Worker
from tests.testapp.jobs import noted

pytestmark = pytest.mark.django_db(transaction=True)

LOCAL = {"BACKEND": "reliable_outbox.destinations.local.LocalHandlers"}
TWO_DESTINATIONS = {"DESTINATIONS": {"default": LOCAL, "other": LOCAL}}


def delivered() -> set[str]:
    rows = OutboxMessage.objects.filter(status=Status.DELIVERED)
    return set(rows.values_list("name", flat=True))


def queue(*names: str) -> None:
    for name in names:
        publish(name, {})


def run(**filters: list[str]) -> None:
    Worker(**filters).run(burst=True)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("filters", "expected"),
    [
        ({"names": ["audit.a"]}, {"audit.a"}),
        ({"names": ["audit.*"]}, {"audit.a", "audit.b"}),
        ({"names": ["audit.?", "test.record"]}, {"audit.a", "audit.b", "test.record"}),
        ({"exclude": ["audit.*"]}, {"test.record", "audit_x"}),
        ({"names": ["audit.*"], "exclude": ["audit.b"]}, {"audit.a"}),
    ],
)
def test_name_filters(
    filters: dict[str, list[str]], expected: set[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(handlers._exact, "audit_x", [lambda envelope: None])
    queue("audit.a", "audit.b", "test.record", "audit_x")
    run(**filters)
    assert delivered() == expected


@override_settings(RELIABLE_OUTBOX=TWO_DESTINATIONS)
def test_destination_filter_selects_events_and_never_jobs() -> None:
    publish("audit.here", {})
    publish("audit.there", {}, destination="other")
    noted.enqueue(1)
    run(destinations=["other"])
    assert delivered() == {"audit.there"}


def test_a_filtered_out_message_still_holds_its_key() -> None:
    publish("audit.slow", {}, key="k")
    publish("audit.fast", {}, key="k")
    run(names=["audit.fast"])
    assert delivered() == set()


@pytest.mark.parametrize(
    "filters",
    [{"names": ["a[bc]"]}, {"names": [""]}, {"exclude": [""]}, {"destinations": ["nowhere"]}],
)
def test_bad_filters_are_rejected(filters: dict[str, list[str]]) -> None:
    with pytest.raises(ValueError, match=r"filter|destination"):
        Worker(**filters)  # type: ignore[arg-type]


def test_command_passes_repeatable_filters() -> None:
    queue("audit.a", "audit.b", "audit.c")
    call_command("outbox_worker", "--burst", "--name", "audit.a", "--name", "audit.b")
    assert delivered() == {"audit.a", "audit.b"}
    call_command("outbox_worker", "--burst", "--exclude", "audit.*")
    assert delivered() == {"audit.a", "audit.b"}
    with pytest.raises(CommandError, match="destination"):
        call_command("outbox_worker", "--burst", "--destination", "nowhere")


def test_a_worker_can_take_only_jobs_or_only_events() -> None:
    publish("test.record", {})
    noted.enqueue(1)
    call_command("outbox_worker", "--burst", "--kind=job")
    assert OutboxMessage.objects.get(status="delivered").kind == "job"
    call_command("outbox_worker", "--burst", "--kind=event")
    assert OutboxMessage.objects.filter(status="delivered").count() == 2


def test_a_worker_can_be_kept_for_urgent_messages() -> None:
    publish("test.record", {"seq": 1})
    publish("test.record", {"seq": 2}, priority=10)
    call_command("outbox_worker", "--burst", "--min-priority=10")
    assert OutboxMessage.objects.get(status="delivered").priority == 10


@pytest.mark.parametrize("option", ["--kind=task", "--min-priority=99999"])
def test_kind_and_min_priority_are_checked(option: str) -> None:
    with pytest.raises(CommandError):
        call_command("outbox_worker", "--burst", option)
