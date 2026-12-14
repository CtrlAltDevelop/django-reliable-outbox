"""``outbox_stats --max-lag/--max-dead`` fail the command for a monitor."""

from datetime import timedelta
from io import StringIO

import pytest
from django.core.management import CommandError, call_command
from django.db.models.functions import Now

from reliable_outbox import publish
from reliable_outbox.models import OutboxMessage, Status

pytestmark = pytest.mark.django_db(transaction=True)


def check(*args: str) -> str:
    out = StringIO()
    call_command("outbox_stats", *args, stdout=out)
    return out.getvalue()


def test_an_empty_queue_is_within_any_threshold() -> None:
    assert "dead" in check("--max-lag", "0", "--max-dead", "0")


def test_lag_over_the_limit_fails_with_status_2() -> None:
    publish("test.record", {})
    OutboxMessage.objects.update(run_at=Now() - timedelta(seconds=100))

    assert check("--max-lag", "1000")
    with pytest.raises(CommandError, match="lag") as raised:
        check("--max-lag", "60")
    assert raised.value.returncode == 2


def test_dead_over_the_limit_fails_after_printing_the_stats() -> None:
    publish("test.record", {})
    OutboxMessage.objects.update(status=Status.DEAD)
    assert check("--max-dead", "1")

    out = StringIO()
    with pytest.raises(CommandError, match="1 dead"):
        call_command("outbox_stats", "--json", "--max-dead", "0", stdout=out)
    assert '"dead": 1' in out.getvalue()


@pytest.mark.parametrize("args", [["--max-lag", "-1"], ["--max-dead", "-1"]])
def test_negative_limits_are_rejected(args: list[str]) -> None:
    with pytest.raises(CommandError, match="negative"):
        check(*args)
