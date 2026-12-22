import os
import threading
import time
from pathlib import Path

import pytest
from django.core.management import CommandError, call_command

from reliable_outbox import heartbeat, publish
from reliable_outbox.handlers import handler
from reliable_outbox.worker import Worker
from tests.helpers import make_messages, statuses

pytestmark = pytest.mark.django_db(transaction=True)


def test_max_messages_stops_without_over_claiming() -> None:
    make_messages(7)
    worker = Worker(batch_size=5, max_messages=6)

    worker.run()

    assert worker.stop_event.is_set()
    assert statuses() == {"delivered": 6, "pending": 1}


def test_max_runtime_stops_an_idle_worker() -> None:
    worker = Worker(max_runtime=0.3, poll_interval=30, notify=False)
    thread = threading.Thread(target=worker.run)
    thread.start()
    thread.join(5)
    assert not thread.is_alive()


@pytest.mark.parametrize("option", ["max_messages", "max_runtime"])
def test_limits_must_be_positive(option: str) -> None:
    with pytest.raises(ValueError, match=option):
        Worker(**{option: 0})  # type: ignore[arg-type]
    with pytest.raises(CommandError):
        call_command("outbox_worker", "--burst", f"--{option.replace('_', '-')}", "0")


def test_heartbeat_file_and_health_check(tmp_path: Path) -> None:
    path = tmp_path / "beat"
    with pytest.raises(CommandError) as missing:
        call_command("outbox_health", "--file", str(path))
    assert missing.value.returncode == 2

    call_command("outbox_worker", "--burst", "--heartbeat-file", str(path))
    call_command("outbox_health", "--file", str(path))

    old = time.time() - 120
    os.utime(path, (old, old))
    with pytest.raises(CommandError, match="old"):
        call_command("outbox_health", "--file", str(path))


def test_each_thread_beats_its_own_file(tmp_path: Path) -> None:
    path = tmp_path / "beat"
    call_command("outbox_worker", "--burst", "--concurrency", "2", "--heartbeat-file", str(path))
    assert sorted(p.name for p in tmp_path.iterdir()) == ["beat.0", "beat.1"]


def test_handler_heartbeat_keeps_the_file_fresh(tmp_path: Path) -> None:
    path = tmp_path / "beat"
    seen: list[bool] = []

    @handler("test.longrunning")
    def longrunning(envelope: object) -> None:
        heartbeat()
        seen.append(path.exists())

    publish("test.longrunning", {})
    Worker(heartbeat_file=path).run_once()

    assert seen == [True]
