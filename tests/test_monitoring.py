"""The health view, StatsD, and the worker's own metrics port and cleanup."""

from __future__ import annotations

import socket
import urllib.request
from datetime import timedelta
from typing import Any
from unittest import mock

import pytest
from django.core.exceptions import ImproperlyConfigured
from django.core.management import CommandError, call_command
from django.db import DatabaseError
from django.db.models.functions import Now
from django.test import RequestFactory, override_settings

from reliable_outbox import publish
from reliable_outbox.metrics import _snapshot as snapshot
from reliable_outbox.metrics import statsd
from reliable_outbox.models import OutboxMessage
from reliable_outbox.signals import message_dead_lettered, message_delivered, message_failed
from reliable_outbox.views import HealthView
from reliable_outbox.worker import Worker
from tests.helpers import drain, make_messages, statuses

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture(autouse=True)
def _fresh_snapshots() -> None:
    snapshot._cache.clear()


def check(**options: Any) -> tuple[int, bytes]:
    snapshot._cache.clear()
    response: Any = HealthView.as_view(**options)(RequestFactory().get("/"))
    return response.status_code, response.content


def test_health_view_reports_the_limits() -> None:
    assert check(max_lag=60, max_dead=0) == (200, b'{"healthy": true}')
    make_messages(1)
    OutboxMessage.objects.update(run_at=Now() - timedelta(minutes=5))
    assert check(max_lag=60) == (503, b'{"healthy": false}')
    assert check(max_lag=600)[0] == 200
    OutboxMessage.objects.update(status="dead")
    assert check(max_dead=0)[0] == 503
    status, body = check(max_dead=1, show_details=True)
    assert status == 200
    assert b'"dead": 1' in body


def test_health_view_is_unhealthy_without_a_database() -> None:
    with mock.patch.object(snapshot, "stats", side_effect=DatabaseError("password=hunter2")):
        assert check(show_details=True) == (503, b'{"healthy": false}')


@pytest.mark.parametrize("tags", [False, True])
def test_statsd_sends_counters_and_timers(tags: bool) -> None:
    server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server.bind(("127.0.0.1", 0))
    server.settimeout(5)
    try:
        statsd.install("127.0.0.1", server.getsockname()[1], tags=tags)
        publish("test.record", {})
        publish("test.permanent", {})
        drain()
        delivered = server.recv(1500).decode().split("\n")
        dead = server.recv(1500).decode()
    finally:
        for signal, name in (
            (message_delivered, "delivered"),
            (message_failed, "failed"),
            (message_dead_lettered, "dead"),
        ):
            assert signal.disconnect(dispatch_uid=f"reliable_outbox.metrics.statsd.{name}")
        server.close()
    if tags:
        assert delivered[0] == "outbox.delivered:1|c|#kind:event,name:test_record"
        assert dead == "outbox.dead_lettered:1|c|#kind:event,name:test_permanent"
    else:
        assert delivered[0] == "outbox.delivered.event.test_record:1|c"
        assert delivered[1].startswith("outbox.run.event.test_record:")
        assert delivered[2].endswith("|ms")
        assert dead == "outbox.dead_lettered.event.test_permanent:1|c"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_the_worker_can_serve_its_metrics() -> None:
    port = free_port()
    pages: list[str] = []

    def scrape(**kwargs: Any) -> None:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as page:
            pages.append(page.read().decode())

    message_delivered.connect(scrape)
    try:
        publish("test.record", {})
        call_command("outbox_worker", "--burst", f"--metrics-port={port}")
    finally:
        message_delivered.disconnect(scrape)
    assert "outbox_queue_ready" in pages[0]
    with socket.socket() as sock:  # closed again with the worker
        assert sock.connect_ex(("127.0.0.1", port)) != 0


@pytest.mark.parametrize("port", [0, 70000])
def test_the_metrics_port_is_checked(port: int) -> None:
    with pytest.raises(CommandError, match="metrics-port"):
        call_command("outbox_worker", "--burst", f"--metrics-port={port}")


def test_a_taken_metrics_port_is_an_error() -> None:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        with pytest.raises(CommandError, match="Cannot serve metrics"):
            call_command("outbox_worker", "--burst", f"--metrics-port={sock.getsockname()[1]}")


def test_workers_clean_up_after_themselves_when_asked() -> None:
    make_messages(5)
    drain()
    OutboxMessage.objects.filter(payload__seq__lt=3).update(completed_at=Now() - timedelta(hours=2))
    OutboxMessage.objects.filter(payload__seq=0).update(status="dead")

    Worker().run_once()
    assert statuses() == {"delivered": 4, "dead": 1}
    with override_settings(RELIABLE_OUTBOX={"CLEANUP_INTERVAL": 60, "RETENTION_HOURS": 1}):
        Worker().run_once()
    # Dead rows are evidence; only old delivered ones go.
    assert statuses() == {"delivered": 2, "dead": 1}


def test_a_large_cleanup_is_spread_over_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("reliable_outbox.operations._STEP_ROWS", 2)
    make_messages(5)
    OutboxMessage.objects.update(status="delivered", completed_at=Now() - timedelta(hours=2))
    left = []
    with override_settings(
        RELIABLE_OUTBOX={"CLEANUP_INTERVAL": 60, "RETENTION_HOURS": 1, "POLL_INTERVAL": 1e-6}
    ):
        worker = Worker()
        for _ in range(3):
            worker.run_once()
            left.append(OutboxMessage.objects.count())
    assert left == [3, 1, 0]


@pytest.mark.parametrize("value", [0, -5, "1", True])
def test_cleanup_interval_is_checked(value: Any) -> None:
    with (
        override_settings(RELIABLE_OUTBOX={"CLEANUP_INTERVAL": value}),
        pytest.raises(ImproperlyConfigured, match="CLEANUP_INTERVAL"),
    ):
        Worker()
