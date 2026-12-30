from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser

from reliable_outbox.shutdown import install_signal_handlers
from reliable_outbox.worker import Worker, default_worker_name

logger = logging.getLogger(__name__)

# Joining with a timeout keeps the main thread responsive to signals: on
# Windows a bare join() blocks Ctrl+C until the thread exits.
_JOIN_SLICE = 0.5
_MAX_PORT = 65535


class Command(BaseCommand):
    help = "Deliver outbox messages and run queued jobs."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument(
            "--concurrency",
            type=int,
            default=1,
            help="Worker threads in this process, each with its own connection.",
        )
        parser.add_argument("--batch-size", type=int, help="Messages claimed per round trip.")
        parser.add_argument("--lease", type=float, help="Seconds a claimed message stays leased.")
        parser.add_argument("--poll-interval", type=float, help="Seconds between idle polls.")
        parser.add_argument(
            "--name",
            dest="names",
            action="append",
            metavar="PATTERN",
            help="Only event types or job names matching this (* and ?). Repeatable.",
        )
        parser.add_argument(
            "--destination",
            dest="destinations",
            action="append",
            help="Only events for this destination (jobs have none). Repeatable.",
        )
        parser.add_argument(
            "--exclude",
            action="append",
            metavar="PATTERN",
            help="Skip event types or job names matching this. Repeatable.",
        )
        parser.add_argument("--kind", help="Only 'event' or 'job' messages.")
        parser.add_argument(
            "--min-priority",
            type=int,
            metavar="N",
            help="Only messages of this priority or higher.",
        )
        parser.add_argument(
            "--metrics-port",
            type=int,
            metavar="PORT",
            help="Serve Prometheus metrics here (needs the prometheus extra).",
        )
        parser.add_argument(
            "--metrics-address",
            default="127.0.0.1",
            help="Interface for --metrics-port; 0.0.0.0 for all. Default: %(default)s.",
        )
        parser.add_argument("--database", help="Database alias holding the outbox table.")
        parser.add_argument(
            "--max-messages",
            type=int,
            help="Exit after a thread has run this many, for a supervisor to restart.",
        )
        parser.add_argument(
            "--max-runtime", type=float, metavar="SECONDS", help="Exit after this long."
        )
        parser.add_argument(
            "--heartbeat-file",
            help="Touched while healthy; with --concurrency N, PATH.0 to PATH.N-1.",
        )
        parser.add_argument(
            "--burst", action="store_true", help="Exit once nothing is due instead of waiting."
        )
        parser.add_argument(
            "--no-notify",
            dest="notify",
            action="store_false",
            default=None,
            help="Poll only; don't LISTEN for new messages.",
        )

    def handle(self, *args: Any, **options: Any) -> None:
        concurrency: int = options["concurrency"]
        if concurrency < 1:
            raise CommandError("--concurrency must be at least 1.")

        beat = options["heartbeat_file"]
        stop = threading.Event()
        try:
            workers = [
                Worker(
                    name=default_worker_name(index),
                    using=options["database"],
                    batch_size=options["batch_size"],
                    lease_seconds=options["lease"],
                    poll_interval=options["poll_interval"],
                    notify=options["notify"],
                    stop_event=stop,
                    names=options["names"],
                    destinations=options["destinations"],
                    exclude=options["exclude"],
                    kind=options["kind"],
                    min_priority=options["min_priority"],
                    max_messages=options["max_messages"],
                    max_runtime=options["max_runtime"],
                    heartbeat_file=beat if not beat or concurrency == 1 else f"{beat}.{index}",
                )
                for index in range(concurrency)
            ]
        except ValueError as exc:
            raise CommandError(str(exc)) from exc
        stop_metrics = self._serve_metrics(**options)
        crashed: list[BaseException] = []

        def run(worker: Worker) -> None:
            try:
                worker.run(burst=options["burst"])
            except BaseException as exc:
                # Not one of a message's failures but the worker's own. Stop them
                # all, so a supervisor sees it instead of a quietly smaller pool.
                logger.exception("Worker %s crashed", worker.name)
                crashed.append(exc)
                stop.set()

        restore = install_signal_handlers(stop)
        try:
            if concurrency == 1:
                workers[0].run(burst=options["burst"])
                return
            threads = [
                # Daemon, so a second signal really exits instead of waiting
                # on in-flight messages; their leases expire like a crash.
                threading.Thread(target=run, args=(worker,), name=worker.name, daemon=True)
                for worker in workers
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                while thread.is_alive():
                    thread.join(_JOIN_SLICE)
            if crashed:
                raise CommandError(f"A worker thread crashed: {crashed[0]!r}") from crashed[0]
        finally:
            stop.set()
            restore()
            stop_metrics()

    def _serve_metrics(self, **options: Any) -> Callable[[], None]:
        port: int | None = options["metrics_port"]
        if port is None:
            return lambda: None
        if not 1 <= port <= _MAX_PORT:
            raise CommandError(f"--metrics-port must be between 1 and {_MAX_PORT}.")
        try:
            import prometheus_client  # noqa: PLC0415 - optional dependency

            from reliable_outbox.metrics import prometheus  # noqa: PLC0415
        except ImportError as exc:
            raise CommandError("--metrics-port needs django-reliable-outbox[prometheus].") from exc
        prometheus.install(using=options["database"])
        try:
            server, _ = prometheus_client.start_http_server(port, options["metrics_address"])
        except OSError as exc:
            raise CommandError(f"Cannot serve metrics on port {port}: {exc}") from exc

        def close() -> None:
            server.shutdown()
            server.server_close()

        return close
