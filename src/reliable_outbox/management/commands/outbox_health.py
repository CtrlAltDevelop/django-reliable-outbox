from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser

# The same "unhealthy" status as outbox_stats.
_UNHEALTHY = 2


class Command(BaseCommand):
    help = "Exit 2 unless every worker heartbeat file was touched recently."
    requires_system_checks: list[str] = []

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument(
            "--file",
            dest="files",
            action="append",
            required=True,
            help="A file from outbox_worker --heartbeat-file. Repeatable.",
        )
        parser.add_argument(
            "--max-age",
            type=float,
            default=60.0,
            metavar="SECONDS",
            help="Must exceed POLL_INTERVAL and your slowest message without heartbeat().",
        )

    def handle(self, *args: Any, **options: Any) -> None:
        max_age: float = options["max_age"]
        if not max_age > 0:
            raise CommandError("--max-age must be positive.")
        for name in options["files"]:
            try:
                age = time.time() - Path(name).stat().st_mtime
            except OSError as exc:
                raise CommandError(f"No heartbeat at {name}.", returncode=_UNHEALTHY) from exc
            if age > max_age:
                raise CommandError(f"{name} is {age:.0f}s old.", returncode=_UNHEALTHY)
        self.stdout.write("ok")
