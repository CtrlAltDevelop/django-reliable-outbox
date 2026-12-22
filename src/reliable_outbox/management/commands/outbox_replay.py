from __future__ import annotations

from datetime import datetime
from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser

from reliable_outbox.operations import replay, replayable


class Command(BaseCommand):
    help = "Send delivered messages again, as new copies; the originals are kept."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("--name", help="Only messages with this event type or job name.")
        parser.add_argument("--key", help="Only messages with this ordering key.")
        parser.add_argument(
            "--since", type=datetime.fromisoformat, help="Delivered at or after (ISO, with offset)."
        )
        parser.add_argument(
            "--until", type=datetime.fromisoformat, help="Delivered before (ISO, with offset)."
        )
        parser.add_argument("--database", help="Database alias holding the outbox table.")
        parser.add_argument(
            "--dry-run", action="store_true", help="Report how many would be replayed."
        )

    def handle(self, *args: Any, **options: Any) -> None:
        filters = {k: options[k] for k in ("name", "key", "since", "until")}
        try:
            if options["dry_run"]:
                count = replayable(**filters, using=options["database"]).count()
                self.stdout.write(f"Would replay {count} message(s).")
                return
            count = replay(**filters, using=options["database"])
        except ValueError as exc:
            raise CommandError(str(exc)) from exc
        self.stdout.write(self.style.SUCCESS(f"Replayed {count} message(s)."))
