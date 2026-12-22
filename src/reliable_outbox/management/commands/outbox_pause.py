from __future__ import annotations

from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser

from reliable_outbox.operations import pause, paused


class Command(BaseCommand):
    help = "Stop workers claiming a job or event name, or a destination. No option: list pauses."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("--name", help="Event type or job name.")
        parser.add_argument("--destination", help="A DESTINATIONS entry (events only).")
        parser.add_argument("--reason", default="", help="Why; stored with the pause.")
        parser.add_argument("--by", default="outbox_pause", help="Who; stored with the pause.")
        parser.add_argument("--database", help="Database alias holding the outbox table.")

    def handle(self, *args: Any, **options: Any) -> None:
        name, destination = options["name"], options["destination"]
        if name is None and destination is None:
            for entry in paused(using=options["database"]):
                self.stdout.write(f"{entry.scope} {entry.value} (by {entry.paused_by})")
            return
        try:
            pause(
                name=name,
                destination=destination,
                by=options["by"],
                reason=options["reason"],
                using=options["database"],
            )
        except ValueError as exc:
            raise CommandError(str(exc)) from exc
        self.stdout.write(self.style.SUCCESS(f"Paused {name or destination}."))
