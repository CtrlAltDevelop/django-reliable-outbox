from __future__ import annotations

from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser

from reliable_outbox.operations import resume


class Command(BaseCommand):
    help = "Undo outbox_pause."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("--name", help="Event type or job name.")
        parser.add_argument("--destination", help="A DESTINATIONS entry.")
        parser.add_argument("--database", help="Database alias holding the outbox table.")

    def handle(self, *args: Any, **options: Any) -> None:
        target = options["name"] or options["destination"]
        try:
            resumed = resume(
                name=options["name"],
                destination=options["destination"],
                using=options["database"],
            )
        except ValueError as exc:
            raise CommandError(str(exc)) from exc
        if not resumed:
            raise CommandError(f"{target} was not paused.")
        self.stdout.write(self.style.SUCCESS(f"Resumed {target}."))
