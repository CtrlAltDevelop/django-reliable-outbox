from __future__ import annotations

from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser

from reliable_outbox.management.selection import add_selection_arguments, selected
from reliable_outbox.operations import editable, set_priority


class Command(BaseCommand):
    help = "Change the priority of pending messages."

    def add_arguments(self, parser: CommandParser) -> None:
        add_selection_arguments(parser, every="pending message")
        parser.add_argument(
            "--priority", type=int, required=True, metavar="N", help="Higher is claimed first."
        )

    def handle(self, *args: Any, **options: Any) -> None:
        rows = selected(options, verb="prioritize")
        if options["dry_run"]:
            self.stdout.write(f"Would change {editable(rows).count()} message(s).")
            return
        try:
            count = set_priority(rows, options["priority"], using=options["database"])
        except ValueError as exc:
            raise CommandError(str(exc)) from exc
        self.stdout.write(self.style.SUCCESS(f"Changed {count} message(s)."))
