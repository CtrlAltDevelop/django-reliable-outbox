from __future__ import annotations

from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser

from reliable_outbox.management.selection import add_selection_arguments, selected
from reliable_outbox.operations import redirect, redirectable


class Command(BaseCommand):
    help = "Send pending or dead events to another destination. Dead ones still need a requeue."

    def add_arguments(self, parser: CommandParser) -> None:
        add_selection_arguments(parser, every="pending and dead event")
        parser.add_argument("--from", dest="source", help="Only events for this destination.")
        parser.add_argument("--to", required=True, help="A DESTINATIONS entry.")

    def handle(self, *args: Any, **options: Any) -> None:
        source = options["source"]
        rows = selected({**options, "all": options["all"] or source}, verb="redirect")
        if source:
            rows = rows.filter(destination=source)
        if options["dry_run"]:
            self.stdout.write(f"Would redirect {redirectable(rows).count()} event(s).")
            return
        try:
            count = redirect(rows, options["to"], using=options["database"])
        except ValueError as exc:
            raise CommandError(str(exc)) from exc
        self.stdout.write(self.style.SUCCESS(f"Redirected {count} event(s)."))
