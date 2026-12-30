from __future__ import annotations

from datetime import datetime
from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser

from reliable_outbox.management.selection import add_selection_arguments, seconds, selected
from reliable_outbox.operations import editable, reschedule


class Command(BaseCommand):
    help = "Change when pending messages run: now, after a delay, or at a given time."

    def add_arguments(self, parser: CommandParser) -> None:
        add_selection_arguments(parser, every="pending message")
        when = parser.add_mutually_exclusive_group()
        when.add_argument("--delay", type=float, metavar="SECONDS", help="This long from now.")
        when.add_argument("--at", type=datetime.fromisoformat, help="ISO time, with offset.")

    def handle(self, *args: Any, **options: Any) -> None:
        rows = selected(options, verb="reschedule")
        delay = None if options["delay"] is None else seconds(options["delay"], "--delay")
        if options["dry_run"]:
            self.stdout.write(f"Would reschedule {editable(rows).count()} message(s).")
            return
        try:
            count = reschedule(rows, run_at=options["at"], delay=delay, using=options["database"])
        except ValueError as exc:
            raise CommandError(str(exc)) from exc
        self.stdout.write(self.style.SUCCESS(f"Rescheduled {count} message(s)."))
