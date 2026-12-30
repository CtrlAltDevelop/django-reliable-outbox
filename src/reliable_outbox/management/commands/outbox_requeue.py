from __future__ import annotations

from typing import Any

from django.core.management.base import BaseCommand, CommandParser

from reliable_outbox.management.selection import add_selection_arguments, selected
from reliable_outbox.operations import requeue, requeueable


class Command(BaseCommand):
    help = "Move dead-lettered messages back into the queue with fresh attempts."

    def add_arguments(self, parser: CommandParser) -> None:
        add_selection_arguments(parser, every="dead message")

    def handle(self, *args: Any, **options: Any) -> None:
        rows = selected(options, verb="requeue")
        if options["dry_run"]:
            self.stdout.write(f"Would requeue {requeueable(rows).count()} dead message(s).")
            return
        count = requeue(rows, using=options["database"])
        self.stdout.write(self.style.SUCCESS(f"Requeued {count} dead message(s)."))
