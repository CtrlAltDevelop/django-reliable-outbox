from __future__ import annotations

from typing import Any

from django.core.management.base import BaseCommand, CommandParser

from reliable_outbox.management.selection import add_selection_arguments, selected
from reliable_outbox.operations import cancel, cancellable


class Command(BaseCommand):
    help = "Cancel pending or dead messages; the rows are kept as an audit trail."

    def add_arguments(self, parser: CommandParser) -> None:
        add_selection_arguments(parser, every="pending and dead message")
        parser.add_argument("--reason", default="", help="Why; stored on each row.")
        parser.add_argument("--by", default="outbox_cancel", help="Who; stored on each row.")

    def handle(self, *args: Any, **options: Any) -> None:
        rows = selected(options, verb="cancel")
        if options["dry_run"]:
            self.stdout.write(f"Would cancel {cancellable(rows).count()} message(s).")
            return
        count = cancel(rows, reason=options["reason"], by=options["by"], using=options["database"])
        self.stdout.write(self.style.SUCCESS(f"Cancelled {count} message(s)."))
