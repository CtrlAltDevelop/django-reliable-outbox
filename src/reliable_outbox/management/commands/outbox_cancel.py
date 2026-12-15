from __future__ import annotations

from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser

from reliable_outbox.conf import get_settings
from reliable_outbox.models import OutboxMessage
from reliable_outbox.operations import cancel, cancellable


class Command(BaseCommand):
    help = "Cancel pending or dead messages; the rows are kept as an audit trail."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("ids", nargs="*", type=int, help="Outbox message ids to cancel.")
        parser.add_argument(
            "--all", action="store_true", help="Cancel every pending and dead message."
        )
        parser.add_argument("--name", help="Only messages with this event type or job name.")
        parser.add_argument("--key", help="Only messages with this ordering key.")
        parser.add_argument("--reason", default="", help="Why; stored on each row.")
        parser.add_argument("--by", default="outbox_cancel", help="Who; stored on each row.")
        parser.add_argument("--database", help="Database alias holding the outbox table.")
        parser.add_argument(
            "--dry-run", action="store_true", help="Report how many would be cancelled."
        )

    def handle(self, *args: Any, **options: Any) -> None:
        ids: list[int] = options["ids"]
        if not (ids or options["all"] or options["name"] or options["key"]):
            raise CommandError("Say what to cancel: ids, --name, --key, or --all.")

        alias = options["database"] or get_settings().DATABASE
        selected = OutboxMessage.objects.using(alias).all()
        if ids:
            selected = selected.filter(pk__in=ids)
        if options["name"]:
            selected = selected.filter(name=options["name"])
        if options["key"]:
            selected = selected.filter(key=options["key"])

        if options["dry_run"]:
            self.stdout.write(f"Would cancel {cancellable(selected).count()} message(s).")
            return
        count = cancel(selected, reason=options["reason"], by=options["by"], using=alias)
        self.stdout.write(self.style.SUCCESS(f"Cancelled {count} message(s)."))
