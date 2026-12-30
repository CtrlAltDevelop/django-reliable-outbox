from __future__ import annotations

from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser

from reliable_outbox.conf import get_settings
from reliable_outbox.models import OutboxMessage, Status

_COLUMNS = "{:>10}  {:<9}  {:>8}  {:<25}  {}"


class Command(BaseCommand):
    help = "List messages, newest first. Payloads are left to outbox_show."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("--status", choices=Status.values)
        parser.add_argument("--name", help="Only messages with this event type or job name.")
        parser.add_argument("--key", help="Only messages with this ordering key.")
        parser.add_argument("--limit", type=int, default=20)
        parser.add_argument("--database", help="Database alias holding the outbox table.")

    def handle(self, *args: Any, **options: Any) -> None:
        if options["limit"] < 1:
            raise CommandError("--limit must be at least 1.")
        rows = OutboxMessage.objects.using(options["database"] or get_settings().DATABASE)
        filters = {f: options[f] for f in ("status", "name", "key") if options[f] is not None}
        # Traceback and payload can be large, and nothing here shows them.
        found = rows.filter(**filters).order_by("-id").defer("payload", "last_traceback", "result")
        self.stdout.write(_COLUMNS.format("ID", "STATUS", "ATTEMPTS", "CREATED", "NAME"))
        for row in found[: options["limit"]]:
            line = _COLUMNS.format(
                row.pk,
                row.status,
                f"{row.attempts}/{row.max_attempts}",
                row.created_at.isoformat(timespec="seconds"),
                row.name,
            )
            error = row.last_error.splitlines()[0][:80] if row.last_error.strip() else ""
            self.stdout.write(f"{line}  {error}".rstrip())
