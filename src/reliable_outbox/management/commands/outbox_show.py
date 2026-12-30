from __future__ import annotations

import json
from typing import Any

from django.core.management.base import BaseCommand, CommandParser
from django.core.serializers.json import DjangoJSONEncoder

from reliable_outbox.management.selection import find


class Command(BaseCommand):
    help = "Print one message as JSON: every column, with its payload and last traceback."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("message", help="Row id or message_id.")
        parser.add_argument("--database", help="Database alias holding the outbox table.")

    def handle(self, *args: Any, **options: Any) -> None:
        row = find(options["message"], options["database"])
        data = {f.name: getattr(row, f.attname) for f in row._meta.concrete_fields}
        self.stdout.write(json.dumps(data, cls=DjangoJSONEncoder, indent=2))
