from __future__ import annotations

import json
from datetime import timedelta
from typing import Any

from django.core.exceptions import ImproperlyConfigured
from django.core.management.base import BaseCommand, CommandError, CommandParser
from django.db import transaction

from reliable_outbox.conf import get_settings
from reliable_outbox.jobs import UnknownJob, get_job
from reliable_outbox.management.selection import seconds
from reliable_outbox.publishing import publish


class Command(BaseCommand):
    help = "Publish an event, or enqueue a job with --job, and print its message_id."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("name", help="Event type, or a registered job's name.")
        parser.add_argument(
            "payload",
            nargs="?",
            help="JSON. For a job, a list of arguments or an object of keyword arguments.",
        )
        parser.add_argument("--job", action="store_true", help="NAME is a job.")
        parser.add_argument("--key", help="Ordering key.")
        parser.add_argument("--priority", type=int)
        parser.add_argument("--delay", type=float, metavar="SECONDS")
        parser.add_argument("--destination", help="Events only; overrides ROUTES.")
        parser.add_argument("--database", help="Database alias holding the outbox table.")

    def handle(self, *args: Any, **options: Any) -> None:
        try:
            payload = json.loads(options["payload"] or "{}")
        except ValueError as exc:
            raise CommandError(f"The payload is not JSON: {exc}") from exc
        delay = None if options["delay"] is None else seconds(options["delay"], "--delay")
        send = self._enqueue if options["job"] else self._publish
        try:
            # REQUIRE_TRANSACTION is about application code, not this command.
            with transaction.atomic(using=options["database"] or get_settings().DATABASE):
                message_id = send(payload, delay, options)
        except (ValueError, UnknownJob, ImproperlyConfigured) as exc:
            raise CommandError(str(exc)) from exc
        self.stdout.write(str(message_id))

    def _publish(self, payload: Any, delay: timedelta | None, options: dict[str, Any]) -> Any:
        return publish(
            options["name"],
            payload,
            key=options["key"],
            delay=delay,
            priority=options["priority"] or 0,
            destination=options["destination"],
            using=options["database"],
        )

    def _enqueue(self, payload: Any, delay: timedelta | None, options: dict[str, Any]) -> Any:
        if options["destination"]:
            raise CommandError("A job has no destination.")
        if not isinstance(payload, list | dict):
            raise CommandError("A job's payload is a JSON list or object.")
        return get_job(options["name"]).enqueue_with(
            args=payload if isinstance(payload, list) else (),
            kwargs=payload if isinstance(payload, dict) else None,
            key=options["key"],
            delay=delay,
            priority=options["priority"],
            using=options["database"],
        )
