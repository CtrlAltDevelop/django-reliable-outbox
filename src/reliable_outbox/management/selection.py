"""Choosing messages on the command line, the same way in every command."""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from uuid import UUID

from django.core.management.base import CommandError, CommandParser
from django.db.models import Q, QuerySet

from reliable_outbox.conf import get_settings
from reliable_outbox.models import OutboxMessage


def add_selection_arguments(parser: CommandParser, *, every: str) -> None:
    """``every`` describes what ``--all`` covers, e.g. ``"dead message"``."""
    parser.add_argument("ids", nargs="*", type=int, help="Outbox message ids.")
    parser.add_argument("--all", action="store_true", help=f"Every {every}.")
    parser.add_argument("--name", help="Only messages with this event type or job name.")
    parser.add_argument("--key", help="Only messages with this ordering key.")
    parser.add_argument("--database", help="Database alias holding the outbox table.")
    parser.add_argument(
        "--dry-run", action="store_true", help="Report how many would change, and change none."
    )


def selected(options: dict[str, Any], *, verb: str) -> QuerySet[OutboxMessage]:
    """The rows matching every option given; choosing nothing is an error."""
    if not (options["ids"] or options["all"] or options["name"] or options["key"]):
        raise CommandError(f"Say what to {verb}: ids, --name, --key, or --all.")
    rows = OutboxMessage.objects.using(options["database"] or get_settings().DATABASE)
    if options["ids"]:
        rows = rows.filter(pk__in=options["ids"])
    if options["name"]:
        rows = rows.filter(name=options["name"])
    if options["key"]:
        rows = rows.filter(key=options["key"])
    return rows.all()


def find(reference: str, database: str | None) -> OutboxMessage:
    """One message by row id or ``message_id``."""
    by_id = reference.isascii() and reference.isdigit()
    try:
        which = Q(pk=int(reference)) if by_id else Q(message_id=UUID(reference))
    except ValueError as exc:
        raise CommandError(f"{reference!r} is neither a row id nor a message_id.") from exc
    rows = OutboxMessage.objects.using(database or get_settings().DATABASE)
    message = rows.filter(which).first()
    if message is None:
        raise CommandError(f"No message {reference}.")
    return message


def seconds(value: float, option: str) -> timedelta:
    try:
        return timedelta(seconds=value)
    except (OverflowError, ValueError) as exc:
        raise CommandError(f"{option} is not a usable number of seconds.") from exc
