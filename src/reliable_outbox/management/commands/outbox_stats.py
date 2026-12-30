from __future__ import annotations

import dataclasses
import json
from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser

from reliable_outbox.operations import NameStats, stats, stats_by_name

# Distinct from 1, so a monitor can tell "unhealthy" from "the check failed".
_BREACHED = 2


class Command(BaseCommand):
    help = "Print queue depth, lag and dead-letter counts."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("--json", action="store_true", help="Machine-readable output.")
        parser.add_argument(
            "--max-lag",
            type=float,
            metavar="SECONDS",
            help="Exit 2 if the oldest ready message has waited longer.",
        )
        parser.add_argument(
            "--max-dead", type=int, metavar="N", help="Exit 2 if more messages are dead."
        )
        parser.add_argument(
            "--by-name", action="store_true", help="Break the unfinished messages down by name."
        )
        parser.add_argument("--database", help="Database alias holding the outbox table.")

    def handle(self, *args: Any, **options: Any) -> None:
        max_lag, max_dead = options["max_lag"], options["max_dead"]
        if (max_lag is not None and max_lag < 0) or (max_dead is not None and max_dead < 0):
            raise CommandError("--max-lag and --max-dead must not be negative.")
        current = stats(using=options["database"])
        snapshot = dataclasses.asdict(current)
        names = stats_by_name(using=options["database"]) if options["by_name"] else []
        if options["by_name"] and options["json"]:
            snapshot["by_name"] = [dataclasses.asdict(entry) for entry in names]
        self._print(snapshot, as_json=options["json"])
        if names and not options["json"]:
            self._print_names(names)

        breaches = []
        lag = current.oldest_ready_seconds
        if max_lag is not None and lag is not None and lag > max_lag:
            breaches.append(f"lag {lag:.1f}s exceeds {max_lag:g}s")
        if max_dead is not None and current.dead > max_dead:
            breaches.append(f"{current.dead} dead messages exceed {max_dead}")
        if breaches:
            raise CommandError("; ".join(breaches), returncode=_BREACHED)

    def _print_names(self, names: list[NameStats]) -> None:
        columns = "{:>8}  {:>9}  {:>9}  {:>8}  {:>6}  {:>9}  {}"
        head = ("READY", "IN FLIGHT", "SCHEDULED", "RETRYING", "DEAD", "LAG", "NAME")
        self.stdout.write("\n" + columns.format(*head))
        for n in names:
            lag = "-" if n.oldest_ready_seconds is None else f"{n.oldest_ready_seconds:.1f}s"
            row = (n.ready, n.in_flight, n.scheduled, n.retrying, n.dead, lag, n.name)
            self.stdout.write(columns.format(*row))

    def _print(self, snapshot: dict[str, Any], *, as_json: bool) -> None:
        if as_json:
            self.stdout.write(json.dumps(snapshot))
            return
        for name, value in snapshot.items():
            shown = (
                "-" if value is None else (f"{value:.1f}s" if isinstance(value, float) else value)
            )
            self.stdout.write(f"{name:>22}: {shown}")
