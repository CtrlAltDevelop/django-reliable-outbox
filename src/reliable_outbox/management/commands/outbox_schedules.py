from __future__ import annotations

from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser

from reliable_outbox.conf import get_settings
from reliable_outbox.models import ScheduleState
from reliable_outbox.operations import trigger_schedule


class Command(BaseCommand):
    help = "List SCHEDULES with their last and next runs, or enqueue one now with --run."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("--run", metavar="NAME", help="Enqueue this one now as well.")
        parser.add_argument("--database", help="Database alias holding the outbox table.")

    def handle(self, *args: Any, **options: Any) -> None:
        config = get_settings()
        if options["run"] is not None:
            try:
                message_id = trigger_schedule(options["run"], using=options["database"])
            except LookupError as exc:  # an unknown schedule, or its job
                raise CommandError(str(exc.args[0])) from exc
            self.stdout.write(str(message_id))
            return
        states = ScheduleState.objects.using(options["database"] or config.DATABASE).in_bulk(
            list(config.SCHEDULES)
        )
        for name, entry in config.SCHEDULES.items():
            state = states.get(name)
            last = state.last_run_at.isoformat() if state and state.last_run_at else "never"
            # No row until a worker has seen the entry.
            due = state.next_run_at.isoformat() if state else "when a worker starts"
            self.stdout.write(f"{name}: {entry.job or entry.event} ({entry.spec})")
            self.stdout.write(f"    last {last}, next {due}")
