"""Recurring messages from ``SCHEDULES``, enqueued once however many workers run.

Each schedule has one row holding when it is next due. Whoever locks that row
writes the message and moves the time on in the same transaction, so a crash
does both or neither. Runs missed while no worker was up collapse into one.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from uuid import UUID

from django.db import connections, transaction

from .conf import ScheduleConfig, get_settings
from .jobs import get_job
from .models import ScheduleState
from .publishing import _event, write_message

logger = logging.getLogger(__name__)

_TABLE = ScheduleState._meta.db_table


def run_due(alias: str) -> int:
    """Enqueue every schedule that is due. Returns how many were enqueued."""
    schedules = get_settings().SCHEDULES
    if not schedules:
        return 0
    with connections[alias].cursor() as cursor:
        cursor.execute(
            f"SELECT name, spec, next_run_at FROM {_TABLE} WHERE name = ANY(%s)",
            [list(schedules)],
        )
        known = {name: (spec, due) for name, spec, due in cursor.fetchall()}
        cursor.execute("SELECT clock_timestamp()")
        (now,) = cursor.fetchone()
        for name, config in schedules.items():
            if name not in known:
                cursor.execute(
                    f"INSERT INTO {_TABLE} (name, spec, next_run_at) VALUES (%s, %s, %s) "
                    "ON CONFLICT (name) DO NOTHING",
                    [name, config.spec, _next(config, now, None)],
                )
            elif known[name][0] != config.spec:
                # LEAST, so old and new workers disagreeing during a deploy
                # cannot keep pushing the next run away from each other.
                cursor.execute(
                    f"UPDATE {_TABLE} SET spec = %s, next_run_at = LEAST(next_run_at, %s) "
                    "WHERE name = %s",
                    [config.spec, _next(config, now, None), name],
                )
    fired = 0
    for name, config in schedules.items():
        if name not in known or known[name][1] > now:
            continue
        try:
            fired += _fire(alias, name, config)
        except Exception:  # one broken schedule must not stop the worker
            logger.exception("Schedule %s could not be enqueued", name)
    return fired


def _next(config: ScheduleConfig, now: datetime, previous: datetime | None) -> datetime:
    if config.cron is not None:
        return config.cron.next_after(now)
    step = timedelta(seconds=config.every or 0)
    if previous is None:
        return now + step
    # Stays on the original beat instead of drifting by the polling delay.
    return previous + step * (max((now - previous) // step, 0) + 1)


def _fire(alias: str, name: str, config: ScheduleConfig) -> bool:
    with transaction.atomic(using=alias), connections[alias].cursor() as cursor:
        cursor.execute(
            f"SELECT next_run_at, clock_timestamp() FROM {_TABLE} "
            "WHERE name = %s AND next_run_at <= clock_timestamp() FOR UPDATE SKIP LOCKED",
            [name],
        )
        if (row := cursor.fetchone()) is None:
            return False  # another worker has it, or already did it
        previous, now = row
        enqueue(alias, name, config)
        cursor.execute(
            f"UPDATE {_TABLE} SET next_run_at = %s, last_run_at = %s WHERE name = %s",
            [_next(config, now, previous), now, name],
        )
    return True


def enqueue(alias: str, name: str, config: ScheduleConfig) -> UUID:
    """Write one run of a schedule. Without ``overlap``, only if none is unfinished."""
    unique = None if config.overlap else f"schedule:{name}"
    if config.job is not None:
        message = get_job(config.job)._message(
            args=config.args, kwargs=config.kwargs, unique_key=unique
        )
    else:
        message = _event(config.event or "", config.payload, unique_key=unique)
    return write_message(**message, using=alias)
