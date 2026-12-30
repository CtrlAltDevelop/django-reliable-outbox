"""A five-field cron expression, evaluated in UTC or a given time zone.

``minute hour day-of-month month day-of-week``, each a ``*``, a number, a
``a-b`` range, a ``/step`` of either, or a comma list of those. Sunday is 0 or
7. Months and weekdays may be named (``jan``, ``mon-fri``), and ``@daily`` and its
like are accepted. As in cron, when both day fields are restricted either one
may match.

In a zone with daylight saving, a time skipped by the clocks runs as much later
as they moved, and a repeated one runs the first time only. With every hour
allowed, both passes of a repeated hour run.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, tzinfo

_MACROS = {
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@hourly": "0 * * * *",
}
_MONTHS = ("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec")
_WEEKDAYS = ("sun", "mon", "tue", "wed", "thu", "fri", "sat")
# Per field, what a name stands for.
_NAMES: tuple[dict[str, int], ...] = (
    {},
    {},
    {},
    {name: number for number, name in enumerate(_MONTHS, start=1)},
    {name: number for number, name in enumerate(_WEEKDAYS)},
)
_HOURS = 24
_BOUNDS = ((0, 59), (0, 23), (1, 31), (1, 12), (0, 7))
# Past the longest gap between two 29 Februaries (eight years, around 2100).
_HORIZON_DAYS = 366 * 9


@dataclass(frozen=True, slots=True)
class Cron:
    minutes: tuple[int, ...]
    hours: tuple[int, ...]
    days: frozenset[int]
    months: frozenset[int]
    weekdays: frozenset[int]
    either_day: bool
    tz: tzinfo = UTC

    @classmethod
    def parse(cls, expression: str, *, tz: tzinfo = UTC) -> Cron:
        """Raise ``ValueError`` for anything malformed or never matching."""
        fields = _MACROS.get(expression.strip().lower(), expression).split()
        if len(fields) != len(_BOUNDS):
            raise ValueError(f"A cron expression has five fields, got {expression!r}.")
        minutes, hours, days, months, weekdays = (
            _field(text.lower(), low, high, names)
            for text, (low, high), names in zip(fields, _BOUNDS, _NAMES, strict=True)
        )
        cron = cls(
            minutes=tuple(sorted(minutes)),
            hours=tuple(sorted(hours)),
            days=frozenset(days),
            months=frozenset(months),
            weekdays=frozenset(d % 7 for d in weekdays),
            either_day=not (fields[2].startswith("*") or fields[4].startswith("*")),
            tz=tz,
        )
        cron.next_after(datetime(2000, 1, 1, tzinfo=UTC))  # rejects e.g. 30 February
        return cron

    def next_after(self, moment: datetime) -> datetime:
        """The first matching minute strictly after ``moment`` (timezone-aware), in UTC."""
        if self.tz is not UTC:
            return self._next_local(moment)
        start = moment.astimezone(UTC).replace(second=0, microsecond=0) + timedelta(minutes=1)
        day = start.replace(hour=0, minute=0)
        for _ in range(_HORIZON_DAYS):
            if self._matches(day):
                for hour in self.hours:
                    for minute in self.minutes:
                        candidate = day.replace(hour=hour, minute=minute)
                        if candidate >= start:
                            return candidate
            day += timedelta(days=1)
        raise ValueError("Cron expression never matches.")

    def _next_local(self, moment: datetime) -> datetime:
        # Wall-clock days, a day early: a skipped time runs after its own day's
        # end when the clocks move at midnight.
        local = moment.astimezone(self.tz).replace(tzinfo=None)
        day = local.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)
        folds = (0, 1) if len(self.hours) == _HOURS else (0,)
        for _ in range(_HORIZON_DAYS):
            if self._matches(day):
                runs = (
                    day.replace(hour=hour, minute=minute, fold=fold, tzinfo=self.tz).astimezone(UTC)
                    for hour in self.hours
                    for minute in self.minutes
                    for fold in folds
                )
                if (first := min((run for run in runs if run > moment), default=None)) is not None:
                    return first
            day += timedelta(days=1)
        raise ValueError("Cron expression never matches.")

    def _matches(self, day: datetime) -> bool:
        if day.month not in self.months:
            return False
        of_month = day.day in self.days
        of_week = day.isoweekday() % 7 in self.weekdays
        return (of_month or of_week) if self.either_day else (of_month and of_week)


def _field(text: str, low: int, high: int, names: dict[str, int]) -> set[int]:
    values: set[int] = set()
    for part in text.split(","):
        span, slash, step_text = part.partition("/")
        step = _number(step_text) if slash else 1
        if span == "*":
            first, last = low, high
        else:
            start, dash, end = span.partition("-")
            first = names[start] if start in names else _number(start)
            last = high if slash else first
            if dash:
                last = names[end] if end in names else _number(end)
                if end == _WEEKDAYS[0]:
                    last = high  # "fri-sun" ends on day 7
        if step < 1 or not low <= first <= last <= high:
            raise ValueError(f"Cron field {text!r} is outside {low}-{high}.")
        values.update(range(first, last + 1, step))
    return values


def _number(text: str) -> int:
    if not (text.isascii() and text.isdigit()):
        raise ValueError(f"{text!r} is not a number in a cron field.")
    return int(text)
