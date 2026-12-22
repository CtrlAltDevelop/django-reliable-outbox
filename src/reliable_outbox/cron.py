"""A five-field cron expression, evaluated in UTC.

``minute hour day-of-month month day-of-week``, each a ``*``, a number, a
``a-b`` range, a ``/step`` of either, or a comma list of those. Sunday is 0 or
7. As in cron, when both day fields are restricted either one may match.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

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

    @classmethod
    def parse(cls, expression: str) -> Cron:
        """Raise ``ValueError`` for anything malformed or never matching."""
        fields = expression.split()
        if len(fields) != len(_BOUNDS):
            raise ValueError(f"A cron expression has five fields, got {expression!r}.")
        minutes, hours, days, months, weekdays = (
            _field(text, low, high) for text, (low, high) in zip(fields, _BOUNDS, strict=True)
        )
        cron = cls(
            minutes=tuple(sorted(minutes)),
            hours=tuple(sorted(hours)),
            days=frozenset(days),
            months=frozenset(months),
            weekdays=frozenset(d % 7 for d in weekdays),
            either_day=not (fields[2].startswith("*") or fields[4].startswith("*")),
        )
        cron.next_after(datetime(2000, 1, 1, tzinfo=UTC))  # rejects e.g. 30 February
        return cron

    def next_after(self, moment: datetime) -> datetime:
        """The first matching minute strictly after ``moment`` (timezone-aware)."""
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

    def _matches(self, day: datetime) -> bool:
        if day.month not in self.months:
            return False
        of_month = day.day in self.days
        of_week = day.isoweekday() % 7 in self.weekdays
        return (of_month or of_week) if self.either_day else (of_month and of_week)


def _field(text: str, low: int, high: int) -> set[int]:
    values: set[int] = set()
    for part in text.split(","):
        span, slash, step_text = part.partition("/")
        step = _number(step_text) if slash else 1
        if span == "*":
            first, last = low, high
        else:
            start, dash, end = span.partition("-")
            first = _number(start)
            last = _number(end) if dash else (high if slash else first)
        if step < 1 or not low <= first <= last <= high:
            raise ValueError(f"Cron field {text!r} is outside {low}-{high}.")
        values.update(range(first, last + 1, step))
    return values


def _number(text: str) -> int:
    if not (text.isascii() and text.isdigit()):
        raise ValueError(f"{text!r} is not a number in a cron field.")
    return int(text)
