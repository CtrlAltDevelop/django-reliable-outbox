"""Typed, validated settings read from ``settings.RELIABLE_OUTBOX``.

Every key is optional. Unknown keys are rejected rather than ignored, because a
misspelt ``LEASE_SECOND`` that silently falls back to the default is the kind
of mistake that only shows up as duplicate deliveries in production.
"""

from __future__ import annotations

import dataclasses
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC
from functools import cache
from types import MappingProxyType
from typing import Any, Literal, get_args
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from django.conf import settings as django_settings
from django.core.exceptions import ImproperlyConfigured
from django.core.signals import setting_changed
from django.dispatch import receiver

from .cron import Cron

Backoff = Literal["exponential", "fixed"]
BACKOFF_STRATEGIES: tuple[str, ...] = get_args(Backoff)

OnConflict = Literal["skip", "replace"]
ON_CONFLICT_CHOICES: tuple[str, ...] = get_args(OnConflict)

# OutboxMessage.priority is a smallint.
PRIORITY_MIN, PRIORITY_MAX = -32768, 32767


def check_priority(priority: int) -> int:
    if (
        isinstance(priority, bool)
        or not isinstance(priority, int)
        or not PRIORITY_MIN <= priority <= PRIORITY_MAX
    ):
        raise ValueError(
            f"priority must be an integer between {PRIORITY_MIN} and {PRIORITY_MAX}, "
            f"got {priority!r}."
        )
    return priority


SETTING_NAME = "RELIABLE_OUTBOX"

LOCAL_DESTINATION = "reliable_outbox.destinations.local.LocalHandlers"


@dataclass(frozen=True, slots=True)
class BreakerConfig:
    """``BREAKER`` of a destination: pause it for ``reset`` seconds after
    ``failures`` failed deliveries in a row."""

    failures: int
    reset: float


@dataclass(frozen=True, slots=True)
class DestinationConfig:
    """One entry of ``DESTINATIONS``: a dotted class path and its keyword options."""

    backend: str
    options: Mapping[str, Any] = field(default_factory=dict)
    breaker: BreakerConfig | None = None


@dataclass(frozen=True, slots=True)
class ScheduleConfig:
    """One entry of ``SCHEDULES``."""

    spec: str
    every: float | None = None
    cron: Cron | None = None
    job: str | None = None
    event: str | None = None
    args: tuple[Any, ...] = ()
    kwargs: Mapping[str, Any] = field(default_factory=dict)
    payload: Any = None
    overlap: bool = True


@dataclass(frozen=True, slots=True)
class LimitConfig:
    """One entry of ``LIMITS``: at most ``count`` claims per ``per`` seconds,
    and at most ``concurrency`` leased at once."""

    count: int | None = None
    per: float | None = None
    concurrency: int | None = None


@dataclass(frozen=True, slots=True)
class OutboxSettings:
    DATABASE: str = "default"
    """Database alias holding the outbox table. It must be the one your business
    data lives in, otherwise ``publish`` is no longer atomic with your writes."""

    REQUIRE_TRANSACTION: bool = False
    """Refuse to ``publish``/``enqueue`` outside ``transaction.atomic()``. In
    autocommit mode the row is committed immediately, which is correct but
    rarely what the caller meant."""

    BATCH_SIZE: int = 10
    LEASE_SECONDS: float = 60.0
    POLL_INTERVAL: float = 1.0

    MAX_ATTEMPTS: int = 10
    """Attempts for published events. Jobs set their own through ``retries``."""

    BACKOFF: Backoff = "exponential"
    BACKOFF_BASE_SECONDS: float = 1.0
    BACKOFF_MAX_SECONDS: float = 3600.0

    BLOCK_KEY_ON_DEAD_LETTER: bool = True
    """When the oldest message of a key is dead-lettered, hold the rest of that
    key until it is requeued (strict order) instead of letting them overtake it."""

    NOTIFY: bool = True
    """Listen for ``NOTIFY`` so idle workers wake as soon as a row commits.
    Polling at ``POLL_INTERVAL`` still runs underneath as the fallback."""

    DESTINATIONS: Mapping[str, DestinationConfig] = field(
        default_factory=lambda: MappingProxyType({"default": DestinationConfig(LOCAL_DESTINATION)})
    )
    ROUTES: tuple[tuple[str, str], ...] = ()
    """``(pattern, destination)`` pairs matched with ``fnmatch`` against the
    event type, first match wins. Unmatched events go to ``"default"``."""

    TRACING: bool = False
    """Carry the OpenTelemetry trace context from publish to delivery (needs the
    ``opentelemetry`` extra)."""

    SCHEDULES: Mapping[str, ScheduleConfig] = field(default_factory=dict)
    """Name → ``{"job" or "event": ..., "every": seconds or "cron": "..."}``."""

    LIMITS: Mapping[str, LimitConfig] = field(default_factory=dict)
    """Job or event name → ``{"rate": "10/m", "concurrency": 2}``."""

    MAX_PAYLOAD_BYTES: int | None = None
    """Refuse larger payloads, measured as the JSON that would be stored."""

    CORRELATION: bool = False
    """Add ``correlation_id`` and ``causation_id`` headers: what a run sends
    carries the id of the chain's first message and of the one being run."""

    DEAD_LETTER_EVENT: str | None = None
    """Publish an event of this type, atomically, when a message is dead-lettered."""

    MIDDLEWARE: tuple[str, ...] = ()
    """Dotted paths of factories wrapped around every run, outermost first."""

    CLEANUP_INTERVAL: float | None = None
    """Let workers delete delivered rows past ``RETENTION_HOURS`` this often, in
    seconds. None leaves it to ``outbox_cleanup``."""

    RETENTION_HOURS: float = 24.0 * 7
    AUTODISCOVER: tuple[str, ...] = ("jobs", "outbox_handlers")


def _positive(name: str, value: object, *, integer: bool = False) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, int | float)
        or (integer and not isinstance(value, int))
        or value <= 0
        or not math.isfinite(value)
    ):
        noun = "a positive integer" if integer else "a positive number"
        raise ImproperlyConfigured(f"{SETTING_NAME}[{name!r}] must be {noun}, got {value!r}.")


def _flag(name: str, value: object) -> None:
    if not isinstance(value, bool):
        raise ImproperlyConfigured(f"{SETTING_NAME}[{name!r}] must be a bool, got {value!r}.")


def _destinations(raw: object) -> Mapping[str, DestinationConfig]:
    if not isinstance(raw, Mapping) or not raw:
        raise ImproperlyConfigured(f"{SETTING_NAME}['DESTINATIONS'] must be a non-empty mapping.")
    parsed: dict[str, DestinationConfig] = {}
    for name, entry in raw.items():
        if not isinstance(entry, Mapping) or not isinstance(entry.get("BACKEND"), str):
            raise ImproperlyConfigured(
                f"{SETTING_NAME}['DESTINATIONS'][{name!r}] needs a 'BACKEND' dotted path."
            )
        options = entry.get("OPTIONS", {})
        if not isinstance(options, Mapping):
            raise ImproperlyConfigured(
                f"{SETTING_NAME}['DESTINATIONS'][{name!r}]['OPTIONS'] must be a mapping."
            )
        parsed[str(name)] = DestinationConfig(
            entry["BACKEND"],
            MappingProxyType(dict(options)),
            _breaker(str(name), entry.get("BREAKER")),
        )
    if "default" not in parsed:
        raise ImproperlyConfigured(f"{SETTING_NAME}['DESTINATIONS'] must define 'default'.")
    return MappingProxyType(parsed)


def _breaker(name: str, raw: object) -> BreakerConfig | None:
    if raw is None:
        return None
    where = f"DESTINATIONS'][{name!r}]['BREAKER"
    if not isinstance(raw, Mapping) or set(raw) != {"failures", "reset"}:
        raise ImproperlyConfigured(f"{SETTING_NAME}['{where}'] needs 'failures' and 'reset'.")
    _positive(where, raw["failures"], integer=True)
    _positive(where, raw["reset"])
    return BreakerConfig(raw["failures"], float(raw["reset"]))


def _routes(
    raw: object, destinations: Mapping[str, DestinationConfig]
) -> tuple[tuple[str, str], ...]:
    """Accept a dict (ordered) or a sequence of pairs; a sequence makes precedence explicit."""
    invalid = ImproperlyConfigured(
        f"{SETTING_NAME}['ROUTES'] must map event-type patterns to destination names."
    )
    if isinstance(raw, Mapping):
        pairs: list[object] = list(raw.items())
    elif isinstance(raw, list | tuple):
        pairs = list(raw)
    else:
        raise invalid
    routes: list[tuple[str, str]] = []
    for pair in pairs:
        if not isinstance(pair, tuple | list) or len(pair) != 2:
            raise invalid
        routes.append((str(pair[0]), str(pair[1])))
    for pattern, target in routes:
        if target not in destinations:
            raise ImproperlyConfigured(
                f"{SETTING_NAME}['ROUTES'][{pattern!r}] points at unknown destination {target!r}."
            )
    return tuple(routes)


_NAME_MAX = 100  # ScheduleState.name
_PERIODS = {"s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}


def _entries(setting: str, raw: object, allowed: set[str]) -> list[tuple[str, Mapping[str, Any]]]:
    if not isinstance(raw, Mapping):
        raise ImproperlyConfigured(f"{SETTING_NAME}[{setting!r}] must be a mapping.")
    for name, entry in raw.items():
        if not isinstance(name, str) or not name or not isinstance(entry, Mapping):
            raise ImproperlyConfigured(f"{SETTING_NAME}[{setting!r}] maps names to mappings.")
        if unknown := sorted(set(entry) - allowed):
            raise ImproperlyConfigured(
                f"{SETTING_NAME}[{setting!r}][{name!r}] has unknown key(s): {unknown}."
            )
    return list(raw.items())


def _schedule(name: str, entry: Mapping[str, Any]) -> ScheduleConfig:
    where = f"{SETTING_NAME}['SCHEDULES'][{name!r}]"
    job, event = entry.get("job"), entry.get("event")
    every, cron = entry.get("every"), entry.get("cron")
    if len(name) > _NAME_MAX:
        raise ImproperlyConfigured(f"{where}: the name is over {_NAME_MAX} characters.")
    if (
        (job is None) == (event is None)
        or not isinstance(job or event, str)
        or (not job and not event)
    ):
        raise ImproperlyConfigured(f"{where} needs exactly one of 'job' or 'event'.")
    if (every is None) == (cron is None):
        raise ImproperlyConfigured(f"{where} needs exactly one of 'every' or 'cron'.")
    args, kwargs = entry.get("args", ()), entry.get("kwargs", {})
    if not isinstance(args, list | tuple) or not isinstance(kwargs, Mapping):
        raise ImproperlyConfigured(f"{where}: 'args' is a list and 'kwargs' a mapping.")
    overlap = entry.get("overlap", True)
    if not isinstance(overlap, bool):
        raise ImproperlyConfigured(f"{where}['overlap'] must be a bool, got {overlap!r}.")
    zone = _timezone(where, entry.get("timezone"))
    parsed = None
    if cron is None:
        if zone is not None:
            raise ImproperlyConfigured(f"{where}['timezone'] only goes with 'cron'.")
        if (
            isinstance(every, bool)
            or not isinstance(every, int | float)
            or not math.isfinite(every)
            or every < 1
        ):
            raise ImproperlyConfigured(f"{where}['every'] must be at least 1 (seconds).")
    else:
        try:
            parsed = Cron.parse(str(cron), tz=zone or UTC)
        except ValueError as exc:
            raise ImproperlyConfigured(f"{where}['cron']: {exc}") from exc
    spec = f"every={float(every)}" if every is not None else f"cron={cron}"
    if zone is not None:  # only then, or every existing schedule would look changed
        spec += f" tz={zone.key}"
    return ScheduleConfig(
        spec=spec[:200],
        every=None if every is None else float(every),
        cron=parsed,
        job=job,
        event=event,
        args=tuple(args),
        kwargs=dict(kwargs),
        payload=entry.get("payload", {}),
        overlap=overlap,
    )


def _timezone(where: str, name: object) -> ZoneInfo | None:
    if name is None:
        return None
    try:
        return ZoneInfo(str(name))
    except (ZoneInfoNotFoundError, ValueError, OSError) as exc:
        raise ImproperlyConfigured(f"{where}['timezone'] {name!r} is not a time zone.") from exc


def _limit(name: str, entry: Mapping[str, Any]) -> LimitConfig:
    where = f"{SETTING_NAME}['LIMITS'][{name!r}]"
    rate, concurrency = entry.get("rate"), entry.get("concurrency")
    if rate is None and concurrency is None:
        raise ImproperlyConfigured(f"{where} needs 'rate' or 'concurrency'.")
    if concurrency is not None:
        _positive("LIMITS", concurrency, integer=True)
    if rate is None:
        return LimitConfig(concurrency=concurrency)
    match = re.fullmatch(r"([1-9][0-9]*)/([smhd])", str(rate))
    if match is None:
        raise ImproperlyConfigured(f"{where}['rate'] looks like '10/s', '100/m' or '5/h'.")
    return LimitConfig(int(match[1]), _PERIODS[match[2]], concurrency)


def _validate_scalars(values: dict[str, Any]) -> None:
    """Check the plain numeric, boolean and choice settings in place."""
    for name in ("BATCH_SIZE", "MAX_ATTEMPTS", "MAX_PAYLOAD_BYTES"):
        if name in values and (name != "MAX_PAYLOAD_BYTES" or values[name] is not None):
            _positive(name, values[name], integer=True)
    for name in (
        "LEASE_SECONDS",
        "POLL_INTERVAL",
        "BACKOFF_BASE_SECONDS",
        "BACKOFF_MAX_SECONDS",
        "RETENTION_HOURS",
        "CLEANUP_INTERVAL",
    ):
        if name in values and (name != "CLEANUP_INTERVAL" or values[name] is not None):
            _positive(name, values[name])
            values[name] = float(values[name])
    for name in (
        "REQUIRE_TRANSACTION",
        "BLOCK_KEY_ON_DEAD_LETTER",
        "NOTIFY",
        "TRACING",
        "CORRELATION",
    ):
        if name in values:
            _flag(name, values[name])
    if values.get("TRACING"):
        try:
            import opentelemetry.propagate  # noqa: F401, PLC0415 - optional dependency
        except ImportError as exc:
            raise ImproperlyConfigured(
                f"{SETTING_NAME}['TRACING'] needs django-reliable-outbox[opentelemetry]."
            ) from exc

    event = values.get("DEAD_LETTER_EVENT")
    if event is not None and (not isinstance(event, str) or not 0 < len(event) <= 255):
        raise ImproperlyConfigured(
            f"{SETTING_NAME}['DEAD_LETTER_EVENT'] must be an event type or None, got {event!r}."
        )

    if "BACKOFF" in values and values["BACKOFF"] not in BACKOFF_STRATEGIES:
        raise ImproperlyConfigured(
            f"{SETTING_NAME}['BACKOFF'] must be one of {BACKOFF_STRATEGIES}, "
            f"got {values['BACKOFF']!r}."
        )


def load(raw: Mapping[str, Any] | None) -> OutboxSettings:
    """Build and validate settings from the user's dictionary."""
    values = dict(raw or {})
    known = {f.name for f in dataclasses.fields(OutboxSettings)}
    unknown = sorted(set(values) - known)
    if unknown:
        raise ImproperlyConfigured(f"Unknown {SETTING_NAME} setting(s): {', '.join(unknown)}.")

    _validate_scalars(values)
    if "DATABASE" in values and values["DATABASE"] not in django_settings.DATABASES:
        raise ImproperlyConfigured(
            f"{SETTING_NAME}['DATABASE'] is {values['DATABASE']!r}, which is not in DATABASES."
        )
    if "AUTODISCOVER" in values:
        values["AUTODISCOVER"] = tuple(str(module) for module in values["AUTODISCOVER"])

    if "MIDDLEWARE" in values:
        paths = values["MIDDLEWARE"]
        if not isinstance(paths, list | tuple) or not all(isinstance(p, str) for p in paths):
            raise ImproperlyConfigured(f"{SETTING_NAME}['MIDDLEWARE'] is a list of dotted paths.")
        values["MIDDLEWARE"] = tuple(paths)

    if "DESTINATIONS" in values:
        values["DESTINATIONS"] = _destinations(values["DESTINATIONS"])
    if "ROUTES" in values:
        destinations = values.get("DESTINATIONS", OutboxSettings().DESTINATIONS)
        values["ROUTES"] = _routes(values["ROUTES"], destinations)

    if "SCHEDULES" in values:
        keys = {"job", "event", "every", "cron", "args", "kwargs", "payload"}
        keys |= {"timezone", "overlap"}
        values["SCHEDULES"] = MappingProxyType(
            {n: _schedule(n, e) for n, e in _entries("SCHEDULES", values["SCHEDULES"], keys)}
        )
    if "LIMITS" in values:
        entries = _entries("LIMITS", values["LIMITS"], {"rate", "concurrency"})
        values["LIMITS"] = MappingProxyType({n: _limit(n, e) for n, e in entries})

    loaded = OutboxSettings(**values)
    if loaded.BACKOFF_MAX_SECONDS < loaded.BACKOFF_BASE_SECONDS:
        raise ImproperlyConfigured(
            f"{SETTING_NAME}['BACKOFF_MAX_SECONDS'] must not be below 'BACKOFF_BASE_SECONDS'."
        )
    return loaded


@cache
def get_settings() -> OutboxSettings:
    return load(getattr(django_settings, SETTING_NAME, None))


@receiver(setting_changed)
def _reset(*, setting: str, **kwargs: object) -> None:
    if setting in (SETTING_NAME, "DATABASES"):
        get_settings.cache_clear()
