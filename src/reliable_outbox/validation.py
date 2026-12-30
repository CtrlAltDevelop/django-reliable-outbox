"""Checks a payload must pass before its event may be published.

    @payload_validator("order.*")
    def has_an_id(payload):
        if "id" not in payload:
            raise ValueError("an order event needs an id")

Whatever the function raises reaches the caller of ``publish``, and nothing is
written. Its return value is ignored, so a schema library's entry point fits as
it is: ``payload_validator("order.created")(OrderCreated.model_validate)``.
"""

from __future__ import annotations

from collections.abc import Callable
from fnmatch import fnmatchcase
from typing import Any

Validator = Callable[[Any], object]

_validators: list[tuple[str, Validator]] = []


def payload_validator[V: Validator](event_type: str) -> Callable[[V], V]:
    """Register ``fn(payload)`` for an event type or ``fnmatch`` pattern."""
    if not event_type:
        raise ValueError("event_type must be a non-empty string.")

    def register(fn: V) -> V:
        if (event_type, fn) not in _validators:
            _validators.append((event_type, fn))
        return fn

    return register


def validate_payload(event_type: str, payload: Any) -> None:
    for pattern, fn in _validators:
        if fnmatchcase(event_type, pattern):
            fn(payload)
