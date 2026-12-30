from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID


@dataclass(frozen=True, slots=True)
class Envelope:
    """What a handler or destination receives: the message, detached from the ORM.

    ``attempt`` starts at 1. Because delivery is at-least-once, a handler may see
    the same ``message_id`` more than once; that is what the inbox helper is for.
    """

    message_id: UUID
    kind: str
    name: str
    payload: Any
    key: str | None
    headers: Mapping[str, Any]
    attempt: int
    max_attempts: int
    created_at: datetime

    @classmethod
    def from_dict(cls, data: Any) -> Envelope:
        """The inverse of ``to_dict``, for consumers. ``ValueError`` if ``data`` is not one."""
        try:
            headers, key, name = data["headers"], data["key"], data["name"]
            attempt = int(data["attempt"])
            envelope = cls(
                message_id=UUID(data["message_id"]),
                kind=str(data["kind"]),
                name=name,
                payload=data["payload"],
                key=key,
                headers=headers,
                attempt=attempt,
                max_attempts=int(data.get("max_attempts", attempt)),
                created_at=datetime.fromisoformat(data["created_at"]),
            )
        except (KeyError, TypeError, AttributeError, ValueError, OverflowError) as exc:
            raise ValueError(f"Not an outbox message: {exc!r}") from exc
        if (
            not isinstance(name, str)
            or not isinstance(key, str | None)
            or not isinstance(headers, dict)
        ):
            raise ValueError("Not an outbox message: name, key or headers has the wrong type.")
        return envelope

    def to_dict(self) -> dict[str, Any]:
        """A JSON-ready form for destinations that ship the message elsewhere."""
        return {
            "message_id": str(self.message_id),
            "kind": self.kind,
            "name": self.name,
            "payload": self.payload,
            "key": self.key,
            "headers": dict(self.headers),
            "attempt": self.attempt,
            "created_at": self.created_at.isoformat(),
        }


# A context variable, so it follows the code into async handlers and jobs.
_current: ContextVar[Envelope | None] = ContextVar("outbox_message", default=None)


def current_message() -> Envelope | None:
    """The message being run, or None outside a run.

    This is how a job, which only receives its arguments, learns its
    ``message_id`` (an idempotency key), ``attempt`` or ``headers``.
    """
    return _current.get()


@contextmanager
def running(envelope: Envelope) -> Iterator[None]:
    token = _current.set(envelope)
    try:
        yield
    finally:
        _current.reset(token)
