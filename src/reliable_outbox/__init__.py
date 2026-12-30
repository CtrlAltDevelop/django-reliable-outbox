"""Transactional outbox and reliable background jobs for Django on PostgreSQL."""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

__version__ = "0.4.1"

# Django imports this package while it is still loading apps, before models
# may be touched, so the public names are resolved on first use instead.
_EXPORTS = {
    "CancelMessage": "reliable_outbox.exceptions",
    "Envelope": "reliable_outbox.envelope",
    "LeaseLost": "reliable_outbox.exceptions",
    "PermanentError": "reliable_outbox.exceptions",
    "RetryLater": "reliable_outbox.exceptions",
    "apublish": "reliable_outbox.publishing",
    "current_message": "reliable_outbox.envelope",
    "handler": "reliable_outbox.handlers",
    "heartbeat": "reliable_outbox.leases",
    "job": "reliable_outbox.jobs",
    "payload_validator": "reliable_outbox.validation",
    "publish": "reliable_outbox.publishing",
    "publish_fanout": "reliable_outbox.publishing",
    "publish_many": "reliable_outbox.publishing",
}

__all__ = [
    "CancelMessage",
    "Envelope",
    "LeaseLost",
    "PermanentError",
    "RetryLater",
    "__version__",
    "apublish",
    "current_message",
    "handler",
    "heartbeat",
    "inbox",
    "job",
    "payload_validator",
    "publish",
    "publish_fanout",
    "publish_many",
]

if TYPE_CHECKING:
    from . import inbox
    from .envelope import Envelope, current_message
    from .exceptions import CancelMessage, LeaseLost, PermanentError, RetryLater
    from .handlers import handler
    from .jobs import job
    from .leases import heartbeat
    from .publishing import apublish, publish, publish_fanout, publish_many
    from .validation import payload_validator


def __getattr__(name: str) -> Any:
    if name == "inbox":
        return import_module("reliable_outbox.inbox")
    if name in _EXPORTS:
        return getattr(import_module(_EXPORTS[name]), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
