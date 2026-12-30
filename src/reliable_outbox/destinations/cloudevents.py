"""The CloudEvents 1.0 JSON form of an event (https://cloudevents.io)."""

from __future__ import annotations

import re
from typing import Any

from reliable_outbox.envelope import Envelope

CONTENT_TYPE = "application/cloudevents+json"

# What the specification allows as an extension attribute's name.
_EXTENSION = re.compile(r"[a-z0-9]{1,20}")


def check_source(source: str) -> str:
    if not source or source != source.strip():
        raise ValueError(f"cloudevents_source must be a non-empty URI reference, got {source!r}.")
    return source


def to_cloudevent(envelope: Envelope, source: str) -> dict[str, Any]:
    """Structured mode: the payload is ``data``, the key is ``partitionkey``.

    Headers whose names are valid extension attributes (lower-case letters and
    digits, such as ``traceparent``) come along as strings; others are dropped.
    """
    extensions = {
        name: str(value) for name, value in envelope.headers.items() if _EXTENSION.fullmatch(name)
    }
    if envelope.key is not None:
        extensions["partitionkey"] = envelope.key
    return {
        **extensions,
        "specversion": "1.0",
        "id": str(envelope.message_id),
        "source": source,
        "type": envelope.name,
        "time": envelope.created_at.isoformat(),
        "datacontenttype": "application/json",
        "data": envelope.payload,
    }
