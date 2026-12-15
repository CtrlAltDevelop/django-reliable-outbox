"""Carry the OpenTelemetry context from ``publish`` to delivery, in the headers.

Does nothing unless ``RELIABLE_OUTBOX["TRACING"]`` is on, which needs the
``opentelemetry`` extra. The configured global propagator decides the header
names (``traceparent``, ``tracestate`` and ``baggage`` by default).
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from .conf import get_settings
from .envelope import Envelope

if TYPE_CHECKING:
    from opentelemetry.trace import Tracer


def inject_headers(headers: Mapping[str, Any]) -> dict[str, Any]:
    """``headers`` plus the current trace context. The caller's own values win."""
    if not get_settings().TRACING:
        return dict(headers)
    from opentelemetry.propagate import inject  # noqa: PLC0415 - optional dependency

    carrier: dict[str, str] = {}
    inject(carrier)
    return {**carrier, **headers}


def _tracer() -> Tracer:
    from opentelemetry import trace  # noqa: PLC0415

    return trace.get_tracer("reliable_outbox")


@contextmanager
def delivery_span(envelope: Envelope) -> Iterator[None]:
    """A CONSUMER span around one run, child of the span that published it."""
    if not get_settings().TRACING:
        yield
        return
    from opentelemetry.propagate import extract  # noqa: PLC0415
    from opentelemetry.trace import SpanKind  # noqa: PLC0415

    with _tracer().start_as_current_span(
        f"outbox.process {envelope.name}",
        context=extract(envelope.headers),
        kind=SpanKind.CONSUMER,
        attributes={
            "messaging.system": "django_reliable_outbox",
            "messaging.destination.name": envelope.name,
            "messaging.message.id": str(envelope.message_id),
            "outbox.attempt": envelope.attempt,
        },
    ):
        yield
