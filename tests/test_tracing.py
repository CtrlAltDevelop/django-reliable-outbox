"""With ``TRACING`` on, delivery joins the trace that published the message."""

import asyncio
import sys

import pytest
from django.core.exceptions import ImproperlyConfigured
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode

from reliable_outbox import Envelope, conf, handlers, publish, publish_many, tracing
from reliable_outbox.models import OutboxMessage
from reliable_outbox.worker import Worker
from tests.testapp.jobs import noted

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def exporter(
    monkeypatch: pytest.MonkeyPatch, settings: pytest.FixtureRequest
) -> InMemorySpanExporter:
    settings.RELIABLE_OUTBOX = {"TRACING": True}  # type: ignore[attr-defined]
    memory = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(memory))
    monkeypatch.setattr(tracing, "_tracer", lambda: provider.get_tracer("test"))
    return memory


def publisher_span() -> trace.Span:
    return TracerProvider().get_tracer("app").start_span("request")


def test_delivery_is_a_consumer_span_in_the_publishers_trace(
    exporter: InMemorySpanExporter, monkeypatch: pytest.MonkeyPatch
) -> None:
    inside: list[int] = []

    async def handle(envelope: Envelope) -> None:
        await asyncio.sleep(0)
        inside.append(trace.get_current_span().get_span_context().trace_id)

    monkeypatch.setitem(handlers._exact, "traced", [handle])
    request = publisher_span()
    with trace.use_span(request):
        message_id = publish("traced", {})
        noted.enqueue(1)
        publish_many([{"event_type": "traced", "payload": {}}])
    Worker().run(burst=True)

    parent = request.get_span_context()
    spans = exporter.get_finished_spans()
    assert len(spans) == 3
    for span in spans:
        assert span.kind == SpanKind.CONSUMER
        assert span.context.trace_id == parent.trace_id
        assert span.parent is not None
        assert span.parent.span_id == parent.span_id
    first = next(
        s for s in spans if (s.attributes or {})["messaging.message.id"] == str(message_id)
    )
    assert first.name == "outbox.process traced"
    assert inside == [parent.trace_id] * 2


def test_a_failed_run_marks_the_span_and_keeps_headers(exporter: InMemorySpanExporter) -> None:
    with trace.use_span(publisher_span()):
        publish("test.permanent", {}, headers={"tenant": "t1"})
    Worker().run(burst=True)

    [span] = exporter.get_finished_spans()
    assert span.status.status_code == StatusCode.ERROR
    headers = OutboxMessage.objects.get().headers
    assert headers["tenant"] == "t1"
    assert "traceparent" in headers


def test_a_callers_own_traceparent_wins(exporter: InMemorySpanExporter) -> None:
    with trace.use_span(publisher_span()):
        publish("test.record", {}, headers={"traceparent": "mine"})
    assert OutboxMessage.objects.get().headers["traceparent"] == "mine"


def test_off_by_default() -> None:
    with trace.use_span(publisher_span()):
        publish("test.record", {})
    assert OutboxMessage.objects.get().headers == {}


def test_tracing_without_the_extra_is_a_configuration_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "opentelemetry.propagate", None)
    with pytest.raises(ImproperlyConfigured, match="opentelemetry"):
        conf.load({"TRACING": True})
