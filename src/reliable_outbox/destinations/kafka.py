"""Produce each event to Kafka. Needs the ``kafka`` extra (confluent-kafka)."""

from __future__ import annotations

import json
import threading
import time
from typing import Any

from reliable_outbox.envelope import Envelope

from .cloudevents import CONTENT_TYPE, check_source, to_cloudevent

# How long one poll() may block: another thread's poll can serve our callback.
_POLL_SLICE = 0.05


class KafkaDeliveryError(Exception):
    """The broker did not acknowledge the record; it will be retried."""


class KafkaDestination:
    """``OPTIONS``: ``topic`` (``{name}`` is replaced by the event type), ``config``
    (passed to ``confluent_kafka.Producer``), optional ``flush_timeout``.

    The message key becomes the Kafka record key, so per-key order carries over
    into partition order. Delivery is synchronous: ``deliver`` waits for the
    broker's ack of its own record before the outbox row is marked delivered. That
    is slower than fire-and-forget batching but it is the only way to know.
    Set ``enable.idempotence`` in ``config`` to stop producer retries from
    duplicating records within a session. ``cloudevents_source`` makes each value
    a CloudEvent with that ``source`` (structured mode).
    """

    transactional = False

    def __init__(
        self,
        *,
        topic: str = "{name}",
        config: dict[str, Any] | None = None,
        flush_timeout: float = 10.0,
        producer: Any = None,
        cloudevents_source: str | None = None,
    ) -> None:
        self._source = None if cloudevents_source is None else check_source(cloudevents_source)
        if producer is None:
            from confluent_kafka import Producer  # noqa: PLC0415 - optional dependency

            producer = Producer({"enable.idempotence": True, **(config or {})})
        self._producer = producer
        self.topic = topic
        self.flush_timeout = flush_timeout

    def deliver(self, envelope: Envelope) -> None:
        data, headers = envelope.to_dict(), {"message_id": str(envelope.message_id)}
        if self._source is not None:
            data = to_cloudevent(envelope, self._source)
            headers["content-type"] = CONTENT_TYPE
        errors: list[object] = []
        done = threading.Event()

        def on_delivery(error: object, _record: object) -> None:
            if error is not None:
                errors.append(error)
            done.set()

        self._producer.produce(
            self.topic.format(name=envelope.name),
            key=envelope.key.encode() if envelope.key else None,
            value=json.dumps(data, separators=(",", ":")).encode(),
            headers=headers,
            on_delivery=on_delivery,
        )
        # Not flush(): it waits for every record in the shared producer, so other
        # threads' records would delay us and could fail an already acked message.
        deadline = time.monotonic() + self.flush_timeout
        while not done.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise KafkaDeliveryError(f"Kafka did not ack {envelope.message_id} in time")
            self._producer.poll(min(remaining, _POLL_SLICE))
        if errors:
            raise KafkaDeliveryError(f"Kafka rejected {envelope.message_id}: {errors[0]}")
