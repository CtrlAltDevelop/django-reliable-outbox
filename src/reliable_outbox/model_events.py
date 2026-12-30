"""Publish an event whenever a model instance is saved or deleted.

Built on Django's signals, so it shares their blind spots: ``QuerySet.update``,
``bulk_create``, ``bulk_update`` and raw SQL publish nothing.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any

from django.db import models, transaction
from django.db.models.signals import post_delete, post_save, pre_save

from .conf import get_settings
from .publishing import NotInTransaction, publish

EVENTS = ("created", "updated", "deleted")


def publish_model_events(
    model: type[models.Model],
    *,
    prefix: str | None = None,
    events: Iterable[str] = EVENTS,
    payload: Callable[[Any], Any] | None = None,
    key: Callable[[Any], str | None] | None = None,
    destination: str | None = None,
) -> None:
    """Publish ``<prefix>.created``, ``.updated`` and ``.deleted`` for ``model``.

    Call it once per model, e.g. in ``AppConfig.ready()``. ``prefix`` defaults
    to ``app_label.model_name``, ``payload(instance)`` to ``{"id": pk}``, and
    ``key(instance)`` to one key per instance, which keeps its events in order.

    Saving outside ``transaction.atomic()`` raises ``NotInTransaction`` before
    anything is written: the row and its event would be two separate commits.
    """
    wanted = set(events)
    if not wanted or wanted - set(EVENTS):
        raise ValueError(f"events must be some of {EVENTS}, got {sorted(wanted)}.")
    name = prefix or model._meta.label_lower

    def send(event: str, instance: models.Model) -> None:
        if event not in wanted:
            return
        require_transaction(instance)
        publish(
            f"{name}.{event}",
            {"id": instance.pk} if payload is None else payload(instance),
            key=f"{name}:{instance.pk}"[:255] if key is None else key(instance),
            destination=destination,
        )

    def require_transaction(instance: models.Model) -> None:
        if not transaction.get_connection(get_settings().DATABASE).in_atomic_block:
            raise NotInTransaction(
                f"{type(instance).__name__} publishes events; change it in atomic()."
            )

    def before_save(instance: models.Model, raw: bool, **kwargs: Any) -> None:
        if not raw:
            require_transaction(instance)

    def saved(instance: models.Model, created: bool, raw: bool, **kwargs: Any) -> None:
        if not raw:  # a fixture being loaded is not news
            send("created" if created else "updated", instance)

    def deleted(instance: models.Model, **kwargs: Any) -> None:
        send("deleted", instance)

    uid = f"reliable_outbox.{name}"
    if wanted & {"created", "updated"}:
        pre_save.connect(before_save, sender=model, weak=False, dispatch_uid=uid)
        post_save.connect(saved, sender=model, weak=False, dispatch_uid=uid)
    if "deleted" in wanted:
        # Collector.delete() is atomic on its own whenever a receiver is connected.
        post_delete.connect(deleted, sender=model, weak=False, dispatch_uid=uid)
