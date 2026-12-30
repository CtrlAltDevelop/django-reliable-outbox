"""Code wrapped around every run, configured in ``MIDDLEWARE``.

Shaped like Django's request middleware: each entry is a factory that takes the
next callable and returns ``run(envelope)``.

    def tenant(next_run):
        def run(envelope):
            with use_tenant(envelope.headers["tenant"]):
                return next_run(envelope)
        return run

It runs inside the transaction of the acknowledgement. Raising fails the
attempt; returning without calling ``next_run`` marks the message delivered.
"""

from __future__ import annotations

from collections.abc import Callable
from functools import cache
from typing import Any

from django.core.exceptions import ImproperlyConfigured
from django.core.signals import setting_changed
from django.dispatch import receiver
from django.utils.module_loading import import_string

from .conf import SETTING_NAME, get_settings
from .envelope import Envelope

Run = Callable[[Envelope], Any]


@cache
def load_middleware() -> tuple[Callable[[Run], Run], ...]:
    """The configured factories, outermost first."""
    factories = []
    for path in get_settings().MIDDLEWARE:
        try:
            factory = import_string(path)
        except ImportError as exc:
            raise ImproperlyConfigured(f"{SETTING_NAME}['MIDDLEWARE']: {exc}") from exc
        if not callable(factory):
            raise ImproperlyConfigured(f"{SETTING_NAME}['MIDDLEWARE']: {path} is not callable.")
        factories.append(factory)
    return tuple(factories)


def wrap(run: Run) -> Run:
    for factory in reversed(load_middleware()):
        run = factory(run)
    return run


@receiver(setting_changed)
def _reset(*, setting: str, **kwargs: object) -> None:
    if setting == SETTING_NAME:
        load_middleware.cache_clear()
