"""One run of a message, the same in the worker and in ``testing``."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from django.core.serializers.json import DjangoJSONEncoder

from .envelope import Envelope
from .exceptions import PermanentError
from .jobs import enqueue_next, get_job
from .middleware import wrap
from .models import Kind


def execute(envelope: Envelope, dispatch: Callable[[Envelope], Any], alias: str) -> str | None:
    """Run ``dispatch`` through the middleware, then what follows a finished job.

    Returns the result to store, as JSON text, or None if there is nothing to.
    """
    value = wrap(dispatch)(envelope)
    if envelope.kind != Kind.JOB:
        return None
    enqueue_next(envelope, alias)
    if value is None or not get_job(envelope.name).store_result:
        return None
    try:
        return json.dumps(value, cls=DjangoJSONEncoder, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise PermanentError(f"The result of {envelope.name} is not JSON: {exc}") from exc
