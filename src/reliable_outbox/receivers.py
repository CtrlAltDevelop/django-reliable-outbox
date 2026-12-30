"""The receiving end of ``WebhookDestination``, as a Django view.

@webhook_receiver(settings.PARTNER_HOOK_SECRET, consumer="billing")
def order_events(envelope):
    ...

urlpatterns = [path("hooks/orders", order_events)]
"""

from __future__ import annotations

import functools
import json
import logging
from collections.abc import Callable
from typing import Any, Literal

from django.db import transaction
from django.http import HttpRequest, HttpResponse, HttpResponseNotAllowed
from django.views.decorators.csrf import csrf_exempt

from . import inbox
from .awaiting import resolve
from .conf import get_settings
from .destinations.standard_webhooks import decode_secrets, verify_standard
from .destinations.webhook import SIGNATURE_HEADER, Secrets, _secrets, verify_signature
from .envelope import Envelope
from .exceptions import PermanentError

logger = logging.getLogger(__name__)

Signature = Literal["outbox", "standard"]


def webhook_receiver(
    secret: Secrets,
    *,
    consumer: str,
    signature: Signature = "outbox",
    tolerance: float = 300,
    using: str | None = None,
) -> Callable[[Callable[[Envelope], Any]], Callable[..., HttpResponse]]:
    """Turn ``fn(envelope)`` into a view that checks, deduplicates and answers.

    ``fn`` runs in a transaction that also records the message in the inbox
    under ``consumer``, so a redelivery is acknowledged without running it again.

    Answers 204 when done, 401 for a bad or old signature, 400 for a body that is
    not a message and 422 when ``fn`` raises ``PermanentError``; the sender gives
    up on those. Anything else ``fn`` raises is a 500, which the sender retries.
    """
    if signature not in ("outbox", "standard"):
        raise ValueError(f"signature must be 'outbox' or 'standard', got {signature!r}.")
    if not consumer:
        raise ValueError("consumer must not be empty.")
    # Reject a bad secret at import, not on the first request.
    _ = decode_secrets(secret) if signature == "standard" else _secrets(secret)

    def verified(request: HttpRequest) -> bool:
        if signature == "standard":
            return verify_standard(request.body, request.headers, secret, tolerance=tolerance)
        header = request.headers.get(SIGNATURE_HEADER, "")
        return verify_signature(request.body, header, secret, tolerance=tolerance)

    def decorate(fn: Callable[[Envelope], Any]) -> Callable[..., HttpResponse]:
        # The signature authenticates the caller; there is no session to protect.
        @csrf_exempt
        @functools.wraps(fn)
        def view(request: HttpRequest, *args: Any, **kwargs: Any) -> HttpResponse:
            if request.method != "POST":
                return HttpResponseNotAllowed(["POST"])
            if not verified(request):
                return HttpResponse("Bad signature.", status=401, content_type="text/plain")
            try:
                envelope = Envelope.from_dict(json.loads(request.body))
            except ValueError:
                return HttpResponse("Not a message.", status=400, content_type="text/plain")
            alias = using or get_settings().DATABASE
            try:
                with transaction.atomic(using=alias):
                    if inbox.claim(envelope.message_id, consumer=consumer, using=alias):
                        resolve(fn(envelope))
            except PermanentError:
                logger.exception("Refused %s %s", envelope.name, envelope.message_id)
                return HttpResponse("Refused.", status=422, content_type="text/plain")
            return HttpResponse(status=204)

        return view

    return decorate
