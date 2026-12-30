"""POST each event to an HTTP endpoint, signed with HMAC-SHA256.

The signature header looks like ``t=1767225600,v1=<hex>``, where the MAC is
computed over ``f"{t}.{body}"``. Binding the timestamp into the MAC lets the
receiver reject replays older than a tolerance window; comparing with
``hmac.compare_digest`` keeps the check constant-time. Receivers can use
``verify_signature`` from this module directly.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import time
import urllib.error
import urllib.request
from collections.abc import Mapping, Sequence
from datetime import UTC
from email.utils import parsedate_to_datetime
from typing import Literal

from reliable_outbox.envelope import Envelope
from reliable_outbox.exceptions import PermanentError, RetryLater

from .cloudevents import CONTENT_TYPE, check_source, to_cloudevent
from .standard_webhooks import decode_secrets, sign_standard

SIGNATURE_HEADER = "X-Outbox-Signature"
MESSAGE_ID_HEADER = "X-Outbox-Message-Id"

# Worth retrying: the receiver is overloaded, timed out, or broken for now.
_RETRYABLE_STATUS = frozenset({408, 425, 429})


class DeliveryError(Exception):
    """The endpoint could not take the message right now; it will be retried."""


class DeliveryDeferred(DeliveryError, RetryLater):
    """The endpoint said when to come back (``Retry-After``)."""


def _retry_after(value: str | None) -> float | None:
    """Seconds asked for by a ``Retry-After`` header; None if absent, unreadable or past."""
    value = (value or "").strip()
    if value.isascii() and value.isdigit():
        return float(value) or None
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    seconds = when.replace(tzinfo=when.tzinfo or UTC).timestamp() - time.time()
    return seconds if seconds > 0 else None


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    # urllib turns a redirected POST into a bodiless GET; a 2xx to that would
    # mark the message delivered without the receiver ever seeing it.
    def redirect_request(self, *args: object, **kwargs: object) -> None:
        return None


_opener = urllib.request.build_opener(_NoRedirect)


def _key(secret: str | bytes) -> bytes:
    return secret.encode() if isinstance(secret, str) else secret


Secrets = str | bytes | Sequence[str | bytes]


def _secrets(secret: Secrets) -> list[bytes]:
    items = [secret] if isinstance(secret, str | bytes) else list(secret)
    if not items or not all(items):
        raise ValueError("Webhook secret must not be empty.")
    return [_key(item) for item in items]


def _mac(body: bytes, key: bytes, timestamp: int) -> str:
    return hmac.new(key, f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()


def sign(body: bytes, secret: Secrets, *, timestamp: int | None = None) -> str:
    """Return the value for the signature header: one ``v1`` per secret, in order."""
    t = int(time.time()) if timestamp is None else timestamp
    return ",".join([f"t={t}", *(f"v1={_mac(body, key, t)}" for key in _secrets(secret))])


def verify_signature(
    body: bytes,
    header: str,
    secret: Secrets,
    *,
    tolerance: float = 300,
    now: float | None = None,
) -> bool:
    """Check a webhook signature on the receiving side.

    ``body`` must be the raw request bytes, not re-serialised JSON. Returns
    False for a bad MAC, a malformed header, or a timestamp outside
    ``tolerance`` seconds of ``now``. ``secret`` may be a list; any one matching
    any signature is enough.
    """
    try:
        pairs = [item.split("=", 1) for item in header.split(",")]
        timestamp = int(dict(pairs)["t"])
        # Bytes, because compare_digest raises TypeError on non-ASCII str.
        received = [v.encode(errors="replace") for k, v in pairs if k == "v1"]
    except (KeyError, ValueError):
        return False
    current = time.time() if now is None else now
    # Compared, not subtracted: an absurdly long integer overflows a float.
    if not current - tolerance <= timestamp <= current + tolerance:
        return False
    expected = [_mac(body, key, timestamp).encode() for key in _secrets(secret)]
    return any(hmac.compare_digest(e, r) for e in expected for r in received)


class WebhookDestination:
    """``OPTIONS``: ``url``, ``secret``, optional ``timeout`` (seconds) and ``headers``.

    To rotate, set ``secret`` to ``[new, old]``: every request is signed with
    both. Old last, because receivers on 0.3 read only the last signature.

    ``signature="standard"`` signs as Standard Webhooks specifies instead, with a
    base64 (``whsec_...``) secret. ``cloudevents_source`` sends the body as a
    CloudEvent with that ``source``.
    """

    transactional = False

    def __init__(
        self,
        *,
        url: str,
        secret: Secrets,
        timeout: float = 10.0,
        headers: Mapping[str, str] | None = None,
        signature: Literal["outbox", "standard"] = "outbox",
        cloudevents_source: str | None = None,
    ) -> None:
        if not url.startswith(("https://", "http://")):
            raise ValueError("Webhook url must be http(s).")
        if signature not in ("outbox", "standard"):
            raise ValueError(f"signature must be 'outbox' or 'standard', got {signature!r}.")
        # Reject a bad one at startup.
        _ = decode_secrets(secret) if signature == "standard" else _secrets(secret)
        self._signature = signature
        self._source = None if cloudevents_source is None else check_source(cloudevents_source)
        self.url = url
        self._secret = secret
        self.timeout = timeout
        self.headers = dict(headers or {})

    def __repr__(self) -> str:  # never show the secret
        return f"<WebhookDestination {self.url}>"

    def deliver(self, envelope: Envelope) -> None:
        data = envelope.to_dict() if self._source is None else to_cloudevent(envelope, self._source)
        body = json.dumps(data, separators=(",", ":"), sort_keys=True).encode()
        message_id = str(envelope.message_id)
        signed = (
            sign_standard(body, self._secret, message_id=message_id)
            if self._signature == "standard"
            else {SIGNATURE_HEADER: sign(body, self._secret)}
        )
        request = urllib.request.Request(  # noqa: S310 - scheme checked in __init__
            self.url,
            data=body,
            method="POST",
            headers={
                **self.headers,
                "Content-Type": "application/json" if self._source is None else CONTENT_TYPE,
                MESSAGE_ID_HEADER: message_id,
                **signed,
            },
        )
        try:
            with _opener.open(request, timeout=self.timeout):
                return
        except urllib.error.HTTPError as exc:
            exc.close()  # the error is a response too; don't hold its socket
            # Other 4xx means the receiver understood and refused; sending the
            # same bytes again will not change its mind.
            if 400 <= exc.code < 500 and exc.code not in _RETRYABLE_STATUS:
                raise PermanentError(f"{self.url} rejected the message: HTTP {exc.code}") from exc
            reason = f"{self.url} answered HTTP {exc.code}"
            delay = _retry_after(exc.headers.get("Retry-After"))
            if delay is not None:
                raise DeliveryDeferred(delay, reason) from exc
            raise DeliveryError(reason) from exc
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            raise DeliveryError(f"{self.url} unreachable: {exc}") from exc
