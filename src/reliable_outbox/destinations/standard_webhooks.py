"""Signatures as specified by Standard Webhooks (https://www.standardwebhooks.com).

Receivers can verify them with that project's libraries, in most languages.
A secret is base64, usually written with a ``whsec_`` prefix.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import time
from collections.abc import Mapping, Sequence

ID_HEADER = "webhook-id"
TIMESTAMP_HEADER = "webhook-timestamp"
SIGNATURE_HEADER = "webhook-signature"

_PREFIX = "whsec_"


def decode_secrets(secret: str | bytes | Sequence[str | bytes]) -> list[bytes]:
    """The keys behind one secret or a list of them. ``ValueError`` if one is not base64."""
    items = [secret] if isinstance(secret, str | bytes) else list(secret)
    keys = []
    for item in items:
        text = item.decode() if isinstance(item, bytes) else item
        try:
            key = base64.b64decode(text.removeprefix(_PREFIX), validate=True)
        except binascii.Error:
            key = b""
        if not key:
            raise ValueError("A Standard Webhooks secret must be base64, e.g. 'whsec_...'.")
        keys.append(key)
    if not keys:
        raise ValueError("Webhook secret must not be empty.")
    return keys


def _signature(key: bytes, message_id: str, timestamp: int, body: bytes) -> str:
    signed = f"{message_id}.{timestamp}.".encode() + body
    return "v1," + base64.b64encode(hmac.new(key, signed, hashlib.sha256).digest()).decode()


def sign_standard(
    body: bytes,
    secret: str | bytes | Sequence[str | bytes],
    *,
    message_id: str,
    timestamp: int | None = None,
) -> dict[str, str]:
    """The three headers to send, with one signature per secret."""
    at = int(time.time()) if timestamp is None else timestamp
    signatures = [_signature(key, message_id, at, body) for key in decode_secrets(secret)]
    return {
        ID_HEADER: message_id,
        TIMESTAMP_HEADER: str(at),
        SIGNATURE_HEADER: " ".join(signatures),
    }


def verify_standard(
    body: bytes,
    headers: Mapping[str, str],
    secret: str | bytes | Sequence[str | bytes],
    *,
    tolerance: float = 300,
    now: float | None = None,
) -> bool:
    """Check a request's headers against its raw body. False for anything wrong."""
    message_id = headers.get(ID_HEADER, "")
    try:
        timestamp = int(headers.get(TIMESTAMP_HEADER, ""))
    except ValueError:
        return False
    current = time.time() if now is None else now
    if not message_id or not current - tolerance <= timestamp <= current + tolerance:
        return False
    received = [s.encode(errors="replace") for s in headers.get(SIGNATURE_HEADER, "").split(" ")]
    expected = [
        _signature(key, message_id, timestamp, body).encode() for key in decode_secrets(secret)
    ]
    return any(hmac.compare_digest(e, r) for e in expected for r in received)
