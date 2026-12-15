"""Running ``async def`` handlers and jobs from the synchronous worker."""

from __future__ import annotations

import asyncio
import inspect
from typing import Any

from asgiref.sync import async_to_sync

from .exceptions import JobTimeout


def resolve(result: Any, *, timeout: float | None = None, label: str = "") -> Any:
    """Return ``result``, first running it to completion if it is awaitable.

    ``async_to_sync`` sends Django's ORM calls (``acreate``, ``sync_to_async``)
    back to the calling thread, so they use its connection and join its
    transaction, exactly like synchronous code.
    """
    if not inspect.isawaitable(result):
        return result

    async def run() -> Any:
        try:
            async with asyncio.timeout(timeout) as limit:
                return await result
        except asyncio.CancelledError as exc:
            # A BaseException would slip past the worker's failure handling and
            # kill its thread, again on every redelivery.
            raise RuntimeError(f"{label or 'Coroutine'} raised CancelledError.") from exc
        except TimeoutError as exc:
            if not limit.expired():
                raise  # the code's own TimeoutError
            raise JobTimeout(f"{label} exceeded its {timeout:g}s timeout.") from exc

    return async_to_sync(run)()
