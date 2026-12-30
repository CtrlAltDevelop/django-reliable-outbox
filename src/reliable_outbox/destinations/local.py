from __future__ import annotations

from asgiref.sync import iscoroutinefunction

from reliable_outbox.awaiting import resolve
from reliable_outbox.envelope import Envelope
from reliable_outbox.handlers import Handler, handlers_for, timeout_of
from reliable_outbox.timeouts import deadline


class NoHandler(LookupError):
    """No handler is registered for the event. Retried, since a deploy may be adding one."""


class LocalHandlers:
    """Deliver to functions registered with ``@handler`` in this codebase.

    Handlers run inside the same transaction that marks the message delivered,
    so their own database writes and the acknowledgement commit or roll back
    together.
    """

    def deliver(self, envelope: Envelope) -> None:
        found = handlers_for(envelope.name)
        if not found:
            raise NoHandler(f"No handler registered for {envelope.name!r}.")
        for fn in found:
            _run(fn, envelope)  # one at a time, in registration order


def _run(fn: Handler, envelope: Envelope) -> None:
    timeout = timeout_of(fn)
    label = f"Handler {getattr(fn, '__qualname__', fn)}"
    # SIGALRM cannot stop a coroutine; resolve() cancels those itself.
    with deadline(None if iscoroutinefunction(fn) else timeout, label=label):
        resolve(fn(envelope), timeout=timeout, label=label)
