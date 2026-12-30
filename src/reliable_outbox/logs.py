"""Which message a log line belongs to.

LOGGING = {
    "filters": {"outbox": {"()": "reliable_outbox.logs.MessageContextFilter"}},
    "formatters": {"f": {"format": "%(message)s [%(outbox_name)s %(outbox_id)s]"}},
    "handlers": {"console": {"class": "logging.StreamHandler", "filters": ["outbox"]}},
}
"""

from __future__ import annotations

import logging

from .envelope import current_message


class MessageContextFilter(logging.Filter):
    """Adds ``outbox_id``, ``outbox_name``, ``outbox_key`` and ``outbox_attempt``.

    They describe the message being run, or are ``"-"`` outside a run. Nothing
    is ever filtered out.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        message = current_message()
        record.outbox_id = str(message.message_id) if message else "-"
        record.outbox_name = message.name if message else "-"
        record.outbox_key = (message.key if message else None) or "-"
        record.outbox_attempt = message.attempt if message else "-"
        return True
