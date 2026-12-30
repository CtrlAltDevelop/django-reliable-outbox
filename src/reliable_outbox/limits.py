"""Claiming under ``LIMITS``: per-name rate limits and concurrency caps.

Both need workers to agree, so claims of a limited name are serialised on one
row per name, held only for the claim itself. The cap counts live leases; the
rate is a token bucket that allows a burst of one period's worth.
"""

from __future__ import annotations

import math
from typing import Any

from django.db import connections, transaction

from . import queries
from .conf import LimitConfig, get_settings
from .models import NameLimitState, OutboxMessage
from .queries import Claim, ClaimFilter

_STATE = NameLimitState._meta.db_table
_OUTBOX = OutboxMessage._meta.db_table


def claim_batch(
    alias: str,
    *,
    turn: int,
    limit: int,
    only: ClaimFilter,
    **options: Any,
) -> list[Claim]:
    """``queries.claim``, honouring ``LIMITS``.

    ``turn`` alternates whether limited or unlimited names are served first, so
    neither backlog starves the other.
    """
    limits = get_settings().LIMITS
    if not limits:
        return queries.claim(alias, limit=limit, only=only, **options)
    names = sorted(limits)
    shift = turn % len(names)
    order: list[str | None] = [*names[shift:], *names[:shift]]
    order.insert(0 if turn % 2 else len(order), None)
    waiting = _waiting(alias, names)
    batch: list[Claim] = []
    for name in order:
        room = limit - len(batch)
        if room <= 0:
            break
        if name is None:
            batch += queries.claim(alias, limit=room, only=only, skip=names, **options)
        elif name in waiting:
            batch += _claim_limited(alias, name, limits[name], limit=room, only=only, **options)
    batch.sort(key=lambda claim: (-claim.priority, claim.id))
    return batch


def _waiting(alias: str, names: list[str]) -> set[str]:
    """The names with something due: a cheap look before taking any name's lock."""
    with connections[alias].cursor() as cursor:
        cursor.execute(
            # LATERAL with LIMIT keeps it to one index probe per name.
            f"SELECT n FROM unnest(%s::text[]) AS n CROSS JOIN LATERAL ("
            f"SELECT 1 FROM {_OUTBOX} WHERE status = 'pending' AND name = n "
            "AND run_at <= now() AND (locked_until IS NULL OR locked_until < now()) "
            "LIMIT 1) AS due",
            [names],
        )
        return {name for (name,) in cursor.fetchall()}


def _claim_limited(
    alias: str, name: str, config: LimitConfig, *, limit: int, **options: Any
) -> list[Claim]:
    burst = config.count or 0
    with transaction.atomic(using=alias), connections[alias].cursor() as cursor:
        cursor.execute(
            f"INSERT INTO {_STATE} (name, tokens, updated_at) "
            "VALUES (%s, %s, clock_timestamp()) ON CONFLICT (name) DO NOTHING",
            [name, burst],
        )
        cursor.execute(f"SELECT 1 FROM {_STATE} WHERE name = %s FOR UPDATE", [name])
        # A second statement, so the values and clock are read after any lock wait.
        cursor.execute(
            f"SELECT tokens, extract(epoch FROM clock_timestamp() - updated_at)::float8 "
            f"FROM {_STATE} WHERE name = %s",
            [name],
        )
        tokens, elapsed = cursor.fetchone()
        if config.per is not None:
            tokens = min(burst, tokens + max(elapsed, 0.0) * burst / config.per)
            limit = min(limit, math.floor(tokens))
        if config.concurrency is not None:
            cursor.execute(
                f"SELECT count(*) FROM {_OUTBOX} WHERE status = 'pending' AND name = %s "
                "AND locked_until >= now()",
                [name],
            )
            limit = min(limit, config.concurrency - cursor.fetchone()[0])
        claims = queries.claim(alias, limit=limit, name=name, **options) if limit > 0 else []
        # Always written: under REPEATABLE READ a stale reader then fails
        # to serialise instead of overshooting.
        cursor.execute(
            f"UPDATE {_STATE} SET tokens = %s, updated_at = clock_timestamp() WHERE name = %s",
            [tokens - len(claims) if config.per is not None else tokens, name],
        )
    return claims
