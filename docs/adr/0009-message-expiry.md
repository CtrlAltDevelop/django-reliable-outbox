# ADR 0009: Expired messages are never claimed and hold nothing back

- Status: accepted
- Date: 2026-12
- Amends: ADR 0003 (what counts as unfinished)

## Context

Some work is worthless late: a one-time code, a price update. Delivering it
anyway is wrong, and so is letting it block the messages behind it.

## Decision

`expires_at` is compared with the database clock.

- The claim skips expired rows, so correctness does not depend on any sweep. A
  message already claimed in a batch is checked again before it starts.
- An older keyed message stops blocking once expired, **unless it holds a live
  lease**: a run in progress still excludes the rest of its key.
- Each worker periodically marks expired, unleased pending rows `cancelled`
  (`cancel_reason = 'expired'`, ADR 0008). Dead rows stay dead, as evidence,
  but no longer block and cannot be requeued.
- Expiry limits when a run may *start*. It does not stop one.

## Consequences

- A message can be lost on purpose: nothing retries past `expires_at`.
- If a lease lapses on an expired message while its stale worker is still
  running, the next message of the key may start alongside it. That worker's
  acknowledgement and `heartbeat()` are then refused, so its database writes
  roll back instead of landing after the successor's, and the sweep cancels the
  message. Effects outside the database have still happened. This holds for any
  keyed message, whether or not a successor exists.
- Workers older than this release ignore `expires_at` and deliver anyway.
