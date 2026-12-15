# ADR 0008: Cancelling marks the row, and skips leased messages

- Status: accepted
- Date: 2026-12

## Context

Operators need to stop a message that should not be delivered, or to unblock a
key held by a dead one. Deleting the row loses the record of what was never
sent, and why.

## Decision

A `cancelled` status, with `completed_at`, `cancelled_by` and `cancel_reason`.
It is terminal: requeue only takes dead rows. Cancelled rows are not
"unfinished", so they release their `key` and `unique_key`.

**Only rows nobody is running change**: dead ones, and pending ones without a
live lease. The conditions are part of the `UPDATE`, so a cancel that races a
claim waits for it, sees the lease and leaves the row alone. A leased message is
not interrupted: we could not undo its external effects anyway.

A pending row whose lease has **expired** is cancellable. Its stale worker, if
still alive, then fails the fence (`status = 'pending'`) and rolls back its
database writes. Its external effects may already have happened.

## Consequences

- "Nothing is lost once committed" now reads "unless someone cancels it".
- A cancel can return fewer than asked for; retry after the lease ends.
- Cancelled rows accumulate until `outbox_cleanup --cancelled`.
- Workers from before this release ignore cancelled rows, as intended.
