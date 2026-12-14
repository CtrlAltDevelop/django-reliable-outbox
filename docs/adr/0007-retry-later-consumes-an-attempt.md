# ADR 0007: `RetryLater` and `Retry-After` consume an attempt

- Status: accepted
- Date: 2026-12

## Context

Handlers and webhook receivers sometimes know when to try again. The question
is whether such a deferral counts against `max_attempts`.

## Decision

**It counts.** `RetryLater(delay)` is a failed attempt with a chosen delay. A
webhook's `Retry-After` on a retryable status raises it.

- A free deferral would let a permanently rate-limited endpoint, or a handler
  bug, keep a message (and its `key`) pending forever.
- `attempts` is the fencing token of ADR 0002. Refunding it after a run would
  let a later claim reuse a token a stale worker may still hold.

**The delay is capped at `BACKOFF_MAX_SECONDS`**, so a remote server cannot park
a message for a year. A missing, unreadable, zero or past `Retry-After` falls
back to the normal backoff.

## Consequences

- A long rate limit can use up the attempts. Raise `max_attempts` or
  `BACKOFF_MAX_SECONDS` for receivers that throttle hard.
- A capped delay may come back earlier than the receiver asked.
- The exception rolls back the run's database writes, like any failure.
