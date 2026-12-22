# ADR 0010: Schedules and limits are coordinated by one locked row per name

- Status: accepted
- Date: 2026-12

## Context

A recurring message must be written once, and a rate limit or concurrency cap
must hold, however many workers run. There is no leader to ask.

## Decision

- A schedule has a row with its next run time. A worker locks it with
  `SKIP LOCKED`, writes the message and advances the time in one transaction.
- A limited name has a row holding its token bucket. Claims of that name lock
  it, count live leases, claim, and commit. Unlimited names never touch it.
- Pauses are a table the claim reads once per statement.

## Consequences

- Claims of one limited name are serialised; keep limits to the names that need them.
- A concurrency cap counts leases, not running code: a handler that outlives its
  lease without `heartbeat()` frees its slot while still running.
- Workers without the same `LIMITS`, or older than this release, bypass limits
  and pauses.
- Priority orders a batch, but limited and unlimited names alternate in filling
  it, so neither starves the other.
