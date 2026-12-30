# ADR 0011: An acknowledgement may claim the next message of its key

- Status: accepted
- Date: 2026-12
- Amends: ADR 0003 ("one message per claim round trip")

## Context

Only the head of a key is claimable, so a key with a deep backlog drained at one
message per claim, and each claim walked past every blocked message of that key
to find it.

## Decision

When a claim returned fewer messages than asked for, nothing else was waiting.
A worker that then acknowledges a keyed message also claims, **in the same
transaction**, the oldest unfinished message of that key, up to the batch size.

- The acknowledgement and the next claim commit together or not at all, so there
  is no moment at which two workers could hold messages of one key.
- It is the ordinary claim, narrowed to one row: due time, expiry, pauses,
  worker filters and `SKIP LOCKED` apply. Names in `LIMITS` are left to the
  claim that holds their lock.
- A failed message ends the run of its key: nothing after it was claimed.
- The new lease counts from the start of the acknowledging transaction. After a
  run longer than a quarter of the lease, the message is left for the next claim.

## Consequences

- Draining 2,000 messages of one key took 2.8 s instead of 7.9 s, with 100,000
  delivered rows in the table (`bench/micro.py hot_key`).
- A keyed message costs one more indexed query when the queue is nearly empty.
- A message of higher priority that arrives meanwhile waits for the batch, as it
  already did.
