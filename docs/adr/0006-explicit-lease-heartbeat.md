# ADR 0006: Long runs extend their lease by calling `heartbeat()`

- Status: accepted
- Date: 2026-12
- Amends: ADR 0002 ("No heartbeat")

## Context

A fixed lease (ADR 0002) must exceed the slowest handler, and it is also the
time a crashed worker's messages stay stuck. One slow job forces a long lease,
and slow recovery, on everything.

## Decision

The running code may call `heartbeat()`. It sets
`locked_until = now() + seconds`, fenced on `(id, attempts, locked_by)` like
every other write-back.

- **A separate connection.** The handler runs inside the transaction that will
  acknowledge it. An update there would stay invisible to other workers until
  commit. `heartbeat()` opens its own autocommit connection, updates, closes.
- **Explicit, not a thread.** A background thread would keep a hung handler's
  message leased forever, the reason ADR 0002 rejected it. A call in the work
  loop proves the handler is still making progress.
- **A lost lease is an error.** If the fence matches nothing, `LeaseLost` is
  raised so the handler stops early. The fence on the acknowledgement still
  protects the database if the handler swallows it.

## Consequences

- One extra connection per call. Budget for it in `max_connections` or the pool.
- Requires `READ COMMITTED` (Django's default). Under `REPEATABLE READ` or
  `SERIALIZABLE`, the acknowledgement would fail to serialise against the
  committed heartbeat.
- The extension outlives a rollback: it was never part of the handler's
  transaction. A recorded failure clears it; a crash leaves the message leased
  until the extended time.
- The rest of a claimed batch is not extended. Those leases may lapse during a
  long run, in which case the worker releases them instead of starting them.
