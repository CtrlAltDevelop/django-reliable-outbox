# Architecture decision records

Short records of the decisions that shape the guarantees, and what each one costs.

| ADR | Decision |
|---|---|
| [0001](0001-skip-locked-over-advisory-locks.md) | Claim work with `FOR UPDATE SKIP LOCKED`, not advisory locks |
| [0002](0002-lease-model.md) | Leases with a fencing token instead of long-held locks |
| [0003](0003-per-key-ordering.md) | Per-key ordering by claiming only the head of each key |
| [0004](0004-at-least-once-and-inbox.md) | At-least-once delivery, and an inbox for effectively-once effects |
| [0005](0005-notify-trigger-with-polling-fallback.md) | Wake workers with a NOTIFY trigger; keep polling underneath |
| [0006](0006-explicit-lease-heartbeat.md) | Long runs extend their lease by calling `heartbeat()` |
| [0007](0007-retry-later-consumes-an-attempt.md) | `RetryLater` and `Retry-After` consume an attempt, with a bounded delay |
| [0008](0008-cancel-keeps-the-row.md) | Cancelling marks the row instead of deleting it, and skips leased messages |
| [0009](0009-message-expiry.md) | Expired messages are never claimed and hold nothing back |
| [0010](0010-coordinating-schedules-and-limits.md) | Schedules and limits are coordinated by one locked row per name |
| [0011](0011-following-a-key.md) | An acknowledgement may claim the next message of its key |
