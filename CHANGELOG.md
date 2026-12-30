# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.0] - 2026-12-30

Run `migrate` (0012, a nullable column, no table rewrite) before upgrading web
and worker processes. Upgrade every worker before you use the new job chains:
a 0.4 worker runs the first job and drops the rest. To go back to 0.4, let
unfinished chains drain, then just install it (the extra column is harmless), or
reverse to migration 0011 afterwards, which deletes the stored results.

### Added

- `current_message()`: the id, attempt and headers of the message being run,
  for jobs too.
- `@job(store_result=True)` and `operations.outcome(message_id, wait=...)`.
- Job chains: `enqueue_with(then=[other.call(...)])`.
- `@job(retry_delays=...)`, `@job(expires_in=...)` and `@job(unique=True)`.
- `enqueue_with(retries=..., headers=...)` for a single message.
- `CancelMessage`: a handler or job ends its own message as cancelled.
- `@handler(..., timeout=...)`.
- `apublish()`, `Job.aenqueue()` and `Job.aenqueue_with()` for async code.
- `payload_validator()` and `MAX_PAYLOAD_BYTES` refuse bad events at `publish`.
- `CORRELATION`: `correlation_id` and `causation_id` headers.
- `publish_model_events()`: events for a model's saves and deletes.
- `operations.cancel_unique()` withdraws a pending unique or debounced message.
- `DEAD_LETTER_EVENT`: publish an event when a message is dead-lettered.
- `MIDDLEWARE`: code wrapped around every run.
- `logs.MessageContextFilter` puts the running message on every log record.
- `BREAKER` on a destination: stop claiming its events for a while after
  repeated failures.
- `FallbackDestination`: try several destinations in turn.
- Webhooks: `signature="standard"` signs as Standard Webhooks specifies.
- Webhooks and Kafka: `cloudevents_source` sends CloudEvents 1.0.
- `receivers.webhook_receiver`: a view that verifies, deduplicates and answers.
- `outbox_worker --kind` and `--min-priority`.
- `outbox_worker --metrics-port` serves Prometheus metrics from the worker.
- `metrics.statsd`: a StatsD exporter.
- `views.HealthView`: an HTTP health check.
- `CLEANUP_INTERVAL`: workers delete old delivered rows themselves.
- `outbox_cleanup --archive FILE` appends rows to a JSON Lines file first.
- `outbox_reschedule`, `outbox_prioritize` and `outbox_redirect` change waiting
  messages, as do `operations.reschedule()`, `set_priority()` and `redirect()`.
- `outbox_list` and `outbox_show` to look at messages from the shell.
- `outbox_send` publishes an event or enqueues a job from the shell.
- `outbox_stats --by-name` and `operations.stats_by_name()`.
- The admin can pause and resume names and destinations.
- `SCHEDULES`: `"timezone"` for cron entries, and `"overlap": False`.
- Cron names (`mon-fri`, `jan`) and macros (`@daily`).
- `outbox_schedules` lists schedules and runs one now with `--run`.

### Changed

Measured with the new `bench/micro.py`, 0.4.1 and this version by turns on one
machine.

- A backlog on one `key` drains about 3 times faster: an acknowledgement also
  claims the next message of its key when the batch has room (ADR 0011).
- Webhook, Kafka and Redis deliveries take about a quarter less time in the worker:
  they are acknowledged in one statement instead of a transaction. A custom
  destination that writes nothing to the database can opt in with
  `transactional = False`.
- `enqueue_many` and `publish_many` with `unique_key`: 10 queries instead of
  6,000 for 2,000 jobs, 1.9 s to 0.1 s.
- Claiming with many names in `LIMITS` asks for all of them in one query: 5
  times faster with 20 idle names.

### Fixed

- A message that kills its worker on every run (out of memory, `os._exit`) is
  now dead-lettered once its attempts are used up. It used to be claimed again
  forever. Messages that merely shared a batch with it still get their runs.
- `sys.exit()` in a handler or job fails that message instead of stopping the
  worker, and so does an exception whose text cannot be produced.
- `outbox_worker --concurrency N` stops with an error when one of its threads
  crashes, instead of carrying on with fewer.
- An `on_commit` hook that raises after a delivery is logged as such; the
  delivery is counted and no lost lease is reported.
- A message committed just before a new worker starts listening no longer waits
  a whole `POLL_INTERVAL`.
- `verify_signature` returns False for an absurdly large timestamp instead of
  raising `OverflowError`.
- Infinite and NaN values are rejected in numeric settings and worker options.

## [0.4.1] - 2026-12-27

- Search engines: canonical URL on the published web page.
- Web page: clearer layout on phones and desktop, and the 3D scene no longer runs behind the text.

## [0.4.0] - 2026-12-22

Run `migrate` (0010 and 0011) before upgrading workers.

### Added

- `SCHEDULES`: recurring jobs and events, by cron (UTC) or interval, enqueued
  once however many workers run (ADR 0010).
- `outbox_pause` / `outbox_resume` and `operations.pause()` / `resume()`, by job
  or event name or by destination.
- `LIMITS`: per-name `rate` and `concurrency` across all workers (ADR 0010).
- `publish_fanout()`: one event to several destinations, atomically.
- `publish(..., unique_key=, on_conflict=)` to deduplicate or debounce events.
- `outbox_replay` and `operations.replay()` queue delivered messages again.
- `outbox_worker --max-messages` / `--max-runtime` to recycle processes.
- `outbox_worker --heartbeat-file` and the `outbox_health` command.
- Webhook secret rotation: `secret` may be a list, each one signing the request.

### Changed

- A new claim index also carries `run_at`, so not-yet-due messages cost less to
  skip; `stats()` counts each status through an index; `created_at` is indexed
  for the admin. Migration `0010` builds these `CONCURRENTLY`.
- `on_conflict="replace"` now starts the message over: attempts and last error
  are reset, a lapsed lease is cleared, and an event's destination follows.
- The Kafka destination waits with `poll()` for its own record instead of
  `flush()`. A custom `producer` object needs a `poll(timeout)` method.

### Fixed

- A NUL byte or lone surrogate in an error message no longer stops the failure
  from being recorded.
- `Worker(batch_size=0)`, `lease_seconds=0` and `poll_interval=0` (and the
  command's options) raise instead of silently using the settings.
- The admin requeue action no longer reports a negative skipped count under a
  status filter.
- Kafka no longer reports an acked message as failed because another thread's
  record was still queued.

## [0.3.0] - 2026-12-15

### Added

- `heartbeat()` extends the lease of the running message, so long handlers and
  jobs need not inflate `LEASE_SECONDS` (ADR 0006). Raises `LeaseLost` if the
  message was already taken over.
- `outbox_worker --name`, `--destination` and `--exclude` (and the matching
  `Worker` arguments) for dedicated workers. Migration `0006` adds an index on
  `(name, priority, id)` for pending rows, built `CONCURRENTLY`.
- `RetryLater(delay)` to choose a retry's time, and webhook `Retry-After`
  support. Both consume an attempt and are capped at `BACKOFF_MAX_SECONDS`
  (ADR 0007).
- Cancel pending or dead messages with `operations.cancel()`, `outbox_cancel`
  or the admin (ADR 0008). Migration `0007` adds the `cancelled` status and the
  `cancelled_by` / `cancel_reason` audit columns. `outbox_stats` counts
  cancelled rows and `outbox_cleanup --cancelled` removes them.
- `expires_at` on `publish` and `enqueue_with`: an expired message is cancelled
  instead of delivered and no longer holds its `key` or `unique_key` (ADR 0009).
  Migrations `0008` and `0009` add the column and, `CONCURRENTLY`, its index.
  Upgrade all workers before using it.
  A run that outlives its lease on an expired, keyed message is rolled back,
  since a later message of the key may already have run.
- `publish_many()` and `Job.enqueue_many()`: all-or-nothing bulk writes with
  the same `unique_key` behaviour as single calls.
- `reliable_outbox.testing.capture_messages()`: capture the messages a block
  sends and run the jobs and local events in-process.
- `outbox_stats --max-lag` and `--max-dead`, exiting with status 2 when
  exceeded.
- `TRACING` setting: OpenTelemetry context is carried in message headers and
  each run is a consumer span in the publisher's trace (`opentelemetry` extra).

### Changed

- Python 3.12 and newer is supported again (0.2.x required 3.15).
- **Breaking:** Django 6.1 is now required; 5.2 and 6.0 are no longer supported.
- Minimum versions of all optional dependencies raised to their latest releases.

### Fixed

- `reliable_outbox.__version__` reported 0.2.0; it now matches the package version.
- `async def` handlers, jobs and destinations are now actually run. Before, the
  coroutine was never awaited and the message was still marked delivered. They
  run inside the acknowledgement transaction like synchronous code, and an async
  job's `timeout` is enforced on any thread. A `CancelledError` from inside one
  is an ordinary failure, not the end of the worker.

## [0.2.3] - 2026-12-08

### Changed

- Licensed under BSD-3-Clause; landing page published at the GitHub Pages root.

## [0.2.2] - 2026-11-30

### Changed

- Moved the landing page from `docs/landing/` to `docs/`, so it's served at
  the GitHub Pages root instead of a `/landing/` subpath.

## [0.2.1] - 2026-11-30

### Added

- A three.js landing page under `docs/landing/`, served via GitHub Pages and
  linked from the README.

## [0.2.0] - 2026-11-26

### Added

- Message priority: `priority=` on `publish`, `enqueue_with` and `@job`. Workers
  claim the highest priority first, oldest first within a priority; it never
  lets a message overtake an older one with the same key.
- Unique and debounced jobs: `enqueue_with(unique_key=..., on_conflict="skip" |
  "replace")` keeps one pending copy per job name and key. `replace` swaps in
  the new arguments and schedule unless a worker has the first one leased.
- Per-job `timeout` (raises `JobTimeout`, retried like any failure; enforced on
  a worker's main thread only), `retry_on` and `dont_retry_on`.
- Prometheus (`prometheus` extra) and OpenTelemetry (`opentelemetry` extra)
  exporters in `reliable_outbox.metrics`: delivery counters and duration
  histograms from the worker's signals, plus queue-depth and lag gauges.

### Changed

- **License: MIT to AGPL-3.0-only.** Releases up to 0.1.1 remain MIT.
- Migrations `0004` and `0005` add `priority` and `unique_key` and replace the
  claim index. The indexes are built `CONCURRENTLY` (0005 is non-atomic), so a
  large table keeps serving writes. A dead-lettered message releases its
  `unique_key`.
- Dependencies refreshed (Django 6.0.10, psycopg 3.3.9, and others).

## [0.1.1] - 2026-10-15

### Fixed

- Webhooks no longer follow redirects. urllib replayed a redirected POST as a
  bodiless GET, so a 2xx at the new location marked the message delivered
  without the receiver ever seeing it. A 3xx is now a retryable failure.
- `verify_signature` returns False for a non-ASCII signature instead of
  raising `TypeError`.
- The webhook destination closes error responses instead of leaving their
  sockets to the garbage collector.
- The LISTEN connection is closed when `LISTEN` itself fails, instead of
  leaking one connection per retry.
- The worker survives `InterfaceError` (e.g. a closed connection) like any
  other database error, instead of exiting.
- With `--concurrency` above 1, a second SIGTERM/SIGINT now exits at once, as
  documented, instead of waiting for in-flight messages.
- `Worker` rejects a name longer than 100 characters and non-positive batch
  size, lease or poll interval, which previously failed every claim or let
  leases expire on creation.

## [0.1.0] - 2026-09-29

### Added

- `publish(event_type, payload, key=...)` writes an event in the caller's
  transaction; a rollback publishes nothing. `REQUIRE_TRANSACTION` refuses
  autocommit use.
- `@job(retries=..., backoff=...)` with `.enqueue()` and `.enqueue_with()`
  (key, `run_at`, `delay`), sharing the outbox's guarantees.
- `manage.py outbox_worker`: `FOR UPDATE SKIP LOCKED` claims, fenced leases
  (`locked_until`) so a dead worker's messages return, `--concurrency` threads,
  `--burst` mode, graceful shutdown on SIGTERM/SIGINT/SIGBREAK.
- Handlers and the acknowledgement share one transaction, so a handler's own
  database writes commit exactly when the message is marked delivered.
- Retries with exponential backoff and full jitter, or a fixed delay.
- Dead-letter state with the last error and traceback; `PermanentError` to skip
  remaining attempts; `outbox_requeue` command and admin action.
- Per-key ordering across workers, with `BLOCK_KEY_ON_DEAD_LETTER` to choose
  between strict order and letting a key move past a dead message.
- `run_at` / `delay` scheduling, measured on the database clock.
- `LISTEN/NOTIFY` wake-ups from a statement-level trigger, polling underneath.
- Destinations behind a `Destination` protocol: local `@handler` registry,
  Redis Streams (`redis` extra), Kafka (`kafka` extra), HMAC-SHA256 signed
  webhooks with `verify_signature` for receivers.
- Inbox pattern: `inbox.claim()` and `@inbox.idempotent()` for consumer-side
  deduplication by `message_id`.
- Django admin with state filters (ready, in flight, scheduled, retrying),
  search and requeue.
- `outbox_cleanup` (batched deletes of delivered, optionally dead and inbox
  rows) and `outbox_stats`; `message_delivered`, `message_failed` and
  `message_dead_lettered` signals for metrics.
- Typed, validated settings under `RELIABLE_OUTBOX`; `py.typed`.

[Unreleased]: https://github.com/CtrlAltDevelop/django-reliable-outbox/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/CtrlAltDevelop/django-reliable-outbox/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/CtrlAltDevelop/django-reliable-outbox/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/CtrlAltDevelop/django-reliable-outbox/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/CtrlAltDevelop/django-reliable-outbox/compare/v0.2.3...v0.3.0
[0.2.3]: https://github.com/CtrlAltDevelop/django-reliable-outbox/compare/v0.2.2...v0.2.3
[0.2.2]: https://github.com/CtrlAltDevelop/django-reliable-outbox/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/CtrlAltDevelop/django-reliable-outbox/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/CtrlAltDevelop/django-reliable-outbox/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/CtrlAltDevelop/django-reliable-outbox/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/CtrlAltDevelop/django-reliable-outbox/releases/tag/v0.1.0
