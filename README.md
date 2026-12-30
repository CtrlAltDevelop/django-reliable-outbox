# django-reliable-outbox

<p align="center">
  <a href="https://ctrlaltdev.me/django-reliable-outbox/">
    <img src="https://img.shields.io/badge/WEBSITE-Take_the_tour-0175C2?style=for-the-badge&logo=django&logoColor=white&labelColor=0F172A" alt="Website: take the tour" height="44">
  </a>
</p>

[![CI](https://github.com/CtrlAltDevelop/django-reliable-outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/CtrlAltDevelop/django-reliable-outbox/actions/workflows/ci.yml?query=branch%3Amain)
[![PyPI](https://img.shields.io/pypi/v/django-reliable-outbox.svg)](https://pypi.org/project/django-reliable-outbox/)
[![downloads](https://img.shields.io/pypi/dm/django-reliable-outbox)](https://pypistats.org/packages/django-reliable-outbox)
[![license: BSD-3-Clause](https://img.shields.io/badge/license-BSD--3--Clause-blue.svg)](https://github.com/CtrlAltDevelop/django-reliable-outbox/blob/main/LICENSE)
![Python](https://img.shields.io/badge/python-3.12%2B-blue)
![Django](https://img.shields.io/badge/django-6.1-green)
![PostgreSQL](https://img.shields.io/badge/postgresql-tested%20on%2019-336791)
[![last commit](https://img.shields.io/github/last-commit/CtrlAltDevelop/django-reliable-outbox/main)](https://github.com/CtrlAltDevelop/django-reliable-outbox/commits/main)

A transactional outbox and reliable background jobs for Django on PostgreSQL.
Publish an event or enqueue a job **in the same transaction** as the data it's
about. If the transaction commits, the work will happen, even if the process
dies on the next line. If it rolls back, the work never existed. There is no
broker to run for the simple case, and retries, backoff, dead-lettering and
per-key ordering come with it.

```python
from django.db import transaction
from reliable_outbox import publish, job

@job(retries=5, backoff="exponential")
def send_receipt(order_id: int) -> None: ...

with transaction.atomic():
    order.save()
    publish("order.created", {"id": order.id}, key=f"order-{order.id}")
    send_receipt.enqueue(order.id)   # runs only if this transaction commits
```

## The problem: dual writes

Saving to the database and then telling another system about it is two writes
to two systems, and no transaction spans both:

```python
order.save()                                   # 1. commits
broker.send("order.created", order.id)         # 2. the process dies first: event lost
```

Swap the lines and it fails the other way: the event goes out, the save fails,
and consumers act on an order that doesn't exist. `transaction.on_commit`
narrows the window but doesn't close it: a crash after the commit and before
the callback still loses the event.

The outbox pattern turns two writes into one. The event is a row in the same
database, written in the same transaction; a separate worker delivers it
afterwards and retries until it succeeds.

```mermaid
sequenceDiagram
    autonumber
    participant App as Django view
    participant DB as PostgreSQL
    participant W as outbox_worker
    participant D as Handler / Redis / Kafka / webhook

    App->>DB: BEGIN
    App->>DB: INSERT order
    App->>DB: INSERT outbox row (publish / enqueue)
    App->>DB: COMMIT (both rows or neither)
    DB-->>W: NOTIFY (only after commit)
    W->>DB: claim: UPDATE ... FOR UPDATE SKIP LOCKED, set lease
    W->>D: deliver
    D-->>W: ok
    W->>DB: mark delivered (fenced by lease)
    Note over W,D: a crash before the ack means the lease expires and the message is delivered again (at-least-once)
```

## Quickstart

```bash
pip install "django-reliable-outbox[psycopg]"
```

```python
# settings.py
INSTALLED_APPS = [..., "reliable_outbox"]
```

```bash
python manage.py migrate
python manage.py outbox_worker     # run it like any other process: systemd, k8s, supervisor
```

Define handlers in an `outbox_handlers.py` (and jobs in a `jobs.py`) inside any
installed app; both are auto-discovered:

```python
# shop/outbox_handlers.py
from reliable_outbox import Envelope, handler

@handler("order.created")                 # exact name, or a pattern like "order.*"
def update_search_index(envelope: Envelope) -> None:
    reindex(envelope.payload["id"])
```

[`example/`](example/) is a runnable project with a model, a service function,
a job and an idempotent handler.

## Guarantees

What is promised, and what isn't. Every promise marked *Yes* is exercised by
a test against a real PostgreSQL server (see [`tests/`](tests/)): rollback,
crash and lease expiry with a killed worker process, ten workers on ten
thousand messages, per-key order under concurrent workers and retries,
backoff, dead-lettering and requeue, webhook signatures, inbox dedup.

| | Guaranteed? | Details |
|---|---|---|
| **Delivery** | **At least once. Not exactly once.** | A committed message is delivered until it succeeds or runs out of attempts. It can be delivered **more than once**: if a worker dies after the destination accepted the message but before the acknowledgement commits, or its lease expires mid-run, the message goes out again. Consumers must be idempotent; see the [inbox](#inbox-deduplicating-on-the-consumer-side). |
| Rolled-back transaction publishes nothing | Yes | The row is part of your transaction. Savepoints too: a rolled-back `atomic()` block drops only its own messages. |
| Nothing lost once committed | Yes | Unless an operator cancels it or its `expires_at` passes. The row is durable when `COMMIT` returns. A crashed worker's messages come back when its lease expires. |
| DB writes of local handlers and jobs happen once | Yes | Handlers and jobs run in the same transaction as the fenced acknowledgement. A failed or superseded run rolls back its writes. Covers the outbox's own database only. |
| External side effects happen once | **No** | An email sent or an HTTP call made before a crash is made again. Use idempotency keys (`envelope.message_id`) or the inbox. |
| Two workers never run one message at the same time | While the lease is valid | `SKIP LOCKED` and leases prevent it. If a handler outlives `LEASE_SECONDS`, another worker may start it; the slower run's DB writes are then rolled back by the fence, but its external effects are not. Set the lease longer than your slowest handler, or have long ones call [`heartbeat()`](#long-running-work). |
| Per-key order | Yes, for messages sharing a `key` | One at a time, in insertion (`id`) order, across all workers, through retries. Different keys and unkeyed messages run in parallel. Concurrent transactions publishing the same key are ordered by id, not by commit; serialise them with a row lock on the aggregate if that matters ([ADR 0003](docs/adr/0003-per-key-ordering.md)). |
| A failed message doesn't block its key forever | Configurable | Retries always hold the key. A dead-lettered head holds it until requeued with `BLOCK_KEY_ON_DEAD_LETTER=True` (default), or lets later messages pass with `False`. |
| Global order across keys | No | Roughly FIFO by id, not guaranteed. |
| `run_at` / `delay` | Never early; may be late | Never claimed before it's due; picked up within one poll interval after. Measured by the database clock, not the app server's. |
| Latency | Best effort | NOTIFY wakes idle workers on commit. A lost notification falls back to polling. |
| Throughput | Bounded by commits | One commit per acknowledged message; see [benchmarks](#benchmarks). |

## Using it

### Events

```python
publish(
    "order.created",            # event type, routed to a destination
    {"id": 42},                 # JSON (Django's encoder: dates, UUIDs, Decimals become strings)
    key="order-42",             # optional ordering key
    delay=timedelta(minutes=5), # or run_at=aware_datetime
    headers={"trace_id": "..."},
    max_attempts=20,            # default: RELIABLE_OUTBOX["MAX_ATTEMPTS"]
    priority=10,                # higher is claimed first (default 0)
    expires_at=deadline,        # aware datetime; never delivered after it
)                               # returns the message_id (UUID)
```

`publish` outside `transaction.atomic()` still works: in autocommit mode the
insert is its own transaction and commits immediately, like any other write.
Set `REQUIRE_TRANSACTION = True` to make that an error, which catches the "I
thought this was in the transaction" bug.

To write many at once, in one `INSERT` and all or nothing:

```python
publish_many(
    {"event_type": "order.shipped", "payload": {"id": o.id}, "key": f"order-{o.id}"}
    for o in orders
)
charge.enqueue_many([{"args": [i], "unique_key": str(i)} for i in invoice_ids])
```

Items take the same arguments as `publish` and `enqueue_with` (except `using`).
Ids are returned in order, and that is the per-key order. `unique_key` behaves
as for one call after another (items with `on_conflict="replace"` cost their own
round trips), and two
transactions bulk-enqueueing the same unique keys in opposite order can
deadlock (PostgreSQL aborts one).

`publish(..., unique_key="user-7")` keeps one pending event per type and key;
add `on_conflict="replace", delay=...` to debounce. To send one event to several
destinations, each retried on its own, use
`publish_fanout(event_type, payload, destinations=["default", "audit"])`.

**Checks before the write.** Register a function per event type or pattern;
whatever it raises reaches the caller and nothing is written. A schema
library's entry point fits as it is:

```python
from reliable_outbox import payload_validator

payload_validator("order.created")(OrderCreated.model_validate)
```

`MAX_PAYLOAD_BYTES` refuses larger payloads with `PayloadTooLarge`.

**Tracing a chain of messages.** With `CORRELATION = True`, every message gets a
`correlation_id` header (the first message's id, or the one you pass in
`headers`), and one sent by a handler or job also gets its `causation_id`.

**From model changes.** To publish on every save and delete of a model:

```python
from reliable_outbox.model_events import publish_model_events

publish_model_events(Order, payload=lambda order: {"id": order.pk, "total": order.total})
```

in `AppConfig.ready()` sends `shop.order.created`, `.updated` and `.deleted`,
with one `key` per row. Saving outside `atomic()` raises `NotInTransaction`
before anything is written. Like all signals it misses `QuerySet.update` and
`bulk_create`.

**From async code**, `await apublish(...)` and `await some_job.aenqueue(...)`
commit on their own. To publish together with other writes, put both in one
`sync_to_async` function with `transaction.atomic()`, which is also the only way
under `REQUIRE_TRANSACTION`.

### Jobs

```python
@job(retries=5, backoff="exponential", name="billing.charge")
def charge(invoice_id: int, *, amount_cents: int) -> None: ...

charge.enqueue(7, amount_cents=1250)
charge.enqueue_with(args=[7], kwargs={"amount_cents": 1250}, key="customer-3", delay=timedelta(hours=1))
charge(7, amount_cents=1250)          # still callable inline
```

`retries=5` means up to six runs. Name jobs explicitly if you might move the
function while messages for it are queued; the default name is `module.qualname`.

Per-job policy goes on the decorator:

```python
@job(
    retries=5,
    timeout=30,                          # seconds; raises JobTimeout, retried like any failure
    retry_on=(ConnectionError, TimeoutError),  # retry only these; anything else is dead at once
    dont_retry_on=(KeyError,),           # dead at once, like PermanentError (wins over retry_on)
    priority=5,                          # default priority of this job's messages
    retry_delays=(10, 60, 600),          # seconds before each retry, instead of backoff
    expires_in=timedelta(hours=1),       # cancelled if not run this long after it was due
    unique=True,                         # one pending message per distinct set of arguments
    store_result=True,                   # keep the return value (JSON) on the row
)
def sync_customer(customer_id: int) -> None: ...
```

`enqueue_with` also takes `retries=` and `headers=` for one message.

**The message being run.** A job receives only its arguments. The rest is in
`current_message()`: `message_id` (a stable idempotency key across retries),
`attempt`, `headers`, `key`.

**Results.** `operations.outcome(message_id, wait=5)` returns the message's
`status`, `attempts`, `error` and `result`, polling for up to `wait` seconds
until it is `finished`. A result lives as long as its row (`outbox_cleanup`).

**Chains.** Each job is enqueued in the transaction that completes the one
before it, so a crash neither skips nor repeats a link, and a failed job stops
the chain. A link that `unique` or `unique_key` drops as a repeat takes the rest
of its chain with it:

```python
fetch.enqueue_with(args=[7], then=[resize.call(7), notify.call(user_id=3)])
```

**Giving up.** Raise `CancelMessage("order was deleted")` in a handler or job when
the work is no longer wanted: the message ends as `cancelled`, not dead.

`timeout` uses `SIGALRM`, so it is enforced on a worker's main thread only:
run timed jobs on a `--concurrency 1` worker. `@handler("order.*", timeout=30)`
does the same for a handler. With `--concurrency` above 1 (or
on Windows) the limit is skipped, with a warning.

**Priority.** Workers claim the highest `priority` first, oldest first within
a priority. Priority never lifts a message past an older one with the same
`key`: per-key order always wins.

**Unique and debounced jobs.** `unique_key` allows one pending copy of a job
per key:

```python
reindex.enqueue_with(args=[42], unique_key="product-42")           # a repeat is a no-op
reindex.enqueue_with(args=[42], unique_key="product-42",
                     on_conflict="replace", delay=timedelta(seconds=30))  # debounce
```

A repeat while the first is pending or running returns the existing
`message_id`. With `on_conflict="replace"` it swaps in the new arguments and
schedule, unless a worker already has the first one leased, in which case that
run goes ahead untouched and the repeat is dropped. The key is scoped to the
job's name and frees up once the message is delivered or dead.
`operations.cancel_unique("reindex", "product-42")` withdraws the pending one.

### Async handlers and jobs

Handlers, jobs and custom destinations may be `async def`; the worker runs them
to completion with `asgiref`. Django's async ORM (and `sync_to_async`, with its
default `thread_sensitive=True`) uses the worker's connection, so the writes
commit or roll back with the acknowledgement like synchronous ones. Work moved
to another thread (`thread_sensitive=False`) or left running in an un-awaited
task is outside that guarantee. `inbox.idempotent` works on async handlers.

### Long-running work

A handler or job that may outlive `LEASE_SECONDS` extends its own lease:

```python
from reliable_outbox import heartbeat

@job(name="reports.build")
def build_report(report_id: int) -> None:
    for chunk in chunks(report_id):
        render(chunk)
        heartbeat()          # leased for another LEASE_SECONDS; heartbeat(600) for longer
```

The extension is committed at once over a separate, short-lived connection. If
another worker has already taken the message over, `heartbeat()` raises
`LeaseLost`; let it propagate and this run's database writes roll back. There is
no background heartbeat, so a hung handler still loses its lease. It needs the
default `READ COMMITTED` isolation. In `async def` code, call
`await sync_to_async(heartbeat)()`.

### Expiry

`expires_at` (on `publish` and `enqueue_with`) is for work that is worthless
late. A message not delivered by then is never claimed again; a worker records
it as `cancelled` with reason `expired`. It stops holding its `key` and
`unique_key` at once, dead-lettered or not. A run already in progress finishes
and keeps its key until then
([ADR 0009](docs/adr/0009-message-expiry.md)).

### Failures

Any exception is a failed attempt, retried after
`uniform(0, min(BACKOFF_MAX_SECONDS, BACKOFF_BASE_SECONDS * 2 ** (attempt - 1)))`
seconds ([full jitter](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)),
or `BACKOFF_BASE_SECONDS` with `backoff="fixed"`. Raise
`reliable_outbox.PermanentError` for input that will never succeed, and the
message goes straight to the dead-letter state (jobs can also list exception
types in `retry_on` / `dont_retry_on`). Dead messages keep their last
error and traceback, and can be requeued with fresh attempts:

```bash
python manage.py outbox_requeue 1234 1235
python manage.py outbox_requeue --name billing.charge --dry-run
python manage.py outbox_requeue --all
```

or with the admin's *Requeue selected dead messages* action.

To react in code, set `"DEAD_LETTER_EVENT": "outbox.dead"`. That event is
published in the transaction that buries the message, with its `message_id`,
`name`, `key`, `destination`, `attempts` and `error`.

### Cancelling

Pending and dead messages can be cancelled. The row is kept with status
`cancelled`, when (`completed_at`), who (`cancelled_by`) and why
(`cancel_reason`), and it no longer holds its `key` or `unique_key`.

```python
from reliable_outbox.operations import cancel

cancel([message_id], reason="order withdrawn", by="support")   # ids or message_ids
```

```bash
python manage.py outbox_cancel 1234 1235 --reason "bad data"
python manage.py outbox_cancel --name billing.charge --dry-run
```

The admin has a *Cancel selected pending or dead messages* action. A message a
worker is running is skipped, not interrupted; the count tells you how many
were cancelled. Cancellation is final
([ADR 0008](docs/adr/0008-cancel-keeps-the-row.md)).

To pick the retry time yourself, raise `RetryLater`:

```python
from reliable_outbox import RetryLater

raise RetryLater(timedelta(minutes=2))   # or seconds
```

It is retried even if the job's `retry_on` / `dont_retry_on` would say
otherwise, its run rolls back like any failure, and it **consumes an attempt**,
so a message cannot defer itself forever
([ADR 0007](docs/adr/0007-retry-later-consumes-an-attempt.md)). The delay is
capped at `BACKOFF_MAX_SECONDS`.

### Destinations

Events go to the `default` destination unless `ROUTES` says otherwise. Jobs
always run locally.

```python
RELIABLE_OUTBOX = {
    "DESTINATIONS": {
        "default": {"BACKEND": "reliable_outbox.destinations.local.LocalHandlers"},
        "stream": {
            "BACKEND": "reliable_outbox.destinations.redis.RedisStreamDestination",
            "OPTIONS": {"url": "redis://localhost:6379/0", "stream": "events:{name}", "maxlen": 100_000},
        },
        "kafka": {
            "BACKEND": "reliable_outbox.destinations.kafka.KafkaDestination",
            "OPTIONS": {"topic": "{name}", "config": {"bootstrap.servers": "kafka:9092"}},
        },
        "partner": {
            "BACKEND": "reliable_outbox.destinations.webhook.WebhookDestination",
            "OPTIONS": {"url": "https://partner.example.com/hooks", "secret": env("PARTNER_HOOK_SECRET")},
        },
    },
    "ROUTES": {"analytics.*": "stream", "order.*": "kafka", "partner.*": "partner"},
}
```

A destination is any class with `deliver(envelope) -> None` that returns once
the message is safely handed over and raises otherwise
(`reliable_outbox.destinations.Destination` is the protocol). Set
`transactional = False` on one that never touches the database, and the worker
skips the transaction around it (a subclass has to say so itself). Kafka and Redis
need the `kafka` / `redis` extras. Kafka delivery waits for the broker's ack
for each message and uses the message key as the record key, so per-key order
carries over into partition order.

**Webhooks** are signed with HMAC-SHA256 over `"{timestamp}.{body}"`, sent as
`X-Outbox-Signature: t=...,v1=...`. Receivers verify with:

```python
from reliable_outbox.destinations.webhook import verify_signature

if not verify_signature(request.body, request.headers["X-Outbox-Signature"], SECRET, tolerance=300):
    return HttpResponse(status=400)
```

A 2xx response acknowledges. 408, 425, 429, 5xx and network errors are
retried; any other 4xx is treated as permanent. A `Retry-After` header
(seconds or an HTTP date) on a retried response sets the next attempt's time,
capped at `BACKOFF_MAX_SECONDS`; it replaces the backoff, and the attempt still
counts.

If a destination is down for an hour, nothing is lost: its messages fail,
back off (capped at `BACKOFF_MAX_SECONDS`), and pile up as pending rows. Make
sure `MAX_ATTEMPTS` and the backoff cap together outlast the outages you
expect, or the oldest messages will be dead-lettered and need a requeue.

**Circuit breaker.** Give a destination
`"BREAKER": {"failures": 5, "reset": 60}` and, after five failed deliveries in a
row, a worker process stops claiming its events for 60 seconds, so waiting
messages keep their attempts. The first failure after the pause starts another
one. Each worker process counts for itself.

**Fallback.** `reliable_outbox.destinations.fallback.FallbackDestination` with
`"OPTIONS": {"destinations": ["kafka", "stream"]}` tries each named destination in
turn within one attempt. One that failed late may still have taken the event, so
consumers can see it on both.

**Standard formats.** `"signature": "standard"` in a webhook's `OPTIONS` signs as
[Standard Webhooks](https://www.standardwebhooks.com) specifies (the secret is
then base64, `whsec_...`), and receivers can use that project's libraries or
`destinations.standard_webhooks.verify_standard`. `"cloudevents_source": "/shop"`
makes the webhook or Kafka destination send [CloudEvents](https://cloudevents.io)
1.0; message headers travel only if their names are lower-case letters and digits.

To rotate a webhook secret, set `"secret": [new, old]`: requests carry one
signature per secret. Move receivers to the new secret, then drop the old one.
`verify_signature` accepts a list too; keep the old secret last, since 0.3
receivers read only the last signature.

### Inbox: deduplicating on the consumer side

At-least-once means consumers see duplicates. Record the `message_id` in the
same transaction as the work, and a duplicate becomes a no-op:

```python
from reliable_outbox import handler, inbox

@handler("order.created")
@inbox.idempotent("loyalty-points")
def award_points(envelope): ...

# or by hand, in any consumer (e.g. a webhook view):
with transaction.atomic():
    if inbox.claim(message_id, consumer="loyalty-points"):
        award_points_for(order_id)
```

For webhooks sent by this library, a ready-made view checks the signature,
skips duplicates and runs your function in one transaction with the inbox record:

```python
from reliable_outbox.receivers import webhook_receiver

@webhook_receiver(settings.PARTNER_HOOK_SECRET, consumer="loyalty-points")
def order_events(envelope): ...          # urlpatterns = [path("hooks/orders", order_events)]
```

It answers 204, or 401 (signature), 400 (not a message) and 422
(`PermanentError`), which the sender does not retry. Any other exception is a
500, which it does. Pass `signature="standard"` for Standard Webhooks signatures.

`inbox.claim` refuses to run outside a transaction, where the record would
commit before the work it guards.

### Schedules

```python
RELIABLE_OUTBOX = {
    "SCHEDULES": {
        "nightly-report": {"job": "reports.jobs.build", "cron": "0 3 * * *"},  # UTC
        "ping": {"event": "system.ping", "every": 60},                         # seconds
    }
}
```

Workers enqueue each due entry once, however many run. An entry takes `job`
with optional `args`/`kwargs`, or `event` with optional `payload`. `cron` also
takes names (`mon-fri`, `jan`) and `@hourly`, `@daily`, `@weekly`, `@monthly`,
`@yearly`. `"timezone": "Europe/Berlin"` reads it in local time: a time skipped
by the clocks runs an hour later, a repeated one runs once. `"overlap": False`
skips a run while the previous one is still waiting, running or being retried.
Runs missed
while every worker was down collapse into one, and timing is only as fine as
`POLL_INTERVAL` and the length of a batch.

```bash
python manage.py outbox_schedules                      # what is configured, last and next run
python manage.py outbox_schedules --run nightly-report # enqueue one now as well
```

### Pausing and limits

```bash
python manage.py outbox_pause --name billing.charge --reason "provider down"
python manage.py outbox_pause --destination partner
python manage.py outbox_pause                              # list pauses
python manage.py outbox_resume --name billing.charge
```

A paused message waits, still holding its `key` and counted as ready by
`outbox_stats`. A batch already claimed finishes. In the admin, adding a *claim
pause* pauses and deleting it resumes, each with its own permission.

```python
RELIABLE_OUTBOX = {"LIMITS": {"billing.charge": {"rate": "100/m", "concurrency": 2}}}
```

Both limits hold across all workers, for exact job or event names. `rate`
(`/s`, `/m`, `/h`, `/d`) counts claims, retries included, as a token bucket:
a burst of one period's worth, then that average. `concurrency` counts live
leases, including messages waiting their turn in a claimed batch, so a handler
that outlives its lease without `heartbeat()` is no longer counted. Every
worker must run with the same settings, and `--burst` leaves rate-limited
messages for later. A batch is ordered by priority, but limited and unlimited
names take turns at filling it.

### Running workers

```bash
python manage.py outbox_worker --concurrency 4     # 4 threads, a connection each (+1 each for LISTEN)
python manage.py outbox_worker --burst             # drain what's due and exit (cron, tests)
python manage.py outbox_worker --no-notify --poll-interval 5
```

Run as many worker processes as you like, on as many machines; they
coordinate through row locks alone. On SIGTERM or SIGINT (SIGBREAK on Windows)
a worker finishes the message in hand, returns the unstarted rest of its batch
to the queue and exits. A second signal stops it immediately; the leases of
anything in flight then expire and those messages are retried.

To recycle a long-lived process or let an orchestrator check it:

```bash
python manage.py outbox_worker --max-messages 10000 --max-runtime 3600   # then exit 0
python manage.py outbox_worker --heartbeat-file /tmp/outbox.beat
python manage.py outbox_health --file /tmp/outbox.beat --max-age 60      # exit 2 if stale
```

The first thread to reach a limit stops the process, so run it under a
supervisor that restarts it. With `--concurrency N` the files are `PATH.0` to
`PATH.N-1`; pass each with `--file`. A handler longer than `--max-age` should
call `heartbeat()`.

Dedicated workers take a slice of the queue (each option is repeatable):

```bash
python manage.py outbox_worker --name "reports.*"      # event types or job names; * and ?
python manage.py outbox_worker --exclude "reports.*"   # everything else
python manage.py outbox_worker --destination partner   # events only; jobs have no destination
python manage.py outbox_worker --kind job              # or event
python manage.py outbox_worker --min-priority 10       # kept free for urgent messages
```

Make sure every message is accepted by some worker: one that none takes waits
forever, and holds later messages of its `key` whichever worker they match.
Exact `--name` filters are indexed; patterns, `--destination` and `--exclude` scan
past the messages they skip.

### Around every run

`MIDDLEWARE` lists factories, shaped like Django's request middleware, wrapped
around every handler, job and delivery:

```python
def tenant(next_run):
    def run(envelope):
        with use_tenant(envelope.headers["tenant"]):
            return next_run(envelope)
    return run

RELIABLE_OUTBOX = {"MIDDLEWARE": ["shop.outbox.tenant"]}
```

It runs inside the acknowledgement's transaction. Returning without calling
`next_run` marks the message delivered; raising fails the attempt.

The logging filter `reliable_outbox.logs.MessageContextFilter` adds
`outbox_id`, `outbox_name`, `outbox_key` and `outbox_attempt` to every log
record, yours included (`-` outside a run).

### Tracing

```python
RELIABLE_OUTBOX = {"TRACING": True}   # needs the [opentelemetry] extra
```

With it on in both the publishing and the worker processes, `publish` and
`enqueue` store the current trace context in the message headers, and each run
is a `CONSUMER` span named `outbox.process <name>`, a child of the span that
published it. Configure your `TracerProvider` as usual. The headers travel to
external destinations too, including any `baggage`: keep secrets out of it.

### Testing your code

```python
from reliable_outbox.testing import capture_messages

def test_order(db):
    with capture_messages() as outbox:
        place_order(cart)
    assert [m.name for m in outbox.messages] == ["order.created", "shop.jobs.send_receipt"]
    outbox.run()                       # runs handlers and jobs here, raising what they raise
```

No worker or commit is needed, so it works in a plain `TestCase`. `run()`
follows the worker's order, ignores delays, skips expired messages, includes
messages sent by the ones it runs, and never sends to external destinations.
It does not exercise retries or leases.

### Operations

```bash
python manage.py outbox_stats [--json]      # ready, in flight, scheduled, retrying, dead, lag
python manage.py outbox_stats --max-lag 60 --max-dead 0   # exit 2 past a limit (health checks, cron)
python manage.py outbox_stats --by-name     # the same per event type and job
python manage.py outbox_list --status dead --name billing.charge
python manage.py outbox_show 1234           # everything about one, as JSON (or by message_id)
python manage.py outbox_cleanup             # delete delivered rows older than RETENTION_HOURS
python manage.py outbox_cleanup --older-than 24 --dead --cancelled --inbox
python manage.py outbox_cleanup --archive outbox.jsonl    # append the rows to a file first
python manage.py outbox_replay --name order.created --since 2026-01-01T00:00+00:00 [--dry-run]
```

To change what is waiting (running messages are left alone):

```bash
python manage.py outbox_reschedule --name billing.charge              # now; or --delay 600, --at ...
python manage.py outbox_prioritize --key customer-3 --priority 10
python manage.py outbox_redirect --from partner --to partner-v2       # dead events too
python manage.py outbox_send order.created '{"id": 42}' --key order-42
python manage.py outbox_send billing.charge '[7]' --job
```

The same is in `reliable_outbox.operations`: `reschedule()`, `set_priority()`,
`redirect()`, `stats_by_name()`, `trigger_schedule()`.

Delivered rows are kept for `RETENTION_HOURS` so recent traffic can be
inspected; run `outbox_cleanup` from cron. Deletes are batched to keep locks
and WAL bursts short. Or set `CLEANUP_INTERVAL` (seconds) and the workers delete
old delivered rows themselves, a thousand at a time between batches. At very high volume, partition the table by
`created_at` and drop old partitions instead.

For metrics, install a ready-made exporter or connect to the signals yourself.

```bash
pip install "django-reliable-outbox[prometheus]"      # or [opentelemetry]
```

```python
# e.g. in an AppConfig.ready() or the module that starts your worker
from reliable_outbox.metrics import prometheus      # or: opentelemetry
prometheus.install()
```

Both export `outbox_delivered_total`, `outbox_failed_total` and
`outbox_dead_lettered_total` (labelled `kind` and `name`), `outbox_run_seconds`
and `outbox_queued_seconds` histograms, and queue gauges `outbox_queue_ready`,
`_in_flight`, `_scheduled`, `_retrying`, `_dead`, `_delivered` and
`_oldest_ready_seconds`. (OpenTelemetry uses dotted names:
`outbox.messages.delivered`, `outbox.queue.ready`, ...) Counters and histograms
fill in the process that runs the worker, so expose them there (for Prometheus,
`prometheus_client.start_http_server`); the gauges are read from the database
at scrape time, so any process serving a scrape can export them.

`outbox_worker --metrics-port 9100` installs the Prometheus exporter and serves
it from the worker, on 127.0.0.1 unless `--metrics-address` says otherwise. For
StatsD over UDP, call `reliable_outbox.metrics.statsd.install(host, port)`, with
`tags=True` for DogStatsD-style tags; it sends the counters and timers, not the
queue gauges.

For an HTTP health check, 200 or 503:

```python
from reliable_outbox.views import HealthView

path("health/outbox", HealthView.as_view(max_lag=60, max_dead=0))
```

It says only whether the queue is healthy, unless you pass `show_details=True`.

To roll your own, connect to `reliable_outbox.signals.message_delivered`
(`envelope`, `duration`, `queued_for`), `message_failed` (`envelope`, `error`,
`retry_in`) and `message_dead_lettered` (`envelope`, `error`), or export
`reliable_outbox.operations.stats()`. `oldest_ready_seconds` is the number to
alert on.

The Django admin lists messages with filters for status and for derived states
(ready, in flight, scheduled, retrying), search by `message_id`, key, name or
error, and the requeue action. Rows are read-only there on purpose.

## Configuration

All keys are optional and validated at startup; unknown keys are an error.

| Key | Default | Meaning |
|---|---|---|
| `DATABASE` | `"default"` | Alias holding the outbox table. Must be the database your business data is in, or `publish` stops being atomic with it. |
| `REQUIRE_TRANSACTION` | `False` | Raise `NotInTransaction` when publishing or enqueueing in autocommit mode. |
| `BATCH_SIZE` | `10` | Messages claimed per round trip. |
| `LEASE_SECONDS` | `60` | How long a claim is exclusive. Must exceed your slowest handler, or its gap between `heartbeat()` calls. Also the recovery delay after a worker crash. |
| `POLL_INTERVAL` | `1.0` | Longest an idle worker sleeps: the latency bound when NOTIFY is off or a notification is lost, and how late a retry or scheduled message may start. |
| `NOTIFY` | `True` | LISTEN for inserts (needs psycopg 3; otherwise polls, with a warning). |
| `MAX_ATTEMPTS` | `10` | Attempts for events. Jobs use `retries + 1`. |
| `BACKOFF` | `"exponential"` | `"exponential"` (full jitter) or `"fixed"`, for events. Jobs set their own. |
| `BACKOFF_BASE_SECONDS` | `1.0` | Base of the retry delay. |
| `BACKOFF_MAX_SECONDS` | `3600.0` | Cap on the retry delay. |
| `BLOCK_KEY_ON_DEAD_LETTER` | `True` | Whether a dead message holds back later messages of its key. |
| `DESTINATIONS` | local handlers | Name → `{"BACKEND": "dotted.path", "OPTIONS": {...}, "BREAKER": {...}}`. Must include `"default"`. |
| `ROUTES` | `{}` | `fnmatch` pattern → destination name; first match wins. |
| `TRACING` | `False` | Carry the OpenTelemetry context from publish to delivery. |
| `SCHEDULES` | `{}` | Recurring jobs and events; see [Schedules](#schedules). |
| `LIMITS` | `{}` | Per-name `rate` and `concurrency`; see [Pausing and limits](#pausing-and-limits). |
| `MAX_PAYLOAD_BYTES` | `None` | Refuse larger payloads, measured as JSON. |
| `CORRELATION` | `False` | Add `correlation_id` and `causation_id` headers. |
| `DEAD_LETTER_EVENT` | `None` | Event type to publish when a message is dead-lettered. |
| `MIDDLEWARE` | `()` | Dotted paths of factories wrapped around every run, outermost first. |
| `CLEANUP_INTERVAL` | `None` | Seconds between clean-ups done by the workers; `None` leaves it to `outbox_cleanup`. |
| `RETENTION_HOURS` | `168` | Default age for `outbox_cleanup`. |
| `AUTODISCOVER` | `("jobs", "outbox_handlers")` | Modules imported from every installed app at startup. |

## Benchmarks

Measured on a 2017 laptop (i7-7700HQ, Windows 11, PostgreSQL 16 in Docker
Desktop with default `fsync=on`, where one durable commit took about 9 ms),
with worker processes and no-op handlers. Method, raw results and caveats are
in [`bench/`](bench/README.md); run `make bench` for numbers from your own
hardware.

| Workers | Messages/second |
|---:|---:|
| 1 | 104 |
| 4 | 242 |
| 16 | 840 |

| Commit → handler start | p50 | p95 | p99 |
|---|---:|---:|---:|
| Polling every 1 s | 568 ms | 1,014 ms | 1,085 ms |
| LISTEN/NOTIFY | 19 ms | 34 ms | 67 ms |

One worker is bound by commit latency: each message is one durable commit,
because the acknowledgement and the handler's writes commit together.
Concurrent workers share WAL flushes, so they scale, though not linearly. A
second run on the same machine gave 68 / 233 / 417 messages/second, so read
these as orders of magnitude. There is no Celery number here because a fair
comparison hasn't been run; a broker will beat these throughput figures
comfortably, and that's expected.

## How it compares

**Celery** (with Redis or RabbitMQ) is the default choice for background work
in Django, for good reason: it is mature, with a huge ecosystem, rate limits,
chords and canvases, routing across many queues, periodic tasks with beat, and
a broker built for throughput. It isn't transactional with your database.
`delay()` inside a transaction can run the task before the commit (the classic
"object does not exist" race) or send it for a transaction that later rolls
back. `delay_on_commit()` / `transaction.on_commit` fix the first problem but
still lose the task if the process dies between the commit and the send.
`acks_late` gives at-least-once *execution* once the broker has the message;
getting it there is the dual-write problem. If you need high throughput,
low-latency dispatch, workflows, or many heterogeneous queues, Celery is the
better tool. Put an outbox in front of it for the events that must not be lost:
a destination whose `deliver` calls `task.delay()` is a few lines.

**Dramatiq** is simpler than Celery, with safer defaults (acknowledge after
processing, retries with backoff, dead-lettering), so its reliability story is
better out of the box. It still needs a broker and still has the gap between
your transaction and the enqueue.

**django-q2** can use the Django ORM as its broker, which makes enqueueing
transactional when configured that way. It is a general task queue with a
cluster monitor, which this library doesn't have. As far as I can tell it doesn't offer per-key ordering, fenced leases
that roll back a superseded run, event destinations, or an inbox.

**This library** is narrower on purpose: it makes "this happened, so that must
happen" reliable, with the guarantees above. It has simple results, linear
chains, rate limits and cron schedules, but no groups, chords or named queues. Its
throughput is bounded by PostgreSQL commits: plenty for domain events and
follow-up jobs, too little for a firehose. The closest relative is
[procrastinate](https://github.com/procrastinate-org/procrastinate), a
PostgreSQL task queue that also uses LISTEN/NOTIFY and has per-lock
serialisation. The difference here is an event-publishing API with pluggable
destinations, handlers that commit atomically with their acknowledgement, and
the inbox, as a plain Django app.

## Design notes

The decisions behind the guarantees are written up as ADRs in
[`docs/adr/`](docs/adr/):

- [0001: `SKIP LOCKED` over advisory locks](docs/adr/0001-skip-locked-over-advisory-locks.md)
- [0002: leases with a fencing token](docs/adr/0002-lease-model.md)
- [0003: per-key ordering](docs/adr/0003-per-key-ordering.md)
- [0004: at-least-once, and the inbox](docs/adr/0004-at-least-once-and-inbox.md)
- [0005: NOTIFY trigger with polling fallback](docs/adr/0005-notify-trigger-with-polling-fallback.md)
- [0006: explicit lease heartbeat](docs/adr/0006-explicit-lease-heartbeat.md)
- [0007: `RetryLater` consumes an attempt](docs/adr/0007-retry-later-consumes-an-attempt.md)
- [0008: cancelling keeps the row](docs/adr/0008-cancel-keeps-the-row.md)
- [0009: message expiry](docs/adr/0009-message-expiry.md)
- [0010: coordinating schedules and limits](docs/adr/0010-coordinating-schedules-and-limits.md)
- [0011: following a key](docs/adr/0011-following-a-key.md)

## Development

```bash
make install && make pg-up && make check
```

See [CONTRIBUTING.md](CONTRIBUTING.md). To report a vulnerability, see
[SECURITY.md](SECURITY.md).

## License

[BSD-3-Clause](LICENSE) © 2026 Mohammad Zarif
