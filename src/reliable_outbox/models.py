from __future__ import annotations

import uuid

from django.core.serializers.json import DjangoJSONEncoder
from django.db import models
from django.db.models.functions import Now


class Status(models.TextChoices):
    PENDING = "pending", "Pending"
    DELIVERED = "delivered", "Delivered"
    DEAD = "dead", "Dead"
    CANCELLED = "cancelled", "Cancelled"


class Kind(models.TextChoices):
    EVENT = "event", "Event"
    JOB = "job", "Job"


class OutboxMessage(models.Model):
    """One unit of work, written in the same transaction as the change it describes.

    "In flight" is not a status: a pending row whose ``locked_until`` lies in the
    future is leased to a worker. Keeping the lease in a timestamp rather than a
    status is what lets a dead worker's rows fall back into the queue on their own.

    Every time comparison (``run_at``, ``locked_until``) is made with the database
    clock, never the application's, so skew between app servers cannot make a
    message run early or a lease expire late.
    """

    # The auto-increment id doubles as insertion order for per-key ordering.
    id = models.BigAutoField(primary_key=True)
    message_id = models.UUIDField(default=uuid.uuid4, unique=True, editable=False)
    kind = models.CharField(max_length=5, choices=Kind.choices, default=Kind.EVENT)
    name = models.CharField(max_length=255, help_text="Event type, or the job's registered name.")
    payload = models.JSONField(encoder=DjangoJSONEncoder)
    headers = models.JSONField(encoder=DjangoJSONEncoder, default=dict, blank=True)
    # NULL, not "", means "unordered": an empty string would be one giant shared key.
    key = models.CharField(  # noqa: DJ001
        max_length=255,
        null=True,
        blank=True,
        help_text="Messages sharing a key are processed one at a time, in insertion order.",
    )
    destination = models.CharField(max_length=100, blank=True)
    priority = models.SmallIntegerField(
        db_default=0,
        help_text="Higher is claimed first. Never overtakes an older message with the same key.",
    )
    # NULL means "not deduplicated". Unique per (name, unique_key) among pending rows.
    unique_key = models.CharField(  # noqa: DJ001
        max_length=255,
        null=True,
        blank=True,
        help_text="At most one pending message per name and unique key.",
    )

    status = models.CharField(max_length=9, choices=Status.choices, default=Status.PENDING)
    attempts = models.PositiveIntegerField(default=0)
    max_attempts = models.PositiveIntegerField()
    backoff = models.CharField(max_length=11)

    run_at = models.DateTimeField(db_default=Now(), help_text="Not claimed before this time.")
    expires_at = models.DateTimeField(
        null=True, blank=True, help_text="Never delivered after this time."
    )
    locked_until = models.DateTimeField(null=True, blank=True)
    locked_by = models.CharField(max_length=100, blank=True)

    created_at = models.DateTimeField(db_default=Now())
    completed_at = models.DateTimeField(null=True, blank=True)
    last_error = models.TextField(blank=True)
    last_traceback = models.TextField(blank=True)
    # The audit trail of a cancelled row; completed_at says when. db_default so
    # a not-yet-upgraded app server can still insert during a rolling deploy.
    cancelled_by = models.CharField(max_length=150, blank=True, default="", db_default="")
    cancel_reason = models.TextField(blank=True, default="", db_default="")
    result = models.JSONField(
        encoder=DjangoJSONEncoder,
        null=True,
        blank=True,
        help_text="What a job with store_result=True returned.",
    )

    class Meta:
        verbose_name = "outbox message"
        constraints = [
            models.UniqueConstraint(
                fields=["name", "unique_key"],
                condition=models.Q(status="pending", unique_key__isnull=False),
                name="outbox_unique_pending",
            )
        ]
        indexes = [
            # The claim query walks pending rows in (priority, id) order and stops
            # at LIMIT; without this partial index it would wade through every
            # delivered row.
            # run_at trails so not-yet-due rows are skipped inside the index,
            # without a heap visit each.
            models.Index(
                fields=["-priority", "id", "run_at"],
                name="outbox_pending_claim_idx",
                condition=models.Q(status="pending"),
            ),
            # Lets a worker filtering on --name skip the rest of the backlog.
            models.Index(
                fields=["name", "-priority", "id"],
                name="outbox_pending_name_idx",
                condition=models.Q(status="pending"),
            ),
            # Finds rows to expire without scanning the backlog.
            models.Index(
                fields=["expires_at"],
                name="outbox_pending_expiry_idx",
                condition=models.Q(status="pending", expires_at__isnull=False),
            ),
            # Answers "is there an older unfinished message with this key?".
            models.Index(
                fields=["key", "id"],
                name="outbox_key_unfinished_idx",
                condition=models.Q(status__in=["pending", "dead"], key__isnull=False),
            ),
            models.Index(fields=["status", "completed_at"], name="outbox_completed_idx"),
            models.Index(fields=["created_at"], name="outbox_created_idx"),  # admin dates
        ]

    def __str__(self) -> str:
        return f"{self.name} #{self.pk} ({self.status})"


class InboxMessage(models.Model):
    """A message a consumer has already processed, for deduplication.

    Delivery is at-least-once, so consumers see some messages twice. Recording
    ``message_id`` in the same transaction as the consumer's own writes turns
    "at least once" into "effects at most once" for everything in that database.
    """

    consumer = models.CharField(max_length=100)
    message_id = models.CharField(max_length=255)
    received_at = models.DateTimeField(db_default=Now())

    class Meta:
        verbose_name = "inbox message"
        constraints = [
            models.UniqueConstraint(fields=["consumer", "message_id"], name="inbox_unique_message")
        ]
        indexes = [models.Index(fields=["received_at"], name="inbox_received_idx")]

    def __str__(self) -> str:
        return f"{self.consumer}: {self.message_id}"


class ScheduleState(models.Model):
    """When a ``SCHEDULES`` entry is next due; its row lock elects who enqueues."""

    name = models.CharField(max_length=100, primary_key=True)
    spec = models.CharField(max_length=200)
    next_run_at = models.DateTimeField()
    last_run_at = models.DateTimeField(null=True, blank=True)

    def __str__(self) -> str:
        return self.name


class ClaimPause(models.Model):
    """A job/event name or destination that workers must not claim."""

    class Scope(models.TextChoices):
        NAME = "name", "Name"
        DESTINATION = "destination", "Destination"

    scope = models.CharField(max_length=11, choices=Scope.choices)
    value = models.CharField(max_length=255)
    paused_at = models.DateTimeField(db_default=Now())
    paused_by = models.CharField(max_length=150, blank=True)
    reason = models.TextField(blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["scope", "value"], name="outbox_pause_unique")
        ]

    def __str__(self) -> str:
        return f"{self.scope}: {self.value}"


class NameLimitState(models.Model):
    """The lock and token bucket behind a ``LIMITS`` entry."""

    name = models.CharField(max_length=255, primary_key=True)
    tokens = models.FloatField()
    updated_at = models.DateTimeField()

    def __str__(self) -> str:
        return self.name
