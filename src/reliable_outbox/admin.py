from __future__ import annotations

from typing import TYPE_CHECKING, Any

from django import forms
from django.contrib import admin, messages
from django.db.models import Q, QuerySet
from django.db.models.functions import Now
from django.http import HttpRequest

from .conf import get_settings
from .models import ClaimPause, InboxMessage, OutboxMessage, Status
from .operations import cancel, requeue
from .waiting import notify

# ModelAdmin is generic only in django-stubs; at runtime it can't be subscripted.
if TYPE_CHECKING:
    OutboxAdminBase = admin.ModelAdmin[OutboxMessage]
    InboxAdminBase = admin.ModelAdmin[InboxMessage]
    PauseAdminBase = admin.ModelAdmin[ClaimPause]
    PauseFormBase = forms.ModelForm[ClaimPause]
else:
    OutboxAdminBase = InboxAdminBase = PauseAdminBase = admin.ModelAdmin
    PauseFormBase = forms.ModelForm


class StateFilter(admin.SimpleListFilter):
    """The operational view of a row, including states that aren't a status value."""

    title = "state"
    parameter_name = "state"

    def lookups(self, request: HttpRequest, model_admin: OutboxAdminBase) -> list[tuple[str, str]]:
        return [
            ("ready", "Ready to run"),
            ("in_flight", "In flight (leased)"),
            ("scheduled", "Scheduled / backing off"),
            ("retrying", "Failed at least once"),
        ]

    def queryset(
        self, request: HttpRequest, queryset: QuerySet[OutboxMessage]
    ) -> QuerySet[OutboxMessage]:
        pending = queryset.filter(status=Status.PENDING)
        unleased = Q(locked_until__isnull=True) | Q(locked_until__lt=Now())
        unexpired = Q(expires_at__isnull=True) | Q(expires_at__gt=Now())
        match self.value():
            case "ready":
                return pending.filter(unleased, unexpired, run_at__lte=Now())
            case "in_flight":
                return pending.filter(locked_until__gte=Now())
            case "scheduled":
                return pending.filter(unleased, unexpired, run_at__gt=Now())
            case "retrying":
                return pending.exclude(last_error="")
        return queryset


@admin.register(OutboxMessage)
class OutboxMessageAdmin(OutboxAdminBase):
    list_display = (
        "id",
        "name",
        "kind",
        "key",
        "status",
        "attempts",
        "max_attempts",
        "run_at",
        "created_at",
        "short_error",
    )
    list_filter = ("status", StateFilter, "kind", "destination", "created_at")
    search_fields = ("=message_id", "name", "=key", "last_error")
    ordering = ("-id",)
    date_hierarchy = "created_at"
    actions = ("requeue_selected", "cancel_selected")
    # Rows are written by publish() and the worker; editing them by hand would
    # sidestep the leases and fencing that keep delivery honest.
    readonly_fields = tuple(
        f.name for f in OutboxMessage._meta.get_fields() if f.concrete and f.name != "id"
    )
    # A full COUNT(*) over a large outbox makes the changelist crawl.
    show_full_result_count = False

    def has_add_permission(self, request: HttpRequest) -> bool:
        return False

    def has_change_permission(self, request: HttpRequest, obj: OutboxMessage | None = None) -> bool:
        # Viewing is allowed via view permission; this keeps the form read-only.
        return False

    @admin.display(description="last error")
    def short_error(self, obj: OutboxMessage) -> str:
        first_line = obj.last_error.splitlines()[0] if obj.last_error else ""
        return first_line[:80]

    @admin.action(description="Requeue selected dead messages", permissions=["requeue"])
    def requeue_selected(self, request: HttpRequest, queryset: QuerySet[OutboxMessage]) -> None:
        # Counted first: under a status filter, requeued rows leave the queryset.
        total = queryset.count()
        count = requeue(queryset)
        skipped = total - count
        text = f"Requeued {count} dead message(s)."
        if skipped:
            expired = queryset.filter(status=Status.DEAD, expires_at__lte=Now()).exists()
            reason = "not dead or had expired" if expired else "not dead"
            text += f" Skipped {skipped} that were {reason}."
        self.message_user(request, text, messages.SUCCESS if count else messages.WARNING)

    @admin.action(description="Cancel selected pending or dead messages", permissions=["requeue"])
    def cancel_selected(self, request: HttpRequest, queryset: QuerySet[OutboxMessage]) -> None:
        total = queryset.count()
        count = cancel(queryset, by=request.user.get_username(), reason="Cancelled in the admin")
        text = f"Cancelled {count} message(s)."
        if total > count:
            text += f" Skipped {total - count} that were running or already finished."
        self.message_user(request, text, messages.SUCCESS if count else messages.WARNING)

    def has_requeue_permission(self, request: HttpRequest) -> bool:
        opts = self.opts
        return request.user.has_perm(f"{opts.app_label}.change_{opts.model_name}")


@admin.register(InboxMessage)
class InboxMessageAdmin(InboxAdminBase):
    list_display = ("consumer", "message_id", "received_at")
    list_filter = ("consumer",)
    search_fields = ("=message_id",)
    ordering = ("-received_at",)
    readonly_fields = ("consumer", "message_id", "received_at")

    def has_add_permission(self, request: HttpRequest) -> bool:
        return False

    def has_change_permission(self, request: HttpRequest, obj: InboxMessage | None = None) -> bool:
        return False


class ClaimPauseForm(PauseFormBase):
    class Meta:
        model = ClaimPause
        fields = ("scope", "value", "reason")

    def clean(self) -> dict[str, Any]:
        data = super().clean() or {}
        if data.get("scope") == ClaimPause.Scope.DESTINATION:
            known = get_settings().DESTINATIONS
            if "value" in data and data["value"] not in known:
                self.add_error("value", f"Not a destination. Choose from: {', '.join(known)}.")
        return data


@admin.register(ClaimPause)
class ClaimPauseAdmin(PauseAdminBase):
    """Adding a row pauses, deleting it resumes: Django's own permissions decide who may."""

    form = ClaimPauseForm
    list_display = ("value", "scope", "paused_by", "paused_at", "reason")
    list_filter = ("scope",)
    search_fields = ("value", "reason")
    ordering = ("scope", "value")

    def has_change_permission(self, request: HttpRequest, obj: ClaimPause | None = None) -> bool:
        return False

    def save_model(self, request: HttpRequest, obj: ClaimPause, form: Any, change: bool) -> None:
        obj.paused_by = request.user.get_username()[:150]
        super().save_model(request, obj, form, change)

    def delete_model(self, request: HttpRequest, obj: ClaimPause) -> None:
        alias = obj._state.db or get_settings().DATABASE
        super().delete_model(request, obj)
        notify(alias)

    def delete_queryset(self, request: HttpRequest, queryset: QuerySet[ClaimPause]) -> None:
        super().delete_queryset(request, queryset)
        notify(queryset.db)
