"""An HTTP health check for load balancers and uptime monitors."""

from __future__ import annotations

import dataclasses
from typing import Any

from django.http import HttpRequest, JsonResponse
from django.views import View

from .metrics._snapshot import queue_stats


class HealthView(View):
    """200 while the queue is within its limits, 503 when it is not.

        path("health/outbox", HealthView.as_view(max_lag=60, max_dead=0))

    Answers ``{"healthy": true}`` and no more, since such URLs tend to be public;
    ``show_details=True`` adds the numbers. The queue is read at most once a
    second per process, however often this is called.
    """

    http_method_names = ["get", "head", "options"]

    max_lag: float | None = None
    """Seconds the oldest due message may have waited."""
    max_dead: int | None = None
    show_details: bool = False
    using: str | None = None

    def get(self, request: HttpRequest, *args: Any, **kwargs: Any) -> JsonResponse:
        snapshot = queue_stats(self.using)
        healthy = (
            snapshot is not None
            and (self.max_lag is None or (snapshot.oldest_ready_seconds or 0) <= self.max_lag)
            and (self.max_dead is None or snapshot.dead <= self.max_dead)
        )
        body: dict[str, Any] = {"healthy": healthy}
        if self.show_details and snapshot is not None:
            body["queue"] = dataclasses.asdict(snapshot)
        return JsonResponse(
            body, status=200 if healthy else 503, headers={"Cache-Control": "no-store"}
        )
