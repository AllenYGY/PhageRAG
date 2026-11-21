"""Dependency-free request metrics and bounded client rate limiting."""

from __future__ import annotations

import math
import threading
import time
from collections import defaultdict, deque
from collections.abc import Iterable
from dataclasses import dataclass, field

_LATENCY_BUCKETS = (0.025, 0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0)


@dataclass
class MetricsRegistry:
    """In-process Prometheus text metrics with bounded label cardinality."""

    started_at: float = field(default_factory=time.monotonic)
    _requests: dict[tuple[str, str, int], int] = field(
        default_factory=lambda: defaultdict(int)
    )
    _latency_counts: dict[tuple[str, float], int] = field(
        default_factory=lambda: defaultdict(int)
    )
    _latency_sums: dict[str, float] = field(default_factory=lambda: defaultdict(float))
    _latency_totals: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def observe(self, method: str, route: str, status_code: int, seconds: float) -> None:
        route = _bounded_route(route)
        with self._lock:
            self._requests[(method.upper(), route, int(status_code))] += 1
            self._latency_sums[route] += max(0.0, seconds)
            self._latency_totals[route] += 1
            for boundary in _LATENCY_BUCKETS:
                if seconds <= boundary:
                    self._latency_counts[(route, boundary)] += 1

    def render(
        self,
        *,
        graph_version: str = "unpublished",
        analysis_version: str = "unknown",
        ready: bool = False,
        sync_in_progress: bool = False,
        extra_gauges: Iterable[tuple[str, float]] = (),
    ) -> str:
        lines = [
            "# HELP lgp_up Whether the API process is up.",
            "# TYPE lgp_up gauge",
            "lgp_up 1",
            "# HELP lgp_ready Whether graph reads are ready.",
            "# TYPE lgp_ready gauge",
            f"lgp_ready {1 if ready else 0}",
            "# HELP lgp_sync_in_progress Whether a graph synchronization holds the read gate.",
            "# TYPE lgp_sync_in_progress gauge",
            f"lgp_sync_in_progress {1 if sync_in_progress else 0}",
            "# HELP lgp_process_uptime_seconds API process uptime.",
            "# TYPE lgp_process_uptime_seconds gauge",
            f"lgp_process_uptime_seconds {time.monotonic() - self.started_at:.3f}",
            "# HELP lgp_graph_info Current graph and analysis version labels.",
            "# TYPE lgp_graph_info gauge",
            'lgp_graph_info{graph_version="'
            + _label_value(graph_version)
            + '",analysis_version="'
            + _label_value(analysis_version)
            + '"} 1',
        ]
        for name, value in extra_gauges:
            metric_name = _metric_name(name)
            lines.extend(
                [
                    f"# TYPE {metric_name} gauge",
                    f"{metric_name} {_number(value)}",
                ]
            )
        lines.extend(
            [
                "# HELP lgp_http_requests_total HTTP requests by route and status.",
                "# TYPE lgp_http_requests_total counter",
            ]
        )
        with self._lock:
            request_rows = list(self._requests.items())
            latency_counts = dict(self._latency_counts)
            latency_sums = dict(self._latency_sums)
            latency_totals = dict(self._latency_totals)
        for (method, route, status), count in sorted(request_rows):
            lines.append(
                "lgp_http_requests_total"
                f'{{method="{_label_value(method)}",route="{_label_value(route)}",'
                f'status="{status}"}} {count}'
            )
        lines.extend(
            [
                "# HELP lgp_http_request_duration_seconds HTTP request latency.",
                "# TYPE lgp_http_request_duration_seconds histogram",
            ]
        )
        for route, total in sorted(latency_totals.items()):
            for boundary in _LATENCY_BUCKETS:
                lines.append(
                    "lgp_http_request_duration_seconds_bucket"
                    f'{{route="{_label_value(route)}",le="{boundary}"}} '
                    f"{latency_counts.get((route, boundary), 0)}"
                )
            lines.append(
                "lgp_http_request_duration_seconds_bucket"
                f'{{route="{_label_value(route)}",le="+Inf"}} {total}'
            )
            lines.append(
                "lgp_http_request_duration_seconds_sum"
                f'{{route="{_label_value(route)}"}} {latency_sums.get(route, 0.0):.6f}'
            )
            lines.append(
                "lgp_http_request_duration_seconds_count"
                f'{{route="{_label_value(route)}"}} {total}'
            )
        return "\n".join(lines) + "\n"


@dataclass
class FixedWindowRateLimiter:
    """Per-client fixed-window limiter; intended for one API process."""

    limit: int
    window_seconds: float = 60.0
    _events: dict[str, deque[float]] = field(
        default_factory=lambda: defaultdict(deque)
    )
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def allow(self, key: str, *, now: float | None = None) -> tuple[bool, float]:
        if self.limit <= 0:
            return True, 0.0
        timestamp = time.monotonic() if now is None else now
        cutoff = timestamp - self.window_seconds
        with self._lock:
            events = self._events[key]
            while events and events[0] <= cutoff:
                events.popleft()
            if len(events) >= self.limit:
                retry_after = max(0.0, self.window_seconds - (timestamp - events[0]))
                return False, retry_after
            events.append(timestamp)
            return True, 0.0


def _bounded_route(route: str) -> str:
    if not route:
        return "unknown"
    if len(route) > 160:
        return route[:157] + "..."
    return route


def _metric_name(value: str) -> str:
    return "".join(
        character if character.isalnum() or character == "_" else "_"
        for character in value
    )


def _label_value(value: str) -> str:
    return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _number(value: float) -> str:
    if not math.isfinite(value):
        return "0"
    return f"{value:.6f}"
