from __future__ import annotations

from lightrag_graph_platform.observability import (
    FixedWindowRateLimiter,
    MetricsRegistry,
)


def test_metrics_render_prometheus_histogram_and_bounded_labels() -> None:
    metrics = MetricsRegistry()
    metrics.observe("GET", "/api/entities/{identifier}", 200, 0.12)
    metrics.observe("GET", "/api/entities/{identifier}", 503, 2.5)
    rendered = metrics.render(
        graph_version='graph"v1',
        analysis_version="analysis-v1",
        ready=True,
        sync_in_progress=False,
    )

    assert "lgp_ready 1" in rendered
    assert "lgp_sync_in_progress 0" in rendered
    assert (
        'lgp_http_requests_total{method="GET",route="/api/entities/{identifier}",'
        'status="200"} 1'
    ) in rendered
    assert (
        'lgp_http_requests_total{method="GET",route="/api/entities/{identifier}",'
        'status="503"} 1'
    ) in rendered
    assert "lgp_http_request_duration_seconds_count" in rendered
    assert 'graph_version="graph\\"v1"' in rendered


def test_fixed_window_rate_limiter_blocks_and_resets() -> None:
    limiter = FixedWindowRateLimiter(limit=2, window_seconds=10)

    assert limiter.allow("client", now=100)[0]
    assert limiter.allow("client", now=101)[0]
    allowed, retry_after = limiter.allow("client", now=102)
    assert not allowed
    assert retry_after == 8
    assert limiter.allow("other", now=102)[0]
    assert limiter.allow("client", now=111)[0]
