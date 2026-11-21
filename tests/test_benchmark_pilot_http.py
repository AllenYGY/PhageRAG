from __future__ import annotations

import asyncio
import importlib.util
import sys
from pathlib import Path
from types import ModuleType
from typing import cast

import httpx
import pytest


def _benchmark_module() -> ModuleType:
    path = Path("scripts/deployment/benchmark_pilot_http.py")
    spec = importlib.util.spec_from_file_location("benchmark_pilot_http", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_search_profiles_are_aggregated_by_server_phase() -> None:
    module = _benchmark_module()
    profiles = [
        {"exact_lookup": 3.0, "fulltext_lookup": 20.0, "total_server_ms": 30.0},
        {"exact_lookup": 5.0, "fulltext_lookup": 40.0, "total_server_ms": 50.0},
    ]

    metrics = module._profile_distributions(profiles)

    assert metrics["exact_lookup"]["p50"] == 3.0
    assert metrics["exact_lookup"]["p95"] == 5.0
    assert metrics["fulltext_lookup"]["p50"] == 20.0
    assert metrics["fulltext_lookup"]["p95"] == 40.0
    assert metrics["total_server_ms"]["max"] == 50.0


def test_alias_search_reads_the_server_json_array_response() -> None:
    module = _benchmark_module()

    async def request() -> tuple[object, list[object]]:
        transport = httpx.MockTransport(
            lambda incoming: httpx.Response(
                200,
                json=[{"entity_key": "entity-a", "alias": "PA"}],
                request=incoming,
            )
        )
        async with httpx.AsyncClient(
            base_url="http://127.0.0.1:19680",
            transport=transport,
        ) as client:
            return cast(
                tuple[object, list[object]],
                await module.get_array(
                    client,
                    "fixture approved alias",
                    "/api/aliases/search",
                ),
            )

    _, payload = asyncio.run(request())

    assert payload == [{"entity_key": "entity-a", "alias": "PA"}]


@pytest.mark.parametrize(
    "base_url",
    [
        "http://reader@127.0.0.1:19680",
        "http://" + "reader:" + "pa" + "ss" + "@127.0.0.1:19680",
        "http://127.0.0.1:19680/api",
        "http://127.0.0.1:19680/?token=secret",
        "http://127.0.0.1:19680/#secret",
    ],
)
def test_benchmark_rejects_secret_bearing_base_urls(base_url: str) -> None:
    module = _benchmark_module()

    with pytest.raises(ValueError, match="base URL"):
        module.sanitized_base_url(base_url)


def test_benchmark_reports_exact_name_coverage_only_for_a_distinct_fixture() -> None:
    module = _benchmark_module()

    assert module.distinct_exact_name_fixture("Entity A", "Phage Attachment") is True
    assert module.distinct_exact_name_fixture("Entity A", "  entity   a ") is False
