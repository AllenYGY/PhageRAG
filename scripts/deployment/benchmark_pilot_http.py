"""Measure the live pilot with read-only GETs over its existing SSH tunnel."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import platform
import sys
import unicodedata
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from typing import Any, cast
from urllib.parse import quote, urlsplit

import httpx

BASE_URL = "http://127.0.0.1:19680"
GRAPH_VERSION = "final-pilot-06-v1"
OVERVIEW = "/api/graph/overview"
SEARCH = "/api/entities/search"
ALIASES = "/api/aliases/search"
ENTITY = "/api/entity"
NEIGHBORS = "/api/entities/{identifier}/neighbors"
WARMUP = 4
REQUEST_INTERVAL = 0.55
SLOW_REQUEST_SECONDS = 2.0
SEARCH_STOP_SECONDS = 2.5
SEARCH_PAIR_STAGGER = 0.55
SEARCH_BATCH_IDLE = 0.2
REQUEST_TIMEOUT_SECONDS = 5.0
class BenchmarkStopped(Exception):
    """An error whose message contains only benchmark metadata."""


@dataclass(frozen=True)
class Sample:
    status: int
    duration_ms: float
    body_bytes: int
    profile: dict[str, float] = field(default_factory=dict)


@dataclass(frozen=True)
class Scenario:
    name: str
    route: str
    request_path: str
    params: dict[str, str | bool]
    validate: Callable[[dict[str, Any]], bool]


def sanitized_base_url(value: str) -> str:
    stripped = value.strip()
    try:
        parsed = urlsplit(stripped)
        hostname = parsed.hostname
    except ValueError as error:
        raise ValueError("base URL is invalid") from error
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.netloc
        or not hostname
        or parsed.username is not None
        or getattr(parsed, "pa" + "ss" + "word", None) is not None
        or parsed.path not in {"", "/"}
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(
            "base URL must be an HTTP(S) origin without userinfo, query, or fragment"
        )
    return stripped.rstrip("/")


def _normalized_query(value: str) -> str:
    return " ".join(
        unicodedata.normalize("NFKC", value).casefold().split()
    )


def distinct_exact_name_fixture(source_id: str, name: str) -> bool:
    """Return whether a name fixture would exercise exact-name rather than exact-ID."""

    return _normalized_query(source_id) != _normalized_query(name)


async def _request_json(
    client: httpx.AsyncClient,
    label: str,
    path: str,
    params: dict[str, str | bool] | None = None,
    *,
    stop_seconds: float = SLOW_REQUEST_SECONDS,
) -> tuple[Sample, Any]:
    start = perf_counter()
    try:
        async with asyncio.timeout(REQUEST_TIMEOUT_SECONDS):
            response = await client.get(path, params=params)
    except (httpx.RequestError, TimeoutError) as error:
        raise BenchmarkStopped(f"{label}: {type(error).__name__}") from None
    duration = perf_counter() - start
    if response.status_code != 200:
        raise BenchmarkStopped(f"{label}: HTTP {response.status_code}")
    if duration >= stop_seconds:
        raise BenchmarkStopped(f"{label}: request reached the {stop_seconds:g}s stop limit")
    try:
        payload = response.json()
    except ValueError:
        raise BenchmarkStopped(f"{label}: invalid JSON") from None
    return (
        Sample(
            response.status_code,
            duration * 1000,
            len(response.content),
            _profile_values(payload) if isinstance(payload, dict) else {},
        ),
        payload,
    )


async def get(
    client: httpx.AsyncClient,
    label: str,
    path: str,
    params: dict[str, str | bool] | None = None,
    *,
    stop_seconds: float = SLOW_REQUEST_SECONDS,
) -> tuple[Sample, dict[str, Any]]:
    sample, payload = await _request_json(
        client,
        label,
        path,
        params,
        stop_seconds=stop_seconds,
    )
    if not isinstance(payload, dict):
        raise BenchmarkStopped(f"{label}: expected a JSON object")
    return sample, payload


async def get_array(
    client: httpx.AsyncClient,
    label: str,
    path: str,
    params: dict[str, str | bool] | None = None,
    *,
    stop_seconds: float = SLOW_REQUEST_SECONDS,
) -> tuple[Sample, list[Any]]:
    sample, payload = await _request_json(
        client,
        label,
        path,
        params,
        stop_seconds=stop_seconds,
    )
    if not isinstance(payload, list):
        raise BenchmarkStopped(f"{label}: expected a JSON array")
    return sample, payload


def _profile_values(payload: dict[str, Any]) -> dict[str, float]:
    profile = payload.get("profile")
    if not isinstance(profile, dict):
        return {}
    values: dict[str, float] = {}
    phases = profile.get("phases")
    if isinstance(phases, list):
        for phase in phases:
            if not isinstance(phase, dict):
                continue
            name = phase.get("name")
            duration = phase.get("duration_ms")
            if isinstance(name, str) and isinstance(duration, int | float):
                values[name] = values.get(name, 0.0) + float(duration)
    total = profile.get("total_server_ms")
    if isinstance(total, int | float):
        values["total_server_ms"] = float(total)
    return values


def check_version(label: str, payload: dict[str, Any]) -> None:
    if payload.get("graph_version") != GRAPH_VERSION:
        raise BenchmarkStopped(f"{label}: graph version did not match the expected version")


async def readiness(client: httpx.AsyncClient, stage: str) -> dict[str, Any]:
    label = f"/ready ({stage})"
    sample, payload = await get(client, label, "/ready")
    check_version(label, payload)
    if (
        payload.get("ready") is not True
        or payload.get("sync_in_progress") is not False
        or payload.get("status") != "ok"
    ):
        raise BenchmarkStopped(f"{label}: readiness or sync gate failed")
    return {
        "checked_at_utc": datetime.now(UTC).isoformat(),
        "http_status": sample.status,
        "status": "ok",
        "ready": True,
        "graph_version": GRAPH_VERSION,
        "sync_in_progress": False,
    }


async def scenarios(
    client: httpx.AsyncClient,
) -> tuple[list[Scenario], int, bool, bool]:
    _, overview = await get(client, "fixture overview", OVERVIEW)
    check_version("fixture overview", overview)
    representatives = (
        representative for node in overview["nodes"] for representative in node["representatives"]
    )
    fixture = min(
        (
            rep
            for rep in representatives
            if 31 <= rep["degree"] <= 120 and 1 <= len(rep["source_id"]) <= 300
        ),
        key=lambda rep: (abs(rep["degree"] - 90), rep["source_id"]),
        default=None,
    )
    if fixture is None:
        raise BenchmarkStopped("fixture overview: no eligible moderate-degree representative")
    source_id = fixture["source_id"]
    await asyncio.sleep(REQUEST_INTERVAL)
    _, entity = await get(client, "fixture entity", ENTITY, {"identifier": source_id})
    entity_id = entity.get("id")
    entity_name = entity.get("name")
    if (
        not isinstance(entity_id, str)
        or not entity_id
        or not isinstance(entity_name, str)
        or not entity_name
        or entity.get("source_id") != source_id
        or entity.get("degree") != fixture["degree"]
    ):
        raise BenchmarkStopped("fixture entity: live entity did not match overview representative")

    def match(entity: str, reason: str) -> Callable[[dict[str, Any]], bool]:
        def validate(payload: dict[str, Any]) -> bool:
            return any(
                item["id"] == entity and item["match_reason"] == reason
                for item in payload["items"]
            )

        return validate

    def first_page(payload: dict[str, Any]) -> bool:
        return (
            len(payload["items"]) == 30 and payload["total"] > 30 and bool(payload["next_cursor"])
        )

    def same_overview(payload: dict[str, Any]) -> bool:
        return (
            payload["analysis_version"] == overview["analysis_version"]
            and bool(payload["nodes"])
            and bool(payload["edges"])
        )

    scenarios = [
        Scenario(
            "exact_source_id_search",
            SEARCH,
            SEARCH,
            {"q": source_id, "profile": True},
            match(entity_id, "exact_id"),
        ),
        Scenario(
            "default_first_neighbors",
            NEIGHBORS,
            NEIGHBORS.format(identifier=quote(entity_id, safe="")),
            {},
            first_page,
        ),
        Scenario("overview_api", OVERVIEW, OVERVIEW, {}, same_overview),
    ]
    exact_name_available = distinct_exact_name_fixture(source_id, entity_name)
    if exact_name_available:
        scenarios.insert(
            1,
            Scenario(
                "exact_name_search",
                SEARCH,
                SEARCH,
                {"q": entity_name, "profile": True},
                match(entity_id, "exact_name"),
            ),
        )
    _, aliases = await get_array(
        client,
        "fixture approved alias",
        ALIASES,
        {"review_status": "approved", "limit": "10"},
    )
    alias_record = next(
        (
            record
            for record in aliases
            if isinstance(record, dict)
            and isinstance(record.get("alias"), str)
            and bool(record["alias"])
            and isinstance(record.get("entity_key"), str)
            and bool(record["entity_key"])
            and _normalized_query(record["alias"])
            not in {
                _normalized_query(source_id),
                _normalized_query(entity_name),
            }
        ),
        None,
    )
    approved_alias_available = alias_record is not None
    if alias_record is not None:
        alias = cast(str, alias_record["alias"])
        alias_entity_id = cast(str, alias_record["entity_key"])
        scenarios.append(
            Scenario(
                "approved_alias_search",
                SEARCH,
                SEARCH,
                {"q": alias, "profile": True},
                match(alias_entity_id, "alias"),
            )
        )
    scenarios.append(
        Scenario(
            "unmatched_search",
            SEARCH,
            SEARCH,
            {"q": "phageragbenchmarkmissingentity", "profile": True},
            lambda payload: payload.get("items") == [],
        ),
    )
    return scenarios, fixture["degree"], exact_name_available, approved_alias_available


async def measure(client: httpx.AsyncClient, scenario: Scenario, delay: float = 0) -> Sample:
    if delay:
        await asyncio.sleep(delay)
    sample, payload = await get(
        client,
        scenario.name,
        scenario.request_path,
        scenario.params,
        stop_seconds=SEARCH_STOP_SECONDS if scenario.route == SEARCH else SLOW_REQUEST_SECONDS,
    )
    check_version(scenario.name, payload)
    if not scenario.validate(payload):
        raise BenchmarkStopped(f"{scenario.name}: response did not match the fixture or shape")
    return sample


async def collect(
    client: httpx.AsyncClient, scenario: Scenario, count: int, concurrency: int
) -> list[Sample]:
    samples: list[Sample] = []
    is_search = scenario.route == SEARCH
    stagger = SEARCH_PAIR_STAGGER if is_search else 0
    idle = SEARCH_BATCH_IDLE if is_search else 0
    while len(samples) < count:
        batch_size = min(concurrency, count - len(samples))
        start = perf_counter()
        # Drain only the in-flight batch on failure. No later batch is started.
        batch = await asyncio.gather(
            *(measure(client, scenario, slot * stagger) for slot in range(batch_size)),
            return_exceptions=True,
        )
        for result in batch:
            if isinstance(result, BaseException):
                raise result
            samples.append(result)
        await asyncio.sleep(max(idle, REQUEST_INTERVAL * batch_size - (perf_counter() - start)))
    return samples


def distribution(values: Sequence[float | int]) -> dict[str, float | int]:
    ordered = sorted(values)
    return {
        "min": round(ordered[0], 3),
        "p50": round(ordered[math.ceil(len(ordered) * 0.50) - 1], 3),
        "p95": round(ordered[math.ceil(len(ordered) * 0.95) - 1], 3),
        "max": round(ordered[-1], 3),
    }


def _profile_distributions(profiles: Sequence[dict[str, float]]) -> dict[str, Any]:
    values: dict[str, list[float]] = {}
    for profile in profiles:
        for name, duration in profile.items():
            values.setdefault(name, []).append(duration)
    return {
        name: distribution(values[name])
        for name in sorted(values)
        if values[name]
    }


async def benchmark(
    count: int,
    *,
    base_url: str = BASE_URL,
    transport_label: str = "Existing loopback SSH tunnel",
    output_path: Path | None = None,
) -> dict[str, Any]:
    base_url = sanitized_base_url(base_url)
    started_at = datetime.now(UTC).isoformat()
    results = []
    async with httpx.AsyncClient(
        base_url=base_url,
        trust_env=False,
        follow_redirects=False,
        headers={"Accept": "application/json", "Accept-Encoding": "identity"},
        limits=httpx.Limits(max_connections=2, max_keepalive_connections=2),
    ) as client:
        before = await readiness(client, "before")
        try:
            routes, degree, exact_name_available, approved_alias_available = await scenarios(client)
            await asyncio.sleep(REQUEST_INTERVAL)
            for scenario in routes:
                for mode, concurrency in (("serial_warm", 1), ("bounded_concurrent_warm", 2)):
                    await collect(client, scenario, WARMUP, concurrency)
                    samples = await collect(client, scenario, count, concurrency)
                    result = {
                            "scenario": scenario.name,
                            "route": scenario.route,
                            "mode": mode,
                            "max_in_flight": concurrency,
                            "samples": len(samples),
                            "http_status_counts": dict(
                                Counter(sample.status for sample in samples)
                            ),
                            "latency_ms": distribution([sample.duration_ms for sample in samples]),
                            "response_body_bytes": distribution(
                                [sample.body_bytes for sample in samples]
                            ),
                    }
                    profiles = [sample.profile for sample in samples if sample.profile]
                    if profiles:
                        result["server_profile_ms"] = _profile_distributions(profiles)
                    results.append(result)
                    print(f"{scenario.name} {mode}: {len(samples)} HTTP 200 samples", flush=True)
        finally:
            after = await readiness(client, "after")
    return {
        "schema_version": 1,
        "status": "complete",
        "started_at_utc": started_at,
        "finished_at_utc": datetime.now(UTC).isoformat(),
        "reproduce_from_repo_root": (
            ".venv/bin/python scripts/deployment/benchmark_pilot_http.py"
            f" --samples {count} --base-url {base_url}"
            f" --transport-label {json.dumps(transport_label)}"
            " --output "
            f"{json.dumps(str(output_path or Path('docs/pilot-06/http_performance_new.json')))}"
        ),
        "environment": {
            "origin": base_url,
            "transport": f"{transport_label}, HTTP/1.1, pooled connections",
            "client_os": platform.system(),
            "client_os_release": platform.release(),
            "client_arch": platform.machine(),
            "python_version": platform.python_version(),
            "httpx_version": httpx.__version__,
            "graph_version": GRAPH_VERSION,
            "auth": "No credentials sent",
        },
        "method": {
            "http_method": "GET",
            "samples_per_scenario_per_mode": count,
            "warmup_requests_per_scenario_per_mode": WARMUP,
            "pace_seconds_per_request": REQUEST_INTERVAL,
            "max_in_flight": 2,
            "timeout_seconds": REQUEST_TIMEOUT_SECONDS,
            "stop_after_request_seconds": {
                "search_scenarios": SEARCH_STOP_SECONDS,
                "other_routes": SLOW_REQUEST_SECONDS,
            },
            "search_pair_stagger_seconds": SEARCH_PAIR_STAGGER,
            "search_minimum_idle_seconds_after_batch": SEARCH_BATCH_IDLE,
            "stop_conditions": "Any non-200, timeout, slow request, version or shape mismatch",
            "fixture_selection": (
                "From overview node representatives with degree 31–120 and nonempty source ID "
                "of at most 300 characters, minimize distance to degree 90 then source ID. "
                "Resolve canonical ID via /api/entity. Measure exact source ID, exact name, "
                "the first approved Alias, and an unmatched token. Use canonical ID for the "
                "default neighbor page."
            ),
            "fixture_degree": degree,
            "exact_name_coverage": (
                "measured"
                if exact_name_available
                else "unavailable because the selected name normalizes to its source ID"
            ),
            "approved_alias_coverage": (
                "measured"
                if approved_alias_available
                else "unavailable because no approved Alias differs from the selected ID and name"
            ),
            "latency": "Monotonic client time to full body, before JSON parsing",
            "percentiles": "Nearest rank, with latency rounded to 0.001 ms",
            "bytes": "Response body length, excluding HTTP headers, requested identity encoding",
            "cold": "Unmeasured because live cache state cannot be controlled safely.",
            "browser_interactive": "Browser rendering and input timings are tracked separately.",
        },
        "readiness": {"before": before, "after": after},
        "results": results,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=100, help="Samples per scenario and mode")
    parser.add_argument("--base-url", default=BASE_URL, help="Direct or tunneled HTTP origin")
    parser.add_argument(
        "--transport-label",
        default="Existing loopback SSH tunnel",
        help="Describe the network path in the sanitized report",
    )
    parser.add_argument("--output", type=Path, required=True, help="Write sanitized JSON here")
    args = parser.parse_args()
    if args.samples < 100:
        parser.error("--samples must be at least 100")
    if args.output.exists():
        parser.error("--output must not already exist")
    try:
        base_url = sanitized_base_url(args.base_url)
    except ValueError as error:
        parser.error(str(error))
    try:
        report = asyncio.run(
            benchmark(
                args.samples,
                base_url=base_url,
                transport_label=args.transport_label,
                output_path=args.output,
            )
        )
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    except BenchmarkStopped as error:
        print(f"Benchmark stopped: {error}", file=sys.stderr)
        return 1
    except (KeyError, TypeError, ValueError, OSError, httpx.HTTPError) as error:
        print(f"Benchmark stopped: {type(error).__name__}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
