"""Deterministic search-evaluation generation and ranking metrics."""

from __future__ import annotations

import csv
import math
import random
import re
import time
from dataclasses import dataclass
from pathlib import Path

import httpx

from lightrag_graph_platform.ledger import Ledger


@dataclass(frozen=True)
class EvaluationRow:
    query: str
    expected_source_ids: tuple[str, ...]
    case_type: str

    @property
    def expected_source_id(self) -> str:
        return self.expected_source_ids[0] if self.expected_source_ids else ""


@dataclass(frozen=True)
class EvaluationReport:
    queries: int
    recall_at_10: float
    mrr_at_10: float
    ndcg_at_10: float
    exact_match_rate: float
    empty_result_rate: float
    evidence_traceability_rate: float
    isolated_entity_recall: float
    negative_case_accuracy: float
    latency_p50_ms: float
    latency_p95_ms: float


def generate_evaluation_queries(
    ledger_path: Path,
    dataset_id: str,
    output: Path,
    *,
    count: int = 200,
    seed: int = 42,
) -> list[EvaluationRow]:
    if count < 4:
        raise ValueError("at least four evaluation rows are required")
    ledger = Ledger(ledger_path, read_only=True)
    try:
        rows = ledger.connection.execute(
            """
            WITH current_entity AS (
              SELECT e.entity_key, e.source_id, min(e.name) AS name
              FROM entity_occurrences e
              JOIN current_snapshots c USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
              GROUP BY e.entity_key, e.source_id
            ),
            current_edge AS (
              SELECT edge_key, least(source_key, target_key) AS first_key,
                     greatest(source_key, target_key) AS second_key
              FROM edge_occurrences e
              JOIN current_snapshots c USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
              GROUP BY edge_key
            ),
            incident AS (
              SELECT first_key AS entity_key FROM current_edge
              UNION ALL
              SELECT second_key AS entity_key FROM current_edge
            ),
            degree AS (
              SELECT entity_key, count(*) AS degree
              FROM incident GROUP BY entity_key
            )
            SELECT e.entity_key, e.source_id, e.name,
                   min(coalesce(e.description, '')) AS description,
                   coalesce(d.degree, 0) AS degree
            FROM current_entity e LEFT JOIN degree d USING (entity_key)
            ORDER BY degree DESC, source_id
            """,
            [dataset_id, dataset_id],
        ).fetchall()
    finally:
        ledger.close()
    if not rows:
        raise ValueError("the current graph has no entities")

    hub_count = min(max(1, count // 5), len(rows))
    remaining = rows[hub_count:]
    rng = random.Random(seed)
    rng.shuffle(remaining)
    rare = [row for row in remaining if int(row[4]) <= 1]
    isolated = [row for row in remaining if int(row[4]) == 0]
    ordinary = [row for row in remaining if int(row[4]) > 1]
    candidates = (rare + ordinary)[: max(count - hub_count, 1)]
    by_name: dict[str, list[str]] = {}
    for row in rows:
        by_name.setdefault(str(row[2]).strip().casefold(), []).append(str(row[1]))
    ambiguous = [
        (name, tuple(source_ids))
        for name, source_ids in by_name.items()
        if name and len(set(source_ids)) > 1
    ]

    result: list[EvaluationRow] = []
    case_types = (
        "exact_id",
        "exact_name",
        "case_variant",
        "punctuation_variant",
        "descriptive_tokens",
        "rare_exact",
        "isolated_exact",
        "ambiguous_name",
        "negative",
    )
    for index in range(count):
        case_type = case_types[index % len(case_types)]
        fallback = rows[index % len(rows)]
        selected = candidates[index % len(candidates)]
        source_id = str(selected[1])
        name = str(selected[2])
        description = str(selected[3])
        query = source_id
        expected_source_ids: tuple[str, ...] = (source_id,)

        if case_type == "exact_name":
            query = name
        elif case_type == "case_variant":
            query = _case_variant(name)
        elif case_type == "punctuation_variant":
            query = _punctuation_variant(name)
        elif case_type == "descriptive_tokens":
            query = _descriptive_query(description)
            if not query:
                query = _punctuation_variant(name)
        elif case_type == "rare_exact" and rare:
            rare_row = rare[index % len(rare)]
            query = str(rare_row[1])
            source_id = str(rare_row[1])
        elif case_type == "isolated_exact" and isolated:
            isolated_row = isolated[index % len(isolated)]
            query = str(isolated_row[1])
            source_id = str(isolated_row[1])
        elif case_type == "ambiguous_name" and ambiguous:
            ambiguous_name, ambiguous_sources = ambiguous[index % len(ambiguous)]
            query = ambiguous_name
            source_id = ambiguous_sources[0]
            expected_source_ids = ambiguous_sources
        elif case_type == "negative":
            query = f"no-such-biomedical-entity-{seed}-{index}"
            source_id = ""
            expected_source_ids = ()
        elif case_type == "exact_id":
            query = source_id
        else:
            query = str(fallback[1])
            source_id = str(fallback[1])
        result.append(
            EvaluationRow(
                query=query,
                expected_source_ids=expected_source_ids,
                case_type=case_type,
            )
        )
    _write_rows(output, result)
    return result


async def evaluate(
    api_url: str,
    questions: Path,
    *,
    request_timeout: float = 20.0,
) -> EvaluationReport:
    rows = read_evaluation_rows(questions)
    reciprocal_ranks: list[float] = []
    ndcg_values: list[float] = []
    recalls: list[float] = []
    empty_results: list[bool] = []
    traceable_results: list[bool] = []
    isolated_results: list[bool] = []
    negative_results: list[bool] = []
    latencies_ms: list[float] = []
    exact_match = 0
    async with httpx.AsyncClient(timeout=request_timeout) as client:
        for row in rows:
            started = time.monotonic()
            response = await client.get(
                f"{api_url.rstrip('/')}/api/entities/search",
                params={"q": row.query, "limit": 10},
            )
            latencies_ms.append((time.monotonic() - started) * 1000)
            response.raise_for_status()
            payload = response.json()
            items = payload.get("items", [])
            source_ids = [str(item.get("source_id")) for item in items]
            rank = next(
                (
                    index + 1
                    for index, source_id in enumerate(source_ids)
                    if source_id in row.expected_source_ids
                ),
                None,
            )
            empty_results.append(not items)
            recalls.append(1.0 if rank else 0.0)
            reciprocal_ranks.append(1.0 / rank if rank else 0.0)
            gain = 1.0 / math.log2(rank + 1) if rank is not None else 0.0
            ndcg_values.append(gain if rank else 0.0)
            if rank == 1:
                exact_match += 1
            if rank and items:
                traceable_results.append(
                    int(items[rank - 1].get("evidence_count") or 0) > 0
                )
            if row.case_type == "isolated_exact":
                isolated_results.append(bool(rank))
            if row.case_type == "negative":
                negative_results.append(not items)
    query_count = len(rows)
    return EvaluationReport(
        queries=query_count,
        recall_at_10=sum(recalls) / query_count,
        mrr_at_10=sum(reciprocal_ranks) / query_count,
        ndcg_at_10=sum(ndcg_values) / query_count,
        exact_match_rate=exact_match / query_count,
        empty_result_rate=sum(empty_results) / query_count,
        evidence_traceability_rate=(
            sum(traceable_results) / len(traceable_results)
            if traceable_results
            else 0.0
        ),
        isolated_entity_recall=(
            sum(isolated_results) / len(isolated_results)
            if isolated_results
            else 0.0
        ),
        negative_case_accuracy=(
            sum(negative_results) / len(negative_results)
            if negative_results
            else 0.0
        ),
        latency_p50_ms=_percentile(latencies_ms, 0.50),
        latency_p95_ms=_percentile(latencies_ms, 0.95),
    )


def read_evaluation_rows(path: Path) -> list[EvaluationRow]:
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        required = {"query", "case_type"}
        if not required.issubset(reader.fieldnames or []):
            raise ValueError(f"evaluation CSV must contain {sorted(required)}")
        if not {"expected_source_id", "expected_source_ids"}.intersection(
            reader.fieldnames or []
        ):
            raise ValueError("evaluation CSV must contain an expected source ID field")
        result: list[EvaluationRow] = []
        for row in reader:
            raw_ids = row.get("expected_source_ids") or row.get("expected_source_id") or ""
            result.append(
                EvaluationRow(
                    query=str(row["query"]),
                    expected_source_ids=tuple(
                        item.strip() for item in raw_ids.split("|") if item.strip()
                    ),
                    case_type=str(row["case_type"]),
                )
            )
        return result


def _write_rows(path: Path, rows: list[EvaluationRow]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["query", "expected_source_ids", "case_type"])
        for row in rows:
            writer.writerow(
                [
                    row.query,
                    "|".join(row.expected_source_ids),
                    row.case_type,
                ]
            )
    temporary.replace(path)


def _case_variant(value: str) -> str:
    variant = value.swapcase()
    return variant if variant != value else value.upper()


def _punctuation_variant(value: str) -> str:
    transformed = re.sub(r"[^0-9A-Za-z]+", "-", value).strip("-")
    return transformed or value


def _descriptive_query(value: str) -> str:
    stop_words = {
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "by",
        "for",
        "from",
        "in",
        "is",
        "of",
        "on",
        "or",
        "that",
        "the",
        "this",
        "to",
        "was",
        "were",
        "with",
    }
    tokens = [
        token
        for token in re.findall(r"[A-Za-z0-9][A-Za-z0-9._-]{2,}", value.casefold())
        if token not in stop_words
    ]
    return " ".join(sorted(tokens, key=lambda token: (-len(token), token))[:4])


def _percentile(values: list[float], quantile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, math.ceil(len(ordered) * quantile) - 1)
    return round(ordered[index], 2)
