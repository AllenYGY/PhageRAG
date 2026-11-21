#!/usr/bin/env python3
r"""Read-only shard 06 Gate 3 acceptance check. Run with the project Python environment.

    python scripts/deployment/pilot_evidence_e2e.py --source-root /source \
        --ledger /app/var/lightrag-ledger.duckdb --base-url http://127.0.0.1:9680

Set LGP_READ_TOKEN in the environment when the API requires it. The original KV
shard directory must be accessible on this machine. Output is redacted JSON.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sys
from collections import Counter
from collections.abc import Generator
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, cast
from urllib.parse import quote, urlsplit

import duckdb
import httpx

from lightrag_graph_platform.graphml import iter_graphml
from lightrag_graph_platform.identity import edge_key, entity_key, relation_evidence_key
from lightrag_graph_platform.io import iter_json_records
from lightrag_graph_platform.models import EdgeOccurrence, NodeOccurrence

SHARD = "06"
MAX_SAMPLE = 50

# Sample resolved refs round-robin by mapping provenance and shard-local edge
# fan-out. Take one ref per edge per stratum before taking another from that edge.
# Compute offsets separately in the public API's order, including other published
# shards and unresolved refs. A limit of one keeps the HTTP text retrieval bounded.
SAMPLE_SQL = """
WITH pilot AS (
    SELECT r.*, count(*) OVER (PARTITION BY object_key) AS fanout
    FROM evidence_refs r
    JOIN published_snapshots s USING (dataset_id, shard_id, snapshot_id)
    WHERE r.dataset_id = $dataset AND r.shard_id = $shard AND r.object_kind = 'relation'
), ranked AS (
    SELECT *, CASE WHEN fanout = 1 THEN 'single' ELSE 'multiple' END AS cardinality,
           sha256(object_key || ':' || chunk_id) AS pick,
           row_number() OVER (
               PARTITION BY mapping_source, object_key
               ORDER BY pick, chunk_id
           ) AS edge_pick
    FROM pilot
    WHERE status = 'resolved'
), sampled AS (
    SELECT *, row_number() OVER (
        PARTITION BY mapping_source, cardinality
        ORDER BY edge_pick, pick, object_key, chunk_id
    ) AS stratum_pick
    FROM ranked
    ORDER BY stratum_pick, mapping_source, cardinality, object_key, chunk_id
    LIMIT $sample_size
), positions AS (
    SELECT object_key, shard_id, chunk_id, status,
           row_number() OVER (
               PARTITION BY object_key ORDER BY status, shard_id, chunk_id
           ) - 1 AS page_offset,
           count(*) OVER (PARTITION BY object_key) AS total
    FROM evidence_refs r
    JOIN published_snapshots s USING (dataset_id, shard_id, snapshot_id)
    WHERE r.dataset_id = $dataset AND r.object_kind = 'relation'
      AND r.object_key IN (SELECT object_key FROM sampled)
)
SELECT r.object_key, r.chunk_id, r.document_id, r.mapping_source, r.cardinality,
       p.page_offset, p.total, e.source_id, e.target_id, e.source_key, e.target_key
FROM sampled r
JOIN positions p USING (object_key, shard_id, chunk_id, status)
LEFT JOIN LATERAL (
    SELECT source_id, target_id, source_key, target_key
    FROM edge_occurrences e
    WHERE e.dataset_id = r.dataset_id AND e.shard_id = r.shard_id
      AND e.snapshot_id = r.snapshot_id AND e.edge_key = r.object_key
    ORDER BY source_id, target_id, source_key, target_key
    LIMIT 1
) e ON true
ORDER BY r.stratum_pick, r.mapping_source, r.cardinality, r.object_key, r.chunk_id
"""


@dataclass(frozen=True)
class Reference:
    edge_id: str
    chunk_id: str
    document_id: str
    mapping_source: str
    cardinality: str
    offset: int
    total: int
    source_id: str | None
    target_id: str | None
    source_key: str | None
    target_key: str | None

    @property
    def stratum(self) -> str:
        return f"{self.mapping_source}/{self.cardinality}"


class CheckFailure(Exception):
    def __init__(self, status: str, http_status: int | None = None) -> None:
        self.status = status
        self.http_status = http_status


def published_sample(path: Path, dataset: str, size: int) -> tuple[str, str, list[Reference]]:
    # Ledger's normal advisory-lock wrapper can create a sidecar on open.
    with (
        TemporaryDirectory(prefix="lgp-pilot-evidence-") as scratch,
        duckdb.connect(
            str(path),
            read_only=True,
            config={"threads": 2, "memory_limit": "1GiB", "temp_directory": scratch},
        ) as connection,
    ):
        connection.begin()
        published = connection.execute(
            """
            SELECT v.graph_version, s.snapshot_id
            FROM published_versions v
            JOIN published_snapshots s USING (dataset_id)
            WHERE v.dataset_id = ? AND s.shard_id = ?
            """,
            [dataset, SHARD],
        ).fetchone()
        if published is None or published[0] == "unpublished":
            raise CheckFailure("pilot_shard_unpublished")
        rows = connection.execute(
            SAMPLE_SQL, {"dataset": dataset, "shard": SHARD, "sample_size": size}
        ).fetchall()
    if not rows:
        raise CheckFailure("no_resolved_relationship_refs")
    return published[0], published[1], [Reference(*row) for row in rows]


def selected_records(path: Path, wanted: set[str]) -> dict[str, dict[str, Any]]:
    if not wanted:
        return {}
    records = {}
    with closing(cast(Generator[tuple[str, dict[str, Any]]], iter_json_records(path))) as stream:
        for key, record in stream:
            if key in wanted:
                records[key] = record
                if len(records) == len(wanted):
                    break
    return records


@dataclass(frozen=True)
class OriginalEvidence:
    chunks: dict[str, dict[str, Any]]
    documents: set[str]
    processed: set[str]
    relation_mappings: dict[str, dict[str, Any]]
    fallback_refs: set[tuple[str, str]]


def original_evidence(store: Path, dataset: str, refs: list[Reference]) -> OriginalEvidence:
    chunks = selected_records(store / "kv_store_text_chunks.json", {ref.chunk_id for ref in refs})
    document_ids = {str(chunk.get("full_doc_id") or "") for chunk in chunks.values()}
    documents = selected_records(store / "kv_store_full_docs.json", document_ids)
    statuses = selected_records(store / "kv_store_doc_status.json", document_ids)
    relation_keys = {
        key
        for ref in refs
        if ref.source_id is not None and ref.target_id is not None
        for key in (
            relation_evidence_key(ref.source_id, ref.target_id),
            f"{ref.source_id}<SEP>{ref.target_id}",
        )
    }
    mappings = selected_records(store / "kv_store_relation_chunks.json", relation_keys)
    pending = {
        (ref.edge_id, ref.chunk_id) for ref in refs if ref.mapping_source == "graphml_fallback"
    }
    fallback_refs: set[tuple[str, str]] = set()
    if pending:
        wanted_edges = {edge_id for edge_id, _ in pending}
        with closing(
            cast(
                Generator[NodeOccurrence | EdgeOccurrence],
                iter_graphml(store / "graph_chunk_entity_relation.graphml", dataset, SHARD),
            )
        ) as stream:
            for occurrence in stream:
                if not isinstance(occurrence, EdgeOccurrence):
                    continue
                key = edge_key(
                    dataset,
                    entity_key(dataset, occurrence.source_id),
                    entity_key(dataset, occurrence.target_id),
                )
                if key not in wanted_edges:
                    continue
                matches = {(key, chunk_id) for chunk_id in occurrence.source_chunk_ids} & pending
                fallback_refs.update(matches)
                pending.difference_update(matches)
                if not pending:
                    break
    return OriginalEvidence(
        chunks=chunks,
        documents=set(documents),
        processed={
            key
            for key, row in statuses.items()
            if str(row.get("status") or "").strip().lower() == "processed"
        },
        relation_mappings=mappings,
        fallback_refs=fallback_refs,
    )


def get_json(
    client: httpx.Client, route: str, params: dict[str, str | int], stage: str, version: str
) -> dict[str, Any]:
    try:
        response = client.get(route, params=params)
    except httpx.RequestError:
        raise CheckFailure(f"{stage}_request_failed") from None
    if response.status_code != 200:
        raise CheckFailure(f"{stage}_http_error", response.status_code)
    try:
        payload = response.json()
    except (ValueError, UnicodeError):
        raise CheckFailure(f"{stage}_invalid_json", 200) from None
    if not isinstance(payload, dict):
        raise CheckFailure(f"{stage}_invalid_response", 200)
    if payload.get("graph_version") != version:
        raise CheckFailure(f"{stage}_graph_version_mismatch", 200)
    return payload


def check_edge(client: httpx.Client, ref: Reference, version: str) -> None:
    if not ref.source_key or not ref.target_key:
        raise CheckFailure("ledger_edge_occurrence_missing")
    if ref.source_key == ref.target_key:
        # The path API returns zero hops for identical endpoints.
        page = get_json(
            client,
            f"/api/entities/{quote(ref.source_key, safe='')}/neighbors",
            {"limit": 100, "sort": "stable"},
            "edge",
            version,
        )
        edges = page.get("items")
        id_field, source_field, target_field = "edge_key", "start_id", "end_id"
    else:
        for source, target in ((ref.source_key, ref.target_key), (ref.target_key, ref.source_key)):
            page = get_json(
                client,
                "/api/graph/path",
                {"source": source, "target": target, "max_hops": 1, "edge_budget": 2500},
                "edge",
                version,
            )
            # The other endpoint may have fewer neighbors within the public edge budget.
            if page.get("truncated") is not True:
                break
        edges = page.get("edges")
        id_field, source_field, target_field = "id", "source", "target"
    if not isinstance(edges, list):
        raise CheckFailure("edge_invalid_response", 200)
    for edge in edges:
        if not isinstance(edge, dict) or edge.get(id_field) != ref.edge_id:
            continue
        endpoints = (edge.get(source_field), edge.get(target_field))
        shards = edge.get("relationship_source_shards")
        if endpoints not in ((ref.source_key, ref.target_key), (ref.target_key, ref.source_key)):
            raise CheckFailure("edge_endpoints_mismatch", 200)
        if not isinstance(shards, list) or SHARD not in shards:
            raise CheckFailure("edge_source_shard_mismatch", 200)
        if edge.get("evidence_count") != ref.total:
            raise CheckFailure("edge_evidence_count_mismatch", 200)
        return
    status = "edge_search_truncated" if page.get("truncated") is True else "edge_missing"
    raise CheckFailure(status, 200)


def check_reference(
    client: httpx.Client, ref: Reference, original: OriginalEvidence, version: str
) -> str:
    payload = get_json(
        client,
        f"/api/relationships/{quote(ref.edge_id, safe='')}/evidence",
        {"limit": 1, "offset": ref.offset},
        "evidence",
        version,
    )
    items = payload.get("items")
    if (
        payload.get("total") != ref.total
        or payload.get("returned") != 1
        or payload.get("truncated") is not (ref.offset + 1 < ref.total)
        or not isinstance(items, list)
        or len(items) != 1
        or not isinstance(items[0], dict)
    ):
        raise CheckFailure("evidence_page_mismatch", 200)
    item = items[0]
    expected_identity = {
        "object_kind": "relation",
        "object_key": ref.edge_id,
        "shard_id": SHARD,
        "chunk_id": ref.chunk_id,
        "document_id": ref.document_id,
        "status": "resolved",
    }
    for field, expected in expected_identity.items():
        if item.get(field) != expected:
            raise CheckFailure(f"evidence_{field}_mismatch", 200)

    chunk = original.chunks.get(ref.chunk_id)
    if chunk is None:
        raise CheckFailure("original_chunk_missing")
    if (
        not ref.document_id
        or chunk.get("full_doc_id") != ref.document_id
        or ref.document_id not in original.documents
        or ref.document_id not in original.processed
    ):
        raise CheckFailure("original_document_mismatch")
    if ref.source_id is None or ref.target_id is None:
        raise CheckFailure("ledger_edge_occurrence_missing")
    mapping = original.relation_mappings.get(
        relation_evidence_key(ref.source_id, ref.target_id),
        original.relation_mappings.get(f"{ref.source_id}<SEP>{ref.target_id}"),
    )
    if ref.mapping_source == "authoritative" and mapping is not None:
        chunk_ids = mapping.get("chunk_ids")
        supported = isinstance(chunk_ids, list) and ref.chunk_id in chunk_ids
    else:
        supported = (
            ref.mapping_source == "graphml_fallback"
            and mapping is None
            and (ref.edge_id, ref.chunk_id) in original.fallback_refs
        )
    if not supported:
        raise CheckFailure("original_relationship_mapping_mismatch")
    if item.get("file_path") != str(chunk.get("file_path") or ""):
        raise CheckFailure("evidence_path_mismatch", 200)
    content = chunk.get("content")
    if not isinstance(content, str) or not content:
        raise CheckFailure("original_text_missing")
    if item.get("content") != content:
        raise CheckFailure("evidence_text_mismatch", 200)
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--ledger",
        type=Path,
        default=os.environ.get("LGP_LEDGER_PATH", "var/lightrag-ledger.duckdb"),
    )
    parser.add_argument("--source-root", type=Path, default="/source")
    parser.add_argument("--base-url", default="http://127.0.0.1:9680")
    parser.add_argument(
        "--dataset", default=os.environ.get("LGP_DATASET_ID", "lightrag-biomedical")
    )
    parser.add_argument("--sample-size", type=int, choices=range(1, MAX_SAMPLE + 1), default=50)
    parser.add_argument("--timeout", type=float, default=25.0, help="HTTP timeout in seconds")
    args = parser.parse_args()

    report: dict[str, Any] = {"gate": 3, "shard_id": SHARD, "status": "failed"}
    stage = "configuration"
    try:
        url = urlsplit(args.base_url)
        if (
            url.scheme not in {"http", "https"}
            or not url.hostname
            or url.username is not None
            or url.query
            or url.fragment
            or not math.isfinite(args.timeout)
            or args.timeout <= 0
        ):
            raise CheckFailure("invalid_configuration")
        stage = "ledger"
        version, snapshot, refs = published_sample(args.ledger, args.dataset, args.sample_size)
        print(f"selected {len(refs)} published references", file=sys.stderr, flush=True)
        report.update(
            dataset_id=args.dataset,
            graph_version=version,
            snapshot_id=snapshot,
            sampled=len(refs),
            strata=dict(Counter(ref.stratum for ref in refs)),
        )
        stage = "source"
        original = original_evidence(
            args.source_root / f"rag_storage_shard_{SHARD}", args.dataset, refs
        )
        print("loaded source snapshots for the sample", file=sys.stderr, flush=True)
        stage = "http"
        checks = []
        edge_checks: dict[str, CheckFailure | None] = {}
        token = os.environ.get("LGP_READ_TOKEN")
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        with httpx.Client(
            base_url=args.base_url,
            headers=headers,
            timeout=args.timeout,
            trust_env=False,
            follow_redirects=False,
        ) as client:
            for ref in refs:
                result: dict[str, Any] = {
                    "edge_id": ref.edge_id,
                    "chunk_id": ref.chunk_id,
                    "document_id": ref.document_id,
                    "stratum": ref.stratum,
                }
                if ref.edge_id not in edge_checks:
                    try:
                        check_edge(client, ref, version)
                    except CheckFailure as failure:
                        edge_checks[ref.edge_id] = failure
                    else:
                        edge_checks[ref.edge_id] = None
                try:
                    edge_failure = edge_checks[ref.edge_id]
                    if edge_failure is not None:
                        raise edge_failure
                    result["text_sha256"] = check_reference(client, ref, original, version)
                    result["status"] = "passed"
                except CheckFailure as failure:
                    result["status"] = failure.status
                    if failure.http_status is not None:
                        result["http_status"] = failure.http_status
                checks.append(result)
        passed = sum(check["status"] == "passed" for check in checks)
        report.update(passed=passed, failed=len(checks) - passed, checks=checks)
        if passed == len(refs):
            report["status"] = "passed"
    except CheckFailure as failure:
        report["failure"] = failure.status
    except Exception as failure:
        # Parser, HTTP, and database exception messages can include source data or secrets.
        report.update(failure=f"{stage}_error", error_type=type(failure).__name__)
    print(json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
