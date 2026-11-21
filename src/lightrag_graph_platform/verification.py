"""Read the entire desired Neo4j projection using bounded, indexed lookups."""

from __future__ import annotations

import hashlib
import json
import resource
import sys
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from itertools import batched
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from lightrag_graph_platform.graph_store import GraphStore
from lightrag_graph_platform.io import read_json, sha256_file, write_json_atomic
from lightrag_graph_platform.ledger import Ledger, duckdb_resource_settings
from lightrag_graph_platform.models import GraphCounts, SnapshotManifest

BATCH_SIZE = 1_000


async def verify_graph(
    ledger: Ledger,
    dataset: str,
    version: str,
    store: GraphStore,
    *,
    workspace: Path,
    build_path: Path | None = None,
    import_version: bool = False,
    expected_nodes: int | None = None,
    expected_edges: int | None = None,
) -> tuple[GraphCounts, dict[str, Any]]:
    duckdb_memory_limit, duckdb_threads = duckdb_resource_settings()
    # Unique directories avoid competing read-only runs overwriting each other's report.
    run = workspace / f"{datetime.now(UTC):%Y%m%dT%H%M%S}-{uuid4().hex[:12]}"
    run.mkdir(parents=True, mode=0o700)
    report_path = run / "verification_report.json"
    report: dict[str, Any] = {
        "status": "INCOMPLETE",
        "started_at": datetime.now(UTC).isoformat(),
        "dataset_id": dataset,
        "graph_version": version,
        "per_record_graph_version_checked": import_version,
        "batch_size": BATCH_SIZE,
        "concurrency": 1,
        "duckdb_threads": duckdb_threads,
        "duckdb_memory_limit": duckdb_memory_limit,
        "report_path": str(report_path),
        "progress_path": str(run / "progress.jsonl"),
        "mismatches_path": str(run / "mismatches.jsonl"),
    }
    write_json_atomic(report_path, report)
    started = time.monotonic()
    cpu_started = time.process_time()
    try:
        report["verifier_sha256"] = {
            name: sha256_file(Path(__file__).with_name(name))
            for name in ("verification.py", "ledger.py", "graph_store.py", "cli.py")
        }
        ledger.connection.execute(f"SET memory_limit = '{duckdb_memory_limit}'")
        ledger.connection.execute(f"SET threads = {duckdb_threads}")
        ledger.connection.execute("SET preserve_insertion_order = false")
        ledger.connection.execute("SET temp_directory = ?", [str(run / "duckdb-tmp")])
        counts = ledger.current_counts(dataset)
        report["ledger_counts"] = counts.model_dump()
        report["baseline_matches"] = (
            expected_nodes is None or expected_nodes == counts.nodes
        ) and (expected_edges is None or expected_edges == counts.edges)
        report.update(_snapshot_metadata(ledger, dataset, counts, build_path, import_version))
        report["database"] = await store.verification_database()
        report.update(await store.verify_counts(nodes=counts.nodes, edges=counts.edges))
        write_json_atomic(report_path, report)

        fingerprint = hashlib.sha256()
        scans: tuple[tuple[Literal["entity", "edge"], str, Iterator[dict[str, Any]]], ...] = (
            ("entity", "id", ledger.verification_entities(dataset, BATCH_SIZE)),
            ("edge", "edge_key", ledger.verification_edges(dataset, BATCH_SIZE)),
        )
        with (
            (run / "progress.jsonl").open("x", encoding="utf-8") as progress,
            (run / "mismatches.jsonl").open("x", encoding="utf-8") as details,
        ):
            for kind, key, expected_rows in scans:
                scanned = 0
                mismatches = 0
                missing = 0
                for page in batched(expected_rows, BATCH_SIZE):
                    page_started = time.monotonic()
                    expected = {str(row[key]): row for row in page}
                    for row in page:
                        encoded = json.dumps(
                            [kind, row], ensure_ascii=False, sort_keys=True, separators=(",", ":")
                        )
                        fingerprint.update(encoded.encode("utf-8") + b"\n")
                    differences = await store.verify_snapshot_batch(
                        kind=kind,
                        expected=expected,
                        graph_version=version if import_version else None,
                    )
                    for difference in differences:
                        details.write(json.dumps({"kind": kind, **difference}) + "\n")
                    details.flush()
                    scanned += len(expected)
                    mismatches += len(differences)
                    missing += sum(row["reason"] == "missing" for row in differences)
                    progress.write(
                        json.dumps(
                            {
                                "kind": kind,
                                "first_key": next(iter(expected)),
                                "last_key": next(reversed(expected)),
                                "batch_size": len(expected),
                                "scanned": scanned,
                                "mismatches": mismatches,
                                "duration_seconds": round(time.monotonic() - page_started, 3),
                            }
                        )
                        + "\n"
                    )
                    progress.flush()
                report[f"{kind}_scanned"] = scanned
                report[f"{kind}_mismatches"] = mismatches
                report[f"{kind}_missing"] = missing
            report["projection_sha256"] = fingerprint.hexdigest()
            for kind, count_key in (("entity", "actual_nodes"), ("edge", "actual_edges")):
                matched_keys = report[f"{kind}_scanned"] - report[f"{kind}_missing"]
                surplus = max(0, report[count_key] - matched_keys)
                report[f"{kind}_surplus_records"] = surplus
                if surplus:
                    details.write(
                        json.dumps(
                            {
                                "kind": kind,
                                "reason": "surplus_records",
                                "count": surplus,
                            }
                        )
                        + "\n"
                    )
        report["verified"] = bool(
            report["nodes_match"]
            and report["edges_match"]
            and report["baseline_matches"]
            and report["entity_scanned"] == counts.nodes
            and report["edge_scanned"] == counts.edges
            and report["entity_mismatches"] == 0
            and report["edge_mismatches"] == 0
        )
        report["status"] = "PASSED" if report["verified"] else "FAILED"
        report["exit_code"] = 0 if report["verified"] else 1
    except BaseException as error:
        report["error_type"] = type(error).__name__
        report["verified"] = False
        report["exit_code"] = 2
        raise
    finally:
        usage = resource.getrusage(resource.RUSAGE_SELF)
        report.update(
            ended_at=datetime.now(UTC).isoformat(),
            duration_seconds=round(time.monotonic() - started, 3),
            process_cpu_seconds=round(time.process_time() - cpu_started, 3),
            process_peak_rss_bytes=usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
            container_memory_peak_bytes=_container_memory_peak(),
        )
        write_json_atomic(report_path, report)
    return counts, report


def _snapshot_metadata(
    ledger: Ledger, dataset: str, counts: GraphCounts, build_path: Path | None, required: bool
) -> dict[str, Any]:
    manifest_cache: dict[Path, tuple[SnapshotManifest, str]] = {}
    snapshots: list[dict[str, str]] = []
    for shard, snapshot, path, graph_sha in ledger.verification_snapshots(dataset):
        if path not in manifest_cache:
            manifest_cache[path] = (
                SnapshotManifest.model_validate(read_json(path)),
                sha256_file(path),
            )
        manifest, manifest_sha = manifest_cache[path]
        if manifest.dataset_id != dataset or not any(
            item.shard_id == shard
            and item.snapshot_id == snapshot
            and any(file.role == "graph" and file.sha256 == graph_sha for file in item.files)
            for item in manifest.shards
        ):
            raise RuntimeError("manifest does not identify the ledger snapshot")
        snapshots.append(
            {
                "shard": shard,
                "snapshot_id": snapshot,
                "manifest_id": manifest.snapshot_id,
                "manifest_path": str(path),
                "manifest_sha256": manifest_sha,
                "graph_sha256": graph_sha,
            }
        )
    if not snapshots:
        raise RuntimeError("the ledger has no snapshots for verification")
    result: dict[str, Any] = {"snapshots": snapshots}
    if build_path is None:
        for candidate in (
            ledger.path.parent / "graph-build/neo4j-import/build-report.json",
            ledger.path.parent / "neo4j-import/build-report.json",
        ):
            if candidate.is_file():
                build_path = candidate
                break
    if build_path is None:
        if required:
            raise RuntimeError("build report required for first publication; pass --build-report")
        return result
    build = read_json(build_path)
    matching = (
        build["dataset_id"] == dataset
        and {item["manifest_id"] for item in snapshots} == {build["snapshot_id"]}
        and set(build["shards"]) == {item["shard"] for item in snapshots}
        and build["counts"] == counts.model_dump()
    )
    if required and not matching:
        raise RuntimeError("build report does not match the ledger snapshots and counts")
    result["build_report"] = {
        "path": str(build_path),
        "sha256": sha256_file(build_path),
        "matches": matching,
    }
    return result


def _container_memory_peak() -> int | None:
    for path in (
        Path("/sys/fs/cgroup/memory.peak"),
        Path("/sys/fs/cgroup/memory/memory.max_usage_in_bytes"),
    ):
        try:
            return int(path.read_text().strip())
        except (OSError, ValueError):
            continue
    return None
