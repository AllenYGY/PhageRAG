"""Shard capacity inspection and new-shard creation threshold advisor."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from lightrag_graph_platform.ledger import Ledger

_SHARD_DIR_PATTERN = re.compile(r"^rag_storage_shard_([0-9A-Za-z_-]+)$")

ShardStatus = Literal["OK", "PREPARE_NEW_SHARD", "SEAL_NOW"]


@dataclass(frozen=True)
class CapacityThresholds:
    soft_entities: int = 250_000
    hard_entities: int = 350_000
    soft_graphml_mb: float = 500.0
    hard_graphml_mb: float = 800.0
    soft_docs: int = 8_000
    hard_docs: int = 12_000


DEFAULT_THRESHOLDS = CapacityThresholds()


def inspect_shard_capacity(
    *,
    source_root: Path | None = None,
    ledger_path: Path | None = None,
    dataset_id: str | None = None,
    thresholds: CapacityThresholds = DEFAULT_THRESHOLDS,
) -> dict[str, Any]:
    """Evaluate per-shard size/counts and recommend whether to open a new shard."""
    if source_root is None and ledger_path is None:
        raise ValueError("at least one of source_root or ledger_path is required")

    disk_stats = _scan_source_root(source_root) if source_root is not None else {}
    ledger_stats = (
        _scan_ledger(ledger_path, dataset_id)
        if ledger_path is not None and dataset_id is not None and ledger_path.is_file()
        else {}
    )
    shard_ids = sorted(set(disk_stats) | set(ledger_stats))
    rows: list[dict[str, Any]] = []
    for shard_id in shard_ids:
        disk = disk_stats.get(shard_id, {})
        led = ledger_stats.get(shard_id, {})
        graphml_mb = float(disk.get("graphml_mb", 0.0))
        docs = int(disk.get("documents", 0))
        entities = int(led.get("entities", 0))
        edges = int(led.get("edges", 0))
        status, reasons = _classify_shard(
            entities=entities,
            graphml_mb=graphml_mb,
            documents=docs,
            thresholds=thresholds,
        )
        rows.append(
            {
                "shard_id": shard_id,
                "status": status,
                "reasons": reasons,
                "entities": entities,
                "edges": edges,
                "documents": docs,
                "graphml_mb": round(graphml_mb, 2),
                "total_storage_mb": round(float(disk.get("total_mb", 0.0)), 2),
            }
        )

    next_shard = _next_shard_id(shard_ids)
    active_shard = rows[-1] if rows else None
    recommend_new_shard = bool(
        active_shard is not None and active_shard["status"] in {"PREPARE_NEW_SHARD", "SEAL_NOW"}
    )
    overall: ShardStatus = "OK"
    if any(r["status"] == "SEAL_NOW" for r in rows):
        overall = "SEAL_NOW"
    elif any(r["status"] == "PREPARE_NEW_SHARD" for r in rows):
        overall = "PREPARE_NEW_SHARD"

    return {
        "overall_status": overall,
        "shard_count": len(rows),
        "active_shard": active_shard["shard_id"] if active_shard else None,
        "recommend_create_new_shard": recommend_new_shard,
        "next_shard_id": next_shard,
        "thresholds": {
            "soft_entities": thresholds.soft_entities,
            "hard_entities": thresholds.hard_entities,
            "soft_graphml_mb": thresholds.soft_graphml_mb,
            "hard_graphml_mb": thresholds.hard_graphml_mb,
            "soft_docs": thresholds.soft_docs,
            "hard_docs": thresholds.hard_docs,
        },
        "shards": rows,
    }


def _scan_source_root(source_root: Path) -> dict[str, dict[str, Any]]:
    if not source_root.is_dir():
        raise FileNotFoundError(f"source root does not exist: {source_root}")
    result: dict[str, dict[str, Any]] = {}
    for entry in sorted(source_root.iterdir()):
        if not entry.is_dir():
            continue
        match = _SHARD_DIR_PATTERN.match(entry.name)
        if not match:
            continue
        shard_id = match.group(1)
        graphml = entry / "graph_chunk_entity_relation.graphml"
        graphml_mb = graphml.stat().st_size / (1024 * 1024) if graphml.is_file() else 0.0
        total_bytes = sum(p.stat().st_size for p in entry.rglob("*") if p.is_file())
        docs = _count_documents(entry / "kv_store_full_docs.json")
        result[shard_id] = {
            "graphml_mb": graphml_mb,
            "total_mb": total_bytes / (1024 * 1024),
            "documents": docs,
        }
    return result


def _count_documents(path: Path) -> int:
    if not path.is_file():
        return 0
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        return len(payload) if isinstance(payload, dict) else 0
    except Exception:
        return 0


def _scan_ledger(ledger_path: Path, dataset_id: str) -> dict[str, dict[str, int]]:
    with Ledger(ledger_path, read_only=True) as ledger:
        entity_rows = ledger.connection.execute(
            """
            SELECT e.shard_id, count(DISTINCT e.entity_key)
            FROM entity_occurrences e
            JOIN current_snapshots c USING (dataset_id, shard_id, snapshot_id)
            WHERE e.dataset_id = ?
            GROUP BY e.shard_id
            """,
            [dataset_id],
        ).fetchall()
        edge_rows = ledger.connection.execute(
            """
            SELECT e.shard_id, count(DISTINCT e.edge_key)
            FROM edge_occurrences e
            JOIN current_snapshots c USING (dataset_id, shard_id, snapshot_id)
            WHERE e.dataset_id = ?
            GROUP BY e.shard_id
            """,
            [dataset_id],
        ).fetchall()
    stats: dict[str, dict[str, int]] = {}
    for shard_id, count in entity_rows:
        stats.setdefault(str(shard_id), {"entities": 0, "edges": 0})["entities"] = int(count)
    for shard_id, count in edge_rows:
        stats.setdefault(str(shard_id), {"entities": 0, "edges": 0})["edges"] = int(count)
    return stats


def _classify_shard(
    *,
    entities: int,
    graphml_mb: float,
    documents: int,
    thresholds: CapacityThresholds,
) -> tuple[ShardStatus, list[str]]:
    hard_reasons: list[str] = []
    soft_reasons: list[str] = []
    if entities >= thresholds.hard_entities:
        hard_reasons.append(f"entities {entities} >= hard limit {thresholds.hard_entities}")
    elif entities >= thresholds.soft_entities:
        soft_reasons.append(f"entities {entities} >= soft limit {thresholds.soft_entities}")
    if graphml_mb >= thresholds.hard_graphml_mb:
        hard_reasons.append(
            f"graphml {graphml_mb:.1f} MB >= hard limit {thresholds.hard_graphml_mb:.0f} MB"
        )
    elif graphml_mb >= thresholds.soft_graphml_mb:
        soft_reasons.append(
            f"graphml {graphml_mb:.1f} MB >= soft limit {thresholds.soft_graphml_mb:.0f} MB"
        )
    if documents >= thresholds.hard_docs:
        hard_reasons.append(f"documents {documents} >= hard limit {thresholds.hard_docs}")
    elif documents >= thresholds.soft_docs:
        soft_reasons.append(f"documents {documents} >= soft limit {thresholds.soft_docs}")

    if hard_reasons:
        return "SEAL_NOW", hard_reasons + soft_reasons
    if soft_reasons:
        return "PREPARE_NEW_SHARD", soft_reasons
    return "OK", []


def _next_shard_id(shard_ids: list[str]) -> str:
    numeric = [int(s) for s in shard_ids if s.isdigit()]
    next_num = (max(numeric) + 1) if numeric else 0
    return f"{next_num:02d}"
