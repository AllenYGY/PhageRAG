from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

GRAPH_VERSION = "graph-v1"
HIERARCHY_VERSION = "hierarchy-v1"
SUMMARY_VERSION = "summary-v1"


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_json(path: Path, payload: object) -> None:
    path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def build_community_report_inputs(tmp_path: Path) -> tuple[Path, Path, Path]:
    frozen = tmp_path / "frozen"
    hierarchy = tmp_path / "hierarchy"
    frozen.mkdir()
    hierarchy.mkdir()

    content = "Phage alpha binds the host receptor."
    chunks = [
        {
            "chunk_id": "chunk-a",
            "document_id": "doc-a",
            "content": content,
            "tokens": 7,
            "status": "processed",
            "text_sha256": hashlib.sha256(content.encode("utf-8")).hexdigest(),
        }
    ]
    evidence_refs = [
        {
            "object_kind": "entity",
            "object_key": "entity-alpha",
            "chunk_id": "chunk-a",
            "document_id": "doc-a",
            "status": "resolved",
            "mapping_source": "authoritative",
        }
    ]
    pq.write_table(
        pa.Table.from_pylist(chunks),
        frozen / "chunks.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(evidence_refs),
        frozen / "evidence_refs.parquet",
    )
    entities = pa.table(
        {
            "entity_id": ["entity-alpha"],
            "source_id": ["Alpha source"],
            "name": ["Alpha"],
            "entity_type": ["entity"],
        }
    )
    pq.write_table(entities, frozen / "entities.parquet")
    pq.write_table(entities, hierarchy / "entities.parquet")

    frozen_manifest = {
        "schema_version": 1,
        "dataset_id": "dataset",
        "graph_version": GRAPH_VERSION,
        "shard_id": "06",
        "snapshot_id": "snapshot-v1",
        "files": {
            name: {
                "rows": pq.read_table(frozen / name).num_rows,
                "sha256": _sha256(frozen / name),
            }
            for name in ("chunks.parquet", "evidence_refs.parquet", "entities.parquet")
        },
    }
    frozen_manifest_path = hierarchy / "frozen-manifest.json"
    _write_json(frozen_manifest_path, frozen_manifest)

    nodes = [
        {
            "id": "component-1",
            "parent_id": None,
            "level": 0,
            "kind": "component",
            "member_count": 1,
        },
        {
            "id": "community-1",
            "parent_id": "component-1",
            "level": 1,
            "kind": "community",
            "member_count": 1,
        },
    ]
    pq.write_table(
        pa.Table.from_pylist(nodes),
        hierarchy / "hierarchy_nodes.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_id": "entity-alpha",
                    "component_id": "component-1",
                    "leaf_id": "community-1",
                    "degree": 0,
                    "core_number": 0,
                }
            ]
        ),
        hierarchy / "community_membership.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "level": pa.array([], type=pa.int64()),
                "source_id": pa.array([], type=pa.string()),
                "target_id": pa.array([], type=pa.string()),
                "edge_count": pa.array([], type=pa.int64()),
            }
        ),
        hierarchy / "community_edges.parquet",
    )
    hierarchy_manifest = {
        "schema_version": 1,
        "status": "validated_offline",
        "dataset_id": "dataset",
        "graph_version": GRAPH_VERSION,
        "hierarchy_version": HIERARCHY_VERSION,
        "snapshot_id": "snapshot-v1",
        "frozen_manifest_sha256": _sha256(frozen_manifest_path),
        "artifacts": {
            name: _sha256(hierarchy / name)
            for name in (
                "hierarchy_nodes.parquet",
                "community_membership.parquet",
                "community_edges.parquet",
            )
        },
    }
    _write_json(hierarchy / "manifest.json", hierarchy_manifest)

    reports = tmp_path / "community-reports.jsonl"
    reports.write_text(
        json.dumps(
            {
                "summary_version": SUMMARY_VERSION,
                "graph_version": GRAPH_VERSION,
                "hierarchy_version": HIERARCHY_VERSION,
                "target_id": "community-1",
                "title": "Grounded community",
                "claims": [
                    {
                        "text": "Phage alpha binds the host receptor.",
                        "evidence_refs": ["chunk-a"],
                        "quoted_span": "binds the host receptor",
                    }
                ],
            },
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    return reports, frozen, hierarchy
