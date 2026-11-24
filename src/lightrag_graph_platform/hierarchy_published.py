"""Build an offline hierarchy browser bundle from the published Ledger graph."""

from __future__ import annotations

from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from lightrag_graph_platform.hierarchy_browser import HierarchyBrowser
from lightrag_graph_platform.hierarchy_experiment import (
    ALGORITHM,
    EDGES_SCHEMA,
    HIERARCHY_SCHEMA,
    MEMBERSHIP_SCHEMA,
    _check_coverage,
    _digest,
)
from lightrag_graph_platform.hierarchy_structure import build_structure
from lightrag_graph_platform.io import sha256_file, write_json_atomic
from lightrag_graph_platform.ledger import UNIQUE_EDGE, Ledger

_BATCH_SIZE = 20_000
_ENTITIES = "entities.parquet"
_FROZEN = "frozen-manifest.json"
_NAMED_HIERARCHY_SCHEMA = pa.schema([
    ("id", pa.string()),
    ("parent_id", pa.string()),
    ("level", pa.int32()),
    ("kind", pa.string()),
    ("member_count", pa.int64()),
    ("name", pa.string()),
])
_SETTINGS: dict[str, Any] = {
    "resolution": 1.0,
    "seed": 23,
    "max_depth": 8,
    "min_split_size": 30,
    "allow_self_loops": True,
    "bounded_fanout": True,
    "min_children": 10,
    "max_children": 25,
    "max_leaf_size": 50,
}


def build_published_hierarchy(
    ledger_path: Path,
    dataset_id: str,
    graph_version: str,
    output: Path,
    *,
    bounded_fanout: bool = True,
    max_depth: int = 8,
    min_children: int = 10,
    max_children: int = 25,
    max_leaf_size: int = 50,
    resolution: float = 1.0,
    seed: int = 23,
) -> dict[str, Any]:
    """Validate and install one immutable, structure-only browser bundle."""
    if output.exists() or output.is_symlink():
        raise ValueError(f"immutable hierarchy output already exists: {output}")

    settings: dict[str, Any] = {
        **_SETTINGS,
        "resolution": resolution,
        "seed": seed,
        "max_depth": max_depth,
        "bounded_fanout": bounded_fanout,
        "min_children": min_children,
        "max_children": max_children,
        "max_leaf_size": max_leaf_size,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".hierarchy-published-", dir=output.parent) as temporary:
        staging = Path(temporary) / "bundle"
        staging.mkdir()
        manifest = _write_bundle(ledger_path, dataset_id, graph_version, staging, settings=settings)
        # The builder's graph and structure rows are out of scope before the browser reload.
        HierarchyBrowser(staging, dataset_id, edge_limit=1).page(graph_version, None, None, 1)
        if output.exists() or output.is_symlink():
            raise ValueError(f"immutable hierarchy output already exists: {output}")
        try:
            staging.rename(output)
        except OSError as error:
            if output.exists() or output.is_symlink():
                raise ValueError(f"immutable hierarchy output already exists: {output}") from error
            raise
    return manifest


def published_snapshot_identities(
    ledger_path: Path, dataset_id: str, graph_version: str
) -> list[dict[str, str]]:
    """Return the exact registered snapshot identities for one published version."""
    with Ledger(ledger_path, read_only=True) as ledger:
        if graph_version == "unpublished" or ledger.published_version(dataset_id) != graph_version:
            raise ValueError("requested version does not match the published graph version")
        return _published_snapshot_identities(ledger, dataset_id)


def _write_bundle(
    ledger_path: Path,
    dataset_id: str,
    graph_version: str,
    staging: Path,
    *,
    settings: dict[str, Any] | None = None,
) -> dict[str, Any]:
    active_settings = settings or _SETTINGS
    with Ledger(ledger_path, read_only=True) as ledger, ledger.transaction():
        if graph_version == "unpublished" or ledger.published_version(dataset_id) != graph_version:
            raise ValueError("requested version does not match the published graph version")
        counts = ledger.published_counts(dataset_id).model_dump()
        snapshots = _published_snapshot_identities(ledger, dataset_id)
        node_ids, entity_names = _write_entities(ledger, dataset_id, staging / _ENTITIES)
        # The same canonical projection used by analytics, ordered for build_structure.
        edges: list[tuple[str, str]] = []
        cursor = ledger.connection.execute(
            f"""
            WITH current_edge AS (
              SELECT e.edge_key, e.source_key, e.target_key
              FROM edge_occurrences e
              JOIN published_snapshots p USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
            ),
            unique_edge AS ({UNIQUE_EDGE})
            SELECT first_key, second_key FROM unique_edge ORDER BY first_key, second_key
            """,
            [dataset_id],
        )
        while batch := cursor.fetchmany(_BATCH_SIZE):
            edges.extend(batch)
    if (len(node_ids), len(edges)) != (counts["nodes"], counts["edges"]):
        raise ValueError("canonical node or edge count differs from the published Ledger")

    structure = build_structure(
        node_ids,
        edges,
        entity_names=entity_names,
        **active_settings,
    )
    del edges
    del entity_names
    coverage = _check_coverage(structure, node_ids, counts)
    del node_ids
    edge_count = counts["edges"]
    if sum(row["degree"] for row in structure.membership) != 2 * edge_count:
        raise ValueError("hierarchy membership degrees do not cover the canonical edges")
    aggregate_counts: Counter[int] = Counter()
    for row in structure.edges:
        aggregate_counts[row["level"]] += row["edge_count"]
    bounded = bool(active_settings.get("bounded_fanout", False))
    for level in structure.metrics["levels"]:
        internal = level["internal_edge_count"]
        between = level["intercommunity_edge_count"]
        outside = level["outside_edge_count"]
        if (
            internal + between + outside != edge_count
            or between != aggregate_counts[level["level"]]
            or (not bounded and level["level"] == 0 and internal != edge_count)
        ):
            raise ValueError("hierarchy levels do not cover the canonical edges")

    hierarchy_schema = _NAMED_HIERARCHY_SCHEMA if bounded else HIERARCHY_SCHEMA
    artifacts = {_ENTITIES: sha256_file(staging / _ENTITIES)}
    for name, rows, schema in (
        ("community_membership.parquet", structure.membership, MEMBERSHIP_SCHEMA),
        ("hierarchy_nodes.parquet", structure.nodes, hierarchy_schema),
        ("community_edges.parquet", structure.edges, EDGES_SCHEMA),
    ):
        path = staging / name
        with pq.ParquetWriter(path, schema, compression="zstd") as writer:
            for start in range(0, len(rows), _BATCH_SIZE):
                writer.write_table(pa.Table.from_pylist(rows[start : start + _BATCH_SIZE], schema))
        artifacts[name] = sha256_file(path)

    identity = {
        "schema_version": 1,
        "profile": "published_structure",
        "dataset_id": dataset_id,
        "graph_version": graph_version,
        "published_snapshots": snapshots,
        "counts": counts,
    }
    frozen = {
        **identity,
        "input_sha256": _digest(identity),
        "files": {_ENTITIES: {"rows": counts["nodes"], "sha256": artifacts[_ENTITIES]}},
    }
    write_json_atomic(staging / _FROZEN, frozen)
    settings_payload = {"algorithm": ALGORITHM, **active_settings}
    frozen_digest = sha256_file(staging / _FROZEN)
    version = _digest([frozen_digest, settings_payload, artifacts])
    manifest = {
        **identity,
        "status": "validated_offline",
        "hierarchy_version": f"hierarchy-{version}",
        "input_sha256": frozen["input_sha256"],
        "frozen_manifest_sha256": frozen_digest,
        "settings": settings_payload,
        "coverage": {**coverage, "edges": edge_count},
        "structure": structure.metrics,
        "artifacts": artifacts,
    }
    write_json_atomic(staging / "manifest.json", manifest)
    return manifest


def _published_snapshot_identities(
    ledger: Ledger, dataset_id: str
) -> list[dict[str, str]]:
    snapshots = [
        {"shard_id": shard, "snapshot_id": snapshot, "graph_sha256": graph_hash}
        for shard, snapshot, graph_hash in ledger.connection.execute(
            """
            SELECT shard_id, snapshot_id, graph_sha256
            FROM published_snapshots LEFT JOIN shard_snapshots
              USING (dataset_id, shard_id, snapshot_id)
            WHERE dataset_id = ? ORDER BY shard_id
            """,
            [dataset_id],
        ).fetchall()
    ]
    if not snapshots or any(row["graph_sha256"] is None for row in snapshots):
        raise ValueError("published graph has incomplete registered snapshot identities")
    return snapshots


def _write_entities(
    ledger: Ledger, dataset_id: str, path: Path
) -> tuple[list[str], list[str | None]]:
    # Match the Ledger's canonical entity metadata without its degree and evidence joins.
    node_ids: list[str] = []
    entity_names: list[str | None] = []
    min_degree = ledger.min_degree(dataset_id)
    if min_degree > 0:
        reader = ledger.connection.execute(
            """
            WITH connected AS (
              SELECT DISTINCT source_key AS entity_key
              FROM edge_occurrences e
              JOIN published_snapshots p USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
              UNION
              SELECT DISTINCT target_key AS entity_key
              FROM edge_occurrences e
              JOIN published_snapshots p USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
            )
            SELECT e.entity_key AS entity_id, min(e.source_id) AS source_id,
                   min(e.name) AS name, min(e.entity_type) AS entity_type
            FROM entity_occurrences e
            JOIN published_snapshots p USING (dataset_id, shard_id, snapshot_id)
            JOIN connected USING (entity_key)
            WHERE e.dataset_id = ?
            GROUP BY e.entity_key ORDER BY e.entity_key
            """,
            [dataset_id, dataset_id, dataset_id],
        ).fetch_record_batch(_BATCH_SIZE)
    else:
        reader = ledger.connection.execute(
            """
            SELECT entity_key AS entity_id, min(source_id) AS source_id,
                   min(name) AS name, min(entity_type) AS entity_type
            FROM entity_occurrences e
            JOIN published_snapshots p USING (dataset_id, shard_id, snapshot_id)
            WHERE e.dataset_id = ?
            GROUP BY entity_key ORDER BY entity_key
            """,
            [dataset_id],
        ).fetch_record_batch(_BATCH_SIZE)
    with reader, pq.ParquetWriter(path, reader.schema, compression="zstd") as writer:
        for batch in reader:
            writer.write_batch(batch)
            node_ids.extend(batch.column(0).to_pylist())
            entity_names.extend(batch.column(2).to_pylist())
    return node_ids, entity_names
