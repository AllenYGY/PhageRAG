"""Freeze a verified single-shard graph and its evidence under one Ledger read."""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory
from typing import Any, cast

import duckdb
import pyarrow.parquet as pq

from lightrag_graph_platform.graphml import iter_graphml
from lightrag_graph_platform.identity import edge_key, edge_sort_values, entity_key
from lightrag_graph_platform.io import read_json, sha256_file
from lightrag_graph_platform.models import NodeOccurrence, SnapshotManifest
from lightrag_graph_platform.snapshot import (
    _shard_snapshot_id,
    manifest_lake_root,
    shard_file_path,
    validate_snapshot,
)

FROZEN_SCHEMA_VERSION = 1
_SCOPE = "WHERE dataset_id = ? AND shard_id = ? AND snapshot_id = ?"
_EXPORTS = {
    "entities.parquet": f"""
        SELECT entity_key AS entity_id, source_id, name, entity_type
        FROM entity_occurrences {_SCOPE} ORDER BY entity_key
    """,
    "relationships.parquet": f"""
        SELECT DISTINCT edge_key AS edge_id, least(source_key, target_key) AS source_id,
                        greatest(source_key, target_key) AS target_id
        FROM edge_occurrences {_SCOPE} ORDER BY source_id, target_id, edge_id
    """,
    "chunks.parquet": f"""
        SELECT chunk_id, document_id, content, tokens, status, sha256(content) AS text_sha256
        FROM chunks {_SCOPE} ORDER BY chunk_id
    """,
    "evidence_refs.parquet": f"""
        SELECT object_kind, object_key, chunk_id, document_id, status, mapping_source
        FROM evidence_refs {_SCOPE} ORDER BY object_kind, object_key, chunk_id
    """,
    "aliases.parquet": """
        SELECT entity_key, alias, source, relationship, confidence, review_status
        FROM alias_candidates
        WHERE dataset_id = ? ORDER BY entity_key, alias, source
    """,
}


def freeze_snapshot(
    ledger_path: Path,
    manifest_path: Path,
    output: Path,
    graph_version: str,
    shard_id: str,
    *,
    expected_nodes: int | None = None,
    expected_edges: int | None = None,
) -> dict[str, Any]:
    if output.exists():
        raise ValueError(f"immutable frozen input already exists: {output}")
    manifest_bytes = manifest_path.read_bytes()
    manifest = SnapshotManifest.model_validate_json(manifest_bytes)
    if len(manifest.shards) != 1 or manifest.shards[0].shard_id != shard_id:
        raise ValueError("hierarchy freeze requires a single-shard snapshot manifest")
    shard = manifest.shards[0]
    if shard.dataset_id != manifest.dataset_id:
        raise ValueError("snapshot dataset does not match manifest dataset")
    if _shard_snapshot_id(list(shard.files)) != shard.snapshot_id:
        raise ValueError("snapshot identity does not match its source file checksums")
    manifest_digest = hashlib.sha256(manifest_bytes).hexdigest()
    lake_root = manifest_lake_root(manifest_path)
    validate_snapshot(manifest, lake_root=lake_root)
    graph_path = shard_file_path(shard, "graph", lake_root=lake_root)

    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".hierarchy-freeze-", dir=output.parent) as temporary:
        scratch = Path(temporary)
        staging = scratch / "snapshot"
        staging.mkdir(mode=0o700)
        identity = [manifest.dataset_id, shard_id, shard.snapshot_id]
        files: dict[str, dict[str, Any]] = {}
        with duckdb.connect(
            str(ledger_path),
            read_only=True,
            config={
                "threads": 2,
                "memory_limit": "1GiB",
                "temp_directory": str(scratch / "duckdb"),
            },
        ) as connection:
            connection.begin()
            published = connection.execute(
                "SELECT graph_version FROM published_versions WHERE dataset_id = ?",
                [manifest.dataset_id],
            ).fetchone()
            if published != (graph_version,) or graph_version == "unpublished":
                raise ValueError("requested version does not match the published graph version")
            rows = connection.execute(
                """
                SELECT shard_id, snapshot_id, graph_sha256, manifest_path
                FROM published_snapshots JOIN shard_snapshots
                  USING (dataset_id, shard_id, snapshot_id)
                WHERE dataset_id = ? ORDER BY shard_id
                """,
                [manifest.dataset_id],
            ).fetchall()
            graph_hash = next(entry.sha256 for entry in shard.files if entry.role == "graph")
            if len(rows) != 1 or rows[0][:3] != (shard_id, shard.snapshot_id, graph_hash):
                raise ValueError(
                    "snapshot identity or source hash differs from the published Ledger"
                )
            registered_manifest = Path(rows[0][3])
            if not registered_manifest.is_file() or sha256_file(registered_manifest) != (
                manifest_digest
            ):
                raise ValueError("supplied bytes do not match the registered manifest")
            for name, query in _EXPORTS.items():
                parameters = identity if name != "aliases.parquet" else [manifest.dataset_id]
                reader = connection.execute(query, parameters).fetch_record_batch(20_000)
                path = staging / name
                row_count = 0
                with pq.ParquetWriter(path, reader.schema, compression="zstd") as writer:
                    for batch in reader:
                        writer.write_batch(batch)
                        row_count += batch.num_rows
                files[name] = {"rows": row_count}
            connection.commit()

        node_rows = files["entities.parquet"]["rows"]
        edge_rows = files["relationships.parquet"]["rows"]
        if (expected_nodes is not None and node_rows != expected_nodes) or (
            expected_edges is not None and edge_rows != expected_edges
        ):
            raise ValueError("frozen node or edge count differs from the requested baseline")
        coverage = _check_source_keys(staging, graph_path, manifest.dataset_id, shard_id)
        for name, metadata in files.items():
            metadata["sha256"] = sha256_file(staging / name)
        frozen = {
            "schema_version": FROZEN_SCHEMA_VERSION,
            "dataset_id": manifest.dataset_id,
            "graph_version": graph_version,
            "shard_id": shard_id,
            "snapshot_id": shard.snapshot_id,
            "source_manifest_sha256": manifest_digest,
            "source_files": {file.role: file.sha256 for file in shard.files},
            "counts": {"nodes": node_rows, "edges": edge_rows, **coverage},
            "files": files,
        }
        manifest_bytes = (
            json.dumps(frozen, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
        ).encode("utf-8")
        (staging / "manifest.json").write_bytes(manifest_bytes)
        (staging / "frozen-manifest.json").write_bytes(manifest_bytes)
        if output.exists():
            raise ValueError(f"immutable frozen input already exists: {output}")
        staging.rename(output)
    return frozen


def load_frozen_snapshot(directory: Path) -> dict[str, Any]:
    manifest_path = directory / "manifest.json"
    compatibility_path = directory / "frozen-manifest.json"
    if compatibility_path.is_file() and manifest_path.is_file():
        if compatibility_path.read_bytes() != manifest_path.read_bytes():
            raise ValueError("frozen manifest copies do not match")
        manifest = read_json(manifest_path)
    elif compatibility_path.is_file():
        manifest = read_json(compatibility_path)
    else:
        manifest = read_json(manifest_path)
    if not isinstance(manifest, dict) or manifest.get("schema_version") != FROZEN_SCHEMA_VERSION:
        raise ValueError("unsupported frozen hierarchy input")
    files = manifest.get("files")
    if not isinstance(files, dict) or set(files) != set(_EXPORTS):
        raise ValueError("invalid frozen file inventory")
    for name, metadata in files.items():
        if metadata["sha256"] != sha256_file(directory / name):
            raise ValueError(f"frozen file hash mismatch: {name}")
        if metadata["rows"] != pq.ParquetFile(directory / name).metadata.num_rows:
            raise ValueError(f"frozen row count mismatch: {name}")
    return cast(dict[str, Any], manifest)


def copy_frozen_snapshot(source: Path, destination: Path) -> None:
    manifest_names = tuple(
        name
        for name in ("manifest.json", "frozen-manifest.json")
        if (source / name).is_file()
    )
    if not manifest_names:
        raise ValueError("frozen manifest is unavailable")
    names = (*manifest_names, *_EXPORTS)
    for name in names:
        copyfile(source / name, destination / name)


def _check_source_keys(
    directory: Path,
    graph: Path,
    dataset_id: str,
    shard_id: str,
) -> dict[str, int]:
    frozen_nodes = set(pq.read_table(directory / "entities.parquet", columns=["entity_id"])[
        "entity_id"
    ].to_pylist())
    frozen_edges: set[tuple[str, str, str]] = set()
    degree: Counter[str] = Counter()
    for batch in pq.ParquetFile(directory / "relationships.parquet").iter_batches():
        for row in batch.to_pylist():
            source, target = row["source_id"], row["target_id"]
            if source not in frozen_nodes or target not in frozen_nodes:
                raise ValueError("frozen relationship contains a dangling endpoint")
            degree.update((source, target))
            frozen_edges.add((row["edge_id"], source, target))

    raw_nodes = set()
    raw_edges = set()
    for occurrence in iter_graphml(graph, dataset_id, shard_id):
        source = entity_key(dataset_id, occurrence.source_id)
        if isinstance(occurrence, NodeOccurrence):
            raw_nodes.add(source)
        else:
            target = entity_key(dataset_id, occurrence.target_id)
            first, second = edge_sort_values(source, target)
            raw_edges.add((edge_key(dataset_id, first, second), first, second))

    node_mismatches = len(raw_nodes ^ frozen_nodes)
    edge_mismatches = len(raw_edges ^ frozen_edges)
    if node_mismatches or edge_mismatches:
        raise ValueError(
            f"canonical key mismatch against source GraphML: nodes={node_mismatches}, "
            f"edges={edge_mismatches}"
        )
    return {
        "isolated_nodes": len(frozen_nodes) - len(degree),
        "degree_one_nodes": sum(value == 1 for value in degree.values()),
        "self_loops": sum(source == target for _, source, target in frozen_edges),
        "source_node_key_mismatches": node_mismatches,
        "source_edge_key_mismatches": edge_mismatches,
    }
