"""Turn validated shard snapshots into Parquet, a ledger, and Neo4j CSVs."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from lightrag_graph_platform.evidence import (
    EvidenceIndex,
    entity_refs,
    load_evidence_index,
    relation_refs,
)
from lightrag_graph_platform.graphml import iter_graphml
from lightrag_graph_platform.identity import edge_key, entity_key
from lightrag_graph_platform.ledger import Ledger, publish_report
from lightrag_graph_platform.models import (
    BuildReport,
    ChunkEvidence,
    EdgeOccurrence,
    EvidenceCounts,
    EvidenceRef,
    NodeOccurrence,
    SnapshotManifest,
    VectorStoreMetadata,
)
from lightrag_graph_platform.snapshot import (
    manifest_lake_root,
    shard_file_path,
    validate_snapshot,
)
from lightrag_graph_platform.vectors import iter_entity_vectors

NODE_SCHEMA = pa.schema(
    [
        ("dataset_id", pa.string()),
        ("shard_id", pa.string()),
        ("snapshot_id", pa.string()),
        ("source_id", pa.string()),
        ("entity_key", pa.string()),
        ("name", pa.string()),
        ("entity_type", pa.string()),
        ("description", pa.string()),
        ("source_chunk_ids", pa.string()),
        ("file_paths", pa.string()),
        ("created_at", pa.int64()),
        ("attribute_hash", pa.string()),
    ]
)
EDGE_SCHEMA = pa.schema(
    [
        ("dataset_id", pa.string()),
        ("shard_id", pa.string()),
        ("snapshot_id", pa.string()),
        ("source_id", pa.string()),
        ("target_id", pa.string()),
        ("source_key", pa.string()),
        ("target_key", pa.string()),
        ("edge_key", pa.string()),
        ("description", pa.string()),
        ("keywords", pa.string()),
        ("weight", pa.float64()),
        ("source_chunk_ids", pa.string()),
        ("file_paths", pa.string()),
        ("created_at", pa.int64()),
        ("attribute_hash", pa.string()),
    ]
)
CHUNK_SCHEMA = pa.schema(
    [
        ("dataset_id", pa.string()),
        ("shard_id", pa.string()),
        ("snapshot_id", pa.string()),
        ("chunk_id", pa.string()),
        ("document_id", pa.string()),
        ("file_path", pa.string()),
        ("content", pa.string()),
        ("tokens", pa.int64()),
        ("status", pa.string()),
    ]
)
EVIDENCE_SCHEMA = pa.schema(
    [
        ("dataset_id", pa.string()),
        ("shard_id", pa.string()),
        ("snapshot_id", pa.string()),
        ("object_kind", pa.string()),
        ("object_key", pa.string()),
        ("chunk_id", pa.string()),
        ("document_id", pa.string()),
        ("status", pa.string()),
        ("mapping_source", pa.string()),
    ]
)
VECTOR_SCHEMA = pa.schema(
    [
        ("dataset_id", pa.string()),
        ("shard_id", pa.string()),
        ("snapshot_id", pa.string()),
        ("entity_key", pa.string()),
        ("record_id", pa.string()),
        ("entity_name", pa.string()),
        ("content", pa.string()),
        ("source_chunk_id", pa.string()),
        ("file_path", pa.string()),
        ("created_at", pa.int64()),
        ("embedding", pa.list_(pa.float32())),
        ("embedding_dim", pa.int32()),
        ("model", pa.string()),
        ("model_version", pa.string()),
    ]
)


class _ParquetBatchWriter:
    def __init__(self, path: Path, schema: pa.Schema, batch_size: int = 20_000) -> None:
        self.path = path
        self.schema = schema
        self.batch_size = batch_size
        self.rows: list[dict[str, object]] = []
        path.parent.mkdir(parents=True, exist_ok=True)
        path.unlink(missing_ok=True)
        self.writer = pq.ParquetWriter(path, schema, compression="zstd")

    def append(self, row: dict[str, object]) -> None:
        self.rows.append(row)
        if len(self.rows) >= self.batch_size:
            self.flush()

    def extend(self, rows: Iterable[dict[str, object]]) -> None:
        for row in rows:
            self.append(row)

    def flush(self) -> None:
        if not self.rows:
            return
        table = pa.Table.from_pylist(self.rows, schema=self.schema)
        self.writer.write_table(table)
        self.rows.clear()

    def close(self) -> None:
        self.flush()
        self.writer.close()

    def __enter__(self) -> _ParquetBatchWriter:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def build_snapshot(
    manifest: SnapshotManifest,
    output_root: Path,
    ledger_path: Path,
    *,
    graph_version: str | None = None,
    manifest_path: Path | None = None,
    min_degree: int | None = None,
) -> BuildReport:
    lake_root = (
        manifest_lake_root(manifest_path)
        if manifest_path is not None
        else manifest.lake_root
    )
    if lake_root is None:
        raise ValueError(
            "the manifest lake root is required; pass --manifest from "
            "<lake>/manifests/<dataset>/"
        )
    validate_snapshot(manifest, lake_root=lake_root)
    started = datetime.now(UTC)
    output_root.mkdir(parents=True, exist_ok=True)
    version = graph_version or manifest.snapshot_id
    ledger = Ledger(ledger_path)
    try:
        vector_stores_by_shard = _vector_stores_by_shard(manifest)
        evidence_totals = {
            "complete": 0,
            "fallback": 0,
            "empty": 0,
            "missing": 0,
            "unresolved": 0,
            "resolved": 0,
        }
        evidence_diagnostics: list[dict[str, str]] = []
        pending_version = ledger.staged_version(manifest.dataset_id)
        if pending_version is not None and pending_version != version:
            raise ValueError(
                "cannot prepare a new graph version while another version is pending: "
                f"pending={pending_version} requested={version}"
            )
        existing_min_degree = ledger.min_degree(manifest.dataset_id)
        effective_min_degree = existing_min_degree if min_degree is None else int(min_degree)
        if isinstance(min_degree, bool) or effective_min_degree not in (0, 1):
            raise ValueError("min_degree must be 0 or 1")
        if (
            min_degree is not None
            and ledger.published_version(manifest.dataset_id) != "unpublished"
            and effective_min_degree != existing_min_degree
        ):
            raise ValueError(
                "cannot change min_degree on an already published ledger; "
                "build the filtered graph version in an independent ledger and Neo4j volume"
            )
        for shard in manifest.shards:
            graph_path = shard_file_path(shard, "graph", lake_root=lake_root)
            graph_sha256 = next(
                entry.sha256 for entry in shard.files if entry.role == "graph"
            )
            manifest_reference = manifest_path or (
                output_root / "manifests" / manifest.dataset_id / f"{manifest.snapshot_id}.json"
            )
            previous_snapshot = ledger.register_snapshot(
                dataset_id=manifest.dataset_id,
                shard_id=shard.shard_id,
                snapshot_id=shard.snapshot_id,
                manifest_path=manifest_reference,
                graph_sha256=graph_sha256,
                created_at=shard.created_at,
            )
            shard_dir = (
                output_root / "staging" / manifest.snapshot_id / f"shard-{shard.shard_id}"
            )
            index = load_evidence_index(
                graph_path.parent,
                manifest.dataset_id,
                shard.shard_id,
            )
            (
                nodes_path,
                edges_path,
                chunks_path,
                evidence_path,
                evidence_counts,
            ) = _write_shard_parquet(
                graph_path,
                shard_dir,
                manifest.dataset_id,
                shard.shard_id,
                shard.snapshot_id,
                index,
            )
            for field, value in evidence_counts.model_dump().items():
                evidence_totals[field] += int(value)
            evidence_diagnostics.extend(
                {
                    "code": diagnostic.code,
                    "shard_id": diagnostic.shard_id,
                    "object_kind": diagnostic.object_kind,
                    "object_id": diagnostic.object_id,
                }
                for diagnostic in index.diagnostics
            )
            ledger.replace_snapshot_data(
                dataset_id=manifest.dataset_id,
                shard_id=shard.shard_id,
                snapshot_id=shard.snapshot_id,
                nodes_path=nodes_path,
                edges_path=edges_path,
                chunks_path=chunks_path,
                evidence_path=evidence_path,
            )
            vector_stores = vector_stores_by_shard.get(shard.shard_id, ())
            if vector_stores:
                vector_path = shard_dir / "entity-vectors.parquet"
                _write_vector_parquet(
                    vector_path,
                    dataset_id=manifest.dataset_id,
                    shard_id=shard.shard_id,
                    snapshot_id=shard.snapshot_id,
                    stores=vector_stores,
                    lake_root=lake_root,
                )
                ledger.replace_vector_data(
                    dataset_id=manifest.dataset_id,
                    shard_id=shard.shard_id,
                    snapshot_id=shard.snapshot_id,
                    vectors_path=vector_path,
                )
            changes = ledger.diff_snapshots(
                manifest.dataset_id,
                shard.shard_id,
                previous_snapshot,
                shard.snapshot_id,
            )
            if changes.has_changes:
                ledger.record_change_batch(
                    changes,
                    exporter_version=manifest.exporter_version,
                    created_at=started,
                )

        completed = datetime.now(UTC)
        snapshot_map = {shard.shard_id: shard.snapshot_id for shard in manifest.shards}
        with ledger.transaction():
            ledger.set_min_degree(manifest.dataset_id, effective_min_degree, completed)
            ledger.activate_snapshots(manifest.dataset_id, snapshot_map, completed)
            counts = ledger.current_counts(
                manifest.dataset_id, min_degree=effective_min_degree
            )
            paths = ledger.export_current(
                manifest.dataset_id,
                output_root / "neo4j-import",
                version,
                min_degree=effective_min_degree,
            )
            ledger.stage_version(
                manifest.dataset_id,
                version,
                snapshot_map,
                completed,
            )
        conflicts = ledger.conflicts(manifest.dataset_id)
        report = BuildReport(
            dataset_id=manifest.dataset_id,
            snapshot_id=manifest.snapshot_id,
            started_at=started,
            completed_at=completed,
            shards=tuple(shard.shard_id for shard in manifest.shards),
            counts=counts,
            evidence=EvidenceCounts(**evidence_totals),
            evidence_diagnostics=tuple(evidence_diagnostics),
            min_degree=effective_min_degree,
            output_directory=output_root,
        )
        publish_report(paths.report, report, conflicts, paths)
        return report
    finally:
        ledger.close()


def _write_shard_parquet(
    graph_path: Path,
    shard_dir: Path,
    dataset_id: str,
    shard_id: str,
    snapshot_id: str,
    index: EvidenceIndex,
) -> tuple[Path, Path, Path, Path, EvidenceCounts]:
    nodes_path = shard_dir / "nodes.parquet"
    edges_path = shard_dir / "edges.parquet"
    chunks_path = shard_dir / "chunks.parquet"
    evidence_path = shard_dir / "evidence.parquet"
    evidence_by_key: dict[tuple[str, str, str], EvidenceRef] = {}
    with (
        _ParquetBatchWriter(nodes_path, NODE_SCHEMA) as nodes,
        _ParquetBatchWriter(edges_path, EDGE_SCHEMA) as edges,
        _ParquetBatchWriter(chunks_path, CHUNK_SCHEMA) as chunks,
        _ParquetBatchWriter(evidence_path, EVIDENCE_SCHEMA) as evidence,
    ):
        chunks.extend(_chunk_rows(index.chunks.values(), snapshot_id))
        for occurrence in iter_graphml(graph_path, dataset_id, shard_id):
            if isinstance(occurrence, NodeOccurrence):
                key = entity_key(dataset_id, occurrence.source_id)
                refs = entity_refs(
                    index,
                    dataset_id,
                    shard_id,
                    occurrence.source_id,
                    occurrence.source_chunk_ids,
                )
                nodes.append(_node_row(occurrence, key, snapshot_id))
            else:
                source_key = entity_key(dataset_id, occurrence.source_id)
                target_key = entity_key(dataset_id, occurrence.target_id)
                key = edge_key(dataset_id, source_key, target_key)
                refs = relation_refs(
                    index,
                    dataset_id,
                    shard_id,
                    occurrence.source_id,
                    occurrence.target_id,
                    occurrence.source_chunk_ids,
                )
                edges.append(_edge_row(occurrence, key, source_key, target_key, snapshot_id))
            for ref in refs:
                evidence_by_key[(ref.object_kind, ref.object_key, ref.chunk_id)] = ref
            if len(evidence_by_key) >= 20_000:
                evidence.extend(_evidence_rows(evidence_by_key.values(), snapshot_id))
                evidence_by_key.clear()
        if evidence_by_key:
            evidence.extend(_evidence_rows(evidence_by_key.values(), snapshot_id))
    return nodes_path, edges_path, chunks_path, evidence_path, index.counts


def _vector_stores_by_shard(
    manifest: SnapshotManifest,
) -> dict[str, tuple[VectorStoreMetadata, ...]]:
    grouped: dict[str, list[VectorStoreMetadata]] = {}
    for store in manifest.vector_stores:
        shard_id = _vector_store_shard_id(store)
        if shard_id not in {shard.shard_id for shard in manifest.shards}:
            raise ValueError(
                f"vector store {store.name!r} does not map to a snapshot shard"
            )
        grouped.setdefault(shard_id, []).append(store)
    return {
        shard_id: tuple(sorted(stores, key=lambda item: item.name))
        for shard_id, stores in grouped.items()
    }


def _vector_store_shard_id(store: VectorStoreMetadata) -> str:
    for candidate in (store.source_path.as_posix(), store.name):
        match = re.search(r"(?:^|[-_/])(\d{2})(?:[-_/.]|$)", candidate)
        if match:
            return match.group(1)
    raise ValueError(
        f"cannot infer shard ID from vector store {store.name!r}; "
        "use a name or source path containing the two-digit shard ID"
    )


def _write_vector_parquet(
    path: Path,
    *,
    dataset_id: str,
    shard_id: str,
    snapshot_id: str,
    stores: Iterable[VectorStoreMetadata],
    lake_root: Path,
) -> None:
    dimensions: set[int] = set()
    with _ParquetBatchWriter(path, VECTOR_SCHEMA) as writer:
        for store in stores:
            if store.snapshot_path is None:
                raise ValueError(
                    f"vector store {store.name!r} has no immutable snapshot copy"
                )
            vector_path = lake_root / store.snapshot_path
            if not vector_path.is_file():
                raise FileNotFoundError(vector_path)
            for record in iter_entity_vectors(
                vector_path,
                shard_id,
                expected_dimension=store.embedding_dim,
            ):
                dimensions.add(len(record.embedding))
                writer.append(
                    {
                        "dataset_id": dataset_id,
                        "shard_id": shard_id,
                        "snapshot_id": snapshot_id,
                        "entity_key": entity_key(dataset_id, record.entity_name),
                        "record_id": record.record_id,
                        "entity_name": record.entity_name,
                        "content": record.content,
                        "source_chunk_id": record.source_chunk_id,
                        "file_path": record.file_path,
                        "created_at": record.created_at,
                        "embedding": list(record.embedding),
                        "embedding_dim": len(record.embedding),
                        "model": store.model or "",
                        "model_version": store.model_version or "",
                    }
                )
    if not dimensions:
        raise ValueError(f"vector store for shard {shard_id} contains no records")
    if len(dimensions) != 1:
        raise ValueError(
            f"vector stores for shard {shard_id} have mixed dimensions: "
            f"{sorted(dimensions)}"
        )


def _node_row(
    occurrence: NodeOccurrence, key: str, snapshot_id: str
) -> dict[str, object]:
    content = occurrence.model_dump(mode="json")
    return {
        "dataset_id": occurrence.dataset_id,
        "shard_id": occurrence.shard_id,
        "snapshot_id": snapshot_id,
        "source_id": occurrence.source_id,
        "entity_key": key,
        "name": occurrence.name,
        "entity_type": occurrence.entity_type,
        "description": occurrence.description,
        "source_chunk_ids": json.dumps(occurrence.source_chunk_ids, ensure_ascii=False),
        "file_paths": json.dumps(occurrence.file_paths, ensure_ascii=False),
        "created_at": occurrence.created_at,
        "attribute_hash": _record_hash(content),
    }


def _edge_row(
    occurrence: EdgeOccurrence,
    key: str,
    source_key: str,
    target_key: str,
    snapshot_id: str,
) -> dict[str, object]:
    content = occurrence.model_dump(mode="json")
    return {
        "dataset_id": occurrence.dataset_id,
        "shard_id": occurrence.shard_id,
        "snapshot_id": snapshot_id,
        "source_id": occurrence.source_id,
        "target_id": occurrence.target_id,
        "source_key": source_key,
        "target_key": target_key,
        "edge_key": key,
        "description": occurrence.description,
        "keywords": occurrence.keywords,
        "weight": occurrence.weight,
        "source_chunk_ids": json.dumps(occurrence.source_chunk_ids, ensure_ascii=False),
        "file_paths": json.dumps(occurrence.file_paths, ensure_ascii=False),
        "created_at": occurrence.created_at,
        "attribute_hash": _record_hash(content),
    }


def _chunk_rows(
    chunks: Iterable[ChunkEvidence], snapshot_id: str
) -> Iterator[dict[str, object]]:
    for chunk in chunks:
        yield {
            "dataset_id": chunk.dataset_id,
            "shard_id": chunk.shard_id,
            "snapshot_id": snapshot_id,
            "chunk_id": chunk.chunk_id,
            "document_id": chunk.document_id,
            "file_path": chunk.file_path,
            "content": chunk.content,
            "tokens": chunk.tokens,
            "status": chunk.status,
        }


def _evidence_rows(
    refs: Iterable[EvidenceRef], snapshot_id: str
) -> Iterator[dict[str, object]]:
    for ref in refs:
        yield {
            "dataset_id": ref.dataset_id,
            "shard_id": ref.shard_id,
            "snapshot_id": snapshot_id,
            "object_kind": ref.object_kind,
            "object_key": ref.object_key,
            "chunk_id": ref.chunk_id,
            "document_id": ref.document_id,
            "status": ref.status,
            "mapping_source": ref.mapping_source,
        }


def _record_hash(payload: dict[str, object]) -> str:
    return hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
