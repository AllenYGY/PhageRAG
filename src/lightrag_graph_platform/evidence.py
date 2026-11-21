"""Recover complete source references from LightRAG KV storage."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from lightrag_graph_platform.identity import edge_key, entity_key, relation_evidence_key
from lightrag_graph_platform.io import iter_json_records
from lightrag_graph_platform.models import ChunkEvidence, EvidenceCounts, EvidenceRef


@dataclass(frozen=True)
class EvidenceDiagnostic:
    code: Literal[
        "entity_mapping_absent_graphml_fallback",
        "relation_mapping_absent_graphml_fallback",
        "entity_mapping_present_empty",
        "relation_mapping_present_empty",
    ]
    shard_id: str
    object_kind: Literal["entity", "relation"]
    object_id: str


@dataclass
class _EvidenceCounters:
    complete: int = 0
    fallback: int = 0
    empty: int = 0
    missing: int = 0
    unresolved: int = 0
    resolved: int = 0
    diagnostic_limit: int = 100
    diagnostics: list[EvidenceDiagnostic] = field(default_factory=list)


@dataclass(frozen=True)
class EvidenceIndex:
    chunks: dict[str, ChunkEvidence]
    entity_chunks: dict[str, tuple[str, ...]]
    relation_chunks: dict[str, tuple[str, ...]]
    document_status: dict[str, str]
    _counters: _EvidenceCounters = field(
        default_factory=_EvidenceCounters,
        repr=False,
        compare=False,
    )

    @property
    def counts(self) -> EvidenceCounts:
        counters = self._counters
        return EvidenceCounts(
            complete=counters.complete,
            fallback=counters.fallback,
            empty=counters.empty,
            missing=counters.missing,
            unresolved=counters.unresolved,
            resolved=counters.resolved,
        )

    @property
    def diagnostics(self) -> tuple[EvidenceDiagnostic, ...]:
        return tuple(self._counters.diagnostics)


def load_evidence_index(
    store: Path,
    dataset_id: str,
    shard_id: str,
    *,
    diagnostic_limit: int = 100,
) -> EvidenceIndex:
    if diagnostic_limit < 0:
        raise ValueError("diagnostic_limit cannot be negative")
    text_path = store / "kv_store_text_chunks.json"
    docs_path = store / "kv_store_full_docs.json"
    status_path = store / "kv_store_doc_status.json"
    entity_path = store / "kv_store_entity_chunks.json"
    relation_path = store / "kv_store_relation_chunks.json"
    for path in (text_path, docs_path, status_path, entity_path, relation_path):
        _require_file(path)

    document_ids = {key for key, _ in iter_json_records(docs_path)}
    document_status_rows = {
        str(key): str(row.get("status") or "").strip().lower()
        for key, row in iter_json_records(status_path)
    }
    chunks: dict[str, ChunkEvidence] = {}
    for chunk_id, row in iter_json_records(text_path):
        document_id = str(row.get("full_doc_id") or "")
        chunks[chunk_id] = ChunkEvidence(
            dataset_id=dataset_id,
            shard_id=shard_id,
            chunk_id=chunk_id,
            document_id=document_id,
            file_path=str(row.get("file_path") or ""),
            content=str(row.get("content") or ""),
            tokens=_optional_int(row.get("tokens")),
            status=_chunk_status(document_id, document_ids, document_status_rows),
        )

    entity_chunks = {
        str(key): tuple(str(item) for item in row.get("chunk_ids", ()) if str(item))
        for key, row in iter_json_records(entity_path)
    }
    relation_chunks = {
        str(key): tuple(str(item) for item in row.get("chunk_ids", ()) if str(item))
        for key, row in iter_json_records(relation_path)
    }
    return EvidenceIndex(
        chunks=chunks,
        entity_chunks=entity_chunks,
        relation_chunks=relation_chunks,
        document_status=document_status_rows,
        _counters=_EvidenceCounters(diagnostic_limit=diagnostic_limit),
    )


def entity_refs(
    index: EvidenceIndex,
    dataset_id: str,
    shard_id: str,
    source_id: str,
    graph_chunk_ids: Iterable[str],
) -> tuple[EvidenceRef, ...]:
    mapping = _mapping(index.entity_chunks, (source_id,))
    if mapping is None:
        index._counters.fallback += 1
        _record_diagnostic(
            index,
            "entity_mapping_absent_graphml_fallback",
            shard_id,
            "entity",
            source_id,
        )
        chunk_ids = tuple(graph_chunk_ids)
        mapping_source: Literal["authoritative", "graphml_fallback"] = (
            "graphml_fallback"
        )
    elif not mapping:
        index._counters.empty += 1
        _record_diagnostic(
            index,
            "entity_mapping_present_empty",
            shard_id,
            "entity",
            source_id,
        )
        chunk_ids = ()
        mapping_source = "authoritative"
    else:
        index._counters.complete += 1
        chunk_ids = mapping
        mapping_source = "authoritative"
    return _refs(
        dataset_id,
        shard_id,
        "entity",
        entity_key(dataset_id, source_id),
        chunk_ids,
        index,
        mapping_source,
    )


def relation_refs(
    index: EvidenceIndex,
    dataset_id: str,
    shard_id: str,
    source_id: str,
    target_id: str,
    graph_chunk_ids: Iterable[str],
) -> tuple[EvidenceRef, ...]:
    mapping = _mapping(
        index.relation_chunks,
        (
            relation_evidence_key(source_id, target_id),
            f"{source_id}<SEP>{target_id}",
        ),
    )
    object_id = f"{source_id}<SEP>{target_id}"
    if mapping is None:
        index._counters.fallback += 1
        _record_diagnostic(
            index,
            "relation_mapping_absent_graphml_fallback",
            shard_id,
            "relation",
            object_id,
        )
        chunk_ids = tuple(graph_chunk_ids)
        mapping_source: Literal["authoritative", "graphml_fallback"] = (
            "graphml_fallback"
        )
    elif not mapping:
        index._counters.empty += 1
        _record_diagnostic(
            index,
            "relation_mapping_present_empty",
            shard_id,
            "relation",
            object_id,
        )
        chunk_ids = ()
        mapping_source = "authoritative"
    else:
        index._counters.complete += 1
        chunk_ids = mapping
        mapping_source = "authoritative"
    object_key = edge_key(
        dataset_id,
        entity_key(dataset_id, source_id),
        entity_key(dataset_id, target_id),
    )
    return _refs(
        dataset_id,
        shard_id,
        "relation",
        object_key,
        chunk_ids,
        index,
        mapping_source,
    )


def iter_resolved_chunks(
    refs: Iterable[EvidenceRef], index: EvidenceIndex
) -> Iterator[ChunkEvidence]:
    seen: set[str] = set()
    for ref in refs:
        if ref.chunk_id in seen:
            continue
        seen.add(ref.chunk_id)
        chunk = index.chunks.get(ref.chunk_id)
        if chunk is not None and chunk.status == "resolved":
            yield chunk


def _refs(
    dataset_id: str,
    shard_id: str,
    object_kind: Literal["entity", "relation"],
    object_key: str,
    chunk_ids: Iterable[str],
    index: EvidenceIndex,
    mapping_source: Literal["authoritative", "graphml_fallback"],
) -> tuple[EvidenceRef, ...]:
    refs = []
    seen: set[str] = set()
    for chunk_id in chunk_ids:
        normalized_chunk_id = str(chunk_id)
        if not normalized_chunk_id or normalized_chunk_id in seen:
            continue
        seen.add(normalized_chunk_id)
        chunk = index.chunks.get(normalized_chunk_id)
        if chunk is None:
            status = "missing_chunk"
            index._counters.missing += 1
        elif chunk.status == "resolved":
            status = "resolved"
            index._counters.resolved += 1
        else:
            status = chunk.status
            index._counters.unresolved += 1
        refs.append(
            EvidenceRef(
                dataset_id=dataset_id,
                shard_id=shard_id,
                object_kind=object_kind,
                object_key=object_key,
                chunk_id=normalized_chunk_id,
                document_id=chunk.document_id if chunk else "",
                status=status,
                mapping_source=mapping_source,
            )
        )
    return tuple(refs)


def _mapping(
    mappings: dict[str, tuple[str, ...]], keys: Iterable[str]
) -> tuple[str, ...] | None:
    for key in keys:
        if key in mappings:
            return mappings[key]
    return None


def _chunk_status(
    document_id: str,
    document_ids: set[str],
    document_status: dict[str, str],
) -> str:
    if not document_id or document_id not in document_ids:
        return "missing_document"
    status = document_status.get(document_id)
    if not status:
        return "missing_status"
    if status == "processed":
        return "resolved"
    return status


def _record_diagnostic(
    index: EvidenceIndex,
    code: Literal[
        "entity_mapping_absent_graphml_fallback",
        "relation_mapping_absent_graphml_fallback",
        "entity_mapping_present_empty",
        "relation_mapping_present_empty",
    ],
    shard_id: str,
    object_kind: Literal["entity", "relation"],
    object_id: str,
) -> None:
    if len(index._counters.diagnostics) >= index._counters.diagnostic_limit:
        return
    index._counters.diagnostics.append(
        EvidenceDiagnostic(
            code=code,
            shard_id=shard_id,
            object_kind=object_kind,
            object_id=object_id,
        )
    )


def _require_file(path: Path) -> None:
    if not path.is_file():
        raise FileNotFoundError(f"required LightRAG store file is missing: {path}")


def _optional_int(value: object) -> int | None:
    try:
        return int(str(value)) if value is not None else None
    except (TypeError, ValueError):
        return None
