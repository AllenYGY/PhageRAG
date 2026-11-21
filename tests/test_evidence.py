from pathlib import Path

from conftest import write_json, write_store

from lightrag_graph_platform.evidence import (
    entity_refs,
    iter_resolved_chunks,
    load_evidence_index,
    relation_refs,
)


def test_kv_tracking_expands_truncated_graph_references(tmp_path: Path) -> None:
    root = tmp_path / "source"
    store = write_store(
        root,
        "06",
        nodes=[
            {"source_id": "A", "chunk": "truncated", "document": "doc-a", "file": "a.md"}
        ],
        edges=[("A", "B", "relation")],
        chunks={
            "chunk-a": {
                "full_doc_id": "doc-a",
                "file_path": "a.md",
                "content": "A source",
            },
            "chunk-b": {
                "full_doc_id": "doc-a",
                "file_path": "a.md",
                "content": "B source",
            },
        },
        entity_chunks={"A": ["chunk-a", "chunk-b"]},
        relation_chunks={"A<SEP>B": ["chunk-a", "chunk-b"]},
    )
    index = load_evidence_index(store, "dataset", "06")
    entity = entity_refs(index, "dataset", "06", "A", ("truncated",))
    relation = relation_refs(index, "dataset", "06", "A", "B", ("truncated",))
    assert {item.chunk_id for item in entity} == {"chunk-a", "chunk-b"}
    assert {item.chunk_id for item in relation} == {"chunk-a", "chunk-b"}
    assert all(item.status == "resolved" for item in entity + relation)


def test_absent_mapping_uses_graphml_fallback_with_diagnostic(tmp_path: Path) -> None:
    store = write_store(
        tmp_path / "source",
        "06",
        nodes=[
            {"source_id": "A", "chunk": "graph-chunk", "document": "doc-a", "file": "a.md"},
            {"source_id": "B", "chunk": "graph-chunk", "document": "doc-a", "file": "a.md"},
        ],
        edges=[("A", "B", "relation")],
        chunks={
            "graph-chunk": {
                "full_doc_id": "doc-a",
                "file_path": "a.md",
                "content": "graph fallback source",
            }
        },
        entity_chunks={},
        relation_chunks={},
    )
    index = load_evidence_index(store, "dataset", "06")

    entity = entity_refs(index, "dataset", "06", "A", ("graph-chunk",))
    relation = relation_refs(index, "dataset", "06", "A", "B", ("graph-chunk",))

    assert tuple(item.chunk_id for item in entity + relation) == (
        "graph-chunk",
        "graph-chunk",
    )
    assert all(item.mapping_source == "graphml_fallback" for item in entity + relation)
    assert all(item.status == "resolved" for item in entity + relation)
    assert index.counts.fallback == 2
    assert index.counts.complete == 0
    assert tuple(item.code for item in index.diagnostics) == (
        "entity_mapping_absent_graphml_fallback",
        "relation_mapping_absent_graphml_fallback",
    )


def test_present_empty_mapping_is_authoritative_and_does_not_fallback(
    tmp_path: Path,
) -> None:
    store = write_store(
        tmp_path / "source",
        "06",
        nodes=[
            {"source_id": "A", "chunk": "graph-chunk", "document": "doc-a", "file": "a.md"},
            {"source_id": "B", "chunk": "graph-chunk", "document": "doc-a", "file": "a.md"},
        ],
        edges=[("A", "B", "relation")],
        chunks={
            "graph-chunk": {
                "full_doc_id": "doc-a",
                "file_path": "a.md",
                "content": "graph source",
            }
        },
        entity_chunks={"A": []},
        relation_chunks={"A<SEP>B": []},
    )
    index = load_evidence_index(store, "dataset", "06")

    entity = entity_refs(index, "dataset", "06", "A", ("graph-chunk",))
    relation = relation_refs(index, "dataset", "06", "A", "B", ("graph-chunk",))

    assert entity == ()
    assert relation == ()
    assert index.counts.empty == 2
    assert index.counts.fallback == 0
    assert tuple(item.code for item in index.diagnostics) == (
        "entity_mapping_present_empty",
        "relation_mapping_present_empty",
    )


def test_document_status_controls_chunk_resolution(tmp_path: Path) -> None:
    store = write_store(
        tmp_path / "source",
        "06",
        nodes=[
            {"source_id": "A", "chunk": "chunk-ok", "document": "doc-ok", "file": "ok.md"}
        ],
        edges=[],
        chunks={},
        entity_chunks={"A": ["chunk-ok", "chunk-failed", "chunk-deleted", "chunk-processing"]},
    )
    chunks = {
        "chunk-ok": {
            "full_doc_id": "doc-ok",
            "file_path": "ok.md",
            "content": "usable",
        },
        "chunk-failed": {
            "full_doc_id": "doc-failed",
            "file_path": "failed.md",
            "content": "failed",
        },
        "chunk-deleted": {
            "full_doc_id": "doc-deleted",
            "file_path": "deleted.md",
            "content": "deleted",
        },
        "chunk-processing": {
            "full_doc_id": "doc-processing",
            "file_path": "processing.md",
            "content": "processing",
        },
    }
    write_json(store / "kv_store_text_chunks.json", chunks)
    write_json(
        store / "kv_store_full_docs.json",
        {document_id: {"content": document_id} for document_id in (
            "doc-ok",
            "doc-failed",
            "doc-deleted",
            "doc-processing",
        )},
    )
    write_json(
        store / "kv_store_doc_status.json",
        {
            "doc-ok": {"status": "processed"},
            "doc-failed": {"status": "failed"},
            "doc-deleted": {"status": "deleted"},
            "doc-processing": {"status": "processing"},
        },
    )
    index = load_evidence_index(store, "dataset", "06")

    refs = entity_refs(
        index,
        "dataset",
        "06",
        "A",
        ("chunk-ok", "chunk-failed", "chunk-deleted", "chunk-processing"),
    )

    assert tuple(item.status for item in refs) == (
        "resolved",
        "failed",
        "deleted",
        "processing",
    )
    assert tuple(chunk.chunk_id for chunk in iter_resolved_chunks(refs, index)) == (
        "chunk-ok",
    )
    assert index.counts.resolved == 1
    assert index.counts.unresolved == 3


def test_missing_chunk_and_missing_document_are_counted_separately(
    tmp_path: Path,
) -> None:
    store = write_store(
        tmp_path / "source",
        "06",
        nodes=[
            {
                "source_id": "A",
                "chunk": "chunk-missing-doc",
                "document": "doc-present",
                "file": "a.md",
            }
        ],
        edges=[],
        chunks={},
        entity_chunks={"A": ["chunk-present", "chunk-missing-chunk"]},
    )
    write_json(
        store / "kv_store_text_chunks.json",
        {
            "chunk-present": {
                "full_doc_id": "doc-missing",
                "file_path": "missing.md",
                "content": "missing document",
            }
        },
    )
    index = load_evidence_index(store, "dataset", "06")

    refs = entity_refs(index, "dataset", "06", "A", ("ignored",))

    assert tuple(item.status for item in refs) == ("missing_document", "missing_chunk")
    assert index.counts.missing == 1
    assert index.counts.unresolved == 1
