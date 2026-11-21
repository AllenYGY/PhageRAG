from __future__ import annotations

import json
from pathlib import Path

import pytest


def write_json(path: Path, payload: object) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")


def write_store(
    root: Path,
    shard: str,
    *,
    nodes: list[dict[str, object]],
    edges: list[tuple[str, str, str]],
    chunks: dict[str, dict[str, object]],
    entity_chunks: dict[str, list[str]] | None = None,
    relation_chunks: dict[str, list[str]] | None = None,
) -> Path:
    store = root / f"rag_storage_shard_{shard}"
    store.mkdir(parents=True)
    graphml = [
        '<?xml version="1.0" encoding="utf-8"?>',
        '<graphml xmlns="http://graphml.graphdrawing.org/xmlns">',
        '<key id="k0" for="node" attr.name="entity_id" attr.type="string"/>',
        '<key id="k1" for="node" attr.name="id" attr.type="string"/>',
        '<key id="k2" for="node" attr.name="entity_type" attr.type="string"/>',
        '<key id="k3" for="node" attr.name="description" attr.type="string"/>',
        '<key id="k4" for="node" attr.name="source_id" attr.type="string"/>',
        '<key id="k5" for="node" attr.name="file_path" attr.type="string"/>',
        '<key id="e0" for="edge" attr.name="source" attr.type="string"/>',
        '<key id="e1" for="edge" attr.name="target" attr.type="string"/>',
        '<key id="e2" for="edge" attr.name="description" attr.type="string"/>',
        '<key id="e3" for="edge" attr.name="source_id" attr.type="string"/>',
        '<key id="e4" for="edge" attr.name="file_path" attr.type="string"/>',
        '<graph edgedefault="undirected">',
    ]
    for node in nodes:
        source_id = str(node["source_id"])
        graphml.extend(
            [
                f'<node id="{_xml(source_id)}">',
                f'<data key="k0">{_xml(source_id)}</data>',
                f'<data key="k1">{_xml(source_id)}</data>',
                f'<data key="k2">{_xml(str(node.get("type", "concept")))}</data>',
                f'<data key="k3">{_xml(str(node.get("description", "")))}</data>',
                f'<data key="k4">{_xml(str(node["chunk"]))}</data>',
                f'<data key="k5">{_xml(str(node["file"]))}</data>',
                "</node>",
            ]
        )
    for index, (source, target, description) in enumerate(edges):
        graphml.extend(
            [
                f'<edge id="edge-{index}" source="{_xml(source)}" target="{_xml(target)}">',
                f'<data key="e0">{_xml(source)}</data>',
                f'<data key="e1">{_xml(target)}</data>',
                f'<data key="e2">{_xml(description)}</data>',
                f'<data key="e3">{_xml(str(nodes[0]["chunk"]))}</data>',
                f'<data key="e4">{_xml(str(nodes[0]["file"]))}</data>',
                "</edge>",
            ]
        )
    graphml.extend(["</graph>", "</graphml>"])
    (store / "graph_chunk_entity_relation.graphml").write_text(
        "\n".join(graphml), encoding="utf-8"
    )
    documents = {
        str(item["document"]): {
            "content": "document",
            "file_path": str(item["file"]),
            "chunk_options": {},
        }
        for item in nodes
    }
    statuses = {
        str(item["document"]): {"status": "processed"} for item in nodes
    }
    write_json(store / "kv_store_full_docs.json", documents)
    write_json(store / "kv_store_doc_status.json", statuses)
    write_json(store / "kv_store_text_chunks.json", chunks)
    write_json(
        store / "kv_store_entity_chunks.json",
        {
            key: {"chunk_ids": value, "count": len(value)}
            for key, value in (entity_chunks or {}).items()
        },
    )
    write_json(
        store / "kv_store_relation_chunks.json",
        {
            key: {"chunk_ids": value, "count": len(value)}
            for key, value in (relation_chunks or {}).items()
        },
    )
    return store


def _xml(value: str) -> str:
    return (
        value.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


@pytest.fixture
def two_shard_store(tmp_path: Path) -> Path:
    root = tmp_path / "source"
    chunks = {
        "chunk-a": {
            "full_doc_id": "doc-a",
            "file_path": "a.md",
            "content": "A source",
            "tokens": 2,
        }
    }
    write_store(
        root,
        "00",
        nodes=[
            {"source_id": "A", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
            {"source_id": "B", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
            {"source_id": "C", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
        ],
        edges=[("A", "B", "shared relation")],
        chunks=chunks,
        entity_chunks={"A": ["chunk-a"]},
        relation_chunks={"A<SEP>B": ["chunk-a"]},
    )
    write_store(
        root,
        "01",
        nodes=[
            {"source_id": "A", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
            {"source_id": "B", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
            {"source_id": "D", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
        ],
        edges=[("A", "B", "duplicate cross-shard relation")],
        chunks=chunks,
        entity_chunks={"D": ["chunk-a"]},
        relation_chunks={"A<SEP>B": ["chunk-a"]},
    )
    return root
