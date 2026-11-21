from __future__ import annotations

import json
from pathlib import Path

import pytest
from conftest import write_store

import lightrag_graph_platform.snapshot as snapshot_module
from lightrag_graph_platform.io import copy_file_atomic, sha256_file
from lightrag_graph_platform.models import SnapshotManifest
from lightrag_graph_platform.snapshot import create_snapshot, validate_snapshot


def _write_simple_store(root: Path, shard: str) -> Path:
    return write_store(
        root,
        shard,
        nodes=[
            {
                "source_id": f"entity-{shard}",
                "chunk": f"chunk-{shard}",
                "document": f"doc-{shard}",
                "file": f"{shard}.md",
            }
        ],
        edges=[],
        chunks={
            f"chunk-{shard}": {
                "full_doc_id": f"doc-{shard}",
                "file_path": f"{shard}.md",
                "content": f"source {shard}",
            }
        },
        entity_chunks={f"entity-{shard}": [f"chunk-{shard}"]},
        relation_chunks={},
    )


def test_source_change_after_another_shard_was_hashed_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source"
    _write_simple_store(source, "00")
    _write_simple_store(source, "01")
    shard_zero_graph = (
        source
        / "rag_storage_shard_00"
        / "graph_chunk_entity_relation.graphml"
    )
    shard_one_graph = (
        source
        / "rag_storage_shard_01"
        / "graph_chunk_entity_relation.graphml"
    )
    real_sha256_file = sha256_file
    mutated = False

    def hash_and_mutate_other_shard(path: Path, block_size: int = 1024 * 1024) -> str:
        nonlocal mutated
        digest = real_sha256_file(path, block_size=block_size)
        if path == shard_zero_graph and not mutated:
            shard_one_graph.write_bytes(shard_one_graph.read_bytes() + b"\n")
            mutated = True
        return digest

    monkeypatch.setattr(snapshot_module, "sha256_file", hash_and_mutate_other_shard)

    with pytest.raises(RuntimeError, match="source set changed"):
        create_snapshot(
            source,
            tmp_path / "lake",
            "dataset",
            ("00", "01"),
            snapshot_id="hash-race",
        )


def test_source_change_after_another_shard_was_copied_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source"
    _write_simple_store(source, "00")
    _write_simple_store(source, "01")
    shard_zero_graph = (
        source
        / "rag_storage_shard_00"
        / "graph_chunk_entity_relation.graphml"
    )
    shard_one_graph = (
        source
        / "rag_storage_shard_01"
        / "graph_chunk_entity_relation.graphml"
    )
    real_copy_file_atomic = copy_file_atomic
    mutated = False

    def copy_then_mutate_other_shard(source_path: Path, target_path: Path) -> None:
        nonlocal mutated
        real_copy_file_atomic(source_path, target_path)
        if source_path == shard_zero_graph and not mutated:
            shard_one_graph.write_bytes(shard_one_graph.read_bytes() + b"\n")
            mutated = True

    monkeypatch.setattr(
        snapshot_module,
        "copy_file_atomic",
        copy_then_mutate_other_shard,
    )

    with pytest.raises(RuntimeError, match="source set changed"):
        create_snapshot(
            source,
            tmp_path / "lake",
            "dataset",
            ("00", "01"),
            snapshot_id="copy-race",
        )


def test_immutable_replay_does_not_rewrite_manifest_after_live_source_change(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    _write_simple_store(source, "00")
    lake = tmp_path / "lake"
    first = create_snapshot(
        source,
        lake,
        "dataset",
        ("00",),
        snapshot_id="stable",
    )
    manifest_path = lake / "manifests" / "dataset" / "stable.json"
    original_manifest = manifest_path.read_bytes()
    graph_path = (
        source
        / "rag_storage_shard_00"
        / "graph_chunk_entity_relation.graphml"
    )
    graph_path.write_bytes(graph_path.read_bytes() + b"\n")

    replay = create_snapshot(
        source,
        lake,
        "dataset",
        ("00",),
        snapshot_id="stable",
    )

    assert replay.snapshot_id == first.snapshot_id
    assert replay.source_set == first.source_set
    assert manifest_path.read_bytes() == original_manifest
    validate_snapshot(replay, lake_root=lake)


def test_manifest_records_coherent_source_set_and_optional_provenance(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    store = _write_simple_store(source, "00")
    vector_path = store / "vdb_entities.json"
    vector_path.write_text(
        json.dumps(
            {
                "embedding_dim": 3,
                "data": [{"__vector__": [0.1, 0.2, 0.3]}],
            }
        ),
        encoding="utf-8",
    )
    upstream_config = tmp_path / "lightrag.env"
    upstream_config.write_text(
        "EMBEDDING_MODEL=test-embedding\n",
        encoding="utf-8",
    )
    lake = tmp_path / "lake"

    manifest = create_snapshot(
        source,
        lake,
        "dataset",
        ("00",),
        snapshot_id="metadata",
        upstream_version="1.5.1",
        upstream_config_path=upstream_config,
        vector_store_paths={"entities": vector_path},
        vector_model="test-embedding",
        vector_model_version="v1",
        vector_record_counts={"entities": 1},
    )

    assert manifest.exporter_version == "2"
    assert manifest.source_set is not None
    assert len(manifest.source_set.sha256) == 64
    assert manifest.source_set.file_count == 6
    assert manifest.source_set.byte_size > 0
    assert manifest.upstream is not None
    assert manifest.upstream.version == "1.5.1"
    assert manifest.upstream.config_sha256 is not None
    assert manifest.vector_stores[0].name == "entities"
    assert manifest.vector_stores[0].sha256 == sha256_file(vector_path)
    assert manifest.vector_stores[0].embedding_dim == 3
    assert manifest.vector_stores[0].record_count == 1
    assert manifest.vector_stores[0].model == "test-embedding"
    assert manifest.vector_stores[0].model_version == "v1"
    assert manifest.vector_stores[0].snapshot_path is not None
    assert (lake / manifest.vector_stores[0].snapshot_path).is_file()
    assert manifest.shards[0].parse.status == "not_parsed"
    assert manifest.shards[0].parse.node_records is None
    assert manifest.shards[0].parse.edge_records is None

    loaded = SnapshotManifest.model_validate(
        json.loads(
            (lake / "manifests" / "dataset" / "metadata.json").read_text(
                encoding="utf-8"
            )
        )
    )
    validate_snapshot(loaded, lake_root=lake)
