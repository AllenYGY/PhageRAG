from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from conftest import write_store

from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.hierarchy_snapshot import (
    copy_frozen_snapshot,
    freeze_snapshot,
    load_frozen_snapshot,
)
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.snapshot import create_snapshot


@pytest.fixture
def published_shard(tmp_path: Path) -> tuple[Path, Path, str]:
    source = tmp_path / "source"
    nodes: list[dict[str, object]] = [
        {"source_id": name, "chunk": "chunk", "document": "doc", "file": "fixture.md"}
        for name in ("A", "B", "isolated")
    ]
    write_store(
        source,
        "06",
        nodes=nodes,
        edges=[("A", "B", "relation"), ("B", "A", "duplicate")],
        chunks={"chunk": {"full_doc_id": "doc", "content": "source text"}},
        entity_chunks={"A": ["chunk"]},
        relation_chunks={"A<SEP>B": ["chunk"]},
    )
    lake = tmp_path / "lake"
    snapshot = create_snapshot(source, lake, "dataset", ("06",))
    manifest = lake / "manifests" / "dataset" / f"{snapshot.snapshot_id}.json"
    ledger_path = tmp_path / "ledger.duckdb"
    build_snapshot(snapshot, tmp_path / "build", ledger_path, manifest_path=manifest)
    with Ledger(ledger_path) as ledger:
        version = ledger.staged_version("dataset")
        assert version is not None
        ledger.finalize_staged_version(
            "dataset",
            version,
            verified_batch_ids=ledger.pending_batches("dataset"),
            published_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
    return ledger_path, manifest, version


def test_freeze_retains_canonical_entities_and_snapshot_evidence(
    tmp_path: Path, published_shard: tuple[Path, Path, str]
) -> None:
    ledger, manifest, version = published_shard
    output = tmp_path / "frozen"
    freeze_snapshot(ledger, manifest, output, version, "06", expected_nodes=3, expected_edges=1)
    assert (output / "frozen-manifest.json").read_bytes() == (
        output / "manifest.json"
    ).read_bytes()
    frozen = load_frozen_snapshot(output)
    assert frozen["graph_version"] == version
    assert frozen["counts"]["nodes"] == 3
    assert frozen["counts"]["edges"] == 1
    assert frozen["counts"]["isolated_nodes"] == 1
    assert frozen["counts"]["degree_one_nodes"] == 2
    assert {row["source_id"] for row in pq.read_table(output / "entities.parquet").to_pylist()} == {
        "A", "B", "isolated",
    }
    assert pq.read_table(output / "relationships.parquet").num_rows == 1
    assert pq.read_table(output / "chunks.parquet").num_rows == 1
    assert pq.read_table(output / "evidence_refs.parquet").num_rows >= 2


def test_freeze_rejects_nonmatching_version_and_counts_without_publication(
    tmp_path: Path, published_shard: tuple[Path, Path, str]
) -> None:
    ledger, manifest, version = published_shard
    output = tmp_path / "frozen"
    with pytest.raises(ValueError, match="published graph version"):
        freeze_snapshot(ledger, manifest, output, "different", "06")
    with pytest.raises(ValueError, match="node or edge count"):
        freeze_snapshot(ledger, manifest, output, version, "06", expected_nodes=4)
    assert not output.exists()


def test_frozen_input_rejects_tampered_parquet(
    tmp_path: Path, published_shard: tuple[Path, Path, str]
) -> None:
    ledger, manifest, version = published_shard
    output = tmp_path / "frozen"
    freeze_snapshot(ledger, manifest, output, version, "06")
    with (output / "chunks.parquet").open("ab") as handle:
        handle.write(b"tampered")
    with pytest.raises(ValueError, match="hash mismatch"):
        load_frozen_snapshot(output)


def test_copy_frozen_snapshot_supports_the_legacy_single_manifest(
    tmp_path: Path, published_shard: tuple[Path, Path, str]
) -> None:
    ledger, manifest, version = published_shard
    output = tmp_path / "frozen"
    freeze_snapshot(ledger, manifest, output, version, "06")
    (output / "manifest.json").unlink()
    destination = tmp_path / "copy"
    destination.mkdir()

    copy_frozen_snapshot(output, destination)

    assert (destination / "frozen-manifest.json").is_file()
    assert not (destination / "manifest.json").exists()
    assert load_frozen_snapshot(destination)["graph_version"] == version


def test_freeze_rejects_forged_chunk_store_with_same_graph(
    tmp_path: Path, published_shard: tuple[Path, Path, str]
) -> None:
    ledger, original, version = published_shard
    data = json.loads(original.read_text())
    data["source_set"] = None
    evidence = next(item for item in data["shards"][0]["files"] if item["role"] == "text_chunks")
    payload = b'{"chunk": {"content": "unrelated text"}}'
    altered = original.parents[2] / "altered-chunks.json"
    altered.write_bytes(payload)
    evidence.update(
        snapshot_path=altered.name,
        byte_size=len(payload),
        sha256=hashlib.sha256(payload).hexdigest(),
    )
    forged = original.with_name("forged.json")
    forged.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="snapshot identity|registered manifest"):
        freeze_snapshot(ledger, forged, tmp_path / "frozen", version, "06")


def test_hierarchy_cli_builds_validated_immutable_bundle(
    tmp_path: Path, published_shard: tuple[Path, Path, str]
) -> None:
    from lightrag_graph_platform.cli import main

    ledger, snapshot_manifest, version = published_shard
    frozen = tmp_path / "frozen"
    output = tmp_path / "hierarchy"
    assert main([
        "hierarchy", "freeze", "--ledger", str(ledger), "--snapshot-manifest",
        str(snapshot_manifest), "--graph-version", version, "--output", str(frozen),
    ]) == 0
    arguments = [
        "hierarchy", "build", "--frozen", str(frozen), "--output", str(output),
        "--sample-quotas", "0,0,0,1", "--sweep",
    ]
    assert main(arguments) == 0
    directories = [path for path in output.iterdir() if path.is_dir()]
    assert len(directories) == 1
    bundle = directories[0]
    assert pq.read_table(bundle / "community_membership.parquet").num_rows == 3
    assert (bundle / "evidence_samples.jsonl").is_file()
    assert (bundle / "manifest.json").is_file()
    validation = json.loads((bundle / "validation.json").read_text())
    assert len(validation["seed_comparisons"]) == 9
    assert all(row["adjusted_rand"] is None for row in validation["seed_comparisons"])
    assert "elapsed_seconds" not in validation
    second_output = tmp_path / "replay"
    arguments[arguments.index("--output") + 1] = str(second_output)
    assert main(arguments) == 0
    assert (bundle / "manifest.json").read_bytes() == (
        second_output / bundle.name / "manifest.json"
    ).read_bytes()
    assert main(arguments) == 2
