from __future__ import annotations

import json
from pathlib import Path

from conftest import write_store

from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.cli import main
from lightrag_graph_platform.shard_capacity import CapacityThresholds, inspect_shard_capacity
from lightrag_graph_platform.snapshot import create_snapshot


def test_shard_capacity_classifies_ok_warn_and_seal_and_suggests_next_shard(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    for shard in ("00", "01"):
        write_store(
            source,
            shard,
            nodes=[
                {"source_id": f"{shard}-A", "chunk": "c1", "document": "d1", "file": "a.md"},
                {"source_id": f"{shard}-B", "chunk": "c1", "document": "d1", "file": "a.md"},
                {"source_id": f"{shard}-C", "chunk": "c1", "document": "d1", "file": "a.md"},
            ],
            edges=[(f"{shard}-A", f"{shard}-B", "rel")],
            chunks={"c1": {"full_doc_id": "d1", "content": "text"}},
        )
    # Write 5 fake docs into shard 01 to trigger soft/hard doc thresholds.
    (source / "rag_storage_shard_01" / "kv_store_full_docs.json").write_text(
        json.dumps({f"doc-{i}": {"content": "x"} for i in range(5)}),
        encoding="utf-8",
    )
    lake = tmp_path / "lake"
    ledger_path = tmp_path / "ledger.duckdb"
    snap = create_snapshot(source, lake, "dataset", ("00", "01"))
    manifest = lake / "manifests" / "dataset" / f"{snap.snapshot_id}.json"
    build_snapshot(snap, tmp_path / "build", ledger_path, manifest_path=manifest)

    report = inspect_shard_capacity(
        source_root=source,
        ledger_path=ledger_path,
        dataset_id="dataset",
        thresholds=CapacityThresholds(
            soft_entities=4,
            hard_entities=10,
            soft_docs=3,
            hard_docs=5,
        ),
    )
    assert report["shard_count"] == 2
    assert report["active_shard"] == "01"
    assert report["next_shard_id"] == "02"
    assert report["overall_status"] == "SEAL_NOW"
    assert report["recommend_create_new_shard"] is True
    by_id = {row["shard_id"]: row for row in report["shards"]}
    assert by_id["00"]["status"] == "OK"
    assert by_id["01"]["status"] == "SEAL_NOW"
    assert by_id["01"]["documents"] == 5
    assert by_id["01"]["entities"] == 3


def test_shard_capacity_cli_runs(tmp_path: Path, capsys: object) -> None:
    source = tmp_path / "source"
    write_store(
        source,
        "07",
        nodes=[{"source_id": "A", "chunk": "c1", "document": "d1", "file": "a.md"}],
        edges=[],
        chunks={"c1": {"full_doc_id": "d1", "content": "x"}},
    )
    code = main(["shard-capacity", "--source-root", str(source)])
    assert code == 0
