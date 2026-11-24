from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from conftest import write_store

from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.cli import main
from lightrag_graph_platform.hierarchy_browser import HierarchyBrowser, HierarchyUnavailable
from lightrag_graph_platform.hierarchy_published import build_published_hierarchy
from lightrag_graph_platform.io import sha256_file
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.snapshot import create_snapshot


@pytest.fixture
def published_graph(
    tmp_path: Path, two_shard_store: Path
) -> tuple[Path, str, str, list[dict[str, str]]]:
    source, lake = two_shard_store, tmp_path / "lake"
    graph = source / "rag_storage_shard_00" / "graph_chunk_entity_relation.graphml"
    graph.write_text(
        graph.read_text().replace(">concept<", ">zeta<").replace(
            "</graph>", '<edge id="self" source="C" target="C" /></graph>'
        ),
        encoding="utf-8",
    )
    ledger_path = tmp_path / "ledger.duckdb"
    snapshot = create_snapshot(source, lake, "dataset", ("00", "01"))
    manifest = lake / "manifests" / "dataset" / f"{snapshot.snapshot_id}.json"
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

    write_store(
        source,
        "02",
        nodes=[{"source_id": "Staged", "chunk": "chunk", "document": "doc", "file": "doc.md"}],
        edges=[],
        chunks={"chunk": {"full_doc_id": "doc", "content": "Unpublished"}},
    )
    staged = create_snapshot(source, lake, "dataset", ("02",))
    staged_manifest = lake / "manifests" / "dataset" / f"{staged.snapshot_id}.json"
    build_snapshot(staged, tmp_path / "staged", ledger_path, manifest_path=staged_manifest)
    with Ledger(ledger_path, read_only=True) as ledger:
        staged_version = ledger.staged_version("dataset")
        assert staged_version is not None and staged_version != version
        assert ledger.current_counts("dataset").nodes == 5
    snapshots = [
        {
            "shard_id": shard.shard_id,
            "snapshot_id": shard.snapshot_id,
            "graph_sha256": next(file.sha256 for file in shard.files if file.role == "graph"),
        }
        for shard in snapshot.shards
    ]
    return ledger_path, version, staged_version, snapshots


def test_published_hierarchy_covers_and_browses_canonical_graph(
    tmp_path: Path,
    published_graph: tuple[Path, str, str, list[dict[str, str]]],
    capsys: pytest.CaptureFixture[str],
) -> None:
    ledger, version, _, snapshots = published_graph
    output = tmp_path / "hierarchy"
    assert main([
        "hierarchy", "build-published", "--ledger", str(ledger), "--dataset", "dataset",
        "--graph-version", version, "--output", str(output),
    ]) == 0
    manifest = json.loads(capsys.readouterr().out)
    assert manifest == json.loads((output / "manifest.json").read_text())
    frozen_path = output / "frozen-manifest.json"
    frozen = json.loads(frozen_path.read_text())
    assert manifest["frozen_manifest_sha256"] == sha256_file(frozen_path)
    assert manifest["input_sha256"] == frozen["input_sha256"]
    assert manifest["published_snapshots"] == frozen["published_snapshots"] == snapshots
    assert manifest["graph_version"] == frozen["graph_version"] == version
    assert manifest["coverage"] == {
        "entities": 4, "isolated_entities": 1, "degree_one_entities": 2, "edges": 2,
    }
    assert frozen["counts"]["duplicate_edges_removed"] == 1
    assert manifest["structure"]["levels"][0]["internal_edge_count"] == 2
    assert set(manifest["artifacts"]) == {
        "entities.parquet",
        "community_membership.parquet",
        "hierarchy_nodes.parquet",
        "community_edges.parquet",
    }
    for name, digest in manifest["artifacts"].items():
        assert sha256_file(output / name) == digest
    entities = frozen["files"]["entities.parquet"]
    assert entities == {"rows": 4, "sha256": manifest["artifacts"]["entities.parquet"]}
    assert {path.name for path in output.iterdir()} == {
        *manifest["artifacts"], "manifest.json", "frozen-manifest.json",
    }

    browser = HierarchyBrowser(output, "dataset", edge_limit=10)
    assert browser.preload(version, snapshots) == manifest["hierarchy_version"]
    stale_snapshots = [dict(snapshot) for snapshot in snapshots]
    stale_snapshots[0]["snapshot_id"] = "snapshot-from-another-load"
    stale_browser = HierarchyBrowser(output, "dataset", edge_limit=10)
    with pytest.raises(HierarchyUnavailable, match="failed validation"):
        stale_browser.preload(version, stale_snapshots)
    root = browser.page(version, None, None, 10)
    assert [item.member_count for item in root.items] == [2, 1, 1]
    displayed = {}
    for group in root.items:
        page = browser.page(version, group.id, None, 10)
        assert page.breadcrumb == [group]
        displayed.update({item.name: item.entity_type for item in page.items})
    assert displayed == {"A": "concept", "B": "concept", "C": "zeta", "D": "concept"}

    rows = pq.read_table(output / "community_membership.parquet").to_pylist()
    assert sorted(row["degree"] for row in rows) == [0, 1, 1, 2]


def test_published_hierarchy_rejects_staged_version_and_existing_output(
    tmp_path: Path, published_graph: tuple[Path, str, str, list[dict[str, str]]]
) -> None:
    ledger, version, staged_version, _ = published_graph
    output = tmp_path / "hierarchy"
    with pytest.raises(ValueError, match="published graph version"):
        build_published_hierarchy(ledger, "dataset", staged_version, output)
    assert not output.exists()

    output.mkdir()
    with pytest.raises(ValueError, match="already exists"):
        build_published_hierarchy(ledger, "dataset", version, output)
    assert list(output.iterdir()) == []

    output.rmdir()
    build_published_hierarchy(ledger, "dataset", version, output)
    manifest = (output / "manifest.json").read_bytes()
    with pytest.raises(ValueError, match="already exists"):
        build_published_hierarchy(ledger, "dataset", version, output)
    assert (output / "manifest.json").read_bytes() == manifest
