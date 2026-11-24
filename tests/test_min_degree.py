from __future__ import annotations

import csv
from datetime import UTC, datetime
from pathlib import Path

import pytest
from conftest import write_store

from lightrag_graph_platform.analytics import run_analysis
from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.hierarchy_published import build_published_hierarchy
from lightrag_graph_platform.identity import entity_key
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.models import AliasRecord
from lightrag_graph_platform.snapshot import create_snapshot


def test_min_degree_filters_isolated_nodes_across_pipeline(
    tmp_path: Path, two_shard_store: Path
) -> None:
    lake = tmp_path / "lake"
    ledger_path = tmp_path / "ledger.duckdb"
    build_dir = tmp_path / "build"

    snapshot = create_snapshot(two_shard_store, lake, "dataset", ("00", "01"))
    manifest = lake / "manifests" / "dataset" / f"{snapshot.snapshot_id}.json"

    report = build_snapshot(
        snapshot,
        build_dir,
        ledger_path,
        graph_version="v1-deg1",
        manifest_path=manifest,
        min_degree=1,
    )
    assert report.min_degree == 1
    assert report.counts.isolated_nodes == 0
    # two_shard_store has 4 unique entities with 1 unique edge (2 connected, 2 isolated).
    assert report.counts.nodes == 2
    assert report.counts.edges == 1

    with (build_dir / "neo4j-import" / "entities.csv").open(encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    exported_source_ids = {row["source_id"] for row in rows}
    assert "C" not in exported_source_ids
    assert len(rows) == 2
    assert all(int(row["degree:long"]) >= 1 for row in rows)

    with Ledger(ledger_path) as ledger:
        assert ledger.min_degree("dataset") == 1
        # Fact table keeps all raw occurrences including isolated nodes.
        raw_entities = ledger.connection.execute(
            "SELECT count(DISTINCT entity_key) FROM entity_occurrences WHERE dataset_id = 'dataset'"
        ).fetchone()
        assert raw_entities is not None and raw_entities[0] == 4

        # Approved alias on isolated node C must not appear in export.
        ledger.upsert_alias(
            AliasRecord(
                dataset_id="dataset",
                entity_key=entity_key("dataset", "C"),
                alias="IsolatedAlias",
                source="manual",
                relationship="exact",
                confidence=1.0,
                review_status="approved",
            )
        )
        ledger.export_current("dataset", tmp_path / "reexport", "v1-deg1")
        with (tmp_path / "reexport" / "aliases.csv").open(encoding="utf-8") as stream:
            alias_rows = list(csv.DictReader(stream))
        assert alias_rows == []

        verified_ids = [row["source_id"] for row in ledger.verification_entities("dataset", 100)]
        assert "C" not in verified_ids
        assert len(verified_ids) == 2

        ledger.finalize_staged_version(
            "dataset",
            "v1-deg1",
            verified_batch_ids=ledger.pending_batches("dataset"),
            published_at=datetime(2026, 1, 1, tzinfo=UTC),
        )

    analysis = run_analysis(ledger_path, tmp_path / "analytics", "dataset")
    assert analysis.nodes == 2
    assert analysis.edges == 1
    assert analysis.isolated_nodes == 0

    hierarchy = build_published_hierarchy(
        ledger_path, "dataset", "v1-deg1", tmp_path / "hierarchy"
    )
    assert hierarchy["counts"]["nodes"] == 2
    assert hierarchy["counts"]["isolated_nodes"] == 0


def test_min_degree_cannot_switch_on_published_ledger_and_drops_newly_isolated(
    tmp_path: Path,
) -> None:
    source1 = tmp_path / "source1"
    source2 = tmp_path / "source2"
    lake = tmp_path / "lake"
    ledger_path = tmp_path / "ledger.duckdb"

    write_store(
        source1,
        "00",
        nodes=[
            {"source_id": "A", "chunk": "c1", "document": "d1", "file": "a.md"},
            {"source_id": "B", "chunk": "c1", "document": "d1", "file": "a.md"},
            {"source_id": "ISO", "chunk": "c1", "document": "d1", "file": "a.md"},
        ],
        edges=[("A", "B", "links")],
        chunks={"c1": {"full_doc_id": "d1", "content": "A links B"}},
    )
    snap1 = create_snapshot(source1, lake, "dataset", ("00",))
    manifest1 = lake / "manifests" / "dataset" / f"{snap1.snapshot_id}.json"
    build_snapshot(
        snap1,
        tmp_path / "b1",
        ledger_path,
        graph_version="v1",
        manifest_path=manifest1,
        min_degree=1,
    )
    with Ledger(ledger_path) as ledger:
        ledger.finalize_staged_version(
            "dataset",
            "v1",
            verified_batch_ids=ledger.pending_batches("dataset"),
            published_at=datetime(2026, 1, 1, tzinfo=UTC),
        )

    # Switching min_degree on an already published ledger is rejected.
    with pytest.raises(ValueError, match="independent ledger"):
        build_snapshot(
            snap1,
            tmp_path / "b-bad",
            ledger_path,
            graph_version="v2-bad",
            manifest_path=manifest1,
            min_degree=0,
        )

    # Removing edge A-B drops A and B to degree 0; desired_entities excludes them.
    write_store(
        source2,
        "00",
        nodes=[
            {"source_id": "A", "chunk": "c1", "document": "d1", "file": "a.md"},
            {"source_id": "B", "chunk": "c1", "document": "d1", "file": "a.md"},
            {"source_id": "ISO", "chunk": "c1", "document": "d1", "file": "a.md"},
        ],
        edges=[],
        chunks={"c1": {"full_doc_id": "d1", "content": "No edges"}},
    )
    snap2 = create_snapshot(source2, lake, "dataset", ("00",))
    manifest2 = lake / "manifests" / "dataset" / f"{snap2.snapshot_id}.json"
    report2 = build_snapshot(
        snap2, tmp_path / "b2", ledger_path, graph_version="v2", manifest_path=manifest2
    )
    assert report2.min_degree == 1
    assert report2.counts.nodes == 0
    assert report2.counts.edges == 0
    with Ledger(ledger_path, read_only=True) as ledger:
        assert ledger.desired_entities("dataset", [entity_key("dataset", "A")]) == []
