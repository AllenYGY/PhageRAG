from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from conftest import write_store

from lightrag_graph_platform.analytics import run_analysis
from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.snapshot import create_snapshot


def _write_edge_shard(root: Path, shard: str, source: str, target: str) -> None:
    write_store(
        root,
        shard,
        nodes=[
            {
                "source_id": source,
                "chunk": "chunk-a",
                "document": "doc-a",
                "file": "a.md",
            },
            {
                "source_id": target,
                "chunk": "chunk-a",
                "document": "doc-a",
                "file": "a.md",
            },
        ],
        edges=[(source, target, "relation")],
        chunks={
            "chunk-a": {
                "full_doc_id": "doc-a",
                "file_path": "a.md",
                "content": "source",
            }
        },
        entity_chunks={source: ["chunk-a"], target: ["chunk-a"]},
        relation_chunks={f"{source}<SEP>{target}": ["chunk-a"]},
    )


def test_analysis_canonicalizes_reversed_edge_endpoints_across_shards(tmp_path: Path) -> None:
    source = tmp_path / "source"
    _write_edge_shard(source, "00", "A", "B")
    _write_edge_shard(source, "01", "B", "A")
    manifest = create_snapshot(source, tmp_path / "lake", "dataset", ("00", "01"))
    output = tmp_path / "output"
    report = build_snapshot(manifest, output, output / "ledger.duckdb")
    _publish_ledger(output / "ledger.duckdb")
    assert report.counts.nodes == 2
    assert report.counts.edges == 1

    analysis = run_analysis(
        output / "ledger.duckdb",
        tmp_path / "analytics",
        "dataset",
        analysis_version="v1",
        leiden=False,
    )
    assert analysis.nodes == 2
    assert analysis.edges == 1
    assert analysis.component_count == 1


def test_analysis_exports_stable_community_ranks(tmp_path: Path) -> None:
    source = tmp_path / "source"
    write_store(
        source,
        "00",
        nodes=[
            {"source_id": "A", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
            {"source_id": "B", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
            {"source_id": "C", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
        ],
        edges=[("A", "B", "relation"), ("B", "C", "relation")],
        chunks={
            "chunk-a": {
                "full_doc_id": "doc-a",
                "file_path": "a.md",
                "content": "source",
            }
        },
        entity_chunks={"A": ["chunk-a"], "B": ["chunk-a"], "C": ["chunk-a"]},
        relation_chunks={
            "A<SEP>B": ["chunk-a"],
            "B<SEP>C": ["chunk-a"],
        },
    )
    manifest = create_snapshot(source, tmp_path / "lake", "dataset", ("00",))
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    build_snapshot(manifest, output, ledger_path)
    _publish_ledger(ledger_path)
    analytics = tmp_path / "analytics"
    report = run_analysis(ledger_path, analytics, "dataset", analysis_version="ranked")

    rows = pq.read_table(analytics / report.analysis_version / "nodes.parquet").to_pylist()
    community_rows = {
        community_id: [
            row for row in rows if row["community_id"] == community_id
        ]
        for community_id in {row["community_id"] for row in rows if row["community_id"] >= 0}
    }
    assert community_rows
    for members in community_rows.values():
        ranked = sorted(members, key=lambda row: row["community_rank"])
        assert [row["community_rank"] for row in ranked] == list(range(len(ranked)))
        assert [
            (-row["degree"], row["id"]) for row in ranked
        ] == sorted((-row["degree"], row["id"]) for row in ranked)


def test_explicit_analysis_versions_preserve_old_results(tmp_path: Path) -> None:
    source = tmp_path / "source"
    write_store(
        source,
        "00",
        nodes=[
            {
                "source_id": "isolated",
                "chunk": "chunk-a",
                "document": "doc-a",
                "file": "a.md",
            }
        ],
        edges=[],
        chunks={
            "chunk-a": {
                "full_doc_id": "doc-a",
                "file_path": "a.md",
                "content": "source",
            }
        },
        entity_chunks={"isolated": ["chunk-a"]},
    )
    manifest = create_snapshot(source, tmp_path / "lake", "dataset", ("00",))
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    build_snapshot(manifest, output, ledger_path)
    _publish_ledger(ledger_path)
    analytics = tmp_path / "analytics"
    run_analysis(
        ledger_path,
        analytics,
        "dataset",
        analysis_version="v1",
        leiden=False,
    )
    run_analysis(
        output / "ledger.duckdb",
        analytics,
        "dataset",
        analysis_version="v2",
        leiden=False,
    )
    assert (analytics / "v1" / "analysis-report.json").is_file()
    assert (analytics / "v2" / "analysis-report.json").is_file()


def test_explicit_analysis_version_cannot_overwrite_completed_result(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    _write_edge_shard(source, "00", "A", "B")
    manifest = create_snapshot(source, tmp_path / "lake", "dataset", ("00",))
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    build_snapshot(manifest, output, ledger_path)
    _publish_ledger(ledger_path)
    analytics = tmp_path / "analytics"
    first = run_analysis(
        ledger_path,
        analytics,
        "dataset",
        analysis_version="immutable",
        leiden=False,
    )
    report_path = analytics / "immutable" / "analysis-report.json"
    original_report = report_path.read_bytes()

    with pytest.raises(ValueError, match="immutable analysis version already exists"):
        run_analysis(
            ledger_path,
            analytics,
            "dataset",
            analysis_version="immutable",
            leiden=False,
        )

    assert first.analysis_version == "immutable"
    assert report_path.read_bytes() == original_report


def _publish_ledger(path: Path) -> None:
    ledger = Ledger(path)
    try:
        version = ledger.staged_version("dataset")
        assert version is not None
        pending = ledger.pending_batches("dataset")
        ledger.finalize_staged_version(
            "dataset",
            version,
            verified_batch_ids=pending,
            published_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
    finally:
        ledger.close()
