import csv
import json
from pathlib import Path

import pytest

from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.snapshot import create_snapshot


def test_two_shards_deduplicate_edges_and_keep_isolated_nodes(
    tmp_path: Path, two_shard_store: Path
) -> None:
    manifest = create_snapshot(
        two_shard_store,
        tmp_path / "lake",
        "dataset",
        ("00", "01"),
    )
    report = build_snapshot(
        manifest,
        tmp_path / "output",
        tmp_path / "output" / "ledger.duckdb",
    )
    assert report.counts.nodes == 4
    assert report.counts.edges == 1
    assert report.counts.duplicate_edges_removed == 1
    assert report.counts.isolated_nodes == 2
    assert report.counts.unresolved_refs == 0
    assert report.counts.evidence_refs > 0
    assert Path(report.output_directory, "neo4j-import", "entities.csv").is_file()
    assert Path(report.output_directory, "neo4j-import", "relationships.csv").is_file()


def test_build_persists_entity_vectors_and_exports_neo4j_arrays(
    tmp_path: Path, two_shard_store: Path
) -> None:
    vector_path = (
        two_shard_store / "rag_storage_shard_00" / "vdb_entities.json"
    )
    vector_path.write_text(
        json.dumps(
            {
                "embedding_dim": 3,
                "data": [
                    {
                        "__id__": "vector-a",
                        "entity_name": "A",
                        "content": "A description",
                        "source_id": "chunk-a",
                        "file_path": "a.md",
                        "__vector__": [0.1, 0.2, 0.3],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    manifest = create_snapshot(
        two_shard_store,
        tmp_path / "lake",
        "dataset",
        ("00", "01"),
        vector_store_paths={"06-entities": vector_path},
        vector_model="text-embedding-v4",
    )
    assert manifest.vector_stores[0].snapshot_path is not None

    report = build_snapshot(
        manifest,
        tmp_path / "output",
        tmp_path / "output" / "ledger.duckdb",
    )

    assert report.counts.vector_records == 1
    assert report.counts.vector_entities == 1
    entities_csv = Path(report.output_directory, "neo4j-import", "entities.csv")
    with entities_csv.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        assert "embedding:double[]" in (reader.fieldnames or [])
        row_a = next(row for row in reader if row["source_id"] == "A")
    assert [
        float(value) for value in row_a["embedding:double[]"].split(";")
    ] == pytest.approx(
        [0.1, 0.2, 0.3]
    )

    ledger = Ledger(tmp_path / "output" / "ledger.duckdb", read_only=True)
    try:
        desired = ledger.desired_entities("dataset", [row_a["id:ID"]])
    finally:
        ledger.close()
    assert desired[0]["embedding"] == pytest.approx([0.1, 0.2, 0.3])
