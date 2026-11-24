from __future__ import annotations

from pathlib import Path

from conftest import write_store

from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.noise_filter import (
    classify_artifact_noise_entity,
    is_artifact_noise_entity,
)
from lightrag_graph_platform.snapshot import create_snapshot


def test_noise_filter_catches_document_artifacts_and_mineru_leakage() -> None:
    positives = [
        ("Figure 2B", "figure_table_panel"),
        ("Figure 2A", "figure_table_panel"),
        ("Figure 4A", "figure_table_panel"),
        ("Table 1", "figure_table_panel"),
        ("Table S1", "figure_table_panel"),
        ("Supplementary Table S2", "figure_table_panel"),
        ("Panel B", "figure_table_panel"),
        ("Box 1", "figure_table_panel"),
        ("Dataset S1", "figure_table_panel"),
        ("Fig. 2", "figure_table_panel"),
        ("Fig.3A", "compact_fig_tab"),
        ("S1 Fig", "plos_supplementary"),
        ("S2 Table", "plos_supplementary"),
        ("Supporting Information", "paper_boilerplate"),
        ("Supplementary Materials", "paper_boilerplate"),
        ("Additional File 1", "paper_boilerplate"),
        ("Materials and Methods", "paper_boilerplate"),
        ("Mineru Docs Only", "mineru_pipeline_leak"),
        ("Mineru Docs Only RAG Cleaned", "mineru_pipeline_leak"),
        ("/home/jovyan/shared/YJY/mineru_docs_only", "mineru_pipeline_leak"),
        ("Removed Images", "mineru_pipeline_leak"),
        ("Original Chars", "mineru_pipeline_leak"),
        ("/var/data/export/run1", "filesystem_path"),
        ("04858311368020951494.md", "raw_filename"),
        ("prok_representative_genomes.txt", "raw_filename"),
    ]
    for name, expected_cat in positives:
        assert is_artifact_noise_entity(name), f"Expected noise match for {name!r}"
        assert classify_artifact_noise_entity(name) == expected_cat


def test_noise_filter_preserves_biological_entities() -> None:
    negatives = [
        "E. coli",
        "Escherichia coli",
        "Bacteriophage T4",
        "CRISPR-Cas System",
        "LINEs",
        "pLATE52",
        "pLATE52 Expression Vector",
        "Group A",
        "Group B",
        "Group I",
        "LamB",
        "OmpU",
        "16S rRNA Gene",
        "T6SS",
        "Phage Therapy",
        "Antibiotic Resistance Genes",
        "Pseudomonas aeruginosa",
        "ROWB",
    ]
    for name in negatives:
        assert not is_artifact_noise_entity(name), f"Unexpected false positive for {name!r}"


def test_ledger_prune_artifact_noise_cascades_with_min_degree(tmp_path: Path) -> None:
    source_root = tmp_path / "shards"
    write_store(
        source_root,
        "00",
        nodes=[
            {
                "source_id": "Bacteriophage",
                "type": "organism",
                "description": "Bacterial virus",
                "chunk": "c1",
                "document": "doc-1",
                "file": "paper.md",
            },
            {
                "source_id": "CRISPR",
                "type": "gene",
                "description": "Adaptive immunity",
                "chunk": "c1",
                "document": "doc-1",
                "file": "paper.md",
            },
            {
                "source_id": "Figure 2B",
                "type": "content",
                "description": "Paper figure",
                "chunk": "c1",
                "document": "doc-1",
                "file": "paper.md",
            },
            {
                "source_id": "OnlyLinkedToFigure",
                "type": "concept",
                "description": "Dangling term",
                "chunk": "c1",
                "document": "doc-1",
                "file": "paper.md",
            },
            {
                "source_id": "Mineru Docs Only",
                "type": "location",
                "description": "Pipeline directory",
                "chunk": "c1",
                "document": "doc-1",
                "file": "paper.md",
            },
        ],
        edges=[
            ("Bacteriophage", "CRISPR", "targets"),
            ("Figure 2B", "Bacteriophage", "depicts"),
            ("Figure 2B", "OnlyLinkedToFigure", "shows"),
            ("Mineru Docs Only", "Bacteriophage", "contains"),
        ],
        chunks={
            "c1": {
                "full_doc_id": "doc-1",
                "file_path": "paper.md",
                "content": "Bacteriophage and CRISPR shown in Figure 2B.",
                "tokens": 12,
            }
        },
    )
    lake = tmp_path / "lake"
    snapshot = create_snapshot(source_root, lake, "phage-test", ("00",), snapshot_id="snap-1")
    manifest = lake / "manifests" / "phage-test" / "snap-1.json"
    ledger_path = tmp_path / "var" / "ledger.duckdb"
    build_dir = tmp_path / "var" / "build"
    build_snapshot(
        snapshot,
        build_dir,
        ledger_path,
        graph_version="v1-clean",
        manifest_path=manifest,
        min_degree=1,
    )
    with Ledger(ledger_path) as ledger:
        dry = ledger.prune_artifact_noise(snapshot.dataset_id, dry_run=True)
        assert dry["matched_entity_keys"] == 2
        assert dry["after"]["nodes"] == 5

        report = ledger.prune_artifact_noise(snapshot.dataset_id, dry_run=False)
        assert report["matched_entity_keys"] == 2
        assert report["pruned_entity_occurrences"] == 2
        assert report["pruned_edge_occurrences"] == 3
        # With min_degree=1, OnlyLinkedToFigure becomes isolated after Figure 2B is removed,
        # so only Bacteriophage <-> CRISPR remain!
        assert report["after"]["nodes"] == 2
        assert report["after"]["edges"] == 1
        assert report["after"]["isolated_nodes"] == 0
