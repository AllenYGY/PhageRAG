from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from conftest import write_store
from fastapi.testclient import TestClient

from lightrag_graph_platform.api import create_app
from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.snapshot import create_snapshot


class _NoopStore:
    async def initialize(self) -> list[str]:
        return []


def test_document_lookup_and_asset_serving(tmp_path: Path) -> None:
    source_root = tmp_path / "shards"
    write_store(
        source_root,
        "00",
        nodes=[
            {
                "source_id": "Bacteriophage",
                "type": "organism",
                "description": "Bacterial virus",
                "chunk": "c0",
                "document": "doc-phage-1",
                "file": "phage_review.md",
            }
        ],
        edges=[],
        chunks={
            "c0": {
                "full_doc_id": "doc-phage-1",
                "file_path": "phage_review.md",
                "content": (
                    "# Phage Therapy Review\n\n"
                    "Bacteriophages target **multidrug-resistant** bacteria.\n\n"
                    "![Figure 1](images/fig1.png)"
                ),
                "tokens": 24,
            },
            "c1": {
                "full_doc_id": "doc-phage-1",
                "file_path": "phage_review.md",
                "content": "## Methods\n\n| Strain | Result |\n| --- | --- |\n| PAO1 | Lysed |",
                "tokens": 18,
            },
        },
    )
    lake = tmp_path / "lake"
    snapshot = create_snapshot(source_root, lake, "phage-docs", ("00",), snapshot_id="snap-1")
    manifest = lake / "manifests" / "phage-docs" / "snap-1.json"
    ledger_path = tmp_path / "var" / "ledger.duckdb"
    build_dir = tmp_path / "var" / "build"
    build_snapshot(
        snapshot,
        build_dir,
        ledger_path,
        graph_version="v1",
        manifest_path=manifest,
    )

    assets_dir = tmp_path / "assets"
    img_path = assets_dir / "phage_review" / "images" / "fig1.png"
    img_path.parent.mkdir(parents=True)
    png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR"
    img_path.write_bytes(png_bytes)
    secret_file = tmp_path / "secret.png"
    secret_file.write_bytes(png_bytes)
    non_img = assets_dir / "phage_review" / "notes.txt"
    non_img.write_text("not an image", encoding="utf-8")

    settings = Settings(
        dataset_id="phage-docs",
        ledger_path=ledger_path,
        document_assets_dir=assets_dir,
    )
    app = create_app(settings, graph_store=cast(Any, _NoopStore()))
    with TestClient(app) as client:
        by_id = client.get("/api/documents/lookup", params={"document_id": "doc-phage-1"})
        assert by_id.status_code == 200
        body = by_id.json()
        assert body["title"] == "Phage Therapy Review"
        assert body["file_path"] == "phage_review.md"
        assert body["chunk_count"] == 2
        assert body["has_assets_dir"] is True
        assert "![Figure 1](images/fig1.png)" in body["content_markdown"]
        assert "| PAO1 | Lysed |" in body["content_markdown"]

        by_path = client.get("/api/documents/lookup", params={"file_path": "phage_review.md"})
        assert by_path.status_code == 200
        assert by_path.json()["document_id"] == "doc-phage-1"

        asset = client.get(
            "/api/documents/assets",
            params={"path": "images/fig1.png", "file_path": "phage_review.md"},
        )
        assert asset.status_code == 200
        assert asset.content == png_bytes

        # Path traversal and non-image files are rejected.
        traversal = client.get(
            "/api/documents/assets",
            params={"path": "../../secret.png", "file_path": "phage_review.md"},
        )
        assert traversal.status_code == 404

        blocked_ext = client.get(
            "/api/documents/assets",
            params={"path": "notes.txt", "file_path": "phage_review.md"},
        )
        assert blocked_ext.status_code == 404
