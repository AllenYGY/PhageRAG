from __future__ import annotations

import asyncio
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from conftest import write_store

from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.cli import _publish_state, main
from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.models import SnapshotManifest
from lightrag_graph_platform.snapshot import create_snapshot


class MismatchedStore:
    def __init__(self, *_args: object, **_kwargs: object) -> None:
        self.state_set = False

    async def initialize(self) -> list[str]:
        return []

    async def set_state(
        self,
        *,
        graph_version: str,
        nodes: int,
        edges: int,
        isolated_nodes: int,
        degree_one_nodes: int,
        shards: Sequence[str],
        analysis_version: str | None = None,
    ) -> None:
        self.state_set = True

    async def verify_counts(self, *, nodes: int, edges: int) -> dict[str, Any]:
        return {
            "nodes_match": False,
            "edges_match": True,
            "actual_nodes": nodes - 1,
            "actual_edges": edges,
        }

    async def verification_database(self) -> dict[str, Any]:
        return {"id": "test-db", "name": "neo4j"}

    async def verify_snapshot_batch(
        self, *, kind: str, expected: dict[str, dict[str, Any]], graph_version: str | None
    ) -> list[dict[str, Any]]:
        return []

    async def verify_batch(
        self,
        *,
        entity_keys: Sequence[str],
        edge_keys: Sequence[str],
        expected_entities: dict[str, dict[str, Any]],
        expected_edges: dict[str, dict[str, Any]],
    ) -> dict[str, Any]:
        return {
            "ok": True,
            "entity_mismatches": [],
            "edge_mismatches": [],
            "entity_mismatch_count": 0,
            "edge_mismatch_count": 0,
        }

    async def set_sync_status(self, *, in_progress: bool, job_id: str = "") -> None:
        return None

    async def close(self) -> None:
        return None


@pytest.fixture
def prepared_ledger(tmp_path: Path) -> Path:
    source = tmp_path / "source"
    write_store(
        source,
        "00",
        nodes=[{"source_id": "A", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"}],
        edges=[],
        chunks={
            "chunk-a": {
                "full_doc_id": "doc-a",
                "file_path": "a.md",
                "content": "source",
            }
        },
        entity_chunks={"A": ["chunk-a"]},
    )
    manifest: SnapshotManifest = create_snapshot(
        source,
        tmp_path / "lake",
        "dataset",
        ("00",),
    )
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    manifest_path = tmp_path / "lake" / "manifests" / "dataset" / f"{manifest.snapshot_id}.json"
    build_snapshot(manifest, output, ledger_path, manifest_path=manifest_path)
    return ledger_path


def test_mark_verified_requires_successful_neo4j_count_verification(
    prepared_ledger: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger_path = prepared_ledger
    settings = Settings(ledger_path=ledger_path, dataset_id="dataset")
    monkeypatch.setattr("lightrag_graph_platform.cli.GraphStore", MismatchedStore)

    with pytest.raises(RuntimeError, match="count verification"):
        asyncio.run(_publish_state(settings, mark_prepared_verified=True))

    ledger = Ledger(ledger_path, read_only=True)
    try:
        pending = ledger.pending_batches("dataset")
        assert pending
    finally:
        ledger.close()


class MatchingCountsWithWrongProperty(MismatchedStore):
    async def verify_counts(self, *, nodes: int, edges: int) -> dict[str, Any]:
        return {
            "nodes_match": True,
            "edges_match": True,
            "actual_nodes": nodes,
            "actual_edges": edges,
        }

    async def verify_snapshot_batch(
        self, *, kind: str, expected: dict[str, dict[str, Any]], graph_version: str | None
    ) -> list[dict[str, Any]]:
        return [{"key": key, "reason": "field_mismatch", "fields": ["degree"]} for key in expected]


def test_verify_rejects_wrong_attributes_with_matching_counts(
    prepared_ledger: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr("lightrag_graph_platform.cli.GraphStore", MatchingCountsWithWrongProperty)
    assert (
        main(["verify", "--neo4j", "--ledger", str(prepared_ledger), "--dataset", "dataset"]) == 1
    )
    assert '"entity_mismatches": 1' in capsys.readouterr().out


def test_prepared_publication_cannot_skip_full_verification(
    prepared_ledger: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(ledger_path=prepared_ledger, dataset_id="dataset")
    monkeypatch.setattr("lightrag_graph_platform.cli.GraphStore", MatchingCountsWithWrongProperty)
    with pytest.raises(RuntimeError, match="exact graph verification"):
        asyncio.run(_publish_state(settings, mark_prepared_verified=True))
    with Ledger(prepared_ledger, read_only=True) as ledger:
        assert ledger.published_version("dataset") == "unpublished"
        assert ledger.staged_version("dataset") is not None


def test_retry_completes_publication_after_graph_state_write_failure(
    prepared_ledger: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class InterruptedStore(MismatchedStore):
        busy = False
        fail_once = True

        async def verify_counts(self, *, nodes: int, edges: int) -> dict[str, Any]:
            return {
                "nodes_match": True,
                "edges_match": True,
                "actual_nodes": nodes,
                "actual_edges": edges,
            }

        async def set_state(self, **_fields: Any) -> None:
            if self.fail_once:
                self.fail_once = False
                raise RuntimeError("graph state write interrupted")

        async def set_sync_status(self, *, in_progress: bool, job_id: str = "") -> None:
            self.busy = in_progress

    store = InterruptedStore()
    monkeypatch.setattr("lightrag_graph_platform.cli.GraphStore", lambda _: store)
    settings = Settings(ledger_path=prepared_ledger, dataset_id="dataset")
    with pytest.raises(RuntimeError, match="graph state write interrupted"):
        asyncio.run(_publish_state(settings, mark_prepared_verified=True))
    assert store.busy

    with Ledger(prepared_ledger, read_only=True) as ledger:
        version = ledger.published_version("dataset")
        assert version != "unpublished"
    result = asyncio.run(_publish_state(settings, mark_prepared_verified=True))
    assert result["graph_version"] == version
    assert result["previous_job_status"] == "failed"
    assert not store.busy
    with Ledger(prepared_ledger, read_only=True) as ledger:
        assert ledger.pending_batches("dataset") == []
        assert ledger.published_version("dataset") == version
