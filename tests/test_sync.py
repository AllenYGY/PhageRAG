from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from conftest import write_store

from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.snapshot import create_snapshot
from lightrag_graph_platform.sync import apply_pending


class InMemoryGraphStore:
    def __init__(
        self,
        *,
        fail_first_edge_write: bool = False,
        fail_edge_write_number: int | None = None,
        corrupt_first_edge_description: bool = False,
        corrupt_first_edge_field: tuple[str, object] | None = None,
        corrupt_first_entity_field: tuple[str, object] | None = None,
        force_count_mismatch: bool = False,
        fail_first_set_state: bool = False,
    ) -> None:
        self.nodes: dict[str, dict[str, Any]] = {}
        self.edges: dict[str, dict[str, Any]] = {}
        self.state: dict[str, object] = {}
        self.sync_status: list[bool] = []
        self.events: list[str] = []
        self.entity_batches: list[tuple[str, ...]] = []
        self.edge_batches: list[tuple[str, ...]] = []
        self.last_expected_entities: dict[str, dict[str, Any]] = {}
        self.last_expected_edges: dict[str, dict[str, Any]] = {}
        self.fail_edge_write_number = (
            fail_edge_write_number
            if fail_edge_write_number is not None
            else (1 if fail_first_edge_write else None)
        )
        self.corrupt_first_edge_description = corrupt_first_edge_description
        self.corrupt_first_edge_field = corrupt_first_edge_field
        self.corrupt_first_entity_field = corrupt_first_entity_field
        self.force_count_mismatch = force_count_mismatch
        self.fail_first_set_state = fail_first_set_state
        self.edge_write_attempts = 0

    async def set_sync_status(self, *, in_progress: bool, job_id: str = "") -> None:
        self.sync_status.append(in_progress)
        self.events.append(f"sync:{'on' if in_progress else 'off'}:{job_id}")

    async def delete_edges(self, edge_keys: Sequence[str]) -> None:
        self.events.append(f"delete-edges:{len(edge_keys)}")
        for key in edge_keys:
            self.edges.pop(key, None)

    async def upsert_entities(self, rows: Sequence[dict[str, Any]]) -> None:
        self.entity_batches.append(tuple(sorted(str(row["id"]) for row in rows)))
        self.events.append(f"upsert-entities:{len(rows)}")
        for row in rows:
            stored = dict(row)
            if self.corrupt_first_entity_field is not None:
                field, value = self.corrupt_first_entity_field
                stored[field] = value
                self.corrupt_first_entity_field = None
            self.nodes[str(row["id"])] = stored

    async def upsert_edges(self, rows: Sequence[dict[str, Any]]) -> None:
        self.edge_write_attempts += 1
        self.edge_batches.append(tuple(sorted(str(row["edge_key"]) for row in rows)))
        self.events.append(f"upsert-edges:{len(rows)}")
        if self.edge_write_attempts == self.fail_edge_write_number:
            raise ConnectionError("simulated disconnect")
        for row in rows:
            stored = dict(row)
            if self.corrupt_first_edge_description:
                self.corrupt_first_edge_description = False
                stored["description"] = "incorrect projection"
            if self.corrupt_first_edge_field is not None:
                field, value = self.corrupt_first_edge_field
                stored[field] = value
                self.corrupt_first_edge_field = None
            self.edges[str(row["edge_key"])] = stored

    async def delete_entities(self, entity_keys: Sequence[str]) -> None:
        self.events.append(f"delete-entities:{len(entity_keys)}")
        for key in entity_keys:
            self.nodes.pop(key, None)

    async def verify_counts(self, *, nodes: int, edges: int) -> dict[str, object]:
        self.events.append("verify-counts")
        actual_nodes = len(self.nodes)
        actual_edges = len(self.edges)
        if self.force_count_mismatch:
            actual_edges += 1
        return {
            "expected_nodes": nodes,
            "actual_nodes": actual_nodes,
            "expected_edges": edges,
            "actual_edges": actual_edges,
            "nodes_match": actual_nodes == nodes,
            "edges_match": actual_edges == edges,
        }

    async def verify_batch(
        self,
        *,
        entity_keys: Sequence[str],
        edge_keys: Sequence[str],
        expected_entities: dict[str, dict[str, Any]],
        expected_edges: dict[str, dict[str, Any]],
    ) -> dict[str, object]:
        if expected_entities:
            self.last_expected_entities = dict(expected_entities)
        if expected_edges:
            self.last_expected_edges = dict(expected_edges)
        self.events.append("verify-batch")
        entity_mismatches = _record_mismatches(
            keys=entity_keys,
            expected=expected_entities,
            actual=self.nodes,
        )
        edge_mismatches = _record_mismatches(
            keys=edge_keys,
            expected=expected_edges,
            actual=self.edges,
        )
        return {
            "ok": not entity_mismatches and not edge_mismatches,
            "entity_mismatches": entity_mismatches[:20],
            "edge_mismatches": edge_mismatches[:20],
            "entity_mismatch_count": len(entity_mismatches),
            "edge_mismatch_count": len(edge_mismatches),
        }

    async def _rows(
        self,
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        keys = list((parameters or {}).get("keys", []))
        if "AS exported_entity" in query:
            return [
                {"exported_entity": dict(self.nodes[key])}
                for key in keys
                if key in self.nodes
            ]
        if "AS exported_edge" in query:
            return [
                {
                    "exported_edge": dict(self.edges[key]),
                    "start_id": self.edges[key]["start_id"],
                    "end_id": self.edges[key]["end_id"],
                }
                for key in keys
                if key in self.edges
            ]
        raise AssertionError(f"unexpected verification query: {query}")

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
        self.events.append("set-state")
        if self.fail_first_set_state:
            self.fail_first_set_state = False
            raise ConnectionError("simulated state publication failure")
        self.state = {
            "graph_version": graph_version,
            "nodes": nodes,
            "edges": edges,
            "isolated_nodes": isolated_nodes,
            "degree_one_nodes": degree_one_nodes,
            "shards": list(shards),
            "analysis_version": analysis_version,
        }


def _single_edge_ledger(tmp_path: Path) -> tuple[Path, str]:
    source = tmp_path / "source"
    write_store(
        source,
        "00",
        nodes=[
            {"source_id": "A", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
            {"source_id": "B", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
        ],
        edges=[("A", "B", "relation")],
        chunks={
            "chunk-a": {
                "full_doc_id": "doc-a",
                "file_path": "a.md",
                "content": "source",
            }
        },
        entity_chunks={"A": ["chunk-a"], "B": ["chunk-a"]},
        relation_chunks={"A<SEP>B": ["chunk-a"]},
    )
    manifest = create_snapshot(source, tmp_path / "lake", "dataset", ("00",))
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    build_snapshot(manifest, output, ledger_path)
    return ledger_path, "dataset"


async def test_sync_recovers_from_mid_batch_disconnect_and_publishes_state(
    tmp_path: Path,
) -> None:
    ledger_path, dataset = _single_edge_ledger(tmp_path)
    store = InMemoryGraphStore(fail_first_edge_write=True)
    with pytest.raises(ConnectionError, match="simulated disconnect"):
        await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]

    result = await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]
    assert result.verified is True
    assert result.nodes == 2
    assert result.edges == 1
    assert len(store.nodes) == 2
    assert len(store.edges) == 1
    assert store.state["graph_version"] != "unpublished"
    assert store.sync_status == [True, True, False]
    ledger = Ledger(ledger_path, read_only=True)
    try:
        assert ledger.staged_version(dataset) is None
        assert ledger.published_version(dataset) == result.graph_version
        assert ledger.pending_batches(dataset) == []
    finally:
        ledger.close()


async def test_no_pending_batches_still_verifies_existing_graph(tmp_path: Path) -> None:
    ledger_path, dataset = _single_edge_ledger(tmp_path)
    store = InMemoryGraphStore()
    await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]
    store.edges.clear()

    result = await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]
    assert result.verified is False
    assert result.edges == 1


async def test_same_counts_do_not_hide_wrong_entity_or_edge_fields(
    tmp_path: Path,
) -> None:
    ledger_path, dataset = _single_edge_ledger(tmp_path)
    store = InMemoryGraphStore(corrupt_first_edge_description=True)
    with pytest.raises(RuntimeError, match="batch verification failed"):
        await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]

    ledger = Ledger(ledger_path, read_only=True)
    try:
        assert ledger.published_version(dataset) == "unpublished"
        batch = ledger.pending_batches(dataset)
        assert batch
        assert ledger.batch_changes(batch[0])["state"] == "failed"
    finally:
        ledger.close()


async def test_batches_stay_unverified_until_aggregate_counts_match(
    tmp_path: Path,
) -> None:
    ledger_path, dataset = _single_edge_ledger(tmp_path)
    store = InMemoryGraphStore(force_count_mismatch=True)
    result = await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]
    assert result.verified is False

    ledger = Ledger(ledger_path, read_only=True)
    try:
        assert ledger.published_version(dataset) == "unpublished"
        pending = ledger.pending_batches(dataset)
        assert pending
        assert ledger.batch_changes(pending[0])["state"] == "applied"
        job = ledger.sync_job(_stable_job_id_for_test(dataset, result.graph_version))
        assert job is not None
        assert job["status"] == "failed"
    finally:
        ledger.close()


async def test_t01_sync_gate_surrounds_mutation_verification_and_publication(
    tmp_path: Path,
) -> None:
    ledger_path, dataset = _single_edge_ledger(tmp_path)
    store = InMemoryGraphStore()
    result = await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]

    assert result.verified is True
    assert store.events[0].startswith("sync:on:")
    first_mutation = min(
        index
        for index, event in enumerate(store.events)
        if event.startswith(("delete-", "upsert-"))
    )
    assert store.events.index("verify-batch") > first_mutation
    assert store.events.index("verify-counts") > store.events.index("verify-batch")
    assert store.events.index("set-state") > store.events.index("verify-counts")
    assert store.events[-1].startswith("sync:off:")
    assert store.events.index("set-state") < len(store.events) - 1


async def test_t02_retry_skips_applied_batches_and_replays_only_the_failed_batch(
    tmp_path: Path,
    two_shard_store: Path,
) -> None:
    manifest = create_snapshot(
        two_shard_store,
        tmp_path / "lake",
        "dataset",
        ("00", "01"),
    )
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    build_snapshot(manifest, output, ledger_path)
    store = InMemoryGraphStore(fail_edge_write_number=2)

    with pytest.raises(ConnectionError, match="simulated disconnect"):
        await apply_pending(ledger_path, "dataset", store)  # type: ignore[arg-type]

    with Ledger(ledger_path, read_only=True) as ledger:
        pending = ledger.pending_batches("dataset")
        states = [ledger.batch_changes(batch_id)["state"] for batch_id in pending]
        assert states.count("applied") == 1
        assert states.count("failed") == 1
        applied_batch = pending[states.index("applied")]
        failed_batch = pending[states.index("failed")]
        version = ledger.staged_version("dataset")
        assert version is not None
        job = ledger.sync_job(_stable_job_id_for_test("dataset", version))
        assert job is not None
        assert job["checkpoint"] == 1
        assert job["status"] == "failed"

    entity_batches_before = len(store.entity_batches)
    result = await apply_pending(ledger_path, "dataset", store)  # type: ignore[arg-type]
    assert result.batches == (failed_batch,)
    assert applied_batch not in result.batches
    assert len(store.entity_batches) == entity_batches_before + 1

    with Ledger(ledger_path, read_only=True) as ledger:
        assert ledger.pending_batches("dataset") == []
        job = ledger.sync_job(_stable_job_id_for_test("dataset", result.graph_version))
        assert job is not None
        assert job["status"] == "completed"
        assert job["checkpoint"] == 2


async def test_t03_batch_checkpoint_is_visible_when_aggregate_verification_fails(
    tmp_path: Path,
) -> None:
    ledger_path, dataset = _single_edge_ledger(tmp_path)
    store = InMemoryGraphStore(force_count_mismatch=True)
    result = await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]
    assert result.verified is False

    with Ledger(ledger_path, read_only=True) as ledger:
        pending = ledger.pending_batches(dataset)
        assert pending
        assert ledger.batch_changes(pending[0])["state"] == "applied"
        job = ledger.sync_job(_stable_job_id_for_test(dataset, result.graph_version))
        assert job is not None
        assert job["checkpoint"] == len(pending)
        assert job["status"] == "failed"


async def test_t04_aggregate_retry_does_not_reapply_verified_batches(
    tmp_path: Path,
) -> None:
    ledger_path, dataset = _single_edge_ledger(tmp_path)
    store = InMemoryGraphStore(force_count_mismatch=True)
    first = await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]
    assert first.verified is False
    mutation_count = len(store.events)

    store.force_count_mismatch = False
    second = await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]
    assert second.verified is True
    assert second.batches == ()
    retry_events = store.events[mutation_count:]
    assert not any(event.startswith(("delete-", "upsert-")) for event in retry_events)
    assert any(event == "verify-counts" for event in retry_events)
    assert any(event == "set-state" for event in retry_events)


async def test_t04_publication_handoff_recovers_after_graph_state_failure(
    tmp_path: Path,
) -> None:
    ledger_path, dataset = _single_edge_ledger(tmp_path)
    store = InMemoryGraphStore(fail_first_set_state=True)

    with pytest.raises(ConnectionError, match="state publication failure"):
        await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]

    with Ledger(ledger_path, read_only=True) as ledger:
        version = ledger.published_version(dataset)
        assert version != "unpublished"
        assert ledger.staged_version(dataset) is None
        job = ledger.sync_job(_stable_job_id_for_test(dataset, version))
        assert job is not None
        assert job["status"] == "failed"
    assert store.sync_status == [True]

    result = await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]
    assert result.verified is True
    assert result.batches == ()
    assert store.state["graph_version"] == result.graph_version
    assert store.sync_status == [True, True, False]
    with Ledger(ledger_path, read_only=True) as ledger:
        job = ledger.sync_job(_stable_job_id_for_test(dataset, result.graph_version))
        assert job is not None
        assert job["status"] == "completed"


async def test_t05_removed_entities_and_edges_are_deleted_from_the_projection(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source-v1"
    _write_simple_source(source, "00", node_ids=("A", "B"), edge=("A", "B"))
    lake = tmp_path / "lake"
    initial = create_snapshot(source, lake, "dataset", ("00",), snapshot_id="delete-v1")
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    build_snapshot(initial, output, ledger_path)
    store = InMemoryGraphStore()
    await apply_pending(ledger_path, "dataset", store)  # type: ignore[arg-type]
    assert len(store.nodes) == 2
    assert len(store.edges) == 1

    replacement = tmp_path / "source-v2"
    _write_simple_source(replacement, "00", node_ids=("A",), edge=None)
    updated = create_snapshot(
        replacement,
        lake,
        "dataset",
        ("00",),
        snapshot_id="delete-v2",
    )
    build_snapshot(updated, output, ledger_path)
    result = await apply_pending(ledger_path, "dataset", store)  # type: ignore[arg-type]

    assert result.verified is True
    remaining_entity = next(
        key for key, value in store.nodes.items() if value["source_id"] == "A"
    )
    assert list(store.nodes) == [remaining_entity]
    assert store.edges == {}
    assert any(event.startswith("delete-entities:") for event in store.events)
    assert any(event.startswith("delete-edges:") for event in store.events)


async def test_t06_shard_removal_keeps_an_edge_supported_by_another_source(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source-v1"
    _write_simple_source(source, "00", node_ids=("A", "B"), edge=("A", "B"))
    _write_simple_source(source, "01", node_ids=("A", "B"), edge=("A", "B"))
    lake = tmp_path / "lake"
    initial = create_snapshot(source, lake, "dataset", ("00", "01"), snapshot_id="support-v1")
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    build_snapshot(initial, output, ledger_path)
    store = InMemoryGraphStore()
    await apply_pending(ledger_path, "dataset", store)  # type: ignore[arg-type]

    replacement = tmp_path / "source-v2"
    _write_simple_source(replacement, "00", node_ids=("A", "B"), edge=None)
    updated = create_snapshot(
        replacement,
        lake,
        "dataset",
        ("00",),
        snapshot_id="support-v2",
    )
    build_snapshot(updated, output, ledger_path)
    result = await apply_pending(ledger_path, "dataset", store)  # type: ignore[arg-type]

    assert result.verified is True
    assert len(store.edges) == 1
    edge = next(iter(store.edges.values()))
    assert edge["source_shards_json"] == '["01"]'


async def test_t07_source_recovery_restores_shard_provenance(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source-v1"
    _write_simple_source(source, "00", node_ids=("A", "B"), edge=None)
    _write_simple_source(source, "01", node_ids=("A", "B"), edge=("A", "B"))
    lake = tmp_path / "lake"
    initial = create_snapshot(source, lake, "dataset", ("00", "01"), snapshot_id="recover-v1")
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    build_snapshot(initial, output, ledger_path)
    store = InMemoryGraphStore()
    await apply_pending(ledger_path, "dataset", store)  # type: ignore[arg-type]

    recovered = tmp_path / "source-v2"
    _write_simple_source(recovered, "00", node_ids=("A", "B"), edge=("A", "B"))
    updated = create_snapshot(
        recovered,
        lake,
        "dataset",
        ("00",),
        snapshot_id="recover-v2",
    )
    build_snapshot(updated, output, ledger_path)
    result = await apply_pending(ledger_path, "dataset", store)  # type: ignore[arg-type]

    assert result.verified is True
    assert len(store.edges) == 1
    edge = next(iter(store.edges.values()))
    assert edge["source_shards_json"] == '["00","01"]'
    assert edge["occurrence_count"] == 2


async def test_t08_batch_verification_uses_the_full_exported_contract(
    tmp_path: Path,
) -> None:
    ledger_path, dataset = _single_edge_ledger(tmp_path)
    store = InMemoryGraphStore(
        corrupt_first_entity_field=("entity_types_json", '["incorrect"]'),
        corrupt_first_edge_field=("keywords", "incorrect"),
    )
    with pytest.raises(RuntimeError, match="batch verification failed"):
        await apply_pending(ledger_path, dataset, store)  # type: ignore[arg-type]

    assert store.last_expected_entities
    assert store.last_expected_edges
    assert {
        "occurrence_shards",
        "entity_types_json",
        "source_shards_json",
    } <= set(next(iter(store.last_expected_entities.values())))
    assert {
        "keywords",
        "average_weight",
        "source_shards_json",
    } <= set(next(iter(store.last_expected_edges.values())))


def _stable_job_id_for_test(dataset_id: str, graph_version: str) -> str:
    import hashlib

    return hashlib.sha256(f"{dataset_id}/{graph_version}".encode()).hexdigest()[:24]


def _write_simple_source(
    root: Path,
    shard: str,
    *,
    node_ids: tuple[str, ...],
    edge: tuple[str, str] | None,
) -> None:
    chunk_id = f"chunk-{shard}"
    nodes: list[dict[str, object]] = [
        {
            "source_id": source_id,
            "chunk": chunk_id,
            "document": f"doc-{source_id}",
            "file": f"{source_id}.md",
        }
        for source_id in node_ids
    ]
    edges = [(edge[0], edge[1], f"{edge[0]}-{edge[1]} relation")] if edge else []
    write_store(
        root,
        shard,
        nodes=nodes,
        edges=edges,
        chunks={
            chunk_id: {
                "full_doc_id": f"doc-{node_ids[0]}",
                "file_path": f"{node_ids[0]}.md",
                "content": "source",
            }
        },
        entity_chunks={source_id: [chunk_id] for source_id in node_ids},
        relation_chunks=(
            {f"{edge[0]}<SEP>{edge[1]}": [chunk_id]} if edge is not None else {}
        ),
    )


def _record_mismatches(
    *,
    keys: Sequence[str],
    expected: dict[str, dict[str, Any]],
    actual: dict[str, dict[str, Any]],
    fields: Sequence[str] | None = None,
) -> list[dict[str, Any]]:
    mismatches: list[dict[str, Any]] = []
    for key in keys:
        expected_record = expected.get(key)
        actual_record = actual.get(key)
        if expected_record is None:
            if actual_record is not None:
                mismatches.append({"key": key, "reason": "expected_absent"})
            continue
        if actual_record is None:
            mismatches.append({"key": key, "reason": "missing"})
            continue
        compared_fields = [
            field
            for field, value in expected_record.items()
            if fields is None or field in fields
            if actual_record.get(field) != value
        ]
        if compared_fields:
            mismatches.append(
                {
                    "key": key,
                    "reason": "field_mismatch",
                    "fields": compared_fields,
                }
            )
    return mismatches
