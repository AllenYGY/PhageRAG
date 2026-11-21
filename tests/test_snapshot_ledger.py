from __future__ import annotations

import csv
import json
import multiprocessing
import shutil
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from conftest import write_json, write_store

from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.identity import edge_key, entity_key
from lightrag_graph_platform.ledger import (
    MAX_INCREMENTAL_EXPORT_KEYS,
    Ledger,
    LedgerLockBusyError,
    duckdb_resource_settings,
)
from lightrag_graph_platform.models import AliasRecord, ChangeSet, SnapshotManifest
from lightrag_graph_platform.snapshot import (
    create_snapshot,
    manifest_lake_root,
    resolve_snapshot_path,
    validate_snapshot,
)


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def _hold_ledger_lock(
    path: str,
    *,
    read_only: bool,
    ready: Any,
    release: Any,
    hold_seconds: float | None = None,
) -> None:
    ledger: Ledger | None = None
    try:
        ledger = Ledger(
            Path(path),
            read_only=read_only,
            lock_timeout=5.0,
        )
        ready.set()
        if hold_seconds is None:
            release.wait(10)
        else:
            release.wait(hold_seconds)
    finally:
        if ledger is not None:
            ledger.close()


class _TrackingLedger(Ledger):
    def __init__(self, path: Path, *, read_only: bool = False) -> None:
        self.export_batch_sizes: list[int] = []
        super().__init__(path, read_only=read_only)

    def _fetch_export_batch(self, batch_size: int) -> list[tuple[Any, ...]]:
        self.export_batch_sizes.append(batch_size)
        return super()._fetch_export_batch(batch_size)


def _store_with_simple_nodes(root: Path, shard: str, *, include_edge: bool = True) -> Path:
    return write_store(
        root,
        shard,
        nodes=[
            {
                "source_id": "A",
                "chunk": "chunk-a",
                "document": "doc-a",
                "file": "a.md",
            },
            {
                "source_id": "B",
                "chunk": "chunk-a",
                "document": "doc-a",
                "file": "a.md",
            },
        ],
        edges=[("A", "B", "relation")] if include_edge else [],
        chunks={
            "chunk-a": {
                "full_doc_id": "doc-a",
                "file_path": "a.md",
                "content": "source",
                "tokens": 2,
            }
        },
        entity_chunks={"A": ["chunk-a"], "B": ["chunk-a"]},
        relation_chunks={"A<SEP>B": ["chunk-a"]} if include_edge else {},
    )


def test_readers_share_the_file_lock_across_processes(tmp_path: Path) -> None:
    ledger_path = tmp_path / "ledger.duckdb"
    Ledger(ledger_path).close()
    context = multiprocessing.get_context("spawn")
    ready = context.Event()
    release = context.Event()
    process = context.Process(
        target=_hold_ledger_lock,
        args=(str(ledger_path),),
        kwargs={
            "read_only": True,
            "ready": ready,
            "release": release,
        },
    )
    process.start()
    try:
        assert ready.wait(3)
        with Ledger(ledger_path, read_only=True, lock_timeout=0.0) as reader:
            assert reader.published_version("dataset") == "unpublished"
    finally:
        release.set()
        process.join(5)
        if process.is_alive():
            process.terminate()
            process.join(5)
    assert process.exitcode == 0


def test_ledger_rejects_invalid_duckdb_resource_settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for memory_limit in ("many", "", "42"):
        monkeypatch.setenv("LGP_DUCKDB_MEMORY_LIMIT", memory_limit)
        with pytest.raises(ValueError, match="LGP_DUCKDB_MEMORY_LIMIT"):
            Ledger(tmp_path / "memory.duckdb")

    monkeypatch.delenv("LGP_DUCKDB_MEMORY_LIMIT")
    for threads in ("0", "²"):
        monkeypatch.setenv("LGP_DUCKDB_THREADS", threads)
        with pytest.raises(ValueError, match="LGP_DUCKDB_THREADS"):
            Ledger(tmp_path / "threads.duckdb")

    monkeypatch.setenv("LGP_DUCKDB_MEMORY_LIMIT", "16GB")
    monkeypatch.setenv("LGP_DUCKDB_THREADS", "8")
    assert duckdb_resource_settings() == ("16GB", 8)


def test_writer_cannot_overlap_a_reader_across_processes(tmp_path: Path) -> None:
    ledger_path = tmp_path / "ledger.duckdb"
    Ledger(ledger_path).close()
    context = multiprocessing.get_context("spawn")
    ready = context.Event()
    release = context.Event()
    process = context.Process(
        target=_hold_ledger_lock,
        args=(str(ledger_path),),
        kwargs={
            "read_only": True,
            "ready": ready,
            "release": release,
        },
    )
    process.start()
    try:
        assert ready.wait(3)
        with pytest.raises(LedgerLockBusyError, match="ledger is busy"):
            Ledger(ledger_path, lock_timeout=0.0)
    finally:
        release.set()
        process.join(5)
        if process.is_alive():
            process.terminate()
            process.join(5)
    assert process.exitcode == 0


def test_lock_wait_and_timeout_follow_the_declared_budget(tmp_path: Path) -> None:
    ledger_path = tmp_path / "ledger.duckdb"
    Ledger(ledger_path).close()
    context = multiprocessing.get_context("spawn")
    ready = context.Event()
    release = context.Event()
    process = context.Process(
        target=_hold_ledger_lock,
        args=(str(ledger_path),),
        kwargs={
            "read_only": False,
            "ready": ready,
            "release": release,
            "hold_seconds": 0.25,
        },
    )
    process.start()
    try:
        assert ready.wait(3)
        started = time.monotonic()
        with pytest.raises(LedgerLockBusyError, match="timed out"):
            Ledger(ledger_path, read_only=True, lock_timeout=0.05)
        assert 0.04 <= time.monotonic() - started < 0.5

        with Ledger(ledger_path, read_only=True, lock_timeout=1.0) as reader:
            assert reader.published_version("dataset") == "unpublished"
    finally:
        release.set()
        process.join(5)
        if process.is_alive():
            process.terminate()
            process.join(5)
    assert process.exitcode == 0


def test_full_export_streams_each_query_in_bounded_batches(
    tmp_path: Path, two_shard_store: Path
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

    with _TrackingLedger(ledger_path) as ledger:
        paths = ledger.export_current("dataset", output / "neo4j-import", "streamed", batch_size=1)
        assert paths.aliases_csv.is_file()
        assert ledger.export_batch_sizes
        assert all(size == 1 for size in ledger.export_batch_sizes)
        assert len(ledger.export_batch_sizes) >= 4


def test_incremental_desired_apis_reject_oversized_key_sets(tmp_path: Path) -> None:
    with Ledger(tmp_path / "ledger.duckdb") as ledger:
        keys = [f"key-{index}" for index in range(MAX_INCREMENTAL_EXPORT_KEYS + 1)]
        with pytest.raises(ValueError, match="at most"):
            ledger.desired_entities("dataset", keys)
        with pytest.raises(ValueError, match="at most"):
            ledger.desired_edges("dataset", keys)


def test_alias_export_reconstructs_only_approved_alias_projections(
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

    with Ledger(ledger_path) as ledger:
        entity_id = ledger.desired_entities(
            "dataset",
            [entity_key("dataset", "A")],
        )[0]["id"]
        ledger.upsert_alias(
            AliasRecord(
                dataset_id="dataset",
                entity_key=str(entity_id),
                alias="Alpha",
                source="source-approved",
                relationship="exact",
                confidence=0.91,
                review_status="approved",
            )
        )
        ledger.upsert_alias(
            AliasRecord(
                dataset_id="dataset",
                entity_key=str(entity_id),
                alias="Candidate",
                source="source-candidate",
                relationship="related",
                confidence=0.4,
                review_status="candidate",
            )
        )
        paths = ledger.export_current("dataset", output / "neo4j-import", "aliases")

    alias_rows = _read_csv(paths.aliases_csv)
    assert len(alias_rows) == 1
    assert alias_rows[0][":LABEL"] == "EntityAlias"
    assert alias_rows[0]["alias"] == "alpha"
    assert alias_rows[0]["plain_alias"] == "Alpha"
    alias_id = alias_rows[0]["id:ID"]
    assert alias_id

    relationships = _read_csv(paths.relationships_csv)
    alias_relationship = next(row for row in relationships if row[":TYPE"] == "HAS_ALIAS")
    assert alias_relationship[":START_ID"] == entity_id
    assert alias_relationship[":END_ID"] == alias_id
    assert alias_relationship["review_status"] == "approved"
    assert alias_relationship["confidence:double"] == "0.91"


def test_rebuilding_same_snapshot_preserves_verified_batch_state(
    tmp_path: Path, two_shard_store: Path
) -> None:
    manifest = create_snapshot(two_shard_store, tmp_path / "lake", "dataset", ("00", "01"))
    ledger_path = tmp_path / "output" / "ledger.duckdb"
    build_snapshot(manifest, tmp_path / "output", ledger_path)
    ledger = Ledger(ledger_path)
    try:
        batches = ledger.pending_batches("dataset")
        assert batches
        batch_count = ledger.connection.execute(
            "SELECT count(*) FROM change_batches WHERE dataset_id = 'dataset'"
        ).fetchone()
        assert batch_count is not None
        ledger.mark_change_batch(batches[0], "verified")
    finally:
        ledger.close()

    build_snapshot(manifest, tmp_path / "output", ledger_path)

    ledger = Ledger(ledger_path, read_only=True)
    try:
        row = ledger.connection.execute(
            """
            SELECT b.state, count(i.object_key)
            FROM change_batches b
            JOIN change_batch_items i USING (batch_id)
            WHERE b.batch_id = ?
            GROUP BY b.state
            """,
            [batches[0]],
        ).fetchone()
        assert row is not None
        assert row[0] == "verified"
        assert int(row[1]) > 0
        rebuilt_count = ledger.connection.execute(
            "SELECT count(*) FROM change_batches WHERE dataset_id = 'dataset'"
        ).fetchone()
        assert rebuilt_count == batch_count
    finally:
        ledger.close()


def test_initial_snapshot_records_only_added_change_items(
    tmp_path: Path, two_shard_store: Path
) -> None:
    manifest = create_snapshot(two_shard_store, tmp_path / "lake", "dataset", ("00", "01"))
    ledger_path = tmp_path / "output" / "ledger.duckdb"
    build_snapshot(manifest, tmp_path / "output", ledger_path)

    ledger = Ledger(ledger_path, read_only=True)
    try:
        rows = ledger.connection.execute(
            """
            SELECT change_kind, count(*)
            FROM change_batch_items
            GROUP BY change_kind
            ORDER BY change_kind
            """
        ).fetchall()
    finally:
        ledger.close()

    assert [row[0] for row in rows] == ["added"]
    assert int(rows[0][1]) > 0


@pytest.mark.parametrize("exact_legacy_payload", [True, False], ids=["exact", "mismatch"])
def test_initial_build_reuses_only_exact_legacy_batch(
    tmp_path: Path, two_shard_store: Path, exact_legacy_payload: bool
) -> None:
    write_json(
        two_shard_store / "rag_storage_shard_00" / "kv_store_entity_chunks.json",
        {
            "A": {"chunk_ids": ["chunk-a", "chunk-missing"], "count": 2},
            "B": {"chunk_ids": [], "count": 0},
        },
    )
    manifest = create_snapshot(two_shard_store, tmp_path / "lake", "dataset", ("00",))
    output = tmp_path / "output"
    output.mkdir()
    ledger_path = output / "ledger.duckdb"
    key_a, key_b, key_c = (entity_key("dataset", name) for name in ("A", "B", "C"))
    relation = edge_key("dataset", key_a, key_b)
    added = tuple(sorted((key_a, key_b, key_c)))
    changed = tuple(sorted((key_a, key_c))) if exact_legacy_payload else added
    legacy = ChangeSet(
        dataset_id="dataset",
        shard_id="00",
        previous_snapshot_id=None,
        snapshot_id=manifest.shards[0].snapshot_id,
        added_entity_keys=added,
        added_edge_keys=(relation,),
        changed_entity_keys=changed,
        changed_edge_keys=(relation,),
    )
    with Ledger(ledger_path) as ledger:
        batch_id = ledger.record_change_batch(
            legacy,
            exporter_version=manifest.exporter_version,
            created_at=datetime(2026, 1, 1, tzinfo=UTC),
        )

    if exact_legacy_payload:
        build_snapshot(manifest, output, ledger_path)
    else:
        with pytest.raises(ValueError, match="payload hash does not match"):
            build_snapshot(manifest, output, ledger_path)

    with Ledger(ledger_path, read_only=True) as ledger:
        assert ledger.pending_batches("dataset") == [batch_id]
        items = ledger.connection.execute(
            """
            SELECT object_kind, change_kind, object_key
            FROM change_batch_items WHERE batch_id = ? ORDER BY sequence
            """,
            [batch_id],
        ).fetchall()
    assert items == [
        *(("entity", "added", key) for key in added),
        *(("entity", "changed", key) for key in changed),
        ("relation", "added", relation),
        ("relation", "changed", relation),
    ]


def test_build_rejects_a_different_pending_graph_version(
    tmp_path: Path, two_shard_store: Path
) -> None:
    manifest = create_snapshot(
        two_shard_store,
        tmp_path / "lake",
        "dataset",
        ("00", "01"),
    )
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    build_snapshot(manifest, output, ledger_path, graph_version="version-one")

    with pytest.raises(ValueError, match="another version is pending"):
        build_snapshot(manifest, output, ledger_path, graph_version="version-two")

    ledger = Ledger(ledger_path, read_only=True)
    try:
        assert ledger.staged_version("dataset") == "version-one"
    finally:
        ledger.close()


def test_change_batch_key_binds_the_previous_snapshot(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "ledger.duckdb")
    try:
        first = ChangeSet(
            dataset_id="dataset",
            shard_id="00",
            previous_snapshot_id="one",
            snapshot_id="two",
            added_entity_keys=("entity-a",),
        )
        second = first.model_copy(update={"previous_snapshot_id": "other"})
        first_id = ledger.record_change_batch(
            first,
            exporter_version="v1",
            created_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
        second_id = ledger.record_change_batch(
            second,
            exporter_version="v1",
            created_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
        assert first_id != second_id
    finally:
        ledger.close()


def test_change_batch_hash_collision_is_rejected(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "ledger.duckdb")
    try:
        first = ChangeSet(
            dataset_id="dataset",
            shard_id="00",
            previous_snapshot_id="one",
            snapshot_id="two",
            added_entity_keys=("entity-a",),
        )
        ledger.record_change_batch(
            first,
            exporter_version="v1",
            created_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
        with pytest.raises(ValueError, match="payload hash does not match"):
            ledger.record_change_batch(
                first.model_copy(update={"added_entity_keys": ("entity-b",)}),
                exporter_version="v1",
                created_at=datetime(2026, 1, 1, tzinfo=UTC),
            )
    finally:
        ledger.close()


def test_snapshot_copy_is_immutable_after_live_source_changes(
    tmp_path: Path, two_shard_store: Path
) -> None:
    manifest = create_snapshot(
        two_shard_store,
        tmp_path / "lake",
        "dataset",
        ("00", "01"),
        snapshot_id="stable",
    )
    graph_entry = next(
        entry for entry in manifest.shards[0].files if entry.role == "graph"
    )
    snapshot_hash = graph_entry.sha256
    live_graph = two_shard_store / "rag_storage_shard_00" / graph_entry.snapshot_path.name
    live_graph.write_text("<graphml/>", encoding="utf-8")

    validate_snapshot(manifest)
    duplicate = create_snapshot(
        two_shard_store,
        tmp_path / "lake",
        "dataset",
        ("00", "01"),
        snapshot_id="stable",
    )
    assert duplicate.snapshot_id == "stable"
    snapshot_graph = resolve_snapshot_path(
        graph_entry,
        lake_root=tmp_path / "lake",
    )
    assert snapshot_graph.read_bytes() != live_graph.read_bytes()
    assert snapshot_hash == duplicate.shards[0].files[0].sha256


def test_stale_snapshot_is_rejected_without_replacing_current_graph(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    _store_with_simple_nodes(source, "00")
    lake = tmp_path / "lake"
    newer = create_snapshot(source, lake, "dataset", ("00",), snapshot_id="newer")
    graph_path = (
        source
        / "rag_storage_shard_00"
        / "graph_chunk_entity_relation.graphml"
    )
    graph_path.write_text(
        graph_path.read_text(encoding="utf-8").replace(
            ">relation<",
            ">older relation<",
        ),
        encoding="utf-8",
    )
    older = create_snapshot(source, lake, "dataset", ("00",), snapshot_id="older")
    newer = newer.model_copy(
        update={
            "created_at": datetime(2026, 1, 2, tzinfo=UTC),
            "shards": (
                newer.shards[0].model_copy(
                    update={"created_at": datetime(2026, 1, 2, tzinfo=UTC)}
                ),
            ),
        }
    )
    older = older.model_copy(
        update={
            "created_at": datetime(2026, 1, 1, tzinfo=UTC),
            "shards": (
                older.shards[0].model_copy(
                    update={"created_at": datetime(2026, 1, 1, tzinfo=UTC)}
                ),
            ),
        }
    )
    ledger_path = tmp_path / "output" / "ledger.duckdb"
    build_snapshot(newer, tmp_path / "output", ledger_path)
    _publish_ledger(ledger_path)

    with pytest.raises(ValueError, match="stale snapshot"):
        build_snapshot(older, tmp_path / "output", ledger_path)

    ledger = Ledger(ledger_path, read_only=True)
    try:
        assert ledger.published_version("dataset") == "newer"
        row = ledger.connection.execute(
            "SELECT snapshot_id FROM current_snapshots "
            "WHERE dataset_id = 'dataset' AND shard_id = '00'"
        ).fetchone()
        assert row == (newer.shards[0].snapshot_id,)
    finally:
        ledger.close()


def test_edge_remains_when_another_shard_still_supports_it(tmp_path: Path) -> None:
    source = tmp_path / "source"
    _store_with_simple_nodes(source, "00")
    _store_with_simple_nodes(source, "01")
    lake = tmp_path / "lake"
    initial = create_snapshot(source, lake, "dataset", ("00", "01"))
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    initial_report = build_snapshot(initial, output, ledger_path)
    _publish_ledger(ledger_path)
    assert initial_report.counts.nodes == 2
    assert initial_report.counts.edges == 1

    graph_path = (
        source
        / "rag_storage_shard_00"
        / "graph_chunk_entity_relation.graphml"
    )
    text = graph_path.read_text(encoding="utf-8")
    text = text[: text.index('<edge id="edge-0"')] + "</graph>\n</graphml>"
    graph_path.write_text(text, encoding="utf-8")
    replacement = create_snapshot(source, lake, "dataset", ("00",), snapshot_id="replacement")
    report = build_snapshot(replacement, output, ledger_path)

    assert report.counts.edges == 1
    rows = _read_csv(output / "neo4j-import" / "relationships.csv")
    assert len(rows) == 1
    assert int(rows[0]["occurrence_count:long"]) == 1
    assert rows[0]["source_shards_json"] == '["01"]'


def test_new_shard_adds_sources_without_duplicating_global_graph(tmp_path: Path) -> None:
    source = tmp_path / "source"
    _store_with_simple_nodes(source, "00")
    lake = tmp_path / "lake"
    initial = create_snapshot(source, lake, "dataset", ("00",))
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    initial_report = build_snapshot(initial, output, ledger_path)
    _publish_ledger(ledger_path)
    assert initial_report.counts.nodes == 2
    assert initial_report.counts.edges == 1

    _store_with_simple_nodes(source, "01")
    write_store(
        source,
        "02",
        nodes=[
            {"source_id": "A", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
            {"source_id": "B", "chunk": "chunk-a", "document": "doc-a", "file": "a.md"},
            {
                "source_id": "rare-isolated",
                "chunk": "chunk-a",
                "document": "doc-a",
                "file": "a.md",
            },
        ],
        edges=[("A", "B", "relation")],
        chunks={
            "chunk-a": {
                "full_doc_id": "doc-a",
                "file_path": "a.md",
                "content": "source",
            }
        },
        entity_chunks={"rare-isolated": ["chunk-a"]},
        relation_chunks={"A<SEP>B": ["chunk-a"]},
    )
    addition = create_snapshot(source, lake, "dataset", ("02",), snapshot_id="new-shard")
    report = build_snapshot(addition, output, ledger_path)

    assert report.counts.nodes == 3
    assert report.counts.edges == 1
    assert report.counts.isolated_nodes == 1
    entities = _read_csv(output / "neo4j-import" / "entities.csv")
    rare = next(row for row in entities if row["source_id"] == "rare-isolated")
    assert rare["degree:long"] == "0"
    assert rare["source_shards_json"] == '["02"]'
    relationships = _read_csv(output / "neo4j-import" / "relationships.csv")
    assert len(relationships) == 1
    assert int(relationships[0]["occurrence_count:long"]) == 2


def test_edge_disappears_from_last_shard_but_supported_nodes_remain(tmp_path: Path) -> None:
    source = tmp_path / "source"
    _store_with_simple_nodes(source, "00")
    lake = tmp_path / "lake"
    initial = create_snapshot(source, lake, "dataset", ("00",))
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    build_snapshot(initial, output, ledger_path)
    _publish_ledger(ledger_path)

    graph_path = (
        source
        / "rag_storage_shard_00"
        / "graph_chunk_entity_relation.graphml"
    )
    text = graph_path.read_text(encoding="utf-8")
    text = text[: text.index('<edge id="edge-0"')] + "</graph>\n</graphml>"
    graph_path.write_text(text, encoding="utf-8")
    replacement = create_snapshot(
        source,
        lake,
        "dataset",
        ("00",),
        snapshot_id="without-edge",
    )
    report = build_snapshot(replacement, output, ledger_path)

    assert report.counts.nodes == 2
    assert report.counts.edges == 0
    assert report.counts.isolated_nodes == 2
    assert _read_csv(output / "neo4j-import" / "relationships.csv") == []


def test_relation_description_change_is_replayable_and_exported(tmp_path: Path) -> None:
    source = tmp_path / "source"
    _store_with_simple_nodes(source, "00")
    lake = tmp_path / "lake"
    initial = create_snapshot(source, lake, "dataset", ("00",), snapshot_id="relation-v1")
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    build_snapshot(initial, output, ledger_path)
    _publish_ledger(ledger_path)

    graph_path = (
        source
        / "rag_storage_shard_00"
        / "graph_chunk_entity_relation.graphml"
    )
    graph_path.write_text(
        graph_path.read_text(encoding="utf-8").replace(
            ">relation<",
            ">updated relation<",
        ),
        encoding="utf-8",
    )
    updated = create_snapshot(
        source,
        lake,
        "dataset",
        ("00",),
        snapshot_id="relation-v2",
    )
    build_snapshot(updated, output, ledger_path)

    relationships = _read_csv(output / "neo4j-import" / "relationships.csv")
    assert relationships[0]["description"] == "updated relation"
    ledger = Ledger(ledger_path, read_only=True)
    try:
        batch = ledger.pending_batches("dataset")[-1]
        change_rows = ledger.batch_changes(batch)["items"]
        assert any(
            item["object_kind"] == "relation"
            and item["change_kind"] == "changed"
            for item in change_rows
        )
    finally:
        ledger.close()


def test_neo4j_csv_declares_numeric_property_types(tmp_path: Path, two_shard_store: Path) -> None:
    manifest = create_snapshot(two_shard_store, tmp_path / "lake", "dataset", ("00", "01"))
    output = tmp_path / "output"
    build_snapshot(manifest, output, output / "ledger.duckdb")
    with (output / "neo4j-import" / "entities.csv").open(
        encoding="utf-8", newline=""
    ) as stream:
        reader = csv.DictReader(stream)
        assert {":LABEL", "degree:long", "evidence_count:long", "occurrence_shards:long"} <= set(
            reader.fieldnames or []
        )
        first = next(reader)
        assert first[":LABEL"] == "Entity"
    with (output / "neo4j-import" / "relationships.csv").open(
        encoding="utf-8", newline=""
    ) as stream:
        header = next(csv.reader(stream))
        assert {
            "occurrence_count:long", "evidence_count:long", "average_weight:double",
        } <= set(header)


def test_conflicts_export_every_differing_entity_field(tmp_path: Path) -> None:
    source = tmp_path / "source"
    write_store(
        source,
        "00",
        nodes=[
            {
                "source_id": "A",
                "type": "Gene",
                "description": "first",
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
        entity_chunks={"A": ["chunk-a"]},
    )
    write_store(
        source,
        "01",
        nodes=[
            {
                "source_id": "A",
                "type": "Protein",
                "description": "second",
                "chunk": "chunk-b",
                "document": "doc-b",
                "file": "b.md",
            }
        ],
        edges=[],
        chunks={
            "chunk-b": {
                "full_doc_id": "doc-b",
                "file_path": "b.md",
                "content": "source",
            }
        },
        entity_chunks={"A": ["chunk-b"]},
    )
    manifest = create_snapshot(source, tmp_path / "lake", "dataset", ("00", "01"))
    output = tmp_path / "output"
    report = build_snapshot(manifest, output, output / "ledger.duckdb")
    assert report.counts.nodes == 1
    conflict_rows = _read_csv(output / "neo4j-import" / "entity-conflicts.csv")
    assert {row["field"] for row in conflict_rows} >= {"entity_type", "description"}


def test_dataset_namespace_prevents_cross_dataset_id_collisions() -> None:
    first = entity_key("dataset-a", "same-id")
    second = entity_key("dataset-b", "same-id")
    assert first != second
    first_edge = edge_key("dataset-a", first, entity_key("dataset-a", "target"))
    second_edge = edge_key("dataset-b", second, entity_key("dataset-b", "target"))
    assert first_edge != second_edge


def test_recovery_rebuild_from_snapshots_reproduces_counts(
    tmp_path: Path, two_shard_store: Path
) -> None:
    manifest = create_snapshot(two_shard_store, tmp_path / "lake", "dataset", ("00", "01"))
    first_report = build_snapshot(
        manifest,
        tmp_path / "first",
        tmp_path / "first" / "ledger.duckdb",
    )
    second_report = build_snapshot(
        manifest,
        tmp_path / "second",
        tmp_path / "second" / "ledger.duckdb",
    )
    assert second_report.counts == first_report.counts


def test_manifest_and_snapshot_paths_are_portable_across_lake_relocation(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    _store_with_simple_nodes(source, "00")
    lake = tmp_path / "lake"
    create_snapshot(source, lake, "dataset", ("00",), snapshot_id="portable")
    manifest_file = lake / "manifests" / "dataset" / "portable.json"
    payload = json.loads(manifest_file.read_text(encoding="utf-8"))
    assert "lake_root" not in payload
    assert all(
        "source_root" not in shard
        for shard in payload["shards"]
    )
    assert all(
        not entry["snapshot_path"].startswith("/")
        for shard in payload["shards"]
        for entry in shard["files"]
    )
    assert all(
        not entry["source_path"].startswith("/")
        for shard in payload["shards"]
        for entry in shard["files"]
    )

    relocated = tmp_path / "relocated-lake"
    shutil.copytree(lake, relocated)
    relocated_manifest = relocated / "manifests" / "dataset" / "portable.json"
    loaded = SnapshotManifest.model_validate(
        json.loads(relocated_manifest.read_text(encoding="utf-8"))
    )
    assert loaded.lake_root is None
    validate_snapshot(
        loaded,
        lake_root=manifest_lake_root(relocated_manifest),
    )
    report = build_snapshot(
        loaded,
        tmp_path / "relocated-output",
        tmp_path / "relocated-output" / "ledger.duckdb",
        manifest_path=relocated_manifest,
    )
    assert report.counts.nodes == 2
    assert report.counts.edges == 1


def test_evidence_only_change_creates_replayable_relation_diff(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    _store_with_simple_nodes(source, "00")
    lake = tmp_path / "lake"
    initial = create_snapshot(
        source,
        lake,
        "dataset",
        ("00",),
        snapshot_id="evidence-v1",
    )
    output = tmp_path / "output"
    ledger_path = output / "ledger.duckdb"
    build_snapshot(initial, output, ledger_path)
    _publish_ledger(ledger_path)

    chunks_path = source / "rag_storage_shard_00" / "kv_store_text_chunks.json"
    chunks = json.loads(chunks_path.read_text(encoding="utf-8"))
    chunks["chunk-b"] = {
        "full_doc_id": "doc-b",
        "file_path": "b.md",
        "content": "second source",
    }
    chunks_path.write_text(json.dumps(chunks), encoding="utf-8")
    relation_path = source / "rag_storage_shard_00" / "kv_store_relation_chunks.json"
    relations = json.loads(relation_path.read_text(encoding="utf-8"))
    relations["A<SEP>B"] = {"chunk_ids": ["chunk-a", "chunk-b"], "count": 2}
    relation_path.write_text(json.dumps(relations), encoding="utf-8")

    updated = create_snapshot(
        source,
        lake,
        "dataset",
        ("00",),
        snapshot_id="evidence-v2",
    )
    build_snapshot(updated, output, ledger_path)
    ledger = Ledger(ledger_path, read_only=True)
    try:
        row = ledger.connection.execute(
            """
            SELECT batch_id FROM change_batches
            WHERE dataset_id = 'dataset' AND snapshot_id = ?
            ORDER BY created_at DESC, batch_id DESC
            LIMIT 1
            """,
            [updated.shards[0].snapshot_id],
        ).fetchone()
        assert row is not None
        changes = ledger.batch_changes(str(row[0]))
        assert any(
            item["object_kind"] == "relation"
            and item["object_key"] != ""
            and item["change_kind"] == "changed"
            for item in changes["items"]
        )
        relation_key = next(
            item["object_key"]
            for item in changes["items"]
            if item["object_kind"] == "relation"
            and item["change_kind"] == "changed"
        )
        all_edges = ledger.desired_edges(
            "dataset",
            [str(relation_key)],
        )
        assert all_edges[0]["evidence_count"] == 2
    finally:
        ledger.close()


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
