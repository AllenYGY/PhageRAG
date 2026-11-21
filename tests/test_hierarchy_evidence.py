from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, TypedDict

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lightrag_graph_platform.hierarchy_evidence import build_evidence
from lightrag_graph_platform.hierarchy_structure import Structure

TEXT = "synthetic resolver payload"
DIGEST = hashlib.sha256(TEXT.encode()).hexdigest()


class Partition(TypedDict):
    dataset_id: str
    shard_id: str
    snapshot_id: str


PARTITION: Partition = {"dataset_id": "dataset", "shard_id": "06", "snapshot_id": "frozen"}
COLUMNS = {
    "entities": "entity_id name entity_type source_id",
    "relationships": "edge_id source_id target_id",
    "evidence_refs": "object_kind object_key chunk_id document_id status mapping_source",
    "chunks": "chunk_id document_id content status text_sha256",
}


def _write(tmp_path: Path, tables: dict[str, list[dict[str, Any]]], *, reverse: bool) -> None:
    for name, columns in COLUMNS.items():
        rows = tables[name][::-1] if reverse else tables[name]
        schema = pa.schema([(column, pa.string()) for column in columns.split()])
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), tmp_path / f"{name}.parquet")


def _fixture(
    tmp_path: Path,
    *,
    count: int = 1,
    reverse: bool = False,
    invalid: str = "",
) -> Structure:
    membership: list[dict[str, Any]] = []
    nodes: list[dict[str, Any]] = []
    tables: dict[str, list[dict[str, Any]]] = {name: [] for name in COLUMNS}

    def node(key: str, parent: str | None, size: int) -> None:
        nodes.append(
            dict(
                id=key,
                parent_id=parent,
                level=0 if parent is None else 1,
                kind="component" if parent is None else "community",
                member_count=size,
            )
        )

    def group(key: str, degrees: list[int], component: str, support: bool = True) -> None:
        for index, degree in enumerate(degrees):
            entity_id = f"{key}-{index}"
            membership.append(
                dict(
                    entity_id=entity_id,
                    component_id=component,
                    leaf_id=key,
                    degree=degree,
                    core_number=1,
                )
            )
            tables["entities"].append(
                dict(
                    entity_id=entity_id,
                    name=entity_id,
                    entity_type="test",
                    source_id=entity_id,
                )
            )
        if support:
            ref("entity", f"{key}-0", "a")

    def ref(kind: str, key: str, chunk: str, **changes: str) -> None:
        tables["evidence_refs"].append(
            {
                "object_kind": kind,
                "object_key": key,
                "chunk_id": chunk,
                "document_id": "doc",
                "status": "resolved",
                "mapping_source": "authoritative",
            }
            | changes
        )

    def edge(key: str, source: str, target: str) -> None:
        tables["relationships"].append(dict(edge_id=key, source_id=source, target_id=target))

    node("main", None, 12 * count)
    for index in range(count):
        for kind, degrees in (
            ("hub", [8, 2, 2, 2]),
            ("moderate", [3, 3, 2, 2]),
            ("leaf", [2, 1, 1, 1]),
        ):
            key = f"{kind}{index}"
            node(key, "main", 4)
            # The first moderate community has evidence only on a boundary edge.
            group(key, degrees, "main", support=key != "moderate0")
        key = f"small{index}"
        node(key, None, 2)
        group(key, [1, 1], key)
    node("zero", None, 1)
    group("zero", [0], "zero", support=False)
    ref("entity", "zero-0", "missing", document_id="", status="missing_chunk")
    edge("inside", "hub0-0", "hub0-1")
    edge("across", "moderate0-0", "hub0-1")
    ref("relation", "inside", "b", mapping_source="graphml_fallback")
    ref("relation", "across", "a")
    ref("entity", "hub0-0", "missing", status="missing_chunk", document_id="")
    ref("entity", "hub0-0", "pending", status="pending")
    for key in ("a", "b", "c", "d", "e", "pending"):
        tables["chunks"].append(
            dict(
                chunk_id=key,
                document_id="doc",
                content=TEXT,
                status="pending" if key == "pending" else "resolved",
                text_sha256=DIGEST,
            )
        )
    for key in ("c", "d", "e"):
        ref("relation", "inside", key, mapping_source="graphml_fallback")
    if invalid == "checksum":
        tables["chunks"][0]["text_sha256"] = "0" * 64
    if invalid == "document":
        tables["evidence_refs"][0]["document_id"] = "other-doc"
    if invalid == "source":
        tables["evidence_refs"][0]["mapping_source"] = "unrecognized"
    if invalid == "status":
        tables["chunks"][0]["status"] = "pending"
    if invalid == "missing":
        tables["chunks"].pop(0)
    _write(tmp_path, tables, reverse=reverse)
    return Structure(
        membership=membership[::-1] if reverse else membership,
        nodes=nodes[::-1] if reverse else nodes,
        edges=[],
        metrics={},
    )


def test_default_quotas_are_seeded_disjoint_and_order_independent(tmp_path: Path) -> None:
    structure = _fixture(tmp_path, count=12)
    records, metrics = build_evidence(tmp_path, structure, seed=19, **PARTITION)
    reversed_structure = _fixture(tmp_path, count=12, reverse=True)
    assert build_evidence(tmp_path, reversed_structure, seed=19, **PARTITION) == (
        records,
        metrics,
    )
    assert metrics["sample_counts"] == {
        "hub_led": 8,
        "moderate": 8,
        "leaf_rich": 8,
        "small_component": 6,
    }
    main = [record for record in records if record["sample_type"] == "stratified"]
    assert len({record["target_id"] for record in main}) == len(main) == 30
    audit = [record for record in records if record["sample_type"] == "zero_evidence"]
    assert [record["target_id"] for record in audit] == ["zero"]
    other, _ = build_evidence(tmp_path, reversed_structure, seed=23, **PARTITION)
    assert {record["target_id"] for record in other} != {record["target_id"] for record in records}


def test_records_carry_bounded_resolver_refs_and_audit_counts(tmp_path: Path) -> None:
    records, metrics = build_evidence(tmp_path, _fixture(tmp_path), seed=19, **PARTITION)
    by_id = {record["target_id"]: record for record in records}
    hub = by_id["hub0"]
    first = hub["representatives"][0]
    assert first["entity_id"] == "hub0-0"
    assert first["rank"] == 1
    assert first["refs"] == [
        {
            **PARTITION,
            "chunk_id": "a",
            "document_id": "doc",
            "text_sha256": DIGEST,
            "mapping_source": "authoritative",
        }
    ]
    (internal,) = hub["internal_relationships"]
    assert internal["edge_id"] == "inside"
    assert [ref["chunk_id"] for ref in internal["refs"]] == ["b", "c", "d"]
    assert internal["refs"][0]["mapping_source"] == "graphml_fallback"
    (boundary,) = hub["boundary_relationships"]
    assert boundary["edge_id"] == "across"
    assert by_id["zero"]["representatives"][0]["refs"] == []
    assert by_id["zero"]["has_usable_evidence"] is False
    assert by_id["moderate0"]["has_usable_evidence"] is True
    assert metrics["ref_counts"]["missing_chunk"] == 2
    assert metrics["ref_counts"]["unresolved"] == 3
    assert metrics["ref_counts"]["graphml_fallback"] == 4
    assert metrics["ref_counts"]["chunks_verified"] == 4
    assert metrics["shortfalls"]["hub_led"] == 7
    assert TEXT not in json.dumps((records, metrics))


@pytest.mark.parametrize("invalid", ["checksum", "document", "source", "missing"])
def test_untraceable_resolved_ref_fails_without_exposing_payload(
    tmp_path: Path,
    invalid: str,
) -> None:
    with pytest.raises(ValueError, match=invalid) as error:
        build_evidence(tmp_path, _fixture(tmp_path, invalid=invalid), seed=19, **PARTITION)
    assert TEXT not in str(error.value)


def test_status_conflict_is_counted_and_excluded(tmp_path: Path) -> None:
    records, metrics = build_evidence(
        tmp_path,
        _fixture(tmp_path, invalid="status"),
        seed=19,
        **PARTITION,
    )
    hub = next(record for record in records if record["target_id"] == "hub0")
    assert hub["representatives"][0]["refs"] == []
    assert metrics["ref_counts"]["status_mismatch"] > 0
    assert metrics["stratified_without_usable_evidence"] == 3


def test_invalid_quota_fails_before_reads(tmp_path: Path) -> None:
    structure = Structure(nodes=[], membership=[], edges=[], metrics={})
    with pytest.raises(ValueError, match="quota"):
        build_evidence(tmp_path, structure, seed=19, quotas=(0, -1, 0, 0), **PARTITION)
