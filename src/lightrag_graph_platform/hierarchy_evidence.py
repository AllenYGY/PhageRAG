"""Sample evidence from one immutable hierarchy shard without exporting chunk text."""

from __future__ import annotations

import hashlib
from collections import Counter, defaultdict
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import pyarrow.parquet as pq

if TYPE_CHECKING:
    from lightrag_graph_platform.hierarchy_structure import Structure

_STRATA = ("hub_led", "moderate", "leaf_rich", "small_component")
_MAX_REPRESENTATIVES = 5
_MAX_RELATIONSHIPS_PER_KIND = 5
_MAX_REFS_PER_OBJECT = 3
_MAX_ZERO_EVIDENCE = 6
_MAPPING_SOURCES = {"authoritative", "graphml_fallback"}


def build_evidence(
    frozen_dir: Path,
    structure: Structure,
    *,
    seed: int,
    dataset_id: str,
    shard_id: str,
    snapshot_id: str,
    quotas: tuple[int, int, int, int] = (8, 8, 8, 6),
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Return JSONL-ready sample records and aggregate validation counts.

    Sample the leaf partition and smaller unpartitioned components so target
    member sets cannot overlap. Fill quotas within each stratum by seeded hash
    order and report any shortfall. A target with no resolved claims on any
    member or incident relationship is eligible for the separate abstention audit.
    """
    if len(quotas) != len(_STRATA) or any(quota < 0 for quota in quotas):
        raise ValueError("evidence sampling requires four nonnegative quotas")

    partition = {"dataset_id": dataset_id, "shard_id": shard_id, "snapshot_id": snapshot_id}
    members: dict[str, list[dict[str, Any]]] = defaultdict(list)
    target_by_entity: dict[str, str] = {}
    for member in structure.membership:
        target_id = member["leaf_id"] or member["component_id"]
        members[target_id].append(member)
        target_by_entity[member["entity_id"]] = target_id

    parents = {node["parent_id"] for node in structure.nodes}
    largest_component = max(
        (node["member_count"] for node in structure.nodes if node["kind"] == "component"),
        default=0,
    )
    candidates = {
        node["id"]: node
        for node in structure.nodes
        if node["id"] in members
        and node["id"] not in parents
        and (node["kind"] == "community" or node["member_count"] < largest_component)
    }

    refs_path = str(frozen_dir / "evidence_refs.parquet")
    relationships_path = frozen_dir / "relationships.parquet"
    with duckdb.connect() as connection:
        claims = set(
            connection.execute(
                """
            SELECT DISTINCT object_kind, object_key FROM read_parquet(?)
            WHERE status = 'resolved' AND object_kind IN ('entity', 'relation')
            """,
                [refs_path],
            ).fetchall()
        )
        supported_targets = {
            target_by_entity[key]
            for kind, key in claims
            if kind == "entity" and key in target_by_entity
        }
        for edge_id, source_id, target_id in _relationships(relationships_path):
            if ("relation", edge_id) in claims:
                supported_targets.update(
                    target_by_entity[endpoint]
                    for endpoint in (source_id, target_id)
                    if endpoint in target_by_entity
                )

        # Seeded hashing orders eligible targets independently of input order.
        ordered_ids = sorted(
            candidates,
            key=lambda key: (hashlib.sha256(f"{seed}:{key}".encode()).digest(), key),
        )
        by_stratum: dict[str, list[str]] = {stratum: [] for stratum in _STRATA}
        zero_evidence: list[tuple[str, str]] = []
        details: dict[str, dict[str, Any]] = {}
        for key in ordered_ids:
            stratum, details[key] = _stratum(candidates[key], members[key])
            if key in supported_targets:
                by_stratum[stratum].append(key)
            else:
                zero_evidence.append((key, stratum))

        sampled = [
            (key, stratum, "stratified")
            for stratum, quota in zip(_STRATA, quotas, strict=True)
            for key in by_stratum[stratum][:quota]
        ]
        audit = [
            (key, stratum, "zero_evidence") for key, stratum in zero_evidence[:_MAX_ZERO_EVIDENCE]
        ]
        records, objects = _select_objects(
            relationships_path,
            sampled + audit,
            candidates,
            members,
            target_by_entity,
            claims,
            details,
        )
        _add_entities(connection, frozen_dir / "entities.parquet", objects)
        counts = _add_refs(connection, frozen_dir, objects, partition)

    for record in records:
        record.update(partition, seed=seed)
        record["has_usable_evidence"] = any(
            item["refs"]
            for field in ("representatives", "internal_relationships", "boundary_relationships")
            for item in record[field]
        )
    sample_counts = Counter(stratum for _, stratum, _ in sampled)
    return records, {
        "seed": seed,
        "sample_counts": {stratum: sample_counts[stratum] for stratum in _STRATA},
        "eligible_counts": {stratum: len(by_stratum[stratum]) for stratum in _STRATA},
        "shortfalls": {
            stratum: quota - sample_counts[stratum]
            for stratum, quota in zip(_STRATA, quotas, strict=True)
        },
        "zero_evidence_candidates": len(zero_evidence),
        "zero_evidence_samples": len(audit),
        "stratified_without_usable_evidence": sum(
            record["sample_type"] == "stratified" and not record["has_usable_evidence"]
            for record in records
        ),
        "ref_counts": counts,
    }


def _stratum(
    node: dict[str, Any],
    members: list[dict[str, Any]],
) -> tuple[str, dict[str, Any]]:
    degrees = [member["degree"] for member in members]
    maximum = max(degrees)
    degree_sum = sum(degrees)
    leaf_count = degrees.count(1)
    details = {"max_degree": maximum, "degree_sum": degree_sum, "degree_one_count": leaf_count}
    if node["kind"] == "component":
        return "small_component", details
    # Check hubs first: a star can also have a majority of degree-one nodes.
    if maximum >= 3 and maximum * len(degrees) >= 2 * degree_sum:
        return "hub_led", details
    if 2 * leaf_count >= len(degrees):
        return "leaf_rich", details
    return "moderate", details


def _relationships(path: Path) -> Iterator[tuple[str, str, str]]:
    columns = ["edge_id", "source_id", "target_id"]
    with pq.ParquetFile(path) as parquet:
        for batch in parquet.iter_batches(columns=columns):
            yield from zip(*(column.to_pylist() for column in batch.columns), strict=True)


def _select_objects(
    relationships_path: Path,
    samples: list[tuple[str, str, str]],
    nodes: dict[str, dict[str, Any]],
    members: dict[str, list[dict[str, Any]]],
    target_by_entity: dict[str, str],
    claims: set[tuple[str, str]],
    details: dict[str, dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[tuple[str, str], list[dict[str, Any]]]]:
    selected_ids = {key for key, _, _ in samples}
    internal: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
    boundary: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
    if selected_ids:
        for edge in _relationships(relationships_path):
            _, source_id, target_id = edge
            source_group = target_by_entity.get(source_id)
            target_group = target_by_entity.get(target_id)
            if source_group == target_group:
                if source_group in selected_ids:
                    internal[source_group].append(edge)
            else:
                if source_group in selected_ids:
                    boundary[source_group].append(edge)
                if target_group in selected_ids:
                    boundary[target_group].append(edge)

    records: list[dict[str, Any]] = []
    objects: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for key, stratum, sample_type in samples:
        representatives = sorted(
            members[key],
            key=lambda member: (
                ("entity", member["entity_id"]) not in claims,
                -member["degree"],
                -member["core_number"],
                member["entity_id"],
            ),
        )[:_MAX_REPRESENTATIVES]
        record: dict[str, Any] = {
            "target_id": key,
            "kind": nodes[key]["kind"],
            "level": nodes[key]["level"],
            "parent_id": nodes[key]["parent_id"],
            "member_count": nodes[key]["member_count"],
            "stratum": stratum,
            "sample_type": sample_type,
            "stratum_features": details[key],
            "representatives": [],
            "internal_relationships": [],
            "boundary_relationships": [],
        }
        for rank, member in enumerate(representatives, start=1):
            item = {
                "rank": rank,
                "entity_id": member["entity_id"],
                "degree": member["degree"],
                "core_number": member["core_number"],
                "refs": [],
            }
            record["representatives"].append(item)
            objects["entity", item["entity_id"]].append(item)

        for field, edges in (
            ("internal_relationships", internal[key]),
            ("boundary_relationships", boundary[key]),
        ):
            ranked = sorted(edges, key=lambda edge: (("relation", edge[0]) not in claims, edge))
            for rank, (edge_id, source_id, target_id) in enumerate(
                ranked[:_MAX_RELATIONSHIPS_PER_KIND],
                start=1,
            ):
                item = {
                    "rank": rank,
                    "edge_id": edge_id,
                    "source_id": source_id,
                    "target_id": target_id,
                    "refs": [],
                }
                record[field].append(item)
                objects["relation", edge_id].append(item)
        records.append(record)
    return records, objects


def _add_entities(
    connection: duckdb.DuckDBPyConnection,
    path: Path,
    objects: dict[tuple[str, str], list[dict[str, Any]]],
) -> None:
    selected = [key for kind, key in objects if kind == "entity"]
    rows = connection.execute(
        """
        SELECT entity_id, name, entity_type, source_id FROM read_parquet(?)
        WHERE entity_id IN (SELECT unnest(?))
        """,
        [str(path), selected],
    ).fetchall()
    if len(rows) != len(selected) or len({row[0] for row in rows}) != len(selected):
        raise ValueError("selected entity metadata is missing or duplicated")
    for key, name, entity_type, source_id in rows:
        for item in objects["entity", key]:
            item.update(name=name, entity_type=entity_type, source_id=source_id)


def _add_refs(
    connection: duckdb.DuckDBPyConnection,
    frozen_dir: Path,
    objects: dict[tuple[str, str], list[dict[str, Any]]],
    partition: dict[str, str],
) -> dict[str, int]:
    chunks_path = str(frozen_dir / "chunks.parquet")
    rows = connection.execute(
        """
        WITH selected AS (
            SELECT object_kind, object_key, chunk_id, document_id, status, mapping_source
            FROM read_parquet(?)
            WHERE (object_kind = 'entity' AND object_key IN (SELECT unnest(?)))
               OR (object_kind = 'relation' AND object_key IN (SELECT unnest(?)))
        )
        SELECT r.*, c.chunk_id IS NOT NULL, c.document_id, c.status, c.text_sha256
        FROM selected r
        LEFT JOIN read_parquet(?) c USING (chunk_id)
        ORDER BY r.object_kind, r.object_key, r.mapping_source <> 'authoritative', r.chunk_id
        """,
        [
            str(frozen_dir / "evidence_refs.parquet"),
            [key for kind, key in objects if kind == "entity"],
            [key for kind, key in objects if kind == "relation"],
            chunks_path,
        ],
    ).fetchall()
    counts = dict.fromkeys(
        (
            "examined",
            "resolved",
            "unresolved",
            "missing_chunk",
            "status_mismatch",
            "document_mismatch",
            "source_mismatch",
            "graphml_fallback",
            "emitted",
            "objects_without_refs",
            "objects_without_mapping",
            "chunks_verified",
        ),
        0,
    )
    refs: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    seen: set[tuple[str, str, str]] = set()
    mapped_objects: set[tuple[str, str]] = set()
    for kind, key, chunk, document, status, source, exists, chunk_doc, chunk_status, digest in rows:
        identity = (kind, key, chunk)
        if identity in seen:
            raise ValueError("duplicate selected evidence reference or chunk")
        seen.add(identity)
        mapped_objects.add((kind, key))
        counts["examined"] += 1
        counts["graphml_fallback"] += source == "graphml_fallback"
        counts["missing_chunk"] += not exists
        source_mismatch = source not in _MAPPING_SOURCES
        document_mismatch = exists and (not document or document != chunk_doc)
        status_mismatch = exists and status != chunk_status
        counts["source_mismatch"] += source_mismatch
        counts["document_mismatch"] += document_mismatch
        counts["status_mismatch"] += status_mismatch
        if status != "resolved":
            counts["unresolved"] += 1
            continue
        if source_mismatch:
            raise ValueError("resolved evidence has an invalid mapping source")
        if not exists:
            raise ValueError("resolved evidence is missing its chunk")
        if document_mismatch:
            raise ValueError("resolved evidence has a document mismatch")
        if status_mismatch:
            counts["unresolved"] += 1
            continue
        counts["resolved"] += 1
        selected_refs = refs[kind, key]
        if len(selected_refs) < _MAX_REFS_PER_OBJECT:
            selected_refs.append(
                {
                    **partition,
                    "chunk_id": chunk,
                    "document_id": document,
                    "text_sha256": digest,
                    "mapping_source": source,
                }
            )
            counts["emitted"] += 1

    # Select only emitted chunk IDs for checksum verification. The SQL
    # projection returns digests and IDs, leaving the text inside DuckDB.
    expected = {
        ref["chunk_id"]: ref["text_sha256"]
        for selected_refs in refs.values()
        for ref in selected_refs
    }
    if expected:
        actual = dict(
            connection.execute(
                """
            SELECT chunk_id, sha256(content) FROM read_parquet(?)
            WHERE chunk_id IN (SELECT unnest(?))
            """,
                [chunks_path, list(expected)],
            ).fetchall()
        )
        if None in actual.values() or actual != expected:
            raise ValueError("resolved evidence chunk checksum mismatch")
    counts["chunks_verified"] = len(expected)
    counts["objects_without_mapping"] = len(objects.keys() - mapped_objects)
    for identity_key, items in objects.items():
        selected_refs = refs.get(identity_key, [])
        counts["objects_without_refs"] += not selected_refs
        for item in items:
            item["refs"] = selected_refs
    return counts
