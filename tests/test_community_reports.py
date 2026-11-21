from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import TypedDict

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lightrag_graph_platform.community_reports import (
    CommunityReportError,
    load_community_reports,
)

DATASET_ID = "dataset"
GRAPH_VERSION = "graph-v1"
HIERARCHY_VERSION = "hierarchy-v1"
SUMMARY_VERSION = "summary-v1"
SHARD_ID = "06"
SNAPSHOT_ID = "snapshot-v1"


class DuplicatePayload(TypedDict):
    target_id: str
    title: str
    claims: list[dict[str, object]]


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _write_parquet(path: Path, rows: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)


def _report(
    *,
    target_id: str,
    title: str,
    claims: list[dict[str, object]],
    summary_version: str = SUMMARY_VERSION,
    graph_version: str = GRAPH_VERSION,
    hierarchy_version: str = HIERARCHY_VERSION,
) -> dict[str, object]:
    return {
        "summary_version": summary_version,
        "graph_version": graph_version,
        "hierarchy_version": hierarchy_version,
        "target_id": target_id,
        "title": title,
        "claims": claims,
    }


def _write_reports(path: Path, reports: list[dict[str, object]]) -> None:
    path.write_text(
        "".join(
            json.dumps(report, ensure_ascii=False, sort_keys=True) + "\n" for report in reports
        ),
        encoding="utf-8",
    )


def _inputs(tmp_path: Path) -> tuple[Path, Path, Path]:
    frozen = tmp_path / "frozen"
    hierarchy = tmp_path / "hierarchy"
    frozen.mkdir()
    hierarchy.mkdir()

    chunk_a = "Alpha phage binds the host receptor."
    chunk_b = "Toxin resistance is mediated by a membrane transporter."
    chunks: list[dict[str, object]] = [
        {
            "chunk_id": "chunk-a",
            "document_id": "doc-a",
            "content": chunk_a,
            "tokens": 8,
            "status": "resolved",
            "text_sha256": hashlib.sha256(chunk_a.encode("utf-8")).hexdigest(),
        },
        {
            "chunk_id": "chunk-b",
            "document_id": "doc-b",
            "content": chunk_b,
            "tokens": 9,
            "status": "resolved",
            "text_sha256": hashlib.sha256(chunk_b.encode("utf-8")).hexdigest(),
        },
    ]
    evidence_refs: list[dict[str, object]] = [
        {
            "object_kind": "entity",
            "object_key": "entity-alpha",
            "chunk_id": "chunk-a",
            "document_id": "doc-a",
            "status": "resolved",
            "mapping_source": "authoritative",
        },
        {
            "object_kind": "relation",
            "object_key": "relation-toxin",
            "chunk_id": "chunk-b",
            "document_id": "doc-b",
            "status": "resolved",
            "mapping_source": "graphml_fallback",
        },
    ]
    _write_parquet(frozen / "chunks.parquet", chunks)
    _write_parquet(frozen / "evidence_refs.parquet", evidence_refs)

    frozen_manifest = {
        "schema_version": 1,
        "dataset_id": DATASET_ID,
        "graph_version": GRAPH_VERSION,
        "shard_id": SHARD_ID,
        "snapshot_id": SNAPSHOT_ID,
        "files": {
            "chunks.parquet": {
                "rows": len(chunks),
                "sha256": _sha256(frozen / "chunks.parquet"),
            },
            "evidence_refs.parquet": {
                "rows": len(evidence_refs),
                "sha256": _sha256(frozen / "evidence_refs.parquet"),
            },
        },
    }
    frozen_manifest_path = hierarchy / "frozen-manifest.json"
    _write_json(frozen_manifest_path, frozen_manifest)

    _write_parquet(
        hierarchy / "community_membership.parquet",
        [
            {
                "entity_id": "entity-alpha",
                "component_id": "component-1",
                "leaf_id": "community-1",
                "degree": 1,
                "core_number": 1,
            }
        ],
    )
    _write_parquet(
        hierarchy / "hierarchy_nodes.parquet",
        [
            {
                "id": "component-1",
                "parent_id": None,
                "level": 0,
                "kind": "component",
                "member_count": 1,
            },
            {
                "id": "community-1",
                "parent_id": "component-1",
                "level": 1,
                "kind": "community",
                "member_count": 1,
            },
        ],
    )
    hierarchy_manifest = {
        "schema_version": 1,
        "status": "validated_offline",
        "dataset_id": DATASET_ID,
        "graph_version": GRAPH_VERSION,
        "hierarchy_version": HIERARCHY_VERSION,
        "snapshot_id": SNAPSHOT_ID,
        "frozen_manifest_sha256": _sha256(frozen_manifest_path),
        "artifacts": {
            "community_membership.parquet": _sha256(hierarchy / "community_membership.parquet"),
            "hierarchy_nodes.parquet": _sha256(hierarchy / "hierarchy_nodes.parquet"),
        },
    }
    _write_json(hierarchy / "manifest.json", hierarchy_manifest)

    reports = [
        _report(
            target_id="community-1",
            title="Grounded community profile",
            claims=[
                {
                    "text": "Alpha phage binds the host receptor.",
                    "evidence_refs": ["chunk-a"],
                    "quoted_span": "Alpha phage binds the host receptor.",
                },
                {
                    "text": "A membrane transporter mediates toxin resistance.",
                    "evidence_refs": [
                        {
                            "chunk_id": "chunk-b",
                            "document_id": "doc-b",
                            "object_kind": "relation",
                            "object_key": "relation-toxin",
                        }
                    ],
                    "quoted_span": "Toxin resistance is mediated by a membrane transporter.",
                },
            ],
        ),
    ]
    report_path = tmp_path / "community-reports.jsonl"
    _write_reports(report_path, reports)
    return report_path, frozen, hierarchy


def test_loads_only_exactly_supported_claims_in_stable_order(tmp_path: Path) -> None:
    report_path, frozen, hierarchy = _inputs(tmp_path)
    reports = [
        _report(
            target_id="component-1",
            title="Second report",
            claims=[
                {
                    "text": "Unsupported paraphrase.",
                    "evidence_refs": ["chunk-a"],
                    "quoted_span": "This exact span is absent.",
                },
                {
                    "text": "Supported substring.",
                    "evidence_refs": ["chunk-a"],
                    "quoted_span": "host receptor",
                },
            ],
        ),
        _report(
            target_id="community-1",
            title="First report",
            claims=[
                {
                    "text": "Supported relation.",
                    "evidence_refs": ["chunk-b"],
                    "quoted_span": "membrane transporter",
                },
                {
                    "text": "Unsupported chunk.",
                    "evidence_refs": ["missing-chunk"],
                    "quoted_span": "anything",
                },
            ],
        ),
    ]
    _write_reports(report_path, reports)

    result = load_community_reports(report_path, frozen, hierarchy)
    _write_reports(report_path, reports[::-1])
    reversed_result = load_community_reports(report_path, frozen, hierarchy)

    assert result == reversed_result
    assert result.summary_version == SUMMARY_VERSION
    assert result.graph_version == GRAPH_VERSION
    assert result.hierarchy_version == HIERARCHY_VERSION
    assert [report.target_id for report in result.reports] == [
        "community-1",
        "component-1",
    ]
    first, second = result.reports
    assert first.status == "grounded"
    assert first.abstain is False
    assert first.rejected_claim_count == 1
    assert first.claims[0].quoted_span == "membrane transporter"
    assert first.claims[0].evidence_refs[0].chunk_id == "chunk-b"
    assert first.claims[0].evidence_refs[0].mapping_source == "graphml_fallback"
    assert second.status == "grounded"
    assert second.rejected_claim_count == 1
    assert second.claims[0].quoted_span == "host receptor"


@pytest.mark.parametrize(
    ("span", "references"),
    [
        ("phospholipid", ["chunk-a"]),
        ("host receptor", ["missing-chunk"]),
        ("host receptor", [{"chunk_id": "chunk-a", "document_id": "doc-b"}]),
        ("host receptor", [{"chunk_id": "chunk-a", "object_kind": "relation"}]),
    ],
)
def test_unsupported_reports_abstain_without_exporting_claims(
    tmp_path: Path,
    span: str,
    references: list[str | dict[str, str]],
) -> None:
    report_path, frozen, hierarchy = _inputs(tmp_path)
    _write_reports(
        report_path,
        [
            _report(
                target_id="community-1",
                title="Abstention probe",
                claims=[
                    {
                        "text": "A claim that must not escape.",
                        "evidence_refs": references,
                        "quoted_span": span,
                    }
                ],
            )
        ],
    )

    result = load_community_reports(report_path, frozen, hierarchy)

    report = result.reports[0]
    assert report.status == "abstained"
    assert report.abstain is True
    assert report.abstain_reason == "no_valid_support"
    assert report.claims == ()
    assert report.rejected_claim_count == 1


def test_explicit_empty_claims_are_an_abstention(tmp_path: Path) -> None:
    report_path, frozen, hierarchy = _inputs(tmp_path)
    _write_reports(
        report_path,
        [_report(target_id="community-1", title="No evidence", claims=[])],
    )

    report = load_community_reports(report_path, frozen, hierarchy).reports[0]

    assert report.status == "abstained"
    assert report.abstain is True
    assert report.abstain_reason == "no_valid_support"
    assert report.claims == ()
    assert report.rejected_claim_count == 0


def test_processed_chunks_are_usable_and_single_root_is_accepted(
    tmp_path: Path,
) -> None:
    report_path, frozen, hierarchy = _inputs(tmp_path)
    chunks = pq.read_table(frozen / "chunks.parquet").to_pylist()
    for chunk in chunks:
        chunk["status"] = "processed"
    _write_parquet(frozen / "chunks.parquet", chunks)
    frozen_manifest_path = hierarchy / "frozen-manifest.json"
    frozen_manifest = json.loads(frozen_manifest_path.read_text(encoding="utf-8"))
    frozen_manifest["files"]["chunks.parquet"]["sha256"] = _sha256(frozen / "chunks.parquet")
    _write_json(frozen_manifest_path, frozen_manifest)
    hierarchy_manifest_path = hierarchy / "manifest.json"
    hierarchy_manifest = json.loads(hierarchy_manifest_path.read_text(encoding="utf-8"))
    hierarchy_manifest["frozen_manifest_sha256"] = _sha256(frozen_manifest_path)
    _write_json(hierarchy_manifest_path, hierarchy_manifest)

    combined = tmp_path / "combined"
    combined.mkdir()
    for source_root in (frozen, hierarchy):
        for child in source_root.iterdir():
            child.rename(combined / child.name)

    result = load_community_reports(report_path, combined)

    assert all(report.status == "grounded" for report in result.reports)


@pytest.mark.parametrize(
    ("field", "payload"),
    [
        (
            "duplicate_evidence_ref",
            {
                "target_id": "community-1",
                "title": "Duplicate evidence",
                "claims": [
                    {
                        "text": "Duplicate selectors.",
                        "evidence_refs": ["chunk-a", "chunk-a"],
                        "quoted_span": "host receptor",
                    }
                ],
            },
        ),
        (
            "duplicate_claim",
            {
                "target_id": "community-1",
                "title": "Duplicate claim",
                "claims": [
                    {
                        "text": "Repeated claim.",
                        "evidence_refs": ["chunk-a"],
                        "quoted_span": "host receptor",
                    },
                    {
                        "text": "Repeated claim.",
                        "evidence_refs": ["chunk-a"],
                        "quoted_span": "host receptor",
                    },
                ],
            },
        ),
    ],
)
def test_duplicate_claims_and_evidence_selections_are_rejected(
    tmp_path: Path,
    field: str,
    payload: DuplicatePayload,
) -> None:
    report_path, frozen, hierarchy = _inputs(tmp_path)
    _write_reports(
        report_path,
        [
            _report(**payload),
        ],
    )

    with pytest.raises(CommunityReportError, match="line 1") as error:
        load_community_reports(report_path, frozen, hierarchy)

    assert "Duplicate" not in str(error.value)


def test_row_text_hash_mismatch_abstains_even_when_file_hashes_are_rebound(
    tmp_path: Path,
) -> None:
    report_path, frozen, hierarchy = _inputs(tmp_path)
    chunks = pq.read_table(frozen / "chunks.parquet").to_pylist()
    chunks[0]["text_sha256"] = "0" * 64
    _write_parquet(frozen / "chunks.parquet", chunks)
    frozen_manifest_path = hierarchy / "frozen-manifest.json"
    frozen_manifest = json.loads(frozen_manifest_path.read_text(encoding="utf-8"))
    frozen_manifest["files"]["chunks.parquet"]["sha256"] = _sha256(frozen / "chunks.parquet")
    _write_json(frozen_manifest_path, frozen_manifest)
    hierarchy_manifest_path = hierarchy / "manifest.json"
    hierarchy_manifest = json.loads(hierarchy_manifest_path.read_text(encoding="utf-8"))
    hierarchy_manifest["frozen_manifest_sha256"] = _sha256(frozen_manifest_path)
    _write_json(hierarchy_manifest_path, hierarchy_manifest)
    _write_reports(
        report_path,
        [
            _report(
                target_id="community-1",
                title="Hash mismatch probe",
                claims=[
                    {
                        "text": "This claim depends on the corrupted row.",
                        "evidence_refs": ["chunk-a"],
                        "quoted_span": "host receptor",
                    }
                ],
            )
        ],
    )

    report = load_community_reports(report_path, frozen, hierarchy).reports[0]

    assert report.status == "abstained"
    assert report.abstain is True
    assert report.claims == ()


@pytest.mark.parametrize(
    ("directory", "name"),
    [
        ("frozen", "chunks.parquet"),
        ("frozen", "evidence_refs.parquet"),
        ("hierarchy", "frozen-manifest.json"),
        ("hierarchy", "community_membership.parquet"),
        ("hierarchy", "hierarchy_nodes.parquet"),
    ],
)
def test_hash_tampering_is_rejected_without_leaking_content(
    tmp_path: Path,
    directory: str,
    name: str,
) -> None:
    report_path, frozen, hierarchy = _inputs(tmp_path)
    target = (frozen if directory == "frozen" else hierarchy) / name
    with target.open("ab") as stream:
        stream.write(b"\n")

    with pytest.raises(CommunityReportError) as error:
        load_community_reports(report_path, frozen, hierarchy)

    message = str(error.value)
    assert "hash" in message
    assert "Alpha phage" not in message


def test_frozen_and_hierarchy_identity_mismatch_is_rejected(tmp_path: Path) -> None:
    _, frozen, hierarchy = _inputs(tmp_path)
    frozen_payload = json.loads((hierarchy / "frozen-manifest.json").read_text(encoding="utf-8"))
    frozen_payload["graph_version"] = "graph-stale"
    _write_json(hierarchy / "frozen-manifest.json", frozen_payload)
    manifest = json.loads((hierarchy / "manifest.json").read_text(encoding="utf-8"))
    manifest["frozen_manifest_sha256"] = _sha256(hierarchy / "frozen-manifest.json")
    _write_json(hierarchy / "manifest.json", manifest)

    with pytest.raises(CommunityReportError, match="version"):
        load_community_reports(tmp_path / "community-reports.jsonl", frozen, hierarchy)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("graph_version", "graph-stale"),
        ("hierarchy_version", "hierarchy-stale"),
        ("summary_version", "summary-stale"),
    ],
)
def test_every_report_must_share_valid_artifact_versions(
    tmp_path: Path,
    field: str,
    value: str,
) -> None:
    report_path, frozen, hierarchy = _inputs(tmp_path)
    valid = json.loads(report_path.read_text(encoding="utf-8"))
    invalid = _report(
        target_id="component-1",
        title="Version drift",
        claims=[],
    )
    invalid[field] = value
    _write_reports(report_path, [valid, invalid])

    with pytest.raises(CommunityReportError, match="version"):
        load_community_reports(report_path, frozen, hierarchy)


def test_missing_hierarchy_target_is_rejected(tmp_path: Path) -> None:
    report_path, frozen, hierarchy = _inputs(tmp_path)
    _write_reports(
        report_path,
        [_report(target_id="missing-target", title="Missing target", claims=[])],
    )

    with pytest.raises(CommunityReportError, match="target"):
        load_community_reports(report_path, frozen, hierarchy)


@pytest.mark.parametrize(
    "line",
    [
        "{",
        '{"summary_version":"summary-v1","summary_version":"summary-v1"}',
        '{"summary_version":"summary-v1","graph_version":"graph-v1",'
        '"hierarchy_version":"hierarchy-v1","target_id":"community-1",'
        '"title":"SECRET PAYLOAD","claims":[],"unexpected":true}',
    ],
)
def test_malformed_jsonl_is_strict_and_safe(tmp_path: Path, line: str) -> None:
    _, frozen, hierarchy = _inputs(tmp_path)
    report_path = tmp_path / "malformed.jsonl"
    report_path.write_text(line + "\n", encoding="utf-8")

    with pytest.raises(CommunityReportError, match="line 1") as error:
        load_community_reports(report_path, frozen, hierarchy)

    assert "SECRET PAYLOAD" not in str(error.value)


def test_duplicate_report_targets_are_rejected(tmp_path: Path) -> None:
    report_path, frozen, hierarchy = _inputs(tmp_path)
    report = _report(
        target_id="community-1",
        title="Duplicate",
        claims=[],
    )
    _write_reports(report_path, [report, report])

    with pytest.raises(CommunityReportError, match="unique"):
        load_community_reports(report_path, frozen, hierarchy)
