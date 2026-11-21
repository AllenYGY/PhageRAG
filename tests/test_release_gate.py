from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from lightrag_graph_platform.cli import main
from lightrag_graph_platform.release_gate import (
    ReleaseManifest,
    evaluate_release_manifest,
)

NOW = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)


def _sha256(value: object) -> str:
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _valid_payload() -> dict[str, Any]:
    graph_config = {"algorithm": "canonical-graph-v1"}
    snapshot_config = {"exporter_version": "2", "shards": ["00", "01"]}
    hierarchy_config = {"algorithm": "igraph-recursive-leiden-v1", "seed": 23}
    summary_config = {"model": "summary-v1", "prompt_version": "3"}
    retriever_config = {"rrf_k": 60, "mode": "hybrid"}
    evidence_time = NOW - timedelta(hours=2)
    return {
        "schema_version": 1,
        "dataset_id": "dataset",
        "release_version": "release-2026-11-20",
        "graph": {
            "version": "g-002",
            "snapshot_version": "s-002",
            "configuration": graph_config,
            "config_sha256": _sha256(graph_config),
            "artifacts": {
                "entities.csv": "a" * 64,
                "relationships.csv": "b" * 64,
            },
        },
        "snapshot": {
            "version": "s-002",
            "configuration": snapshot_config,
            "config_sha256": _sha256(snapshot_config),
            "artifacts": {"manifest.json": "c" * 64},
        },
        "hierarchy": {
            "version": "h-002",
            "graph_version": "g-002",
            "snapshot_version": "s-002",
            "configuration": hierarchy_config,
            "config_sha256": _sha256(hierarchy_config),
            "artifacts": {
                "hierarchy_nodes.parquet": "d" * 64,
                "community_membership.parquet": "e" * 64,
            },
        },
        "summary": {
            "version": "sum-002",
            "graph_version": "g-002",
            "hierarchy_version": "h-002",
            "configuration": summary_config,
            "config_sha256": _sha256(summary_config),
            "artifacts": {"summaries.json": "f" * 64},
        },
        "retrievers": {
            "default": {
                "version": "r-002",
                "graph_version": "g-002",
                "snapshot_version": "s-002",
                "hierarchy_version": "h-002",
                "summary_version": "sum-002",
                "configuration": retriever_config,
                "config_sha256": _sha256(retriever_config),
                "artifacts": {"retriever.json": "1" * 64},
            }
        },
        "evidence": {
            "full_verification": {
                "version": "release-2026-11-20",
                "status": "passed",
                "completed_at": evidence_time.isoformat(),
                "report_sha256": "2" * 64,
            },
            "incremental_replay": {
                "version": "release-2026-11-20",
                "status": "passed",
                "completed_at": (evidence_time + timedelta(minutes=20)).isoformat(),
                "report_sha256": "3" * 64,
            },
            "rollback_drill": {
                "version": "release-2026-11-20",
                "status": "passed",
                "completed_at": (evidence_time + timedelta(minutes=40)).isoformat(),
                "report_sha256": "4" * 64,
            },
        },
    }


def _passed_scale_validation(
    payload: dict[str, Any],
    evidence: object,
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "status": "PASSED",
        "dataset_id": payload["dataset_id"],
        "release_version": payload["release_version"],
        "graph_version": payload["graph"]["version"],
        "snapshot_version": payload["snapshot"]["version"],
        "evidence_mode": "mixed",
        "full_verification_live": True,
        "synthetic_reports": ["incremental_replay", "rollback_drill"],
        "release_evidence": evidence,
        "blocking_reasons": [],
    }


def _write_scale_reports(
    tmp_path: Path,
    payload: dict[str, Any],
) -> tuple[Path, Path, Path]:
    completed_at = (NOW - timedelta(hours=2)).isoformat()
    common = {
        "schema_version": 1,
        "dataset_id": payload["dataset_id"],
        "release_version": payload["release_version"],
        "status": "passed",
        "completed_at": completed_at,
    }
    reports = {
        "full": {
            **common,
            "report_type": "full_verification",
            "evidence_class": "live",
            "graph_version": payload["graph"]["version"],
            "snapshot_version": payload["snapshot"]["version"],
            "expected_entities": 1_638_436,
            "expected_edges": 3_103_803,
            "observed_entities": 1_638_436,
            "observed_edges": 3_103_803,
            "integrity": {
                "entity_key_differences": 0,
                "edge_key_differences": 0,
                "attribute_differences": 0,
                "source_differences": 0,
                "isolated_node_differences": 0,
                "chunk_backlink_unresolved": 0,
            },
            "stage_metrics": [
                {
                    "stage": stage,
                    "duration_ms": 1.0,
                    "peak_rss_bytes": 1_000_000,
                }
                for stage in ("import", "projection", "verification", "indexing")
            ],
            "shards": [
                {
                    "shard_id": shard_id,
                    "status": "passed",
                    "artifact_sha256": str(index) * 64,
                }
                for index, shard_id in enumerate(
                    ("00", "01", "02", "03", "04", "05", "06", "07"),
                    start=1,
                )
            ],
        },
        "replay": {
            **common,
            "report_type": "incremental_replay",
            "evidence_class": "synthetic",
            "source_shard_id": "shard-08",
            "baseline_graph_version": "g-001",
            "baseline_snapshot_version": "s-001",
            "target_graph_version": payload["graph"]["version"],
            "target_snapshot_version": payload["snapshot"]["version"],
            "run_count": 2,
            "first_final_state_sha256": "a" * 64,
            "second_final_state_sha256": "a" * 64,
            "clean_rebuild_final_state_sha256": "a" * 64,
            "change_scales": ["0.1", "1", "5"],
            "differences": {
                "key_differences": 0,
                "attribute_differences": 0,
                "source_differences": 0,
                "evidence_differences": 0,
            },
            "assertions": {
                "existing_entity_new_source_merged": True,
                "duplicate_edge_deduplicated": True,
                "inconsistent_attribute_rejected": True,
                "edge_retained_after_one_source_removed": True,
                "edge_deleted_after_last_source_removed": True,
                "edge_restored_after_source_readded": True,
                "interrupted_run_recovered": True,
                "same_batch_replay_added_zero_rows": True,
                "stale_summary_invalidated": True,
            },
            "semantic_projection": {
                "invalidated": True,
                "rebuilt": True,
                "graph_version": payload["graph"]["version"],
            },
        },
        "rollback": {
            **common,
            "report_type": "rollback_drill",
            "evidence_class": "synthetic",
            "rollback_from_graph_version": payload["graph"]["version"],
            "rollback_from_snapshot_version": payload["snapshot"]["version"],
            "rollback_to_graph_version": "g-001",
            "rollback_to_snapshot_version": "s-001",
            "restored_graph_version": "g-001",
            "restored_snapshot_version": "s-001",
            "assertions": {
                "query_readable": True,
                "semantic_projection_invalidated": True,
                "semantic_projection_rebuilt": True,
                "readiness_ok": True,
                "exact_id_ok": True,
                "approved_alias_ok": True,
                "hierarchy_zh_ok": True,
                "hierarchy_en_ok": True,
                "evidence_backlinks_ok": True,
                "previous_environment_retained": True,
            },
            "semantic_projection_graph_version": "g-001",
        },
    }
    paths: list[Path] = []
    for kind in ("full", "replay", "rollback"):
        path = tmp_path / f"{kind}.json"
        path.write_text(json.dumps(reports[kind], sort_keys=True), encoding="utf-8")
        paths.append(path)
    return paths[0], paths[1], paths[2]


def test_release_gate_passes_only_fully_bound_current_evidence() -> None:
    payload = _valid_payload()

    result = evaluate_release_manifest(
        json.dumps(payload),
        as_of=NOW,
        max_evidence_age=timedelta(hours=6),
    )

    assert result.status == "PASSED"
    assert result.blocking_reasons == ()
    assert result.release_ready is True
    assert result.manifest_sha256 == _sha256(payload)
    assert ReleaseManifest.model_validate(payload).release_version == "release-2026-11-20"


def test_missing_evidence_reports_every_required_blocker_in_sorted_order() -> None:
    payload = _valid_payload()
    del payload["evidence"]["incremental_replay"]
    del payload["evidence"]["rollback_drill"]

    result = evaluate_release_manifest(payload, as_of=NOW)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "missing_evidence:incremental_replay",
        "missing_evidence:rollback_drill",
    )


def test_cross_version_bindings_and_evidence_are_rejected() -> None:
    payload = _valid_payload()
    payload["hierarchy"]["graph_version"] = "g-stale"
    payload["evidence"]["incremental_replay"]["version"] = "release-old"

    result = evaluate_release_manifest(payload, as_of=NOW)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "cross_version:hierarchy.graph_version",
        "evidence_version_mismatch:incremental_replay",
    )


def test_failed_stale_and_future_evidence_are_rejected() -> None:
    payload = _valid_payload()
    payload["evidence"]["full_verification"]["status"] = "failed"
    payload["evidence"]["incremental_replay"]["completed_at"] = (
        NOW - timedelta(hours=25)
    ).isoformat()
    payload["evidence"]["rollback_drill"]["completed_at"] = (
        NOW + timedelta(minutes=1)
    ).isoformat()

    result = evaluate_release_manifest(payload, as_of=NOW)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "evidence_from_future:rollback_drill",
        "evidence_not_passed:full_verification",
        "stale_evidence:incremental_replay",
    )


def test_configuration_hash_tampering_is_rejected() -> None:
    payload = _valid_payload()
    payload["retrievers"]["default"]["configuration"]["rrf_k"] = 10

    result = evaluate_release_manifest(payload, as_of=NOW)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "config_hash_mismatch:retrievers.default",
    )


@pytest.mark.parametrize(
    ("field", "bad_hash"),
    [
        ("config_sha256", "A" * 64),
        ("config_sha256", "a" * 63),
        ("artifacts", "not-a-sha256"),
        ("report_sha256", "0" * 65),
    ],
)
def test_malformed_hashes_are_rejected_by_contract_and_gate(
    field: str,
    bad_hash: str,
) -> None:
    payload = _valid_payload()
    if field == "report_sha256":
        evidence = payload["evidence"]["full_verification"]
        evidence[field] = bad_hash
        expected_reason = "malformed_hash:evidence.full_verification.report_sha256"
    else:
        graph = payload["graph"]
        if field == "artifacts":
            graph["artifacts"]["entities.csv"] = bad_hash
            expected_reason = "malformed_hash:graph.artifacts.entities.csv"
        else:
            graph[field] = bad_hash
            expected_reason = "malformed_hash:graph.config_sha256"

    with pytest.raises(ValidationError):
        ReleaseManifest.model_validate(payload)

    result = evaluate_release_manifest(payload, as_of=NOW)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (expected_reason,)


def test_status_and_blocking_reasons_are_deterministic_for_equivalent_json() -> None:
    payload = _valid_payload()
    del payload["evidence"]["full_verification"]
    payload["hierarchy"]["snapshot_version"] = "s-old"
    first = evaluate_release_manifest(payload, as_of=NOW)
    reordered = json.loads(json.dumps(payload, sort_keys=True))

    second = evaluate_release_manifest(reordered, as_of=NOW)

    assert first == second
    assert first.status == "BLOCKED"
    assert first.blocking_reasons == (
        "cross_version:hierarchy.snapshot_version",
        "missing_evidence:full_verification",
    )
    assert first.manifest_sha256 == second.manifest_sha256


def test_scale_validation_can_supply_bound_release_evidence() -> None:
    payload = _valid_payload()
    evidence = payload["evidence"]
    scale_validation = _passed_scale_validation(payload, evidence)

    result = evaluate_release_manifest(
        payload,
        as_of=NOW,
        max_evidence_age=timedelta(hours=6),
        scale_validation=scale_validation,
    )

    assert result.status == "PASSED"
    assert result.blocking_reasons == ()


def test_scale_validation_cannot_override_existing_evidence_bindings() -> None:
    payload = _valid_payload()
    evidence = payload.pop("evidence")
    payload["evidence"] = {
        "full_verification": {
            **evidence["full_verification"],
            "report_sha256": "9" * 64,
        }
    }

    result = evaluate_release_manifest(
        payload,
        as_of=NOW,
        scale_validation=_passed_scale_validation(payload, evidence),
    )

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "evidence_scale_mismatch:full_verification",
    )


def test_blocked_scale_validation_blocks_release() -> None:
    payload = _valid_payload()

    result = evaluate_release_manifest(
        payload,
        as_of=NOW,
        scale_validation={
            "schema_version": 1,
            "status": "BLOCKED",
            "blocking_reasons": ["missing_shard:07"],
            "release_evidence": payload["evidence"],
        },
    )

    assert result.status == "BLOCKED"
    assert "scale_validation:missing_shard:07" in result.blocking_reasons


def test_passed_scale_validation_requires_live_full_verification() -> None:
    payload = _valid_payload()
    evidence = payload.pop("evidence")
    scale_validation = _passed_scale_validation(payload, evidence)
    scale_validation["full_verification_live"] = False

    result = evaluate_release_manifest(
        payload,
        as_of=NOW,
        scale_validation=scale_validation,
    )

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "scale_validation_full_verification_not_live",
    )


def test_passed_scale_validation_requires_mixed_synthetic_replay_evidence() -> None:
    payload = _valid_payload()
    evidence = payload.pop("evidence")
    scale_validation = _passed_scale_validation(payload, evidence)
    scale_validation["evidence_mode"] = "synthetic"
    scale_validation["synthetic_reports"] = []

    result = evaluate_release_manifest(
        payload,
        as_of=NOW,
        scale_validation=scale_validation,
    )

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "scale_validation_evidence_mode_mismatch",
        "scale_validation_synthetic_reports_missing:incremental_replay",
    )


def test_scale_validation_must_bind_the_manifest_dataset_and_release() -> None:
    payload = _valid_payload()
    evidence = payload.pop("evidence")
    scale_validation = _passed_scale_validation(payload, evidence)
    scale_validation["dataset_id"] = "other-dataset"
    scale_validation["release_version"] = "other-release"

    result = evaluate_release_manifest(
        payload,
        as_of=NOW,
        scale_validation=scale_validation,
    )

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "scale_validation_dataset_mismatch",
        "scale_validation_release_version_mismatch",
    )


def test_scale_validation_must_bind_the_manifest_graph_and_snapshot() -> None:
    payload = _valid_payload()
    evidence = payload.pop("evidence")
    scale_validation = _passed_scale_validation(payload, evidence)
    scale_validation["graph_version"] = "g-other"
    scale_validation["snapshot_version"] = "s-other"

    result = evaluate_release_manifest(
        payload,
        as_of=NOW,
        scale_validation=scale_validation,
    )

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "scale_validation_graph_version_mismatch",
        "scale_validation_snapshot_version_mismatch",
    )


def test_release_gate_cli_rejects_prevalidated_scale_file(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    payload = _valid_payload()
    evidence = payload["evidence"]
    manifest = tmp_path / "release.json"
    manifest.write_text(json.dumps(payload), encoding="utf-8")
    scale_validation = tmp_path / "scale-validation.json"
    scale_validation.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "status": "PASSED",
                "dataset_id": payload["dataset_id"],
                "release_version": payload["release_version"],
                "graph_version": payload["graph"]["version"],
                "snapshot_version": payload["snapshot"]["version"],
                "evidence_mode": "mixed",
                "full_verification_live": True,
                "synthetic_reports": [
                    "incremental_replay",
                    "rollback_drill",
                ],
                "release_evidence": evidence,
                "blocking_reasons": [],
            }
        ),
        encoding="utf-8",
    )
    output = tmp_path / "release-decision.json"

    exit_code = main(
        [
            "release-gate",
            "--manifest",
            str(manifest),
            "--scale-validation",
            str(scale_validation),
            "--as-of",
            NOW.isoformat(),
            "--max-evidence-age-hours",
            "6",
            "--output",
            str(output),
        ]
    )

    assert exit_code == 1
    printed = json.loads(capsys.readouterr().out)
    written = json.loads(output.read_text(encoding="utf-8"))
    assert printed == written
    assert written["status"] == "BLOCKED"
    assert written["release_ready"] is False
    assert written["blocking_reasons"] == ["scale_validation_requires_raw_reports"]


def test_release_gate_cli_revalidates_raw_scale_reports(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    payload = _valid_payload()
    payload.pop("evidence")
    manifest = tmp_path / "release.json"
    manifest.write_text(json.dumps(payload), encoding="utf-8")
    full, replay, rollback = _write_scale_reports(tmp_path, payload)
    output = tmp_path / "release-decision.json"

    args = [
        "release-gate",
        "--manifest",
        str(manifest),
        "--full-report",
        str(full),
        "--replay-report",
        str(replay),
        "--rollback-report",
        str(rollback),
        "--expected-entities",
        "1638436",
        "--expected-edges",
        "3103803",
        "--as-of",
        NOW.isoformat(),
        "--max-evidence-age-hours",
        "6",
        "--output",
        str(output),
    ]
    exit_code = main(args)

    assert exit_code == 0
    written = json.loads(output.read_text(encoding="utf-8"))
    assert written["status"] == "PASSED"
    assert written["scale_validation_source"] == "raw_reports"
    assert written["scale_validation"]["evidence_mode"] == "mixed"
    assert written["scale_validation"]["full_verification_live"] is True
    assert written["scale_validation"]["synthetic_reports"] == [
        "incremental_replay",
        "rollback_drill",
    ]
    assert set(written["scale_validation"]["release_evidence"]) == {
        "full_verification",
        "incremental_replay",
        "rollback_drill",
    }
    for evidence in written["scale_validation"]["release_evidence"].values():
        assert len(evidence["report_sha256"]) == 64
    assert len(written["scale_validation_sha256"]) == 64

    args[args.index("1638436")] = "1"
    exit_code = main(args)
    written = json.loads(output.read_text(encoding="utf-8"))
    assert exit_code == 1
    assert written["status"] == "BLOCKED"
    assert written["blocking_reasons"] == [
            "scale_validation:expected_count_conflict:entities",
        "scale_validation:observed_count_mismatch:entities",
        "scale_validation_not_passed",
    ]
    capsys.readouterr()


def test_release_manifest_model_and_mapping_inputs_have_equal_scale_results() -> None:
    payload = _valid_payload()
    evidence = payload.pop("evidence")
    manifest = ReleaseManifest.model_validate(payload)
    scale_validation = _passed_scale_validation(payload, evidence)

    result = evaluate_release_manifest(
        manifest,
        as_of=NOW,
        max_evidence_age=timedelta(hours=6),
        scale_validation=scale_validation,
    )

    assert result.status == "PASSED"
    assert result.blocking_reasons == ()


def test_release_manifest_json_rejects_duplicate_keys() -> None:
    payload = _valid_payload()
    encoded = json.dumps(payload, separators=(",", ":"))
    tampered = '{"release_version":"release-tampered",' + encoded[1:]

    result = evaluate_release_manifest(tampered, as_of=NOW)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == ("invalid_json",)


def test_scale_validation_json_rejects_duplicate_keys() -> None:
    payload = _valid_payload()
    evidence = payload.pop("evidence")
    scale_validation = _passed_scale_validation(payload, evidence)
    encoded = json.dumps(scale_validation, separators=(",", ":"))
    tampered = '{"status":"BLOCKED",' + encoded[1:]

    result = evaluate_release_manifest(
        payload,
        as_of=NOW,
        scale_validation=tampered,
    )

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == ("invalid_scale_validation",)


def test_release_gate_cli_writes_a_blocked_decision_for_invalid_json(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    manifest = tmp_path / "release.json"
    manifest.write_text("{", encoding="utf-8")
    output = tmp_path / "release-decision.json"

    exit_code = main(
        [
            "release-gate",
            "--manifest",
            str(manifest),
            "--as-of",
            NOW.isoformat(),
            "--output",
            str(output),
        ]
    )

    assert exit_code == 1
    written = json.loads(output.read_text(encoding="utf-8"))
    printed = json.loads(capsys.readouterr().out)
    assert written == printed
    assert written["status"] == "BLOCKED"
    assert written["blocking_reasons"] == ["invalid_json"]


def test_release_gate_cli_rejects_non_object_scale_validation_fail_closed(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    manifest = tmp_path / "release.json"
    manifest.write_text(json.dumps(_valid_payload()), encoding="utf-8")
    scale_validation = tmp_path / "scale-validation.json"
    scale_validation.write_text("[]", encoding="utf-8")
    output = tmp_path / "release-decision.json"

    exit_code = main(
        [
            "release-gate",
            "--manifest",
            str(manifest),
            "--scale-validation",
            str(scale_validation),
            "--as-of",
            NOW.isoformat(),
            "--output",
            str(output),
        ]
    )

    assert exit_code == 1
    written = json.loads(output.read_text(encoding="utf-8"))
    printed = json.loads(capsys.readouterr().out)
    assert written == printed
    assert written["status"] == "BLOCKED"
    assert written["blocking_reasons"] == ["scale_validation_requires_raw_reports"]
