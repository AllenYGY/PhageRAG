from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from lightrag_graph_platform.cli import main
from lightrag_graph_platform.scale_validation import validate_scale_reports

NOW = datetime(2026, 11, 21, 4, 0, tzinfo=UTC)


def _report_payloads() -> dict[str, dict[str, Any]]:
    completed_at = (NOW - timedelta(minutes=15)).isoformat()
    common = {
        "schema_version": 1,
        "dataset_id": "dataset",
        "release_version": "release-1",
        "status": "passed",
        "completed_at": completed_at,
    }
    return {
        "full": {
            **common,
            "report_type": "full_verification",
            "evidence_class": "live",
            "graph_version": "g2",
            "snapshot_version": "s2",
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
            "baseline_graph_version": "g1",
            "baseline_snapshot_version": "s1",
            "target_graph_version": "g2",
            "target_snapshot_version": "s2",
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
                "graph_version": "g2",
            },
        },
        "rollback": {
            **common,
            "report_type": "rollback_drill",
            "evidence_class": "synthetic",
            "rollback_from_graph_version": "g2",
            "rollback_from_snapshot_version": "s2",
            "rollback_to_graph_version": "g1",
            "rollback_to_snapshot_version": "s1",
            "restored_graph_version": "g1",
            "restored_snapshot_version": "s1",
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
            "semantic_projection_graph_version": "g1",
        },
    }


def _write_reports(tmp_path: Path) -> tuple[Path, Path, Path]:
    payloads = _report_payloads()
    return _write_payloads(tmp_path, payloads)


def _write_payloads(
    tmp_path: Path,
    payloads: dict[str, dict[str, Any]],
) -> tuple[Path, Path, Path]:
    paths: list[Path] = []
    for kind in ("full", "replay", "rollback"):
        path = tmp_path / f"{kind}.json"
        path.write_text(json.dumps(payloads[kind], sort_keys=True), encoding="utf-8")
        paths.append(path)
    return paths[0], paths[1], paths[2]


def test_scale_validator_accepts_cross_bound_reports_and_marks_synthetic_evidence(
    tmp_path: Path,
) -> None:
    full, replay, rollback = _write_reports(tmp_path)

    result = validate_scale_reports(
        full,
        replay,
        rollback,
        expected_entities=1_638_436,
        expected_edges=3_103_803,
    )

    assert result.status == "PASSED"
    assert result.blocking_reasons == ()
    assert result.evidence_mode == "mixed"
    assert result.full_verification_live is True
    assert result.synthetic_reports == ("incremental_replay", "rollback_drill")
    assert result.graph_version == "g2"
    assert result.snapshot_version == "s2"
    assert set(result.release_evidence) == {
        "full_verification",
        "incremental_replay",
        "rollback_drill",
    }
    assert result.release_evidence["incremental_replay"].status == "passed"
    assert result.release_evidence["incremental_replay"].report_sha256


@pytest.mark.parametrize(
    ("report_kind", "field_path"),
    [
        ("full", ("graph_version",)),
        ("full", ("snapshot_version",)),
        ("full", ("shards", 0, "shard_id")),
        ("replay", ("source_shard_id",)),
        ("replay", ("baseline_graph_version",)),
        ("replay", ("baseline_snapshot_version",)),
        ("replay", ("target_graph_version",)),
        ("replay", ("target_snapshot_version",)),
        ("replay", ("semantic_projection", "graph_version")),
        ("rollback", ("rollback_from_graph_version",)),
        ("rollback", ("rollback_from_snapshot_version",)),
        ("rollback", ("rollback_to_graph_version",)),
        ("rollback", ("rollback_to_snapshot_version",)),
        ("rollback", ("restored_graph_version",)),
        ("rollback", ("restored_snapshot_version",)),
        ("rollback", ("semantic_projection_graph_version",)),
    ],
)
def test_scale_validator_rejects_whitespace_only_version_identifiers(
    tmp_path: Path,
    report_kind: str,
    field_path: tuple[str | int, ...],
) -> None:
    payloads = _report_payloads()
    target: Any = payloads[report_kind]
    for part in field_path[:-1]:
        target = target[part]
    target[field_path[-1]] = "   "
    full, replay, rollback = _write_payloads(tmp_path, payloads)

    result = validate_scale_reports(full, replay, rollback)

    report_type = {
        "full": "full_verification",
        "replay": "incremental_replay",
        "rollback": "rollback_drill",
    }[report_kind]
    location = ".".join(str(part) for part in field_path)
    assert result.status == "BLOCKED"
    assert f"malformed_report:{report_type}:{location}" in result.blocking_reasons


def test_full_verification_requires_exactly_all_eight_passed_shards(
    tmp_path: Path,
) -> None:
    payloads = _report_payloads()
    payloads["full"]["shards"] = payloads["full"]["shards"][:-1]
    payloads["full"]["shards"][0]["status"] = "failed"
    paths: list[Path] = []
    for kind, path_name in (
        ("full", "full"),
        ("replay", "replay"),
        ("rollback", "rollback"),
    ):
        path = tmp_path / f"{path_name}.json"
        path.write_text(json.dumps(payloads[kind], sort_keys=True), encoding="utf-8")
        paths.append(path)

    result = validate_scale_reports(*paths)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "missing_shard:07",
        "shard_not_passed:00",
    )


def test_supplied_full_counts_must_match_the_observed_counts(
    tmp_path: Path,
) -> None:
    full, replay, rollback = _write_reports(tmp_path)

    result = validate_scale_reports(
        full,
        replay,
        rollback,
        expected_entities=1_638_435,
        expected_edges=3_103_803,
    )

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "expected_count_conflict:entities",
        "observed_count_mismatch:entities",
    )


def test_full_verification_requires_zero_data_reconciliation_differences(
    tmp_path: Path,
) -> None:
    payloads = _report_payloads()
    payloads["full"]["integrity"]["entity_key_differences"] = 1
    payloads["full"]["integrity"]["chunk_backlink_unresolved"] = 2
    full, replay, rollback = _write_payloads(tmp_path, payloads)

    result = validate_scale_reports(full, replay, rollback)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "integrity_difference:chunk_backlink_unresolved",
        "integrity_difference:entity_key_differences",
    )


def test_replay_rejects_non_idempotent_and_missing_delete_restore_evidence(
    tmp_path: Path,
) -> None:
    payloads = _report_payloads()
    replay_payload = payloads["replay"]
    replay_payload["second_final_state_sha256"] = "b" * 64
    replay_payload["assertions"]["edge_deleted_after_last_source_removed"] = False
    replay_payload["assertions"]["edge_restored_after_source_readded"] = False
    replay_payload["semantic_projection"]["rebuilt"] = False
    paths: list[Path] = []
    for kind, path_name in (
        ("full", "full"),
        ("replay", "replay"),
        ("rollback", "rollback"),
    ):
        path = tmp_path / f"{path_name}.json"
        path.write_text(json.dumps(payloads[kind], sort_keys=True), encoding="utf-8")
        paths.append(path)

    result = validate_scale_reports(*paths)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "assertion_failed:incremental_replay:edge_deleted_after_last_source_removed",
        "assertion_failed:incremental_replay:edge_restored_after_source_readded",
        "replay_state_hash_mismatch",
        "semantic_projection_not_rebuilt:incremental_replay",
    )


def test_replay_requires_clean_rebuild_equality_and_all_change_scales(
    tmp_path: Path,
) -> None:
    payloads = _report_payloads()
    payloads["replay"]["clean_rebuild_final_state_sha256"] = "b" * 64
    payloads["replay"]["change_scales"] = ["1"]
    payloads["replay"]["differences"]["evidence_differences"] = 1
    payloads["replay"]["assertions"][
        "same_batch_replay_added_zero_rows"
    ] = False
    payloads["replay"]["assertions"]["stale_summary_invalidated"] = False
    full, replay, rollback = _write_payloads(tmp_path, payloads)

    result = validate_scale_reports(full, replay, rollback)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "assertion_failed:incremental_replay:same_batch_replay_added_zero_rows",
        "assertion_failed:incremental_replay:stale_summary_invalidated",
        "missing_change_scale:incremental_replay:0.1",
        "missing_change_scale:incremental_replay:5",
        "replay_clean_rebuild_hash_mismatch",
        "replay_difference:evidence_differences",
    )


def test_replay_and_rollback_versions_must_form_a_reversible_chain(
    tmp_path: Path,
) -> None:
    payloads = _report_payloads()
    payloads["replay"]["target_graph_version"] = "g-other"
    payloads["replay"]["semantic_projection"]["graph_version"] = "g-other"
    payloads["rollback"]["rollback_from_graph_version"] = "g-other"
    payloads["rollback"]["restored_graph_version"] = "g-other"
    paths: list[Path] = []
    for kind, path_name in (
        ("full", "full"),
        ("replay", "replay"),
        ("rollback", "rollback"),
    ):
        path = tmp_path / f"{path_name}.json"
        path.write_text(json.dumps(payloads[kind], sort_keys=True), encoding="utf-8")
        paths.append(path)

    result = validate_scale_reports(*paths)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "cross_version:replay.target_graph_version",
        "rollback_restored_version_mismatch:graph",
        "semantic_projection_version_mismatch:rollback_drill",
    )


def test_rollback_requires_readiness_identity_language_and_evidence_checks(
    tmp_path: Path,
) -> None:
    payloads = _report_payloads()
    payloads["rollback"]["assertions"]["approved_alias_ok"] = False
    payloads["rollback"]["assertions"]["evidence_backlinks_ok"] = False
    payloads["rollback"]["assertions"]["hierarchy_en_ok"] = False
    payloads["rollback"]["assertions"]["previous_environment_retained"] = False
    full, replay, rollback = _write_payloads(tmp_path, payloads)

    result = validate_scale_reports(full, replay, rollback)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "assertion_failed:rollback_drill:approved_alias_ok",
        "assertion_failed:rollback_drill:evidence_backlinks_ok",
        "assertion_failed:rollback_drill:hierarchy_en_ok",
        "assertion_failed:rollback_drill:previous_environment_retained",
    )


def test_replay_versions_must_advance_beyond_the_baseline(tmp_path: Path) -> None:
    payloads = _report_payloads()
    payloads["replay"]["baseline_graph_version"] = "g2"
    payloads["replay"]["baseline_snapshot_version"] = "s2"
    payloads["rollback"]["rollback_to_graph_version"] = "g2"
    payloads["rollback"]["rollback_to_snapshot_version"] = "s2"
    payloads["rollback"]["restored_graph_version"] = "g2"
    payloads["rollback"]["restored_snapshot_version"] = "s2"
    payloads["rollback"]["semantic_projection_graph_version"] = "g2"
    full, replay, rollback = _write_payloads(tmp_path, payloads)

    result = validate_scale_reports(full, replay, rollback)

    assert result.status == "BLOCKED"
    assert result.blocking_reasons == (
        "replay_graph_version_not_advanced",
        "replay_snapshot_version_not_advanced",
    )


def test_scale_cli_writes_the_release_evidence_fragment(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    full, replay, rollback = _write_reports(tmp_path)
    output = tmp_path / "scale-validation.json"

    exit_code = main(
        [
            "scale",
            "validate",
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
            "--output",
            str(output),
        ]
    )

    assert exit_code == 0
    printed = json.loads(capsys.readouterr().out)
    written = json.loads(output.read_text(encoding="utf-8"))
    assert printed == written
    assert written["status"] == "PASSED"
    assert written["evidence_mode"] == "mixed"
    assert written["full_verification_live"] is True
    assert written["synthetic_reports"] == [
        "incremental_replay",
        "rollback_drill",
    ]
