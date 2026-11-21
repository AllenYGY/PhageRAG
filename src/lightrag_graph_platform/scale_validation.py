"""Fail-closed validation for full-scale, replay and rollback evidence."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from lightrag_graph_platform.io import loads_json_strict
from lightrag_graph_platform.release_gate import EvidenceBinding, EvidenceKind, Sha256

REQUIRED_SHARDS = ("00", "01", "02", "03", "04", "05", "06", "07")
REQUIRED_FULL_STAGES = ("import", "projection", "verification", "indexing")
REQUIRED_CHANGE_SCALES = ("0.1", "1", "5")
ReportEvidenceClass = Literal["live", "synthetic"]
ReportStatus = Literal["passed", "failed"]


class _ReportBase(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal[1] = 1
    dataset_id: str = Field(min_length=1)
    release_version: str = Field(min_length=1)
    evidence_class: ReportEvidenceClass
    status: ReportStatus
    completed_at: datetime

    @field_validator(
        "dataset_id",
        "release_version",
        "graph_version",
        "snapshot_version",
        "source_shard_id",
        "baseline_graph_version",
        "baseline_snapshot_version",
        "target_graph_version",
        "target_snapshot_version",
        "rollback_from_graph_version",
        "rollback_from_snapshot_version",
        "rollback_to_graph_version",
        "rollback_to_snapshot_version",
        "restored_graph_version",
        "restored_snapshot_version",
        "semantic_projection_graph_version",
        check_fields=False,
    )
    @classmethod
    def require_identifier(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("report identifiers cannot be blank")
        return normalized

    @field_validator("evidence_class", "status", mode="before")
    @classmethod
    def normalize_lowercase(cls, value: object) -> object:
        return value.lower() if isinstance(value, str) else value

    @field_validator("completed_at")
    @classmethod
    def require_aware_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("report timestamps must include a timezone")
        return value.astimezone(UTC)


class ShardVerification(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    shard_id: str = Field(min_length=1)
    status: ReportStatus
    artifact_sha256: Sha256

    @field_validator("shard_id")
    @classmethod
    def require_shard_identifier(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("shard identifiers cannot be blank")
        return value

    @field_validator("status", mode="before")
    @classmethod
    def normalize_status(cls, value: object) -> object:
        return value.lower() if isinstance(value, str) else value


class FullVerificationIntegrity(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    entity_key_differences: int = Field(ge=0)
    edge_key_differences: int = Field(ge=0)
    attribute_differences: int = Field(ge=0)
    source_differences: int = Field(ge=0)
    isolated_node_differences: int = Field(ge=0)
    chunk_backlink_unresolved: int = Field(ge=0)


class StageMetric(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    stage: Literal["import", "projection", "verification", "indexing"]
    duration_ms: float = Field(ge=0.0)
    peak_rss_bytes: int = Field(ge=0)


class FullVerificationReport(_ReportBase):
    report_type: Literal["full_verification"]
    graph_version: str = Field(min_length=1)
    snapshot_version: str = Field(min_length=1)
    expected_entities: int | None = Field(default=None, ge=0)
    observed_entities: int = Field(ge=0)
    expected_edges: int | None = Field(default=None, ge=0)
    observed_edges: int = Field(ge=0)
    integrity: FullVerificationIntegrity
    stage_metrics: tuple[StageMetric, ...]
    shards: tuple[ShardVerification, ...]


class ReplayAssertions(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    existing_entity_new_source_merged: bool
    duplicate_edge_deduplicated: bool
    inconsistent_attribute_rejected: bool
    edge_retained_after_one_source_removed: bool
    edge_deleted_after_last_source_removed: bool
    edge_restored_after_source_readded: bool
    interrupted_run_recovered: bool
    same_batch_replay_added_zero_rows: bool
    stale_summary_invalidated: bool


class ReplaySemanticProjection(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    invalidated: bool
    rebuilt: bool
    graph_version: str = Field(min_length=1)

    @field_validator("graph_version")
    @classmethod
    def require_graph_version(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("semantic projection identifiers cannot be blank")
        return normalized


class ReconciliationDifferences(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    key_differences: int = Field(ge=0)
    attribute_differences: int = Field(ge=0)
    source_differences: int = Field(ge=0)
    evidence_differences: int = Field(ge=0)


class IncrementalReplayReport(_ReportBase):
    report_type: Literal["incremental_replay"]
    source_shard_id: str = Field(min_length=1)
    baseline_graph_version: str = Field(min_length=1)
    baseline_snapshot_version: str = Field(min_length=1)
    target_graph_version: str = Field(min_length=1)
    target_snapshot_version: str = Field(min_length=1)
    run_count: int = Field(ge=1)
    first_final_state_sha256: Sha256
    second_final_state_sha256: Sha256
    clean_rebuild_final_state_sha256: Sha256
    change_scales: tuple[Literal["0.1", "1", "5"], ...]
    differences: ReconciliationDifferences
    assertions: ReplayAssertions
    semantic_projection: ReplaySemanticProjection


class RollbackAssertions(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    query_readable: bool
    semantic_projection_invalidated: bool
    semantic_projection_rebuilt: bool
    readiness_ok: bool
    exact_id_ok: bool
    approved_alias_ok: bool
    hierarchy_zh_ok: bool
    hierarchy_en_ok: bool
    evidence_backlinks_ok: bool
    previous_environment_retained: bool


class RollbackDrillReport(_ReportBase):
    report_type: Literal["rollback_drill"]
    rollback_from_graph_version: str = Field(min_length=1)
    rollback_from_snapshot_version: str = Field(min_length=1)
    rollback_to_graph_version: str = Field(min_length=1)
    rollback_to_snapshot_version: str = Field(min_length=1)
    restored_graph_version: str = Field(min_length=1)
    restored_snapshot_version: str = Field(min_length=1)
    assertions: RollbackAssertions
    semantic_projection_graph_version: str = Field(min_length=1)


class ScaleValidationResult(BaseModel):
    """Deterministic validation result and release-gate evidence fragment."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal[1] = 1
    status: Literal["PASSED", "BLOCKED"]
    dataset_id: str | None = None
    release_version: str | None = None
    graph_version: str | None = None
    snapshot_version: str | None = None
    evidence_mode: Literal["live", "synthetic", "mixed"] | None = None
    full_verification_live: bool = False
    synthetic_reports: tuple[EvidenceKind, ...] = ()
    release_evidence: dict[EvidenceKind, EvidenceBinding] = Field(default_factory=dict)
    blocking_reasons: tuple[str, ...] = ()


@dataclass(frozen=True)
class _LoadedReport:
    report: _ReportBase
    report_sha256: str


def validate_scale_reports(
    full_report: Path,
    replay_report: Path,
    rollback_report: Path,
    *,
    expected_entities: int | None = None,
    expected_edges: int | None = None,
) -> ScaleValidationResult:
    """Validate cross-bound 00-07, synthetic shard-08 and rollback reports."""

    if expected_entities is not None and expected_entities < 0:
        raise ValueError("expected_entities cannot be negative")
    if expected_edges is not None and expected_edges < 0:
        raise ValueError("expected_edges cannot be negative")

    reasons: set[str] = set()
    parsed: dict[EvidenceKind, _LoadedReport] = {}
    report_specs: tuple[
        tuple[EvidenceKind, str, Path, type[_ReportBase]],
        ...,
    ] = (
        ("full_verification", "full_verification", full_report, FullVerificationReport),
        ("incremental_replay", "incremental_replay", replay_report, IncrementalReplayReport),
        ("rollback_drill", "rollback_drill", rollback_report, RollbackDrillReport),
    )
    for evidence_kind, report_type, path, model in report_specs:
        loaded = _load_report(path, evidence_kind, report_type, model, reasons)
        if loaded is not None:
            parsed[evidence_kind] = loaded

    _validate_common_bindings(parsed, reasons)
    full = parsed.get("full_verification")
    replay = parsed.get("incremental_replay")
    rollback = parsed.get("rollback_drill")

    if full is not None and isinstance(full.report, FullVerificationReport):
        _validate_full_report(
            full.report,
            expected_entities=expected_entities,
            expected_edges=expected_edges,
            reasons=reasons,
        )
    if replay is not None and isinstance(replay.report, IncrementalReplayReport):
        _validate_replay_report(replay.report, reasons)
    if rollback is not None and isinstance(rollback.report, RollbackDrillReport):
        _validate_rollback_report(rollback.report, replay, reasons)

    if (
        full is not None
        and isinstance(full.report, FullVerificationReport)
        and replay is not None
        and isinstance(replay.report, IncrementalReplayReport)
    ):
        if replay.report.target_graph_version != full.report.graph_version:
            reasons.add("cross_version:replay.target_graph_version")
        if replay.report.target_snapshot_version != full.report.snapshot_version:
            reasons.add("cross_version:replay.target_snapshot_version")

    release_evidence = {
        kind: EvidenceBinding(
            version=loaded.report.release_version,
            status=loaded.report.status,
            completed_at=loaded.report.completed_at,
            report_sha256=loaded.report_sha256,
        )
        for kind, loaded in parsed.items()
    }
    evidence_classes = {loaded.report.evidence_class for loaded in parsed.values()}
    evidence_mode: Literal["live", "synthetic", "mixed"] | None
    if len(evidence_classes) == 1:
        evidence_mode = next(iter(evidence_classes))
    elif evidence_classes:
        evidence_mode = "mixed"
    else:
        evidence_mode = None
    synthetic_reports = tuple(
        kind
        for kind, loaded in parsed.items()
        if loaded.report.evidence_class == "synthetic"
    )
    first_report = next(iter(parsed.values()), None)
    full_verification_live = bool(
        full is not None
        and isinstance(full.report, FullVerificationReport)
        and full.report.evidence_class == "live"
    )

    return ScaleValidationResult(
        status="BLOCKED" if reasons else "PASSED",
        dataset_id=first_report.report.dataset_id if first_report is not None else None,
        release_version=(
            first_report.report.release_version if first_report is not None else None
        ),
        graph_version=(
            full.report.graph_version
            if full is not None and isinstance(full.report, FullVerificationReport)
            else None
        ),
        snapshot_version=(
            full.report.snapshot_version
            if full is not None and isinstance(full.report, FullVerificationReport)
            else None
        ),
        evidence_mode=evidence_mode,
        full_verification_live=full_verification_live,
        synthetic_reports=synthetic_reports,
        release_evidence=release_evidence,
        blocking_reasons=tuple(sorted(reasons)),
    )


def _load_report[ModelT: _ReportBase](
    path: Path,
    evidence_kind: EvidenceKind,
    expected_report_type: str,
    model: type[ModelT],
    reasons: set[str],
) -> _LoadedReport | None:
    try:
        raw = path.read_bytes()
    except OSError:
        reasons.add(f"unreadable_report:{evidence_kind}")
        return None
    try:
        payload = loads_json_strict(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        reasons.add(f"invalid_json:{evidence_kind}")
        return None
    if not isinstance(payload, dict):
        reasons.add(f"invalid_report:{evidence_kind}")
        return None
    if payload.get("report_type") != expected_report_type:
        reasons.add(f"report_type_mismatch:{evidence_kind}")
        return None
    try:
        report = model.model_validate(payload)
    except ValidationError as error:
        for detail in error.errors(include_input=False, include_url=False):
            location = ".".join(str(part) for part in detail["loc"]) or "report"
            reasons.add(f"malformed_report:{evidence_kind}:{location}")
        return None
    return _LoadedReport(
        report=report,
        report_sha256=hashlib.sha256(raw).hexdigest(),
    )


def _validate_common_bindings(
    parsed: dict[EvidenceKind, _LoadedReport],
    reasons: set[str],
) -> None:
    for field_name in ("dataset_id", "release_version"):
        values = {
            getattr(loaded.report, field_name) for loaded in parsed.values()
        }
        if len(values) > 1:
            reasons.add(f"report_binding_mismatch:{field_name}")


def _validate_full_report(
    report: FullVerificationReport,
    *,
    expected_entities: int | None,
    expected_edges: int | None,
    reasons: set[str],
) -> None:
    if report.status != "passed":
        reasons.add("status_not_passed:full_verification")
    if report.evidence_class != "live":
        reasons.add("full_verification_requires_live_evidence")

    shard_ids = [shard.shard_id for shard in report.shards]
    seen: set[str] = set()
    for shard_id in shard_ids:
        if shard_id in seen:
            reasons.add(f"duplicate_shard:{shard_id}")
        seen.add(shard_id)
    for shard_id in REQUIRED_SHARDS:
        if shard_id not in seen:
            reasons.add(f"missing_shard:{shard_id}")
    for shard_id in seen.difference(REQUIRED_SHARDS):
        reasons.add(f"unexpected_shard:{shard_id}")
    for shard in report.shards:
        if shard.status != "passed":
            reasons.add(f"shard_not_passed:{shard.shard_id}")

    stages = {metric.stage for metric in report.stage_metrics}
    for stage in REQUIRED_FULL_STAGES:
        if stage not in stages:
            reasons.add(f"missing_stage_metric:{stage}")
    for stage in stages.difference(REQUIRED_FULL_STAGES):
        reasons.add(f"unexpected_stage_metric:{stage}")
    if len(stages) != len(report.stage_metrics):
        reasons.add("duplicate_stage_metric")

    for field_name, difference in report.integrity.model_dump().items():
        if difference:
            reasons.add(f"integrity_difference:{field_name}")

    resolved_entities = _resolve_expected_count(
        "entities",
        report.expected_entities,
        expected_entities,
        report.observed_entities,
        reasons,
    )
    resolved_edges = _resolve_expected_count(
        "edges",
        report.expected_edges,
        expected_edges,
        report.observed_edges,
        reasons,
    )
    if resolved_entities is None:
        reasons.add("missing_expected_count:entities")
    if resolved_edges is None:
        reasons.add("missing_expected_count:edges")


def _resolve_expected_count(
    label: str,
    report_expected: int | None,
    supplied_expected: int | None,
    observed: int | None,
    reasons: set[str],
) -> int | None:
    if (
        report_expected is not None
        and supplied_expected is not None
        and report_expected != supplied_expected
    ):
        reasons.add(f"expected_count_conflict:{label}")
    expected = supplied_expected if supplied_expected is not None else report_expected
    if expected is None:
        return None
    if observed is None:
        reasons.add(f"missing_observed_count:{label}")
    elif observed != expected:
        reasons.add(f"observed_count_mismatch:{label}")
    return expected


def _validate_replay_report(
    report: IncrementalReplayReport,
    reasons: set[str],
) -> None:
    if report.status != "passed":
        reasons.add("status_not_passed:incremental_replay")
    if report.evidence_class != "synthetic":
        reasons.add("incremental_replay_requires_synthetic_evidence")
    if report.source_shard_id != "shard-08":
        reasons.add("replay_source_shard_mismatch")
    if report.baseline_graph_version == report.target_graph_version:
        reasons.add("replay_graph_version_not_advanced")
    if report.baseline_snapshot_version == report.target_snapshot_version:
        reasons.add("replay_snapshot_version_not_advanced")
    if report.run_count < 2:
        reasons.add("replay_run_count_too_low")
    if report.first_final_state_sha256 != report.second_final_state_sha256:
        reasons.add("replay_state_hash_mismatch")
    if report.clean_rebuild_final_state_sha256 != report.first_final_state_sha256:
        reasons.add("replay_clean_rebuild_hash_mismatch")

    scales = set(report.change_scales)
    for scale in REQUIRED_CHANGE_SCALES:
        if scale not in scales:
            reasons.add(f"missing_change_scale:incremental_replay:{scale}")
    for scale in scales.difference(REQUIRED_CHANGE_SCALES):
        reasons.add(f"unexpected_change_scale:incremental_replay:{scale}")
    if len(scales) != len(report.change_scales):
        reasons.add("duplicate_change_scale:incremental_replay")

    for field_name, difference in report.differences.model_dump().items():
        if difference:
            reasons.add(f"replay_difference:{field_name}")

    for field_name, passed in report.assertions.model_dump().items():
        if not passed:
            reasons.add(f"assertion_failed:incremental_replay:{field_name}")
    if not report.semantic_projection.invalidated:
        reasons.add("semantic_projection_not_invalidated:incremental_replay")
    if not report.semantic_projection.rebuilt:
        reasons.add("semantic_projection_not_rebuilt:incremental_replay")
    if report.semantic_projection.graph_version != report.target_graph_version:
        reasons.add("semantic_projection_version_mismatch:incremental_replay")


def _validate_rollback_report(
    report: RollbackDrillReport,
    replay: _LoadedReport | None,
    reasons: set[str],
) -> None:
    if report.status != "passed":
        reasons.add("status_not_passed:rollback_drill")
    if replay is not None and isinstance(replay.report, IncrementalReplayReport):
        if report.rollback_from_graph_version != replay.report.target_graph_version:
            reasons.add("rollback_from_version_mismatch:graph")
        if report.rollback_from_snapshot_version != replay.report.target_snapshot_version:
            reasons.add("rollback_from_version_mismatch:snapshot")
        if report.rollback_to_graph_version != replay.report.baseline_graph_version:
            reasons.add("rollback_target_version_mismatch:graph")
        if report.rollback_to_snapshot_version != replay.report.baseline_snapshot_version:
            reasons.add("rollback_target_version_mismatch:snapshot")
    if report.restored_graph_version != report.rollback_to_graph_version:
        reasons.add("rollback_restored_version_mismatch:graph")
    if report.restored_snapshot_version != report.rollback_to_snapshot_version:
        reasons.add("rollback_restored_version_mismatch:snapshot")

    for field_name, passed in report.assertions.model_dump().items():
        if field_name in {
            "semantic_projection_invalidated",
            "semantic_projection_rebuilt",
        }:
            continue
        if not passed:
            reasons.add(f"assertion_failed:rollback_drill:{field_name}")
    if not report.assertions.semantic_projection_invalidated:
        reasons.add("semantic_projection_not_invalidated:rollback_drill")
    if not report.assertions.semantic_projection_rebuilt:
        reasons.add("semantic_projection_not_rebuilt:rollback_drill")
    if report.semantic_projection_graph_version != report.restored_graph_version:
        reasons.add("semantic_projection_version_mismatch:rollback_drill")
