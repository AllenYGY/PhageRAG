"""Fail-closed validation for deployable LightRAG graph releases."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal, cast

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from lightrag_graph_platform.io import loads_json_strict

Sha256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
EvidenceKind = Literal["full_verification", "incremental_replay", "rollback_drill"]

REQUIRED_EVIDENCE: tuple[EvidenceKind, ...] = (
    "full_verification",
    "incremental_replay",
    "rollback_drill",
)
DEFAULT_MAX_EVIDENCE_AGE = timedelta(hours=24)


class ArtifactBinding(BaseModel):
    """A component version together with its configuration and artifact hashes."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    version: str = Field(min_length=1)
    configuration: dict[str, Any]
    config_sha256: Sha256
    artifacts: dict[str, Sha256] = Field(min_length=1)

    @field_validator("version")
    @classmethod
    def require_version(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("component version cannot be blank")
        return value

    @field_validator("artifacts")
    @classmethod
    def require_artifact_names(cls, value: dict[str, str]) -> dict[str, str]:
        if any(not name.strip() for name in value):
            raise ValueError("artifact names cannot be blank")
        return value


class GraphBinding(ArtifactBinding):
    snapshot_version: str = Field(min_length=1)


class HierarchyBinding(ArtifactBinding):
    graph_version: str = Field(min_length=1)
    snapshot_version: str = Field(min_length=1)


class SummaryBinding(ArtifactBinding):
    graph_version: str = Field(min_length=1)
    hierarchy_version: str = Field(min_length=1)


class RetrieverBinding(ArtifactBinding):
    graph_version: str = Field(min_length=1)
    snapshot_version: str = Field(min_length=1)
    hierarchy_version: str = Field(min_length=1)
    summary_version: str = Field(min_length=1)


class EvidenceBinding(BaseModel):
    """A passed verification report tied to one release version."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    version: str = Field(min_length=1)
    status: Literal["passed", "failed", "pending"]
    completed_at: datetime
    report_sha256: Sha256

    @field_validator("version")
    @classmethod
    def require_version(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("evidence version cannot be blank")
        return value

    @field_validator("status", mode="before")
    @classmethod
    def normalize_status(cls, value: object) -> object:
        return value.lower() if isinstance(value, str) else value

    @field_validator("completed_at")
    @classmethod
    def require_aware_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("evidence timestamps must include a timezone")
        return value.astimezone(UTC)


class ReleaseManifest(BaseModel):
    """Strict release identity and provenance contract."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal[1] = 1
    dataset_id: str = Field(min_length=1)
    release_version: str = Field(min_length=1)
    graph: GraphBinding
    snapshot: ArtifactBinding
    hierarchy: HierarchyBinding
    summary: SummaryBinding
    retrievers: dict[str, RetrieverBinding] = Field(min_length=1)
    evidence: dict[str, EvidenceBinding] = Field(default_factory=dict)

    @field_validator("dataset_id", "release_version")
    @classmethod
    def require_identifier(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("release identifiers cannot be blank")
        return value

    @field_validator("retrievers")
    @classmethod
    def require_retriever_names(
        cls, value: dict[str, RetrieverBinding]
    ) -> dict[str, RetrieverBinding]:
        if not value:
            raise ValueError("at least one retriever configuration is required")
        if any(not name.strip() for name in value):
            raise ValueError("retriever names cannot be blank")
        return value


class ReleaseGateResult(BaseModel):
    """Deterministic release decision with machine-readable blockers."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    status: Literal["PASSED", "BLOCKED"]
    release_version: str | None = None
    manifest_sha256: str | None = None
    blocking_reasons: tuple[str, ...] = ()

    @property
    def release_ready(self) -> bool:
        return self.status == "PASSED"


ManifestInput = ReleaseManifest | Mapping[str, object] | str | bytes
ScaleValidationInput = Mapping[str, object] | str | bytes


def evaluate_release_manifest(
    manifest: ManifestInput,
    *,
    as_of: datetime | None = None,
    max_evidence_age: timedelta = DEFAULT_MAX_EVIDENCE_AGE,
    scale_validation: ScaleValidationInput | None = None,
    require_raw_scale_evidence: bool = False,
    reject_prevalidated_scale: bool = False,
) -> ReleaseGateResult:
    """Return a fail-closed release decision for JSON text or a mapping."""

    checked_at = _checked_at(as_of)
    if max_evidence_age < timedelta(0):
        raise ValueError("max_evidence_age cannot be negative")

    try:
        raw = _manifest_payload(manifest)
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError, ValueError):
        reason = "invalid_json" if isinstance(manifest, str | bytes) else "invalid_manifest"
        return _blocked((reason,))

    manifest_sha256 = _optional_digest(raw)
    if scale_validation is not None:
        if not isinstance(raw, Mapping):
            return _blocked(("invalid_manifest",), manifest_sha256=manifest_sha256)
        try:
            merged, scale_reasons = _merge_scale_validation(raw, scale_validation)
        except (json.JSONDecodeError, TypeError, UnicodeDecodeError, ValueError):
            return _blocked(
                ("invalid_scale_validation",),
                manifest_sha256=manifest_sha256,
            )
        if scale_reasons:
            return _blocked(
                tuple(scale_reasons),
                manifest_sha256=manifest_sha256,
            )
        raw = merged
    try:
        parsed = ReleaseManifest.model_validate(raw)
    except ValidationError as error:
        return _blocked(
            _validation_reasons(error),
            manifest_sha256=manifest_sha256,
        )

    reasons: set[str] = set()
    if reject_prevalidated_scale:
        reasons.add("scale_validation_requires_raw_reports")
    elif require_raw_scale_evidence and scale_validation is not None:
        reasons.add("scale_validation_requires_raw_reports")
    elif require_raw_scale_evidence:
        reasons.add("missing_scale_validation")
    _check_component_versions(parsed, reasons)
    _check_configuration_hashes(parsed, reasons)
    _check_evidence(
        parsed,
        checked_at,
        max_evidence_age,
        reasons,
    )
    if reasons:
        return _blocked(
            tuple(reasons),
            release_version=parsed.release_version,
            manifest_sha256=manifest_sha256,
        )
    return ReleaseGateResult(
        status="PASSED",
        release_version=parsed.release_version,
        manifest_sha256=manifest_sha256,
        blocking_reasons=(),
    )


def validate_release_manifest(
    manifest: ManifestInput,
    *,
    as_of: datetime | None = None,
    max_evidence_age: timedelta = DEFAULT_MAX_EVIDENCE_AGE,
) -> ReleaseGateResult:
    """Alias for callers that prefer validation-oriented naming."""

    return evaluate_release_manifest(
        manifest,
        as_of=as_of,
        max_evidence_age=max_evidence_age,
    )


def _manifest_payload(manifest: ManifestInput) -> object:
    if isinstance(manifest, ReleaseManifest):
        return manifest.model_dump(mode="json")
    if isinstance(manifest, str | bytes):
        value = manifest.decode("utf-8") if isinstance(manifest, bytes) else manifest
        return cast(object, loads_json_strict(value))
    if isinstance(manifest, Mapping):
        return dict(manifest)
    raise TypeError("release manifest must be JSON text or a mapping")


def _merge_scale_validation(
    manifest: Mapping[str, object],
    scale_validation: ScaleValidationInput,
) -> tuple[dict[str, object], set[str]]:
    if isinstance(scale_validation, str | bytes):
        value = (
            scale_validation.decode("utf-8")
            if isinstance(scale_validation, bytes)
            else scale_validation
        )
        decoded = loads_json_strict(value)
    else:
        decoded = dict(scale_validation)
    if not isinstance(decoded, dict):
        raise TypeError("scale validation must be a JSON object")

    reasons: set[str] = set()
    if decoded.get("schema_version") != 1:
        reasons.add("scale_validation_schema_mismatch")
    status = decoded.get("status")
    if not isinstance(status, str) or status.upper() != "PASSED":
        reasons.add("scale_validation_not_passed")
        blocked_reasons = decoded.get("blocking_reasons")
        if isinstance(blocked_reasons, list):
            for reason in blocked_reasons:
                if isinstance(reason, str) and reason:
                    reasons.add(f"scale_validation:{reason}")
        return dict(manifest), reasons

    graph_binding = manifest.get("graph")
    snapshot_binding = manifest.get("snapshot")
    expected_bindings = (
        ("dataset", manifest.get("dataset_id")),
        ("release_version", manifest.get("release_version")),
        (
            "graph_version",
            graph_binding.get("version") if isinstance(graph_binding, Mapping) else None,
        ),
        (
            "snapshot_version",
            snapshot_binding.get("version")
            if isinstance(snapshot_binding, Mapping)
            else None,
        ),
    )
    for label, expected in expected_bindings:
        field = "dataset_id" if label == "dataset" else label
        if decoded.get(field) != expected:
            reasons.add(f"scale_validation_{label}_mismatch")
    if decoded.get("full_verification_live") is not True:
        reasons.add("scale_validation_full_verification_not_live")
    if decoded.get("evidence_mode") != "mixed":
        reasons.add("scale_validation_evidence_mode_mismatch")
    synthetic_reports = decoded.get("synthetic_reports")
    if (
        not isinstance(synthetic_reports, list)
        or "incremental_replay" not in synthetic_reports
    ):
        reasons.add("scale_validation_synthetic_reports_missing:incremental_replay")
    if decoded.get("blocking_reasons") != []:
        reasons.add("scale_validation_blocking_reasons_present")

    raw_evidence = decoded.get("release_evidence")
    if not isinstance(raw_evidence, Mapping):
        reasons.add("scale_validation_missing_release_evidence")
        return dict(manifest), reasons

    manifest_evidence_raw = manifest.get("evidence")
    if manifest_evidence_raw is None:
        manifest_evidence: dict[str, object] = {}
    elif isinstance(manifest_evidence_raw, Mapping):
        manifest_evidence = dict(manifest_evidence_raw)
    else:
        reasons.add("scale_validation_manifest_evidence_invalid")
        return dict(manifest), reasons

    for kind in REQUIRED_EVIDENCE:
        raw_binding = raw_evidence.get(kind)
        if raw_binding is None:
            reasons.add(f"scale_validation_missing_evidence:{kind}")
            continue
        try:
            binding = EvidenceBinding.model_validate(raw_binding)
        except ValidationError:
            reasons.add(f"scale_validation_malformed_evidence:{kind}")
            continue
        normalized = binding.model_dump(mode="json")
        if kind in manifest_evidence:
            try:
                declared = EvidenceBinding.model_validate(manifest_evidence[kind])
            except ValidationError:
                continue
            if declared != binding:
                reasons.add(f"evidence_scale_mismatch:{kind}")
            continue
        manifest_evidence[kind] = normalized

    merged = dict(manifest)
    merged["evidence"] = manifest_evidence
    return merged, reasons


def _checked_at(as_of: datetime | None) -> datetime:
    checked_at = as_of or datetime.now(UTC)
    if checked_at.tzinfo is None or checked_at.utcoffset() is None:
        raise ValueError("as_of must include a timezone")
    return checked_at.astimezone(UTC)


def _check_component_versions(manifest: ReleaseManifest, reasons: set[str]) -> None:
    expected_dependencies = (
        ("graph.snapshot_version", manifest.graph.snapshot_version, manifest.snapshot.version),
        (
            "hierarchy.graph_version",
            manifest.hierarchy.graph_version,
            manifest.graph.version,
        ),
        (
            "hierarchy.snapshot_version",
            manifest.hierarchy.snapshot_version,
            manifest.snapshot.version,
        ),
        ("summary.graph_version", manifest.summary.graph_version, manifest.graph.version),
        (
            "summary.hierarchy_version",
            manifest.summary.hierarchy_version,
            manifest.hierarchy.version,
        ),
    )
    for label, actual, expected in expected_dependencies:
        if actual != expected:
            reasons.add(f"cross_version:{label}")

    for name, retriever in manifest.retrievers.items():
        for dependency, actual in (
            ("graph_version", retriever.graph_version),
            ("snapshot_version", retriever.snapshot_version),
            ("hierarchy_version", retriever.hierarchy_version),
            ("summary_version", retriever.summary_version),
        ):
            expected = {
                "graph_version": manifest.graph.version,
                "snapshot_version": manifest.snapshot.version,
                "hierarchy_version": manifest.hierarchy.version,
                "summary_version": manifest.summary.version,
            }[dependency]
            if actual != expected:
                reasons.add(f"cross_version:retrievers.{name}.{dependency}")


def _check_configuration_hashes(manifest: ReleaseManifest, reasons: set[str]) -> None:
    bindings: tuple[tuple[str, ArtifactBinding], ...] = (
        ("graph", manifest.graph),
        ("snapshot", manifest.snapshot),
        ("hierarchy", manifest.hierarchy),
        ("summary", manifest.summary),
        *(("retrievers." + name, binding) for name, binding in manifest.retrievers.items()),
    )
    for label, binding in bindings:
        try:
            actual = _digest(binding.configuration)
        except (TypeError, ValueError):
            reasons.add(f"configuration_not_json:{label}")
            continue
        if actual != binding.config_sha256:
            reasons.add(f"config_hash_mismatch:{label}")


def _check_evidence(
    manifest: ReleaseManifest,
    as_of: datetime,
    max_evidence_age: timedelta,
    reasons: set[str],
) -> None:
    for kind in REQUIRED_EVIDENCE:
        evidence = manifest.evidence.get(kind)
        if evidence is None:
            reasons.add(f"missing_evidence:{kind}")
            continue
        if evidence.version != manifest.release_version:
            reasons.add(f"evidence_version_mismatch:{kind}")
        if evidence.status != "passed":
            reasons.add(f"evidence_not_passed:{kind}")
        completed_at = evidence.completed_at.astimezone(UTC)
        if completed_at > as_of:
            reasons.add(f"evidence_from_future:{kind}")
        elif as_of - completed_at > max_evidence_age:
            reasons.add(f"stale_evidence:{kind}")


def _validation_reasons(error: ValidationError) -> tuple[str, ...]:
    reasons: set[str] = set()
    for detail in error.errors(include_input=False, include_url=False):
        location = _format_location(detail["loc"])
        error_type = str(detail["type"])
        if error_type == "string_pattern_mismatch" and (
            "sha256" in location or ".artifacts." in location
        ):
            reasons.add(f"malformed_hash:{location}")
        else:
            reasons.add(f"malformed_manifest:{location}:{error_type}")
    return tuple(sorted(reasons))


def _format_location(location: tuple[str | int, ...]) -> str:
    return ".".join(str(part) for part in location) or "manifest"


def _optional_digest(value: object) -> str | None:
    try:
        return _digest(value)
    except (TypeError, ValueError):
        return None


def _digest(value: object) -> str:
    encoded = json.dumps(
        value,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _blocked(
    reasons: tuple[str, ...],
    *,
    release_version: str | None = None,
    manifest_sha256: str | None = None,
) -> ReleaseGateResult:
    return ReleaseGateResult(
        status="BLOCKED",
        release_version=release_version,
        manifest_sha256=manifest_sha256,
        blocking_reasons=tuple(sorted(set(reasons))),
    )
