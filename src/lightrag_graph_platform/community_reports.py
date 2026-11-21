"""Strict ingestion for version-bound, source-grounded community reports."""

from __future__ import annotations

import hashlib
import json
import re
import stat
from collections import defaultdict
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from typing import Any, Literal, Self

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

from lightrag_graph_platform.io import sha256_file

_FROZEN_MANIFEST = "frozen-manifest.json"
_HIERARCHY_MANIFEST = "manifest.json"
_NODES = "hierarchy_nodes.parquet"
_MEMBERSHIP = "community_membership.parquet"
_CHUNKS = "chunks.parquet"
_EVIDENCE_REFS = "evidence_refs.parquet"
_REQUIRED_FROZEN = frozenset({_CHUNKS, _EVIDENCE_REFS})
_REQUIRED_HIERARCHY = frozenset({_NODES, _MEMBERSHIP})
_VERSION_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$"
_SHA256_PATTERN = r"^[0-9a-f]{64}$"
_USABLE_CHUNK_STATUSES = frozenset({"processed", "resolved"})
_MAX_MANIFEST_BYTES = 16 * 1024 * 1024
_MAX_REPORT_LINE_BYTES = 8 * 1024 * 1024
_MAX_REPORTS = 100_000
_MAX_CLAIMS = 10_000
_MAX_EVIDENCE_REFS = 256
_PARQUET_BATCH_SIZE = 8192


class CommunityReportError(ValueError):
    """A safe, actionable failure while loading a community report bundle."""


class _ArtifactEntry(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    rows: int = Field(ge=0)
    sha256: str = Field(pattern=_SHA256_PATTERN)


class _FrozenManifest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal[1]
    dataset_id: str = Field(min_length=1)
    graph_version: str = Field(pattern=_VERSION_PATTERN)
    shard_id: str = Field(min_length=1)
    snapshot_id: str = Field(min_length=1)
    files: dict[str, _ArtifactEntry]
    counts: dict[str, int] = Field(default_factory=dict)
    source_files: dict[str, str] = Field(default_factory=dict)
    source_manifest_sha256: str | None = Field(
        default=None,
        pattern=_SHA256_PATTERN,
    )

    @field_validator("source_files")
    @classmethod
    def validate_source_file_hashes(cls, value: dict[str, str]) -> dict[str, str]:
        _require_hash_mapping(value, "frozen source files")
        return value


class _HierarchyManifest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal[1]
    status: Literal["validated_offline"]
    dataset_id: str = Field(min_length=1)
    graph_version: str = Field(pattern=_VERSION_PATTERN)
    hierarchy_version: str = Field(pattern=_VERSION_PATTERN)
    shard_id: str | None = Field(default=None, min_length=1)
    snapshot_id: str | None = Field(default=None, min_length=1)
    frozen_manifest_sha256: str = Field(pattern=_SHA256_PATTERN)
    source_manifest_sha256: str | None = Field(
        default=None,
        pattern=_SHA256_PATTERN,
    )
    source_file_hashes: dict[str, str] = Field(default_factory=dict)
    canonical_source_counts: dict[str, int] = Field(default_factory=dict)
    code_sha256: dict[str, str] = Field(default_factory=dict)
    settings: dict[str, Any] = Field(default_factory=dict)
    artifacts: dict[str, str]

    @field_validator("source_file_hashes", "code_sha256")
    @classmethod
    def validate_hash_maps(cls, value: dict[str, str]) -> dict[str, str]:
        _require_hash_mapping(value, "hierarchy manifest hashes")
        return value


class EvidenceReferenceSelection(BaseModel):
    """A chunk identifier plus optional evidence-row binding fields."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    chunk_id: str = Field(min_length=1, max_length=512)
    document_id: str | None = Field(default=None, min_length=1, max_length=512)
    object_kind: Literal["entity", "relation"] | None = None
    object_key: str | None = Field(default=None, min_length=1, max_length=512)

    @field_validator("chunk_id", "document_id", "object_key")
    @classmethod
    def require_text(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("evidence reference fields cannot be blank")
        return value

    @model_validator(mode="after")
    def require_object_kind_for_key(self) -> Self:
        if self.object_key is not None and self.object_kind is None:
            raise ValueError("object_key requires object_kind")
        return self


class CommunityClaimDocument(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    text: str = Field(min_length=1, max_length=65_536)
    evidence_refs: tuple[EvidenceReferenceSelection, ...]
    quoted_span: str = Field(min_length=1, max_length=8192)

    @field_validator("text", "quoted_span")
    @classmethod
    def require_nonblank_claim_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("claim text and quoted span cannot be blank")
        return value

    @field_validator("evidence_refs", mode="before")
    @classmethod
    def normalize_evidence_refs(cls, value: Any) -> Any:
        if not isinstance(value, (list, tuple)):
            raise ValueError("evidence_refs must be a list")
        if not 1 <= len(value) <= _MAX_EVIDENCE_REFS:
            raise ValueError("evidence_refs count is outside the supported range")
        normalized: list[dict[str, Any]] = []
        for item in value:
            if isinstance(item, str):
                normalized.append({"chunk_id": item})
            elif isinstance(item, Mapping):
                normalized.append(dict(item))
            else:
                raise ValueError("each evidence_ref must be a chunk ID or selector object")
        return normalized

    @model_validator(mode="after")
    def reject_duplicate_evidence_refs(self) -> Self:
        keys = [
            (
                evidence_ref.chunk_id,
                evidence_ref.document_id,
                evidence_ref.object_kind,
                evidence_ref.object_key,
            )
            for evidence_ref in self.evidence_refs
        ]
        if len(keys) != len(set(keys)):
            raise ValueError("claim evidence refs must be unique")
        return self


class CommunityReportDocument(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    summary_version: str = Field(pattern=_VERSION_PATTERN)
    graph_version: str = Field(pattern=_VERSION_PATTERN)
    hierarchy_version: str = Field(pattern=_VERSION_PATTERN)
    target_id: str = Field(min_length=1, max_length=512)
    title: str = Field(min_length=1, max_length=4096)
    claims: tuple[CommunityClaimDocument, ...] = Field(max_length=_MAX_CLAIMS)

    @field_validator("target_id", "title")
    @classmethod
    def require_nonblank_report_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("report target and title cannot be blank")
        return value

    @model_validator(mode="after")
    def reject_duplicate_claims(self) -> Self:
        keys = [
            (
                claim.text,
                claim.quoted_span,
                tuple(
                    (
                        evidence_ref.chunk_id,
                        evidence_ref.document_id,
                        evidence_ref.object_kind,
                        evidence_ref.object_key,
                    )
                    for evidence_ref in claim.evidence_refs
                ),
            )
            for claim in self.claims
        ]
        if len(keys) != len(set(keys)):
            raise ValueError("report claims must be unique")
        return self


class GroundedEvidenceRef(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    chunk_id: str
    document_id: str
    object_kind: Literal["entity", "relation"]
    object_key: str
    mapping_source: Literal["authoritative", "graphml_fallback"]
    text_sha256: str = Field(pattern=_SHA256_PATTERN)


class GroundedClaim(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    text: str
    evidence_refs: tuple[GroundedEvidenceRef, ...]
    quoted_span: str


class GroundedCommunityReport(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    summary_version: str
    graph_version: str
    hierarchy_version: str
    target_id: str
    title: str
    status: Literal["grounded", "abstained"]
    abstain: bool
    abstain_reason: Literal["no_valid_support"] | None
    claims: tuple[GroundedClaim, ...]
    rejected_claim_count: int = Field(ge=0)

    @model_validator(mode="after")
    def validate_report_status(self) -> Self:
        if self.status == "grounded" and (self.abstain or not self.claims):
            raise ValueError("grounded reports require support")
        if self.status == "abstained" and (not self.abstain or self.claims):
            raise ValueError("abstained reports cannot expose claims")
        if self.status == "grounded" and self.abstain_reason is not None:
            raise ValueError("grounded reports cannot carry an abstain reason")
        if self.status == "abstained" and self.abstain_reason != "no_valid_support":
            raise ValueError("abstained reports require an explicit reason")
        return self


class CommunityReportBundle(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    summary_version: str
    graph_version: str
    hierarchy_version: str
    frozen_manifest_sha256: str = Field(pattern=_SHA256_PATTERN)
    hierarchy_manifest_sha256: str = Field(pattern=_SHA256_PATTERN)
    reports: tuple[GroundedCommunityReport, ...]
    available_target_ids: frozenset[str] = Field(exclude=True, repr=False)

    @property
    def abstained_reports(self) -> tuple[GroundedCommunityReport, ...]:
        return tuple(report for report in self.reports if report.abstain)


@dataclass(frozen=True)
class _ChunkRow:
    chunk_id: str
    document_id: str
    content: str
    status: str
    text_sha256: str


@dataclass(frozen=True)
class _EvidenceRow:
    object_kind: Literal["entity", "relation"]
    object_key: str
    chunk_id: str
    document_id: str
    mapping_source: Literal["authoritative", "graphml_fallback"]


@dataclass(frozen=True)
class _FileIdentity:
    device: int
    inode: int
    size: int
    modified_ns: int
    changed_ns: int


class CommunityReportPage(BaseModel):
    """A report lookup with explicit freshness and availability state."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal[1] = 1
    target_id: str
    status: Literal["grounded", "abstained", "missing", "stale"]
    graph_version: str
    hierarchy_version: str
    summary_version: str
    stale_analysis: bool
    detail: str = ""
    report: GroundedCommunityReport | None = None


class CommunityReportReader:
    """Cache a fully validated report bundle until any input file changes."""

    def __init__(
        self,
        reports_path: Path,
        frozen_dir: Path,
        hierarchy_dir: Path,
        *,
        frozen_manifest_path: Path | None = None,
    ) -> None:
        self.reports_path = reports_path
        self.frozen_dir = frozen_dir
        self.hierarchy_dir = hierarchy_dir
        self.frozen_manifest_path = frozen_manifest_path
        self._lock = Lock()
        self._cached_signature: tuple[tuple[Any, ...], ...] | None = None
        self._cached_bundle: CommunityReportBundle | None = None

    def load(self) -> CommunityReportBundle:
        with self._lock:
            signature = _report_input_signature(
                self.reports_path,
                self.frozen_dir,
                self.hierarchy_dir,
                self.frozen_manifest_path,
            )
            if (
                self._cached_signature == signature
                and self._cached_bundle is not None
            ):
                return self._cached_bundle
            self._cached_bundle = None
            bundle = load_community_reports(
                self.reports_path,
                self.frozen_dir,
                self.hierarchy_dir,
                frozen_manifest_path=self.frozen_manifest_path,
            )
            if (
                _report_input_signature(
                    self.reports_path,
                    self.frozen_dir,
                    self.hierarchy_dir,
                    self.frozen_manifest_path,
                )
                != signature
            ):
                raise CommunityReportError(
                    "community report inputs changed during validation"
                )
            self._cached_signature = signature
            self._cached_bundle = bundle
            return bundle


def community_report_page(
    bundle: CommunityReportBundle,
    target_id: str,
    current_graph_version: str,
    current_hierarchy_version: str | None = None,
) -> CommunityReportPage:
    """Select a target report and expose whether its revision still matches live."""

    if target_id not in bundle.available_target_ids:
        raise CommunityReportError("report target is absent from the frozen hierarchy")
    graph_stale = bundle.graph_version != current_graph_version
    hierarchy_stale = (
        current_hierarchy_version is not None
        and bundle.hierarchy_version != current_hierarchy_version
    )
    stale = graph_stale or hierarchy_stale
    report = next(
        (item for item in bundle.reports if item.target_id == target_id),
        None,
    )
    if report is None:
        status: Literal["grounded", "abstained", "missing", "stale"] = "missing"
    elif stale:
        status = "stale"
    elif report.abstain:
        status = "abstained"
    else:
        status = "grounded"
    if hierarchy_stale:
        detail = "report was built for a different hierarchy revision and is read-only"
    elif graph_stale:
        detail = "report was built for a different graph revision and is read-only"
    else:
        detail = ""
    return CommunityReportPage(
        target_id=target_id,
        status=status,
        graph_version=current_graph_version,
        hierarchy_version=current_hierarchy_version or bundle.hierarchy_version,
        summary_version=bundle.summary_version,
        stale_analysis=stale,
        detail=detail,
        report=report,
    )


def load_community_reports(
    reports_path: Path,
    frozen_dir: Path,
    hierarchy_dir: Path | None = None,
    *,
    frozen_manifest_path: Path | None = None,
) -> CommunityReportBundle:
    """Load and ground a versioned JSONL community report bundle.

    Structural, provenance, or version failures raise value errors whose messages
    do not include report or chunk content. Claims with unresolved evidence are
    removed. A report with no remaining claims is returned with ``abstain=True``.
    """
    try:
        return _load_community_reports(
            reports_path,
            frozen_dir,
            frozen_dir if hierarchy_dir is None else hierarchy_dir,
            frozen_manifest_path=frozen_manifest_path,
        )
    except CommunityReportError:
        raise
    except Exception:
        raise CommunityReportError("community report bundle validation failed") from None


def load_community_report_bundle(
    reports_path: Path,
    frozen_dir: Path,
    hierarchy_dir: Path | None = None,
    *,
    frozen_manifest_path: Path | None = None,
) -> CommunityReportBundle:
    return load_community_reports(
        reports_path,
        frozen_dir,
        hierarchy_dir,
        frozen_manifest_path=frozen_manifest_path,
    )


ingest_community_reports = load_community_reports
ingest_community_report_bundle = load_community_report_bundle


def _load_community_reports(
    reports_path: Path,
    frozen_dir: Path,
    hierarchy_dir: Path,
    *,
    frozen_manifest_path: Path | None,
) -> CommunityReportBundle:
    frozen_root = _require_directory(frozen_dir, "frozen directory")
    hierarchy_root = _require_directory(hierarchy_dir, "hierarchy directory")
    identities: dict[Path, _FileIdentity] = {}

    hierarchy_manifest_path = hierarchy_root / _HIERARCHY_MANIFEST
    hierarchy_manifest_payload, hierarchy_manifest_sha256 = _read_json_manifest(
        hierarchy_manifest_path,
        "hierarchy manifest",
        identities,
    )
    hierarchy_manifest = _model_validate(
        _HierarchyManifest,
        hierarchy_manifest_payload,
        "hierarchy manifest",
    )

    selected_frozen_manifest = (
        frozen_manifest_path
        if frozen_manifest_path is not None
        else _locate_frozen_manifest(frozen_root, hierarchy_root)
    )
    frozen_manifest_payload, frozen_manifest_sha256 = _read_json_manifest(
        selected_frozen_manifest,
        "frozen manifest",
        identities,
    )
    frozen_manifest = _model_validate(
        _FrozenManifest,
        frozen_manifest_payload,
        "frozen manifest",
    )

    _validate_identity_bindings(hierarchy_manifest, frozen_manifest)
    if frozen_manifest_sha256 != hierarchy_manifest.frozen_manifest_sha256:
        raise CommunityReportError("hierarchy frozen manifest hash mismatch")

    _validate_registry(
        frozen_root,
        {name: (entry.sha256, entry.rows) for name, entry in frozen_manifest.files.items()},
        required=_REQUIRED_FROZEN,
        label="frozen artifact",
        identities=identities,
        require_all=False,
    )
    _validate_registry(
        hierarchy_root,
        {name: (digest, None) for name, digest in hierarchy_manifest.artifacts.items()},
        required=_REQUIRED_HIERARCHY,
        label="hierarchy artifact",
        identities=identities,
        require_all=True,
    )

    target_ids = _load_hierarchy_targets(
        hierarchy_root / _NODES,
        hierarchy_root / _MEMBERSHIP,
    )
    documents = _load_report_documents(reports_path, identities)
    versions = _validate_document_versions(documents, hierarchy_manifest)
    summary_version = versions[0]

    requested_chunk_ids = {
        evidence_ref.chunk_id
        for document in documents
        for claim in document.claims
        for evidence_ref in claim.evidence_refs
    }
    evidence_rows = _load_requested_evidence(
        frozen_root / _EVIDENCE_REFS,
        requested_chunk_ids,
    )
    chunks = _load_requested_chunks(frozen_root / _CHUNKS, requested_chunk_ids)

    grounded_reports: list[GroundedCommunityReport] = []
    for document in documents:
        if document.target_id not in target_ids:
            raise CommunityReportError("report target is absent from the frozen hierarchy")
        grounded_claims: list[GroundedClaim] = []
        for claim in document.claims:
            evidence_refs = _ground_claim(claim, evidence_rows, chunks)
            if evidence_refs is None:
                continue
            grounded_claims.append(
                GroundedClaim(
                    text=claim.text,
                    evidence_refs=evidence_refs,
                    quoted_span=claim.quoted_span,
                )
            )
        grounded_claims.sort(key=_claim_sort_key)
        abstain = not grounded_claims
        grounded_reports.append(
            GroundedCommunityReport(
                summary_version=document.summary_version,
                graph_version=document.graph_version,
                hierarchy_version=document.hierarchy_version,
                target_id=document.target_id,
                title=document.title,
                status="abstained" if abstain else "grounded",
                abstain=abstain,
                abstain_reason="no_valid_support" if abstain else None,
                claims=tuple(grounded_claims),
                rejected_claim_count=len(document.claims) - len(grounded_claims),
            )
        )
    grounded_reports.sort(key=lambda report: (report.target_id, report.title))

    for path, expected_identity in identities.items():
        _assert_file_identity(path, expected_identity)

    return CommunityReportBundle(
        summary_version=summary_version,
        graph_version=hierarchy_manifest.graph_version,
        hierarchy_version=hierarchy_manifest.hierarchy_version,
        frozen_manifest_sha256=frozen_manifest_sha256,
        hierarchy_manifest_sha256=hierarchy_manifest_sha256,
        reports=tuple(grounded_reports),
        available_target_ids=frozenset(target_ids),
    )


def _report_input_signature(
    reports_path: Path,
    frozen_dir: Path,
    hierarchy_dir: Path,
    frozen_manifest_path: Path | None,
) -> tuple[tuple[Any, ...], ...]:
    frozen_manifest = (
        frozen_manifest_path
        if frozen_manifest_path is not None
        else _locate_frozen_manifest(frozen_dir, hierarchy_dir)
    )
    paths = (
        reports_path,
        frozen_manifest,
        hierarchy_dir / _HIERARCHY_MANIFEST,
        hierarchy_dir / _NODES,
        hierarchy_dir / _MEMBERSHIP,
        frozen_dir / _CHUNKS,
        frozen_dir / _EVIDENCE_REFS,
    )
    signature: list[tuple[Any, ...]] = []
    for path in paths:
        identity = _file_identity(path, "community report input")
        signature.append(
            (
                str(path),
                identity.device,
                identity.inode,
                identity.size,
                identity.modified_ns,
                identity.changed_ns,
            )
        )
    return tuple(signature)


def _validate_identity_bindings(
    hierarchy: _HierarchyManifest,
    frozen: _FrozenManifest,
) -> None:
    if (
        hierarchy.dataset_id != frozen.dataset_id
        or hierarchy.graph_version != frozen.graph_version
        or (hierarchy.snapshot_id is not None and hierarchy.snapshot_id != frozen.snapshot_id)
        or (hierarchy.shard_id is not None and hierarchy.shard_id != frozen.shard_id)
    ):
        raise CommunityReportError("frozen and hierarchy versions do not match")


def _locate_frozen_manifest(frozen_root: Path, hierarchy_root: Path) -> Path:
    candidates = (
        hierarchy_root / _FROZEN_MANIFEST,
        frozen_root / _FROZEN_MANIFEST,
        frozen_root / "manifest.json",
    )
    for candidate in candidates:
        if candidate.exists():
            return candidate
    raise CommunityReportError("frozen manifest is unavailable")


def _read_json_manifest(
    path: Path,
    label: str,
    identities: dict[Path, _FileIdentity],
) -> tuple[dict[str, Any], str]:
    identity = _file_identity(path, label)
    try:
        data = path.read_bytes()
    except OSError:
        raise CommunityReportError(f"{label} is unavailable") from None
    if len(data) > _MAX_MANIFEST_BYTES:
        raise CommunityReportError(f"{label} is too large")
    if _file_identity(path, label) != identity:
        raise CommunityReportError(f"{label} changed while being read")
    identities[path] = identity
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise CommunityReportError(f"{label} is not valid UTF-8") from None
    payload = _strict_json_loads(text, label)
    if not isinstance(payload, dict):
        raise CommunityReportError(f"{label} must be an object")
    return payload, hashlib.sha256(data).hexdigest()


def _load_report_documents(
    path: Path,
    identities: dict[Path, _FileIdentity],
) -> tuple[CommunityReportDocument, ...]:
    identity = _file_identity(path, "report bundle")
    documents: list[CommunityReportDocument] = []
    target_ids: set[str] = set()
    try:
        with path.open("rb") as stream:
            for line_number, raw_line in enumerate(stream, start=1):
                if line_number > _MAX_REPORTS:
                    raise CommunityReportError("report bundle contains too many records")
                if len(raw_line) > _MAX_REPORT_LINE_BYTES:
                    raise CommunityReportError(f"report bundle line {line_number} is too large")
                line = raw_line.rstrip(b"\r\n")
                if not line.strip():
                    raise CommunityReportError(
                        f"report bundle line {line_number} must not be blank"
                    )
                try:
                    text = line.decode("utf-8")
                except UnicodeDecodeError:
                    raise CommunityReportError(
                        f"report bundle line {line_number} is not valid UTF-8"
                    ) from None
                payload = _strict_json_loads(
                    text,
                    f"report bundle line {line_number}",
                )
                if not isinstance(payload, dict):
                    raise CommunityReportError(
                        f"report bundle line {line_number} must be an object"
                    )
                document = _model_validate(
                    CommunityReportDocument,
                    payload,
                    f"report bundle line {line_number}",
                )
                if document.target_id in target_ids:
                    raise CommunityReportError("report target IDs must be unique")
                target_ids.add(document.target_id)
                documents.append(document)
    except OSError:
        raise CommunityReportError("report bundle is unavailable") from None
    if _file_identity(path, "report bundle") != identity:
        raise CommunityReportError("report bundle changed while being read")
    identities[path] = identity
    if not documents:
        raise CommunityReportError("report bundle is empty")
    return tuple(documents)


def _validate_document_versions(
    documents: tuple[CommunityReportDocument, ...],
    hierarchy: _HierarchyManifest,
) -> tuple[str, str, str]:
    report_versions = {
        (
            document.summary_version,
            document.graph_version,
            document.hierarchy_version,
        )
        for document in documents
    }
    if len(report_versions) != 1:
        raise CommunityReportError("report summary and artifact versions must match")
    summary_version, graph_version, hierarchy_version = (
        documents[0].summary_version,
        documents[0].graph_version,
        documents[0].hierarchy_version,
    )
    if graph_version != hierarchy.graph_version or hierarchy_version != hierarchy.hierarchy_version:
        raise CommunityReportError("report versions do not match the frozen hierarchy")
    return summary_version, graph_version, hierarchy_version


def _load_hierarchy_targets(nodes_path: Path, membership_path: Path) -> set[str]:
    group_ids: set[str] = set()
    try:
        for row in _iter_parquet_rows(nodes_path, ["id"], "hierarchy nodes"):
            group_id = _required_string(row, "id", "hierarchy nodes")
            if group_id in group_ids:
                raise CommunityReportError("hierarchy node IDs must be unique")
            group_ids.add(group_id)
        if not group_ids:
            raise CommunityReportError("frozen hierarchy contains no nodes")

        targets = set(group_ids)
        membership_rows = 0
        for row in _iter_parquet_rows(
            membership_path,
            ["entity_id", "leaf_id"],
            "community membership",
        ):
            entity_id = _required_string(row, "entity_id", "community membership")
            leaf_id = _required_string(row, "leaf_id", "community membership")
            if leaf_id not in group_ids:
                raise CommunityReportError(
                    "community membership refers to an unknown hierarchy node"
                )
            targets.add(entity_id)
            membership_rows += 1
        if membership_rows == 0:
            raise CommunityReportError("community membership is empty")
        return targets
    except CommunityReportError:
        raise
    except (KeyError, TypeError, ValueError, OSError, pa.ArrowException):
        raise CommunityReportError("frozen hierarchy target inventory is invalid") from None


def _load_requested_evidence(
    path: Path,
    requested_chunk_ids: set[str],
) -> dict[str, list[_EvidenceRow]]:
    evidence: dict[str, list[_EvidenceRow]] = defaultdict(list)
    seen_rows: set[tuple[str, str, str, str, str]] = set()
    if not requested_chunk_ids:
        return {}
    try:
        for row in _iter_parquet_rows(
            path,
            [
                "object_kind",
                "object_key",
                "chunk_id",
                "document_id",
                "status",
                "mapping_source",
            ],
            "evidence refs",
        ):
            chunk_id = _required_string(row, "chunk_id", "evidence refs")
            if chunk_id not in requested_chunk_ids:
                continue
            object_kind = _evidence_object_kind(
                _required_string(row, "object_kind", "evidence refs")
            )
            status = _required_string(row, "status", "evidence refs")
            if status != "resolved":
                continue
            mapping_source = _evidence_mapping_source(
                _required_string(row, "mapping_source", "evidence refs")
            )
            row_key = (
                object_kind,
                _required_string(row, "object_key", "evidence refs"),
                chunk_id,
                _required_string(row, "document_id", "evidence refs"),
                mapping_source,
            )
            if row_key in seen_rows:
                raise CommunityReportError("evidence refs contain duplicate rows")
            seen_rows.add(row_key)
            evidence[chunk_id].append(
                _EvidenceRow(
                    object_kind=object_kind,
                    object_key=row_key[1],
                    chunk_id=chunk_id,
                    document_id=row_key[3],
                    mapping_source=mapping_source,
                )
            )
        return dict(evidence)
    except CommunityReportError:
        raise
    except (KeyError, TypeError, ValueError, OSError, pa.ArrowException):
        raise CommunityReportError("evidence reference inventory is invalid") from None


def _load_requested_chunks(
    path: Path,
    requested_chunk_ids: set[str],
) -> dict[str, _ChunkRow]:
    chunks: dict[str, _ChunkRow] = {}
    seen_chunk_ids: set[str] = set()
    try:
        for row in _iter_parquet_rows(
            path,
            [
                "chunk_id",
                "document_id",
                "content",
                "status",
                "text_sha256",
            ],
            "chunks",
        ):
            chunk_id = _required_string(row, "chunk_id", "chunks")
            if chunk_id in seen_chunk_ids:
                raise CommunityReportError("chunk IDs must be unique")
            seen_chunk_ids.add(chunk_id)
            if chunk_id not in requested_chunk_ids:
                continue
            content = _required_string(
                row,
                "content",
                "chunks",
                allow_empty=True,
            )
            chunks[chunk_id] = _ChunkRow(
                chunk_id=chunk_id,
                document_id=_required_string(row, "document_id", "chunks"),
                content=content,
                status=_required_string(row, "status", "chunks"),
                text_sha256=_required_string(row, "text_sha256", "chunks"),
            )
        return chunks
    except CommunityReportError:
        raise
    except (KeyError, TypeError, ValueError, OSError, pa.ArrowException):
        raise CommunityReportError("chunk inventory is invalid") from None


def _ground_claim(
    claim: CommunityClaimDocument,
    evidence_rows: dict[str, list[_EvidenceRow]],
    chunks: dict[str, _ChunkRow],
) -> tuple[GroundedEvidenceRef, ...] | None:
    grounded_refs: list[GroundedEvidenceRef] = []
    for selector in claim.evidence_refs:
        candidates = [
            evidence_ref
            for evidence_ref in evidence_rows.get(selector.chunk_id, [])
            if _evidence_selection_matches(selector, evidence_ref)
        ]
        matched = _match_supported_evidence(selector, candidates, chunks, claim.quoted_span)
        if matched is None:
            return None
        grounded_refs.append(matched)
    grounded_refs.sort(key=_evidence_sort_key)
    return tuple(grounded_refs)


def _evidence_selection_matches(
    selector: EvidenceReferenceSelection,
    evidence_ref: _EvidenceRow,
) -> bool:
    return (
        (selector.document_id is None or selector.document_id == evidence_ref.document_id)
        and (selector.object_kind is None or selector.object_kind == evidence_ref.object_kind)
        and (selector.object_key is None or selector.object_key == evidence_ref.object_key)
    )


def _match_supported_evidence(
    selector: EvidenceReferenceSelection,
    candidates: list[_EvidenceRow],
    chunks: dict[str, _ChunkRow],
    quoted_span: str,
) -> GroundedEvidenceRef | None:
    chunk = chunks.get(selector.chunk_id)
    if chunk is None or chunk.status not in _USABLE_CHUNK_STATUSES:
        return None
    if quoted_span not in chunk.content:
        return None
    calculated_hash = hashlib.sha256(chunk.content.encode("utf-8")).hexdigest()
    if (
        re.fullmatch(_SHA256_PATTERN, chunk.text_sha256) is None
        or calculated_hash != chunk.text_sha256
    ):
        return None
    for candidate in sorted(candidates, key=_evidence_row_sort_key):
        if candidate.document_id != chunk.document_id:
            continue
        return GroundedEvidenceRef(
            chunk_id=chunk.chunk_id,
            document_id=chunk.document_id,
            object_kind=candidate.object_kind,
            object_key=candidate.object_key,
            mapping_source=candidate.mapping_source,
            text_sha256=chunk.text_sha256,
        )
    return None


def _iter_parquet_rows(
    path: Path,
    columns: list[str],
    label: str,
) -> Iterator[dict[str, Any]]:
    try:
        parquet = pq.ParquetFile(path)
        missing = set(columns).difference(parquet.schema_arrow.names)
        if missing:
            raise CommunityReportError(f"{label} parquet columns are incomplete")
        for batch in parquet.iter_batches(
            batch_size=_PARQUET_BATCH_SIZE,
            columns=columns,
        ):
            yield from batch.to_pylist()
    except CommunityReportError:
        raise
    except (OSError, TypeError, ValueError, pa.ArrowException):
        raise CommunityReportError(f"{label} is unavailable or invalid") from None


def _validate_registry(
    root: Path,
    entries: Mapping[str, tuple[str, int | None]],
    *,
    required: frozenset[str],
    label: str,
    identities: dict[Path, _FileIdentity],
    require_all: bool,
) -> None:
    if not required.issubset(entries):
        raise CommunityReportError(f"{label} registry is incomplete")
    for name in required:
        path = _artifact_path(root, name)
        expected_hash, expected_rows = entries[name]
        _validate_file(
            path,
            expected_hash,
            expected_rows,
            label,
            identities,
        )
    for name, (expected_hash, expected_rows) in entries.items():
        if name in required:
            continue
        path = _artifact_path(root, name)
        if require_all or path.is_file():
            _validate_file(
                path,
                expected_hash,
                expected_rows,
                label,
                identities,
            )


def _validate_file(
    path: Path,
    expected_hash: str,
    expected_rows: int | None,
    label: str,
    identities: dict[Path, _FileIdentity],
) -> None:
    identity = _file_identity(path, label)
    if re.fullmatch(_SHA256_PATTERN, expected_hash) is None:
        raise CommunityReportError(f"{label} hash is malformed")
    if sha256_file(path) != expected_hash:
        raise CommunityReportError(f"{label} hash mismatch")
    if expected_rows is not None:
        try:
            row_count = pq.ParquetFile(path).metadata.num_rows
        except (OSError, TypeError, ValueError, pa.ArrowException):
            raise CommunityReportError(f"{label} parquet metadata is invalid") from None
        if row_count != expected_rows:
            raise CommunityReportError(f"{label} row count mismatch")
    if _file_identity(path, label) != identity:
        raise CommunityReportError(f"{label} changed during validation")
    identities[path] = identity


def _artifact_path(root: Path, name: str) -> Path:
    relative = Path(name)
    if not name or relative.is_absolute() or len(relative.parts) != 1 or name in {".", ".."}:
        raise CommunityReportError("manifest artifact name is unsafe")
    return root / name


def _require_directory(path: Path, label: str) -> Path:
    try:
        resolved = path.resolve(strict=True)
    except (OSError, RuntimeError):
        raise CommunityReportError(f"{label} is unavailable") from None
    if not resolved.is_dir():
        raise CommunityReportError(f"{label} must be a directory")
    return resolved


def _file_identity(path: Path, label: str) -> _FileIdentity:
    try:
        status = path.lstat()
    except OSError:
        raise CommunityReportError(f"{label} is unavailable") from None
    if not stat.S_ISREG(status.st_mode):
        raise CommunityReportError(f"{label} must be a regular file")
    return _FileIdentity(
        device=status.st_dev,
        inode=status.st_ino,
        size=status.st_size,
        modified_ns=status.st_mtime_ns,
        changed_ns=status.st_ctime_ns,
    )


def _assert_file_identity(path: Path, expected: _FileIdentity) -> None:
    if _file_identity(path, "validated input") != expected:
        raise CommunityReportError("validated input changed during ingestion")


def _required_string(
    row: Mapping[str, Any],
    key: str,
    label: str,
    *,
    allow_empty: bool = False,
) -> str:
    value = row.get(key)
    if not isinstance(value, str) or (not allow_empty and not value):
        raise CommunityReportError(f"{label} field {key} is invalid")
    return value


def _strict_json_loads(text: str, label: str) -> Any:
    def reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError
            result[key] = value
        return result

    def reject_constant(_: str) -> None:
        raise ValueError

    try:
        return json.loads(
            text,
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=reject_constant,
        )
    except (json.JSONDecodeError, TypeError, ValueError):
        raise CommunityReportError(f"{label} is invalid JSON") from None


def _require_hash_mapping(values: Mapping[str, str], label: str) -> None:
    for name, value in values.items():
        if not name or re.fullmatch(_SHA256_PATTERN, value) is None:
            raise ValueError(f"{label} contain an invalid hash")


def _model_validate[ModelT: BaseModel](
    model: type[ModelT],
    payload: Any,
    label: str,
) -> ModelT:
    try:
        return model.model_validate(payload)
    except ValidationError:
        raise CommunityReportError(f"{label} has invalid fields") from None


def _claim_sort_key(claim: GroundedClaim) -> tuple[Any, ...]:
    return (
        claim.text,
        claim.quoted_span,
        tuple(_evidence_sort_key(evidence_ref) for evidence_ref in claim.evidence_refs),
    )


def _evidence_sort_key(evidence_ref: GroundedEvidenceRef) -> tuple[Any, ...]:
    return (
        evidence_ref.object_kind,
        evidence_ref.object_key,
        evidence_ref.chunk_id,
        evidence_ref.document_id,
        evidence_ref.mapping_source,
    )


def _evidence_row_sort_key(evidence_ref: _EvidenceRow) -> tuple[Any, ...]:
    return (
        evidence_ref.object_kind,
        evidence_ref.object_key,
        evidence_ref.chunk_id,
        evidence_ref.document_id,
        evidence_ref.mapping_source,
    )


def _evidence_object_kind(value: str) -> Literal["entity", "relation"]:
    if value == "entity":
        return "entity"
    if value == "relation":
        return "relation"
    raise CommunityReportError("evidence ref object kind is invalid")


def _evidence_mapping_source(
    value: str,
) -> Literal["authoritative", "graphml_fallback"]:
    if value == "authoritative":
        return "authoritative"
    if value == "graphml_fallback":
        return "graphml_fallback"
    raise CommunityReportError("evidence ref mapping source is invalid")
