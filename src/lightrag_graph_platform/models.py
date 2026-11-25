"""Stable contracts shared by ingestion, storage, and the HTTP API."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class NodeOccurrence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    shard_id: str
    source_id: str
    name: str
    entity_type: str = ""
    description: str = ""
    source_chunk_ids: tuple[str, ...] = ()
    file_paths: tuple[str, ...] = ()
    created_at: int | None = None

    @field_validator("source_id", "name")
    @classmethod
    def require_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("node identifiers cannot be empty")
        return value


class EdgeOccurrence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    shard_id: str
    source_id: str
    target_id: str
    description: str = ""
    keywords: str = ""
    weight: float | None = None
    source_chunk_ids: tuple[str, ...] = ()
    file_paths: tuple[str, ...] = ()
    created_at: int | None = None

    @field_validator("source_id", "target_id")
    @classmethod
    def require_endpoint(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("edge endpoints cannot be empty")
        return value


class SourceIdentity(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    source_id: str
    entity_key: str


class CanonicalEdge(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    shuffle_key: str
    first_key: str
    second_key: str


class ChunkEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    shard_id: str
    chunk_id: str
    document_id: str
    file_path: str
    content: str
    tokens: int | None = None
    status: str = ""

    @field_validator("chunk_id", "document_id")
    @classmethod
    def require_reference(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("evidence references cannot be empty")
        return value


class EvidenceRef(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    shard_id: str
    object_kind: Literal["entity", "relation"]
    object_key: str
    chunk_id: str
    document_id: str
    status: str = "resolved"
    mapping_source: Literal["authoritative", "graphml_fallback"] = "authoritative"


class EvidenceCounts(BaseModel):
    """Exact mapping and reference counts accumulated during a graph build."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    complete: int = Field(default=0, ge=0)
    fallback: int = Field(default=0, ge=0)
    empty: int = Field(default=0, ge=0)
    missing: int = Field(default=0, ge=0)
    unresolved: int = Field(default=0, ge=0)
    resolved: int = Field(default=0, ge=0)


class SourceSetMetadata(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    file_count: int = Field(ge=0)
    byte_size: int = Field(ge=0)


class UpstreamMetadata(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    version: str | None = None
    config_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


class VectorStoreMetadata(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    source_path: Path
    snapshot_path: Path | None = None
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    byte_size: int = Field(ge=0)
    embedding_dim: int | None = Field(default=None, ge=1)
    record_count: int | None = Field(default=None, ge=0)
    model: str | None = None
    model_version: str | None = None


class SnapshotParseMetadata(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    status: Literal["not_parsed", "parsed", "partial", "failed"] = "not_parsed"
    node_records: int | None = Field(default=None, ge=0)
    edge_records: int | None = Field(default=None, ge=0)
    error: str | None = None


class SnapshotFile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    role: Literal[
        "graph",
        "entity_chunks",
        "relation_chunks",
        "text_chunks",
        "full_docs",
        "doc_status",
    ]
    source_path: Path
    snapshot_path: Path
    sha256: str
    byte_size: int


class ShardSnapshot(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    shard_id: str
    snapshot_id: str
    source_root: Path = Field(default=Path("."), exclude=True, repr=False)
    created_at: datetime
    files: tuple[SnapshotFile, ...]
    parse: SnapshotParseMetadata = Field(default_factory=SnapshotParseMetadata)


class SnapshotManifest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str
    snapshot_id: str
    created_at: datetime
    exporter_version: str = Field(default="1", min_length=1)
    shards: tuple[ShardSnapshot, ...]
    source_set: SourceSetMetadata | None = None
    upstream: UpstreamMetadata | None = None
    vector_stores: tuple[VectorStoreMetadata, ...] = ()
    lake_root: Path | None = Field(default=None, exclude=True, repr=False)


class GraphCounts(BaseModel):
    model_config = ConfigDict(extra="forbid")

    nodes: int = 0
    edges: int = 0
    isolated_nodes: int = 0
    degree_one_nodes: int = 0
    duplicate_edges_removed: int = 0
    dangling_edges: int = 0
    evidence_refs: int = 0
    unresolved_refs: int = 0
    vector_records: int = 0
    vector_entities: int = 0


class BuildReport(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset_id: str
    snapshot_id: str
    started_at: datetime
    completed_at: datetime
    shards: tuple[str, ...]
    counts: GraphCounts
    evidence: EvidenceCounts = Field(default_factory=EvidenceCounts)
    evidence_diagnostics: tuple[dict[str, str], ...] = ()
    min_degree: int = 0
    output_directory: Path


class AliasRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset_id: str
    entity_key: str
    alias: str
    source: str
    relationship: Literal["exact", "abbreviation", "broader", "narrower", "related"]
    confidence: float = Field(ge=0.0, le=1.0)
    review_status: Literal["candidate", "approved", "rejected"]


class AliasCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    entity_key: str
    alias: str
    source: str
    relationship: Literal["exact", "abbreviation", "broader", "narrower", "related"] = (
        "related"
    )
    confidence: float = Field(default=0.5, ge=0.0, le=1.0)
    review_status: Literal["candidate", "approved", "rejected"] = "candidate"


class EntitySummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    source_id: str
    name: str
    entity_type: str
    description: str
    degree: int
    source_shards: list[str]
    evidence_count: int


class EntityPage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[EntitySummary]
    total: int
    graph_version: str


class EntityDetail(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    source_id: str
    name: str
    entity_type: str
    description: str
    degree: int
    component_id: int | None = None
    community_id: int | None = None
    core_number: int | None = None
    source_shards: list[str]
    evidence_count: int
    entity_types: list[str] = Field(default_factory=list)
    aliases: list[AliasRecord] = Field(default_factory=list)


class NeighborSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    source_id: str
    name: str
    entity_type: str
    degree: int
    edge_key: str
    start_id: str
    end_id: str
    description: str
    occurrence_count: int
    evidence_count: int
    entity_evidence_count: int | None = None
    source_shards: list[str]
    relationship_source_shards: list[str] = Field(default_factory=list)
    join_keys: list[str] = Field(default_factory=list)


class NeighborPage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[NeighborSummary]
    next_cursor: str | None = None
    total: int
    graph_version: str
    truncated: bool = False


class EvidencePage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[dict[str, object]]
    total: int
    returned: int
    graph_version: str
    truncated: bool = False


class GraphHealth(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["ok", "degraded"]
    graph_version: str
    evidence_available: bool
    detail: str = ""


class LiveResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["ok"] = "ok"
    graph_version: str = "unknown"
    detail: str = ""


class ReadinessResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["ok", "degraded", "busy", "unavailable"]
    ready: bool
    graph_version: str
    sync_in_progress: bool
    schema_initialized: bool
    schema_status: Literal["ok", "warning", "failed", "not_initialized"]
    schema_warnings: list[str] = Field(default_factory=list)
    schema_error: str = ""
    detail: str = ""


class ReadUnavailableResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["busy", "unavailable"]
    detail: str
    graph_version: str
    job_id: str = ""
    retryable: bool


class QualitySummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    nodes: int
    edges: int
    isolated_nodes: int
    degree_one_nodes: int
    unresolved_refs: int
    shard_count: int
    graph_version: str


class GraphSubset(BaseModel):
    model_config = ConfigDict(extra="forbid")

    nodes: list[dict[str, object]]
    edges: list[dict[str, object]]
    truncated: bool = False
    graph_version: str


class SearchResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    source_id: str
    name: str
    entity_type: str
    description: str
    degree: int
    component_id: int | None = None
    community_id: int | None = None
    source_shards: list[str]
    evidence_count: int
    score: float
    match_reason: Literal["exact_id", "exact_name", "alias", "fulltext", "semantic"]


class SearchPhaseProfile(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    duration_ms: float = Field(ge=0.0)
    record_count: int = Field(ge=0)
    status: Literal["attempted", "skipped", "failed"]
    detail: str = ""


class SearchProfile(BaseModel):
    model_config = ConfigDict(extra="forbid")

    phases: list[SearchPhaseProfile]
    total_server_ms: float = Field(ge=0.0)
    graph_version: str
    version_consistent: bool


class SearchPage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[SearchResult]
    total: int
    graph_version: str
    query: str
    warnings: list[str] = Field(default_factory=list)
    profile: SearchProfile | None = None


class NeighborGroup(BaseModel):
    model_config = ConfigDict(extra="forbid")

    key: str
    count: int


class NeighborGroupPage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    entity_id: str
    total_neighbors: int
    groups: list[NeighborGroup]
    graph_version: str


class QuerySubgraphNode(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    source_id: str
    name: str
    entity_type: str
    degree: int = Field(ge=0)
    source_shards: list[str]
    evidence_count: int = Field(ge=0)
    evidence_href: str
    rank: int = Field(ge=1)
    graph_version: str


class QuerySubgraphEdge(BaseModel):
    model_config = ConfigDict(extra="forbid")

    edge_key: str
    start_id: str
    end_id: str
    description: str
    evidence_count: int = Field(ge=0)
    occurrence_count: int = Field(default=0, ge=0)
    relationship_source_shards: list[str] = Field(default_factory=list)
    evidence_href: str
    rank: int = Field(ge=1)
    graph_version: str


class QuerySubgraphProfile(BaseModel):
    model_config = ConfigDict(extra="forbid")

    phases: list[SearchPhaseProfile]
    total_server_ms: float = Field(ge=0.0)
    graph_version: str
    search_profile: SearchProfile | None = None


class QuerySubgraphResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    query: str
    graph_version: str
    nodes: list[QuerySubgraphNode]
    edges: list[QuerySubgraphEdge]
    truncated: bool
    truncation_reasons: list[
        Literal["seed_limit", "node_limit", "edge_limit", "neighbor_page"]
    ] = Field(default_factory=list)
    node_limit: int
    edge_limit: int
    max_hops: int
    profile: QuerySubgraphProfile | None = Field(
        default=None, exclude_if=lambda profile: profile is None
    )


class ComponentSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    component_id: int
    nodes: int
    is_largest: bool = False


class ComponentPage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[ComponentSummary]
    total: int
    graph_version: str


class ComponentCursorSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    component_id: int
    nodes: int
    isolated_nodes: int
    degree_one_nodes: int
    min_degree: int
    max_degree: int
    is_largest: bool = False


class ComponentCursorPage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[ComponentCursorSummary]
    total: int
    next_cursor: str | None = None
    truncated: bool = False
    graph_version: str
    filters: dict[str, object] = Field(default_factory=dict)


class AuditEntity(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    source_id: str
    name: str
    entity_type: str
    description: str
    degree: int
    component_id: int | None = None
    community_id: int | None = None
    core_number: int | None = None
    source_shards: list[str] = Field(default_factory=list)
    entity_types: list[str] = Field(default_factory=list)
    evidence_count: int
    evidence_status: Literal["missing", "fallback", "unresolved", "resolved"]
    evidence_fallback: bool = False
    unresolved_evidence: bool = False
    has_conflicts: bool = False
    conflicts: list[str] = Field(default_factory=list)
    review_status: Literal["unreviewed", "needs_review", "approved", "quarantined"]
    review_reason: str = ""
    reviewed_by: str = ""
    reviewed_at: str = ""
    quarantined: bool = False
    quarantine_status: str = ""
    quarantine_reason: str = ""
    quarantined_at: str = ""


class AuditEntityPage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[AuditEntity]
    total: int
    next_cursor: str | None = None
    truncated: bool = False
    graph_version: str
    filters: dict[str, object] = Field(default_factory=dict)


class QualityReviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    review_status: Literal["unreviewed", "needs_review", "approved", "quarantined"]
    quarantined: bool | None = None
    note: str = Field(default="", max_length=1_000)


class PathResponse(GraphSubset):
    found: bool
    hops: int = 0


class DegreeBucket(BaseModel):
    model_config = ConfigDict(extra="forbid")

    label: str
    min_degree: int
    max_degree: int | None = None
    node_count: int
    ratio: float


class DegreeLogPoint(BaseModel):
    model_config = ConfigDict(extra="forbid")

    degree: int
    node_count: int


class ShardTopologyStat(BaseModel):
    model_config = ConfigDict(extra="forbid")

    shard_id: str
    nodes: int
    edges: int


class TopologyOverview(BaseModel):
    model_config = ConfigDict(extra="forbid")

    graph_version: str
    analysis_version: str
    nodes: int
    edges: int
    isolated_nodes: int
    degree_one_nodes: int
    avg_degree: float
    median_degree: float
    p90_degree: int
    p95_degree: int
    max_degree: int
    density: float
    component_count: int
    largest_component_nodes: int
    largest_component_ratio: float
    max_core_number: int
    community_count: int
    shard_count: int
    degree_buckets: list[DegreeBucket] = Field(default_factory=list)
    degree_log_points: list[DegreeLogPoint] = Field(default_factory=list)
    shard_stats: list[ShardTopologyStat] = Field(default_factory=list)


class OverviewResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    graph_version: str
    analysis_version: str
    nodes: list[dict[str, object]]
    edges: list[dict[str, object]]
    communities: list[dict[str, object]]
    topology: TopologyOverview | None = None


class AnalysisReport(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset_id: str
    graph_version: str
    analysis_version: str
    started_at: datetime
    completed_at: datetime
    nodes: int
    edges: int
    isolated_nodes: int
    component_count: int
    largest_component_nodes: int
    max_core_number: int
    community_count: int
    output_directory: Path


class ChangeSet(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset_id: str
    shard_id: str
    previous_snapshot_id: str | None
    snapshot_id: str
    added_entity_keys: tuple[str, ...] = ()
    removed_entity_keys: tuple[str, ...] = ()
    added_edge_keys: tuple[str, ...] = ()
    removed_edge_keys: tuple[str, ...] = ()
    changed_entity_keys: tuple[str, ...] = ()
    changed_edge_keys: tuple[str, ...] = ()

    @property
    def has_changes(self) -> bool:
        return bool(self.affected_entity_keys or self.affected_edge_keys)

    @property
    def affected_entity_keys(self) -> tuple[str, ...]:
        return tuple(
            sorted(
                set(self.added_entity_keys)
                | set(self.removed_entity_keys)
                | set(self.changed_entity_keys)
            )
        )

    @property
    def affected_edge_keys(self) -> tuple[str, ...]:
        return tuple(
            sorted(
                set(self.added_edge_keys)
                | set(self.removed_edge_keys)
                | set(self.changed_edge_keys)
            )
        )


class ImportPaths(BaseModel):
    model_config = ConfigDict(extra="forbid")

    entities_csv: Path
    relationships_csv: Path
    entity_conflicts_csv: Path
    edge_conflicts_csv: Path
    ledger: Path
    report: Path


class RagShardStatus(BaseModel):
    model_config = ConfigDict(extra="forbid")

    shard: str
    ok: bool
    elapsed_seconds: float | None = None
    status_code: int | None = None
    error: str | None = None


class RagGatewayHealth(BaseModel):
    model_config = ConfigDict(extra="forbid")

    configured: bool
    status: Literal["healthy", "degraded", "unhealthy", "unconfigured"]
    shards_total: int = 0
    shards_ok: int = 0
    shards: list[RagShardStatus] = Field(default_factory=list)
    detail: str | None = None


class RagQueryRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    query: str = Field(min_length=2, max_length=2000)
    mode: Literal["mix", "hybrid", "local", "global", "naive"] = "mix"
    top_k: int = Field(default=5, ge=1, le=50)
    max_chunks: int = Field(default=40, ge=1, le=200)
    max_references: int = Field(default=60, ge=1, le=200)
    include_subgraph_links: bool = True


class RagReference(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reference_id: str
    file_path: str
    shard: str | None = None


class RagQueryResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    query: str
    mode: str
    answer: str
    references: list[RagReference] = Field(default_factory=list)
    shards_total: int = 0
    shards_ok: int = 0
    partial: bool = False
    elapsed_seconds: float = 0.0
    shards: list[RagShardStatus] = Field(default_factory=list)
    related_entities: list[SearchResult] = Field(default_factory=list)


class DocumentChunk(BaseModel):
    model_config = ConfigDict(extra="forbid")

    chunk_id: str
    content: str
    tokens: int | None = None


class DocumentDetail(BaseModel):
    model_config = ConfigDict(extra="forbid")

    document_id: str
    file_path: str
    shard_id: str
    title: str
    chunk_count: int = Field(ge=0)
    content_markdown: str
    chunks: list[DocumentChunk] = Field(default_factory=list)
    graph_version: str
    has_assets_dir: bool = False

