export interface GraphNode {
  id: string;
  label: string;
  name?: string;
  source_id?: string;
  entity_type?: string;
  entity_types?: string[];
  degree?: number;
  nodes?: number;
  community_id?: number;
  component_id?: number;
  core_number?: number;
  source_shards?: string[];
  evidence_count?: number;
  rank?: number;
  representative_ids?: string[];
  representatives?: Representative[];
  kind: "entity" | "community";
  x?: number;
  y?: number;
}

export interface Representative {
  name: string;
  source_id: string;
  entity_type: string;
  degree: number;
}

export interface GraphEdge {
  id: string;
  source: string;
  target: string;
  label?: string;
  description?: string;
  keywords?: string;
  average_weight?: number | null;
  occurrence_count?: number;
  evidence_count?: number;
  relationship_source_shards?: string[];
  join_keys?: string[];
  weight?: number;
}

export interface HierarchyItem {
  id: string;
  parent_id: string | null;
  level: number;
  kind: "component" | "community" | "entity";
  member_count: number;
  name?: string;
  entity_type?: string;
}

export interface HierarchyPage {
  graph_version: string;
  hierarchy_version: string;
  summary_version: string | null;
  stale_analysis: boolean;
  breadcrumb: HierarchyItem[];
  items: HierarchyItem[];
  edges: { source_id: string; target_id: string; edge_count: number }[];
  next_cursor: string | null;
  total: number;
}

export interface CommunityEvidenceRef {
  chunk_id: string;
  document_id: string;
  object_kind: "entity" | "relation";
  object_key: string;
  mapping_source: "authoritative" | "graphml_fallback";
  text_sha256: string;
}

export interface CommunityClaim {
  text: string;
  evidence_refs: CommunityEvidenceRef[];
  quoted_span: string;
}

export interface GroundedCommunityReport {
  summary_version: string;
  graph_version: string;
  hierarchy_version: string;
  target_id: string;
  title: string;
  status: "grounded" | "abstained";
  abstain: boolean;
  abstain_reason: "no_valid_support" | null;
  claims: CommunityClaim[];
  rejected_claim_count: number;
}

export interface CommunityReportPage {
  schema_version: 1;
  target_id: string;
  status: "grounded" | "abstained" | "missing" | "stale";
  graph_version: string;
  hierarchy_version: string;
  summary_version: string;
  stale_analysis: boolean;
  detail: string;
  report: GroundedCommunityReport | null;
}

export interface DegreeBucket {
  label: string;
  min_degree: number;
  max_degree: number | null;
  node_count: number;
  ratio: number;
}

export interface DegreeLogPoint {
  degree: number;
  node_count: number;
}

export interface ShardTopologyStat {
  shard_id: string;
  nodes: number;
  edges: number;
}

export interface TopologyOverview {
  graph_version: string;
  analysis_version: string;
  nodes: number;
  edges: number;
  isolated_nodes: number;
  degree_one_nodes: number;
  avg_degree: number;
  median_degree: number;
  p90_degree: number;
  p95_degree: number;
  max_degree: number;
  density: number;
  component_count: number;
  largest_component_nodes: number;
  largest_component_ratio: number;
  max_core_number: number;
  community_count: number;
  shard_count: number;
  degree_buckets: DegreeBucket[];
  degree_log_points: DegreeLogPoint[];
  shard_stats: ShardTopologyStat[];
}

export interface OverviewResponse {
  graph_version: string;
  analysis_version: string;
  nodes: Array<Record<string, unknown>>;
  edges: Array<Record<string, unknown>>;
  communities: Array<Record<string, unknown>>;
  topology?: TopologyOverview | null;
}

export interface RagShardStatus {
  shard: string;
  ok: boolean;
  elapsed_seconds?: number | null;
  status_code?: number | null;
  error?: string | null;
}

export interface RagGatewayHealth {
  configured: boolean;
  status: "healthy" | "degraded" | "unhealthy" | "unconfigured";
  shards_total: number;
  shards_ok: number;
  shards: RagShardStatus[];
  detail?: string | null;
}

export type RagQueryMode = "mix" | "hybrid" | "local" | "global" | "naive";

export interface RagQueryRequest {
  query: string;
  mode?: RagQueryMode;
  top_k?: number;
  max_chunks?: number;
  max_references?: number;
  include_subgraph_links?: boolean;
}

export interface RagReference {
  reference_id: string;
  file_path: string;
  shard?: string | null;
}

export interface RagQueryResponse {
  query: string;
  mode: string;
  answer: string;
  references: RagReference[];
  shards_total: number;
  shards_ok: number;
  partial: boolean;
  elapsed_seconds: number;
  shards: RagShardStatus[];
  related_entities: SearchResult[];
}

export interface SearchResult {
  id: string;
  source_id: string;
  name: string;
  entity_type: string;
  description: string;
  degree: number;
  component_id?: number | null;
  community_id?: number | null;
  source_shards: string[];
  evidence_count: number;
  score: number;
  match_reason: "exact_id" | "exact_name" | "alias" | "fulltext" | "semantic";
}

export interface AliasRecord {
  dataset_id: string;
  entity_key: string;
  alias: string;
  source: string;
  relationship: "exact" | "abbreviation" | "broader" | "narrower" | "related";
  confidence: number;
  review_status: "candidate" | "approved" | "rejected";
}

export interface EntitySummary {
  id: string;
  source_id: string;
  name: string;
  entity_type: string;
  description: string;
  degree: number;
  source_shards: string[];
  evidence_count: number;
}

export interface EntityDetail extends EntitySummary {
  component_id?: number | null;
  community_id?: number | null;
  core_number?: number | null;
  entity_types: string[];
  aliases: AliasRecord[];
}

export interface NeighborSummary extends EntitySummary {
  edge_key: string;
  start_id: string;
  end_id: string;
  description: string;
  occurrence_count: number;
  entity_evidence_count?: number;
  relationship_source_shards: string[];
  join_keys: string[];
}

export interface NeighborPage {
  items: NeighborSummary[];
  next_cursor?: string | null;
  total: number;
  graph_version: string;
  truncated: boolean;
}

export interface NeighborGroup {
  key: string;
  count: number;
}

export interface NeighborGroupPage {
  entity_id: string;
  total_neighbors: number;
  groups: NeighborGroup[];
  graph_version: string;
}

export interface EvidenceItem {
  object_key: string;
  object_kind: "entity" | "relation";
  chunk_id: string;
  document_id: string;
  file_path: string;
  content: string;
  tokens?: number | null;
  status: string;
  shard_id: string;
}

export interface EvidencePage {
  items: EvidenceItem[];
  total: number;
  returned: number;
  graph_version: string;
  truncated: boolean;
}

export interface QualitySummary {
  nodes: number;
  edges: number;
  isolated_nodes: number;
  degree_one_nodes: number;
  unresolved_refs: number;
  shard_count: number;
  graph_version: string;
}

export interface EntityPage {
  items: EntitySummary[];
  total: number;
  graph_version: string;
}

export interface ComponentSummary {
  component_id: number;
  nodes: number;
  is_largest: boolean;
}

export interface ComponentPage {
  items: ComponentSummary[];
  total: number;
  graph_version: string;
}

export interface ComponentCursorSummary {
  component_id: number;
  nodes: number;
  isolated_nodes: number;
  degree_one_nodes: number;
  min_degree: number;
  max_degree: number;
  is_largest: boolean;
}

export interface ComponentCursorFilters {
  min_nodes: number;
  max_nodes: number | null;
  shards: string[];
}

export interface ComponentCursorPage {
  items: ComponentCursorSummary[];
  total: number;
  next_cursor: string | null;
  truncated: boolean;
  graph_version: string;
  filters: ComponentCursorFilters;
}

export interface GraphSubset {
  nodes: Array<Record<string, unknown>>;
  edges: Array<Record<string, unknown>>;
  truncated: boolean;
  graph_version: string;
}

export interface QuerySubgraphNode {
  id: string;
  source_id: string;
  name: string;
  entity_type: string;
  degree: number;
  source_shards: string[];
  evidence_count: number;
  evidence_href: string;
  rank: number;
  graph_version: string;
}

export interface QuerySubgraphEdge {
  edge_key: string;
  start_id: string;
  end_id: string;
  description: string;
  evidence_count: number;
  occurrence_count?: number;
  relationship_source_shards?: string[];
  evidence_href: string;
  rank: number;
  graph_version: string;
}

export interface QuerySubgraphOptions {
  node_limit: number;
  edge_limit: number;
  max_hops: number;
}

export interface QuerySubgraphResponse extends QuerySubgraphOptions {
  query: string;
  graph_version: string;
  nodes: QuerySubgraphNode[];
  edges: QuerySubgraphEdge[];
  truncated: boolean;
  truncation_reasons: Array<
    "seed_limit" | "node_limit" | "edge_limit" | "neighbor_page"
  >;
}

export interface GraphHealth {
  status: "ok" | "degraded";
  graph_version: string;
  evidence_available: boolean;
  detail: string;
}

export interface LiveResponse {
  status: "ok";
  graph_version: string;
}

export type ReadinessStatus = "ok" | "degraded" | "busy" | "unavailable";
export type SchemaStatus = "ok" | "warning" | "failed" | "not_initialized";

export interface ReadinessResponse {
  status: ReadinessStatus;
  ready: boolean;
  graph_version: string;
  sync_in_progress: boolean;
  schema_initialized: boolean;
  schema_status: SchemaStatus;
  schema_warnings: string[];
  schema_error: string;
  detail: string;
}

export type EvidenceStatus = "missing" | "fallback" | "unresolved" | "resolved";
export type QualityConflict =
  | "name"
  | "entity_type"
  | "description"
  | "shards"
  | "keywords";
export type QualityReviewStatus =
  | "unreviewed"
  | "needs_review"
  | "approved"
  | "quarantined";

export interface QualityEntity extends EntitySummary {
  component_id?: number | null;
  community_id?: number | null;
  core_number?: number | null;
  entity_types: string[];
  evidence_status: EvidenceStatus;
  evidence_fallback: boolean;
  unresolved_evidence: boolean;
  has_conflicts: boolean;
  conflicts: QualityConflict[];
  review_status: QualityReviewStatus;
  review_reason: string;
  reviewed_by: string;
  reviewed_at: string;
  quarantined: boolean;
  quarantine_status: string;
  quarantine_reason: string;
  quarantined_at: string;
}

export interface QualityEntityFilters {
  text: string;
  degrees: number[];
  evidence_statuses: EvidenceStatus[];
  conflicts: QualityConflict[];
  conflict_only: boolean;
  review_statuses: QualityReviewStatus[];
  quarantined: boolean | null;
  shards: string[];
}

export interface QualityEntityPage {
  items: QualityEntity[];
  total: number;
  next_cursor: string | null;
  truncated: boolean;
  graph_version: string;
  filters: QualityEntityFilters;
}

export interface EntityReviewPayload {
  review_status: QualityReviewStatus;
  quarantined: boolean;
  note: string;
}

export interface MetricsTextResponse {
  checked_at: string;
  latency_ms: number;
  text: string;
}

export interface DocumentChunk {
  chunk_id: string;
  content: string;
  tokens?: number | null;
}

export interface DocumentDetail {
  document_id: string;
  file_path: string;
  shard_id: string;
  title: string;
  chunk_count: number;
  content_markdown: string;
  chunks: DocumentChunk[];
  graph_version: string;
  has_assets_dir: boolean;
}

export interface DocumentLookupTarget {
  documentId?: string;
  filePath?: string;
  shardId?: string | null;
  highlightChunkId?: string;
}

export interface MetricsSummary {
  available: boolean;
  checked_at: string;
  latency_ms: number;
  ready?: boolean;
  sync_in_progress?: boolean;
  uptime_seconds?: number;
  request_count: number;
  route_count: number;
  error_count: number;
  detail: string;
}
