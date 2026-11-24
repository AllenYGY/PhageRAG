import { FormEvent, useEffect, useMemo, useState } from "react";

import { api, summarizeMetrics } from "./api";
import { GraphCanvas } from "./components/GraphCanvas";
import { HierarchyBrowser } from "./components/HierarchyBrowser";
import { QuerySubgraph } from "./components/QuerySubgraph";
import { RagSearchPanel } from "./components/RagSearchPanel";
import { TopologyOverviewPanel } from "./components/TopologyOverviewPanel";
import {
  ComponentCursorList,
  ComponentFilterControls,
  EntityReviewForm,
  QualityEntityDetails,
  QualityEntityList,
  QualityFilterControls
} from "./components/QualityControls";
import { useLocale } from "./locale";
import type { Message } from "./locale";
import type {
  ComponentCursorFilters,
  ComponentCursorPage,
  ComponentCursorSummary,
  EntityDetail,
  EntityReviewPayload,
  EntitySummary,
  EvidencePage,
  GraphEdge,
  GraphNode,
  GraphSubset,
  LiveResponse,
  MetricsSummary,
  NeighborGroupPage,
  NeighborPage,
  OverviewResponse,
  QualityEntity,
  QualityEntityFilters,
  QualityEntityPage,
  QualitySummary,
  ReadinessResponse,
  SearchResult
} from "./types";

type ViewKind =
  | "overview"
  | "entity"
  | "community"
  | "components"
  | "component"
  | "hierarchy"
  | "query"
  | "rag"
  | "core"
  | "audit";

interface CurrentView {
  kind: ViewKind;
  title: Message;
  subtitle: Message;
}

interface EntityLoadOptions {
  keepView?: boolean;
  openEvidence?: boolean;
  graphVersion?: string;
  quality?: QualityEntity;
}

const GRAPH_CHANGED: Message = [
  "图谱版本已更新，请重新打开层级浏览。",
  "The published graph has changed. Reopen the hierarchy to continue."
];

const EMPTY_VIEW: CurrentView = {
  kind: "overview",
  title: ["图谱拓扑总览", "Graph overview"],
  subtitle: [
    "查看全库拓扑统计、节点度分布、连通分量与分片覆盖情况。",
    "Inspect global topology statistics, node degree distribution, connected components, and shard coverage."
  ]
};

const HIERARCHY_VIEW: CurrentView = {
  kind: "hierarchy",
  title: ["层级浏览", "Hierarchy"],
  subtitle: ["沿连通分量与社区找到实体和原文证据。", "Browse components and communities to find entities and their source evidence."]
};

const QUERY_SUBGRAPH_VIEW: CurrentView = {
  kind: "query",
  title: ["查询子图", "Query subgraph"],
  subtitle: [
    "从主题或实体出发，在有界范围内查看相关节点、关系与证据。",
    "Start from a topic or entity to inspect relevant nodes, relationships, and evidence within a bounded graph."
  ]
};

const RAG_SEARCH_VIEW: CurrentView = {
  kind: "rag",
  title: ["8 分片并发检索", "8-Shard RAG Search"],
  subtitle: [
    "并发检索 8 个 LightRAG 分片并汇总答案与文献引用，可一键联动知识图谱子图。",
    "Query all 8 LightRAG shards concurrently with cited answers and one-click KG subgraph exploration."
  ]
};

function knownGraphVersion(value: string | undefined): string | undefined {
  return value && !["unknown", "unavailable", "unpublished"].includes(value) ? value : undefined;
}

function defaultQualityFilters(): QualityEntityFilters {
  return {
    text: "",
    degrees: [0, 1],
    evidence_statuses: [],
    conflicts: [],
    conflict_only: false,
    review_statuses: [],
    quarantined: null,
    shards: []
  };
}

const DEFAULT_COMPONENT_FILTERS: ComponentCursorFilters = {
  min_nodes: 1,
  max_nodes: 100,
  shards: []
};

function failure(zh: string, en: string, error: unknown): Message {
  return error instanceof Error
    ? [`${zh}：${error.message}`, `${en}: ${error.message}`]
    : [zh, en];
}

function combineMessages(messages: Message[]): Message | null {
  return messages.length ? [
    messages.map(([zh]) => zh).join(" · "),
    messages.map(([, en]) => en).join(" · ")
  ] : null;
}

function cloneQualityFilters(filters: QualityEntityFilters): QualityEntityFilters {
  return {
    ...filters,
    degrees: [...filters.degrees],
    evidence_statuses: [...filters.evidence_statuses],
    conflicts: [...filters.conflicts],
    review_statuses: [...filters.review_statuses],
    shards: [...filters.shards]
  };
}

const SEARCH_REASON_LABELS: Record<SearchResult["match_reason"], Message> = {
  exact_id: ["精确 ID", "Exact ID"],
  exact_name: ["精确名称", "Exact name"],
  alias: ["已核验别名", "Verified alias"],
  fulltext: ["全文", "Full text"],
  semantic: ["语义", "Semantic"]
};

function communityTitle(id: number, label?: string): Message {
  return label && label !== `Community ${id}`
    ? [label, label]
    : [`社区 ${id}`, `Community ${id}`];
}

const ALIAS_RELATIONSHIPS: Record<EntityDetail["aliases"][number]["relationship"], Message> = {
  exact: ["精确同义", "Exact synonym"],
  abbreviation: ["缩写", "Abbreviation"],
  broader: ["上位概念", "Broader concept"],
  narrower: ["下位概念", "Narrower concept"],
  related: ["相关概念", "Related concept"]
};

const EVIDENCE_STATUSES: Record<string, Message> = {
  resolved: ["已解析", "Resolved"],
  missing_chunk: ["缺少文本片段", "Missing chunk"],
  missing_document: ["缺少原始文档", "Missing document"],
  missing_status: ["缺少文档状态", "Missing document status"],
  pending: ["待处理", "Pending"],
  processing: ["处理中", "Processing"],
  failed: ["处理失败", "Failed"]
};

function nodeFromEntity(entity: EntitySummary | EntityDetail): GraphNode {
  const detail = "component_id" in entity ? entity : undefined;
  return {
    id: entity.id,
    label: entity.name || entity.source_id,
    name: entity.name,
    source_id: entity.source_id,
    entity_type: entity.entity_type,
    entity_types: "entity_types" in entity ? entity.entity_types : undefined,
    degree: entity.degree,
    community_id: detail?.community_id ?? undefined,
    component_id: detail?.component_id ?? undefined,
    core_number: detail?.core_number ?? undefined,
    source_shards: entity.source_shards,
    evidence_count: entity.evidence_count,
    kind: "entity"
  };
}

function graphFromOverview(overview: OverviewResponse): { nodes: GraphNode[]; edges: GraphEdge[] } {
  return {
    nodes: overview.nodes.map((item) => ({
      id: String(item.id),
      label: String(item.label || item.id),
      name: String(item.label || item.id),
      nodes: Number(item.nodes || 0),
      community_id: Number(item.community_id),
      representatives: Array.isArray(item.representatives)
        ? (item.representatives as GraphNode["representatives"])
        : [],
      kind: "community",
      x: Number(item.x || 0),
      y: Number(item.y || 0)
    })),
    edges: overview.edges.map((item) => ({
      id: String(item.id),
      source: String(item.source),
      target: String(item.target),
      weight: Number(item.weight || 1)
    }))
  };
}

function graphFromSubset(subset: GraphSubset): { nodes: GraphNode[]; edges: GraphEdge[] } {
  return {
    nodes: subset.nodes.map((item) => {
      const sourceId = String(item.source_id || item.id);
      return {
        id: String(item.id),
        label: String(item.name || sourceId),
        name: String(item.name || sourceId),
        source_id: sourceId,
        entity_type: String(item.entity_type || ""),
        degree: Number(item.degree || 0),
        community_id:
          typeof item.community_id === "number" ? Number(item.community_id) : undefined,
        component_id:
          typeof item.component_id === "number" ? Number(item.component_id) : undefined,
        core_number:
          typeof item.core_number === "number" ? Number(item.core_number) : undefined,
        source_shards: Array.isArray(item.source_shards)
          ? (item.source_shards as string[])
          : [],
        evidence_count: Number(item.evidence_count || 0),
        kind: "entity"
      };
    }),
    edges: subset.edges.map((item) => ({
      id: String(item.id || item.edge_key),
      source: String(item.source || item.start_id),
      target: String(item.target || item.end_id),
      description: String(item.description || ""),
      keywords: String(item.keywords || ""),
      average_weight:
        typeof item.average_weight === "number"
          ? Number(item.average_weight)
          : undefined,
      occurrence_count: Number(item.occurrence_count || 0),
      evidence_count: Number(item.evidence_count || 0),
      relationship_source_shards: Array.isArray(item.relationship_source_shards)
        ? (item.relationship_source_shards as string[])
        : [],
      join_keys: Array.isArray(item.join_keys) ? (item.join_keys as string[]) : []
    }))
  };
}

function localGraph(
  entity: EntityDetail,
  neighbors: NeighborPage
): { nodes: GraphNode[]; edges: GraphEdge[] } {
  const center = nodeFromEntity(entity);
  const nodes = [
    center,
    ...neighbors.items.map((item) => ({
      id: item.id,
      label: item.name || item.source_id,
      name: item.name,
      source_id: item.source_id,
      entity_type: item.entity_type,
      degree: item.degree,
      source_shards: item.source_shards,
      evidence_count: item.evidence_count,
      kind: "entity" as const
    }))
  ];
  return {
    nodes,
    edges: neighbors.items.map((item) => ({
      id: item.edge_key,
      source: item.start_id,
      target: item.end_id,
      description: item.description,
      occurrence_count: item.occurrence_count,
      evidence_count: item.evidence_count,
      relationship_source_shards: item.relationship_source_shards ?? [],
      join_keys: item.join_keys ?? []
    }))
  };
}

export default function App() {
  const { locale, setLocale, t, message, formatNumber } = useLocale();
  const formatMetric = (value: number | undefined, suffix = "") =>
    value === undefined ? "—" : `${formatNumber(value)}${suffix}`;
  const [live, setLive] = useState<LiveResponse | null>(null);
  const [readiness, setReadiness] = useState<ReadinessResponse | null>(null);
  const [metrics, setMetrics] = useState<MetricsSummary | null>(null);
  const [statusError, setStatusError] = useState<Message | null>(null);
  const [stats, setStats] = useState<QualitySummary | null>(null);
  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [graph, setGraph] = useState<{ nodes: GraphNode[]; edges: GraphEdge[] }>({
    nodes: [],
    edges: []
  });
  const [queryLaunch, setQueryLaunch] = useState<{
    query: string;
    token: number;
  }>({ query: "", token: 0 });
  const [view, setView] = useState<CurrentView>(() => {
    const requested = new URLSearchParams(window.location.search).get("view");
    if (requested === "hierarchy") return HIERARCHY_VIEW;
    if (requested === "overview") return EMPTY_VIEW;
    if (requested === "rag") return RAG_SEARCH_VIEW;
    return QUERY_SUBGRAPH_VIEW;
  });
  const [search, setSearch] = useState("");
  const [searchResults, setSearchResults] = useState<SearchResult[]>([]);
  const [completedSearch, setCompletedSearch] = useState("");
  const [searching, setSearching] = useState(false);
  const [selectedNode, setSelectedNode] = useState<GraphNode | null>(null);
  const [selectedEdge, setSelectedEdge] = useState<GraphEdge | null>(null);
  const [entityDetail, setEntityDetail] = useState<EntityDetail | null>(null);
  const [neighborPage, setNeighborPage] = useState<NeighborPage | null>(null);
  const [neighborGroups, setNeighborGroups] = useState<NeighborGroupPage | null>(null);
  const [evidence, setEvidence] = useState<EvidencePage | null>(null);
  const [evidenceTitle, setEvidenceTitle] = useState<Message>(["", ""]);
  const [qualityFilterDraft, setQualityFilterDraft] = useState<QualityEntityFilters>(
    defaultQualityFilters
  );
  const [qualityFilters, setQualityFilters] = useState<QualityEntityFilters>(
    defaultQualityFilters
  );
  const [qualityPage, setQualityPage] = useState<QualityEntityPage | null>(null);
  const [qualityCursor, setQualityCursor] = useState<string | null>(null);
  const [qualityCursorStack, setQualityCursorStack] = useState<Array<string | null>>([]);
  const [selectedQualityEntity, setSelectedQualityEntity] =
    useState<QualityEntity | null>(null);
  const [reviewing, setReviewing] = useState(false);
  const [reviewNotice, setReviewNotice] = useState<Message | null>(null);
  const [componentFilterDraft, setComponentFilterDraft] =
    useState<ComponentCursorFilters>(DEFAULT_COMPONENT_FILTERS);
  const [componentFilters, setComponentFilters] =
    useState<ComponentCursorFilters>(DEFAULT_COMPONENT_FILTERS);
  const [componentPage, setComponentPage] = useState<ComponentCursorPage | null>(
    null
  );
  const [componentCursor, setComponentCursor] = useState<string | null>(null);
  const [componentCursorStack, setComponentCursorStack] = useState<
    Array<string | null>
  >([]);
  const [selectedComponentId, setSelectedComponentId] = useState<number | null>(
    null
  );
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<Message | null>(null);
  const [budgetNotice, setBudgetNotice] = useState<Message | null>(null);
  const [typeFilter, setTypeFilter] = useState("");
  const [shardFilter, setShardFilter] = useState("");

  const refreshOperationalStatus = async () => {
    const [liveResult, readinessResult, metricsResult] = await Promise.allSettled([
      api.live(),
      api.ready(),
      api.metrics()
    ]);
    const failures: Message[] = [];
    if (liveResult.status === "fulfilled") {
      setLive(liveResult.value);
    } else {
      setLive(null);
      failures.push(failure("API 存活检查失败", "API liveness check failed", liveResult.reason));
    }
    if (readinessResult.status === "fulfilled") {
      setReadiness(readinessResult.value);
    } else {
      setReadiness(null);
      failures.push(failure("就绪检查失败", "Readiness check failed", readinessResult.reason));
    }
    if (metricsResult.status === "fulfilled") {
      setMetrics(summarizeMetrics(metricsResult.value));
    } else {
      setMetrics({
        available: false,
        checked_at: new Date().toISOString(),
        latency_ms: 0,
        request_count: 0,
        route_count: 0,
        error_count: 0,
        detail: ""
      });
      failures.push(failure("运行指标不可用", "Service metrics unavailable", metricsResult.reason));
    }
    setStatusError(combineMessages(failures));
  };

  const loadOverview = async () => {
    setLoading(true);
    setError(null);
    try {
      const overviewResult = await api.overview();
      setOverview(overviewResult);
      setGraph(graphFromOverview(overviewResult));
    } catch (overviewError) {
      setError(
        failure(
          "社区图加载失败",
          "Could not load the community map",
          overviewError
        )
      );
    } finally {
      setLoading(false);
    }
  };

  const loadInitial = async () => {
    setError(null);
    const statusPromise = refreshOperationalStatus();
    const statsResult = await Promise.allSettled([api.stats()]);
    const failures: Message[] = [];
    if (statsResult[0].status === "fulfilled") {
      setStats(statsResult[0].value);
    } else {
      failures.push(failure("图谱统计加载失败", "Could not load graph statistics", statsResult[0].reason));
    }
    if (failures.length) {
      setError(combineMessages(failures));
    }
    await statusPromise;
  };

  useEffect(() => {
    void loadInitial();
    if (view.kind === "overview") {
      void loadOverview();
    }
  }, []);

  useEffect(() => {
    const url = new URL(window.location.href);
    const requested = url.searchParams.get("view");
    const target =
      view.kind === "hierarchy"
        ? "hierarchy"
        : view.kind === "query"
          ? "query-subgraph"
          : view.kind === "rag"
            ? "rag"
            : view.kind === "overview"
              ? "overview"
              : null;
    if (target && requested !== target) {
      url.searchParams.set("view", target);
    } else if (
      !target &&
      (requested === "hierarchy" ||
        requested === "query-subgraph" ||
        requested === "rag" ||
        requested === "overview")
    ) {
      url.searchParams.delete("view");
    } else {
      return;
    }
    window.history.replaceState(window.history.state, "", url);
  }, [view.kind]);

  const filteredGraph = useMemo(() => {
    if (!typeFilter && !shardFilter) {
      return graph;
    }
    const visibleNodes = graph.nodes.filter((node) => {
      if (node.kind === "community") {
        return true;
      }
      if (typeFilter && node.entity_type !== typeFilter) {
        return false;
      }
      if (shardFilter && !(node.source_shards || []).includes(shardFilter)) {
        return false;
      }
      return true;
    });
    const visibleIds = new Set(visibleNodes.map((node) => node.id));
    return {
      nodes: visibleNodes,
      edges: graph.edges.filter(
        (edge) => visibleIds.has(edge.source) && visibleIds.has(edge.target)
      )
    };
  }, [graph, shardFilter, typeFilter]);

  const entityTypes = useMemo(
    () =>
      Array.from(
        new Set(
          graph.nodes
            .filter((node) => node.kind === "entity" && node.entity_type)
            .map((node) => node.entity_type as string)
        )
      ).sort((left, right) => left.localeCompare(right, "zh-CN")
    ),
    [graph.nodes]
  );
  const sourceShards = useMemo(
    () =>
      Array.from(
        new Set(graph.nodes.flatMap((node) => node.source_shards || []))
      ).sort(),
    [graph.nodes]
  );
  const entityFiltersAvailable = useMemo(
    () => graph.nodes.some((node) => node.kind === "entity"),
    [graph.nodes]
  );
  const readyVersion = knownGraphVersion(readiness?.graph_version);
  const statsVersion = knownGraphVersion(stats?.graph_version);
  const graphVersion = readyVersion ?? statsVersion;
  const readinessVersionLag = Boolean(readyVersion && statsVersion && readyVersion !== statsVersion);
  const analysisBehind =
    Boolean(overview && graphVersion) &&
    overview?.graph_version !== graphVersion;
  const readinessLabel =
    readiness?.status === "ok"
      ? t("已就绪", "Ready")
      : readiness?.status === "busy"
        ? t("同步中", "Syncing")
        : readiness?.status === "degraded"
          ? t("服务受限", "Degraded")
          : readiness
            ? t("未就绪", "Not ready")
            : live
              ? t("API 在线", "API online")
              : statusError
                ? t("服务离线", "Offline")
                : t("检查中", "Checking");
  const showGraph =
    view.kind !== "overview" &&
    view.kind !== "components" &&
    view.kind !== "hierarchy" &&
    view.kind !== "query" &&
    view.kind !== "rag" &&
    (view.kind !== "audit" || Boolean(selectedNode || selectedEdge));

  const submitSearch = async (event: FormEvent) => {
    event.preventDefault();
    const query = search.trim();
    setCompletedSearch("");
    setSearchResults([]);
    if (!query) {
      return;
    }
    setSearching(true);
    setError(null);
    try {
      const payload = await api.search(query);
      setSearchResults(payload.items);
      setCompletedSearch(query);
    } catch (searchError) {
      setError(failure("搜索失败", "Search failed", searchError));
    } finally {
      setSearching(false);
    }
  };

  const loadEntity = async (
    identifier: string,
    options: EntityLoadOptions = {}
  ) => {
    setLoading(true);
    setError(null);
    setBudgetNotice(null);
    setReviewNotice(null);
    setEvidence(null);
    setSelectedEdge(null);
    if (!options.quality) {
      setSelectedQualityEntity(null);
    }
    try {
      const [entity, neighbors, groups] = await Promise.all([
        api.entity(identifier),
        api.neighbors(identifier, null, "degree", 30),
        api.neighborGroups(identifier)
      ]);
      if (options.graphVersion && (
        neighbors.graph_version !== options.graphVersion || groups.graph_version !== options.graphVersion
      )) {
        setEntityDetail(null);
        setSelectedNode(null);
        setError(GRAPH_CHANGED);
        return;
      }
      setEntityDetail(entity);
      setSelectedNode(nodeFromEntity(entity));
      if (options.quality) {
        setSelectedQualityEntity(options.quality);
      }
      setNeighborPage(neighbors);
      setNeighborGroups(groups);
      setGraph(localGraph(entity, neighbors));
      if (!options.keepView) {
        setView({
          kind: "entity",
          title: [entity.name || entity.source_id, entity.name || entity.source_id],
          subtitle: [
            `${entity.entity_type || t("未分类实体", "Unclassified entity")} · ${formatNumber(entity.degree)} 个邻居`,
            `${entity.entity_type || "Unclassified entity"} · ${formatNumber(entity.degree)} ${entity.degree === 1 ? "neighbor" : "neighbors"}`
          ]
        });
      }
      setSearchResults([]);
      if (neighbors.truncated) {
        const shown = formatNumber(neighbors.items.length);
        const total = formatNumber(neighbors.total);
        setBudgetNotice([
          `已显示 ${total} 个邻居中的前 ${shown} 个。画布上限为 500 个节点。`,
          `Showing the first ${shown} of ${total} neighbors. The canvas supports up to 500 nodes.`
        ]);
      }
      if (options.openEvidence) {
        document.getElementById("object-inspector")?.focus();
        await inspectEntityEvidence(entity, options.graphVersion);
      }
    } catch (loadError) {
      setError(failure("实体加载失败", "Could not load the entity", loadError));
    } finally {
      setLoading(false);
    }
  };

  const loadMoreNeighbors = async () => {
    if (!entityDetail || !neighborPage?.next_cursor) {
      return;
    }
    setLoading(true);
    try {
      const remainingNodes = Math.max(0, 500 - graph.nodes.length);
      const remainingEdges = Math.max(0, 1_500 - graph.edges.length);
      if (remainingNodes === 0 || remainingEdges === 0) {
        setBudgetNotice([
          "画布已达到节点或边上限，可返回上一级重新筛选。",
          "The canvas has reached its node or edge limit. Go back to refine the view."
        ]);
        return;
      }
      const next = await api.neighbors(
        entityDetail.source_id,
        neighborPage.next_cursor,
        "degree",
        Math.min(50, remainingNodes)
      );
      setNeighborPage(next);
      setGraph((current) => {
        const knownNodes = new Set(current.nodes.map((node) => node.id));
        const knownEdges = new Set(current.edges.map((edge) => edge.id));
        const addedNodes: GraphNode[] = [];
        const addedEdges: GraphEdge[] = [];
        for (const item of next.items) {
          if (
            !knownNodes.has(item.id) &&
            current.nodes.length + addedNodes.length < 500
          ) {
            knownNodes.add(item.id);
            addedNodes.push({
              id: item.id,
              label: item.name || item.source_id,
              name: item.name,
              source_id: item.source_id,
              entity_type: item.entity_type,
              degree: item.degree,
              source_shards: item.source_shards,
              evidence_count: item.evidence_count,
              kind: "entity"
            });
          }
          if (
            knownNodes.has(item.start_id) &&
            knownNodes.has(item.end_id) &&
            !knownEdges.has(item.edge_key) &&
            current.edges.length + addedEdges.length < 1_500
          ) {
            knownEdges.add(item.edge_key);
            addedEdges.push({
              id: item.edge_key,
              source: item.start_id,
              target: item.end_id,
              description: item.description,
              occurrence_count: item.occurrence_count,
              evidence_count: item.evidence_count,
              relationship_source_shards: item.relationship_source_shards ?? [],
              join_keys: item.join_keys ?? []
            });
          }
        }
        return {
          nodes: [...current.nodes, ...addedNodes],
          edges: [...current.edges, ...addedEdges]
        };
      });
      if (next.truncated) {
        const shown = formatNumber(Math.min(500, graph.nodes.length + next.items.length));
        setBudgetNotice([
          `还有更多邻居。当前画布 ${shown} / 500 个节点。`,
          `More neighbors are available. Canvas capacity: ${shown} / 500 nodes.`
        ]);
      } else {
        setBudgetNotice(null);
      }
    } catch (loadError) {
      setError(failure("更多邻居加载失败", "Could not load more neighbors", loadError));
    } finally {
      setLoading(false);
    }
  };

  const loadCommunity = async (communityId: number, label?: string) => {
    setLoading(true);
    setError(null);
    setBudgetNotice(null);
    setSelectedEdge(null);
    setEvidence(null);
    try {
      const subset = await api.community(communityId, overview?.analysis_version);
      setGraph(graphFromSubset(subset));
      setEntityDetail(null);
      setSelectedNode(null);
      setSelectedQualityEntity(null);
      setSelectedComponentId(null);
      setNeighborPage(null);
      setView({
        kind: "community",
        title: communityTitle(communityId, label),
        subtitle: [
          `${formatNumber(subset.nodes.length)} 个代表实体`,
          `Representative entities: ${formatNumber(subset.nodes.length)}`
        ]
      });
      if (subset.truncated) {
        setBudgetNotice([
          "该社区超过画布上限，当前显示优先选出的代表实体。",
          "This community exceeds the canvas limit. Showing its highest-priority representative entities."
        ]);
      }
    } catch (loadError) {
      setError(failure("社区加载失败", "Could not load the community", loadError));
    } finally {
      setLoading(false);
    }
  };

  const loadQualityPage = async (
    cursor: string | null,
    filters: QualityEntityFilters
  ) => {
    setLoading(true);
    setError(null);
    setBudgetNotice(null);
    setReviewNotice(null);
    setSelectedNode(null);
    setSelectedEdge(null);
    setSelectedQualityEntity(null);
    setEntityDetail(null);
    setNeighborPage(null);
    setNeighborGroups(null);
    setEvidence(null);
    try {
      const page = await api.qualityEntities(filters, cursor, 50);
      setQualityPage(page);
      setQualityCursor(cursor);
      setView({
        kind: "audit",
        title: ["实体质量审计", "Entity quality audit"],
        subtitle: [
          `${formatNumber(page.total)} 个匹配实体 · 当前页 ${formatNumber(page.items.length)} 个`,
          `Matching entities: ${formatNumber(page.total)} · On this page: ${formatNumber(page.items.length)}`
        ]
      });
      setGraph({
        nodes: page.items.map((item) => nodeFromEntity(item)),
        edges: []
      });
    } catch (loadError) {
      setError(failure("审计数据加载失败", "Could not load audit records", loadError));
    } finally {
      setLoading(false);
    }
  };

  const openQualityAudit = async () => {
    const applied = cloneQualityFilters(qualityFilterDraft);
    setQualityFilters(applied);
    setQualityCursorStack([]);
    await loadQualityPage(null, applied);
  };

  const applyQualityFilters = async () => {
    const applied = cloneQualityFilters(qualityFilterDraft);
    setQualityFilters(applied);
    setQualityCursorStack([]);
    await loadQualityPage(null, applied);
  };

  const resetQualityFilters = async () => {
    const reset = defaultQualityFilters();
    setQualityFilterDraft(reset);
    setQualityFilters(reset);
    setQualityCursorStack([]);
    await loadQualityPage(null, reset);
  };

  const nextQualityPage = async () => {
    if (!qualityPage?.next_cursor) {
      return;
    }
    setQualityCursorStack((current) => [...current, qualityCursor]);
    await loadQualityPage(qualityPage.next_cursor, qualityFilters);
  };

  const previousQualityPage = async () => {
    if (qualityCursorStack.length === 0) {
      return;
    }
    const previous = qualityCursorStack[qualityCursorStack.length - 1];
    setQualityCursorStack((current) => current.slice(0, -1));
    await loadQualityPage(previous, qualityFilters);
  };

  const inspectQualityEntity = (entity: QualityEntity) => {
    setSelectedQualityEntity(entity);
    void loadEntity(entity.source_id, {
      keepView: true,
      quality: entity
    });
  };

  const submitEntityReview = async (
    payload: EntityReviewPayload,
    adminToken: string
  ) => {
    if (!selectedQualityEntity) {
      return;
    }
    setReviewing(true);
    setError(null);
    setReviewNotice(null);
    try {
      const updated = await api.reviewEntity(
        selectedQualityEntity.source_id,
        payload,
        adminToken
      );
      const merged = {
        ...selectedQualityEntity,
        ...updated
      };
      setSelectedQualityEntity(merged);
      setQualityPage((current) =>
        current
          ? {
              ...current,
              items: current.items.map((item) =>
                item.id === merged.id ? merged : item
              )
            }
          : current
      );
      setReviewNotice(["审核已保存。", "Review saved."]);
    } catch (reviewError) {
      setError(failure("审核提交失败", "Could not save the review", reviewError));
    } finally {
      setReviewing(false);
    }
  };

  const loadComponent = async (componentId: number) => {
    setLoading(true);
    setError(null);
    setBudgetNotice(null);
    setSelectedNode(null);
    setSelectedEdge(null);
    setEvidence(null);
    setSelectedQualityEntity(null);
    setSelectedComponentId(componentId);
    try {
      const subset = await api.component(componentId, componentFilters.shards);
      const shardScope = componentFilters.shards.join(", ");
      const shown = formatNumber(subset.nodes.length);
      setGraph(graphFromSubset(subset));
      setTypeFilter("");
      setShardFilter("");
      setEntityDetail(null);
      setNeighborPage(null);
      setView({
        kind: "component",
        title: [`连通分量 ${componentId}`, `Component ${componentId}`],
        subtitle: shardScope
          ? [`来源分片 ${shardScope} · 首批 ${shown} 个实体`, `Source shards ${shardScope} · First ${shown} entities`]
          : [`首批 ${shown} 个实体`, `First ${shown} entities`]
      });
      if (subset.truncated) {
        setBudgetNotice([
          "该连通分量超过画布上限，当前显示优先选出的代表节点和边。",
          "This component exceeds the canvas limit. Showing its highest-priority representative nodes and edges."
        ]);
      }
    } catch (loadError) {
      setError(failure("连通分量加载失败", "Could not load the component", loadError));
    } finally {
      setLoading(false);
    }
  };

  const loadComponentPage = async (
    cursor: string | null,
    filters: ComponentCursorFilters,
    cursorStack = componentCursorStack
  ) => {
    setLoading(true);
    setError(null);
    setBudgetNotice(null);
    setSelectedNode(null);
    setSelectedEdge(null);
    setSelectedQualityEntity(null);
    setEntityDetail(null);
    setNeighborPage(null);
    try {
      const page = await api.componentIndex(filters, cursor, 50);
      setComponentPage(page);
      setComponentFilters({ ...filters, ...page.filters });
      setComponentCursor(cursor);
      setComponentCursorStack(cursorStack);
      setSelectedComponentId(null);
      setGraph({ nodes: [], edges: [] });
      setView({
        kind: "components",
        title: ["连通分量索引", "Connected component index"],
        subtitle: [
          `${formatNumber(page.total)} 个匹配分量 · 当前页 ${formatNumber(page.items.length)} 个`,
          `Matching components: ${formatNumber(page.total)} · On this page: ${formatNumber(page.items.length)}`
        ]
      });
    } catch (loadError) {
      setError(failure("组件列表加载失败", "Could not load the component index", loadError));
    } finally {
      setLoading(false);
    }
  };

  const openComponentIndex = async () => {
    await loadComponentPage(null, componentFilterDraft, []);
  };

  const resetComponentFilters = async () => {
    const reset = {
      ...DEFAULT_COMPONENT_FILTERS,
      shards: [] as string[]
    };
    setComponentFilterDraft(reset);
    await loadComponentPage(null, reset, []);
  };

  const nextComponentPage = async () => {
    if (!componentPage?.next_cursor) {
      return;
    }
    await loadComponentPage(componentPage.next_cursor, componentFilters, [
      ...componentCursorStack,
      componentCursor
    ]);
  };

  const previousComponentPage = async () => {
    if (componentCursorStack.length === 0) {
      return;
    }
    const previous = componentCursorStack[componentCursorStack.length - 1];
    await loadComponentPage(previous, componentFilters, componentCursorStack.slice(0, -1));
  };

  const selectComponent = (component: ComponentCursorSummary) => {
    void loadComponent(component.component_id);
  };

  const loadCoreSkeleton = async () => {
    setLoading(true);
    setError(null);
    setBudgetNotice(null);
    setSelectedNode(null);
    setSelectedEdge(null);
    setEvidence(null);
    setSelectedQualityEntity(null);
    setSelectedComponentId(null);
    try {
      const subset = await api.core(2);
      setGraph(graphFromSubset(subset));
      setEntityDetail(null);
      setNeighborPage(null);
      setView({
        kind: "core",
        title: ["2-core 结构骨架", "2-core skeleton"],
        subtitle: [
          `${formatNumber(subset.nodes.length)} 个高核心度实体`,
          `High-coreness entities: ${formatNumber(subset.nodes.length)}`
        ]
      });
      if (subset.truncated) {
        setBudgetNotice([
          "2-core 超过画布上限，当前按核心度和度数优先显示节点。",
          "The 2-core exceeds the canvas limit. Nodes are prioritized by coreness and degree."
        ]);
      }
    } catch (loadError) {
      setError(failure("核心骨架加载失败", "Could not load the core skeleton", loadError));
    } finally {
      setLoading(false);
    }
  };

  const returnOverview = () => {
    setTypeFilter("");
    setShardFilter("");
    setEntityDetail(null);
    setNeighborPage(null);
    setNeighborGroups(null);
    setSelectedNode(null);
    setSelectedEdge(null);
    setEvidence(null);
    setSelectedQualityEntity(null);
    setSelectedComponentId(null);
    setComponentPage(null);
    setReviewNotice(null);
    setBudgetNotice(null);
    setView(EMPTY_VIEW);
    if (overview) {
      setGraph(graphFromOverview(overview));
    } else {
      void loadOverview();
    }
  };

  const openHierarchy = () => {
    if (view.kind === "hierarchy") return;
    setEntityDetail(null);
    setNeighborPage(null);
    setNeighborGroups(null);
    setSelectedNode(null);
    setSelectedEdge(null);
    setEvidence(null);
    setSelectedQualityEntity(null);
    setReviewNotice(null);
    setError(null);
    setView(HIERARCHY_VIEW);
  };

  const openRagSearch = () => {
    setEntityDetail(null);
    setNeighborPage(null);
    setNeighborGroups(null);
    setSelectedNode(null);
    setSelectedEdge(null);
    setEvidence(null);
    setSelectedQualityEntity(null);
    setReviewNotice(null);
    setBudgetNotice(null);
    setError(null);
    setView(RAG_SEARCH_VIEW);
  };

  const openQuerySubgraph = (queryToOpen?: string) => {
    setEntityDetail(null);
    setNeighborPage(null);
    setNeighborGroups(null);
    setSelectedNode(null);
    setSelectedEdge(null);
    setEvidence(null);
    setSelectedQualityEntity(null);
    setReviewNotice(null);
    setBudgetNotice(null);
    setError(null);
    setView(QUERY_SUBGRAPH_VIEW);
    setCompletedSearch("");
    if (queryToOpen) {
      setQueryLaunch((current) => ({
        query: queryToOpen,
        token: current.token + 1
      }));
    }
  };

  const inspectEntityEvidence = async (entity: EntityDetail, expectedVersion?: string) => {
    setLoading(true);
    try {
      const payload = await api.entityEvidence(
        entity.source_id,
        0,
        50,
        expectedVersion
      );
      if (expectedVersion && payload.graph_version !== expectedVersion) {
        setEvidence(null);
        setError(GRAPH_CHANGED);
        return;
      }
      setEvidence(payload);
      setEvidenceTitle([`${entity.name} · 实体原文证据`, `${entity.name} · Source evidence`]);
    } catch (loadError) {
      setError(failure("证据加载失败", "Could not load evidence", loadError));
    } finally {
      setLoading(false);
    }
  };

  const inspectRelationshipEvidence = async (edge: GraphEdge) => {
    setSelectedEdge(edge);
    setSelectedNode(null);
    setLoading(true);
    try {
      const payload = await api.relationshipEvidence(edge.id);
      setEvidence(payload);
      setEvidenceTitle(["关系原文证据", "Relationship evidence"]);
    } catch (loadError) {
      setError(failure("关系证据加载失败", "Could not load relationship evidence", loadError));
    } finally {
      setLoading(false);
    }
  };

  const handleNodeClick = (node: GraphNode) => {
    setSelectedNode(node);
    setSelectedEdge(null);
    setEvidence(null);
    if (node.kind === "community" && node.community_id !== undefined) {
      void loadCommunity(node.community_id, node.label);
      return;
    }
    const qualityEntity =
      view.kind === "audit"
        ? qualityPage?.items.find(
            (item) => item.id === node.id || item.source_id === node.source_id
          )
        : undefined;
    if (qualityEntity) {
      inspectQualityEntity(qualityEntity);
      return;
    }
    void loadEntity(node.source_id || node.id);
  };

  return (
    <div className="app-shell">
      <a className="skip-link" href="#graph-workspace">{t("跳转到图谱", "Skip to the graph")}</a>
      <header className="topbar">
        <button type="button" className="brand-block" onClick={() => openQuerySubgraph()} aria-label={t("PhageRAG 图谱，打开实体探索", "PhageRAG Knowledge Atlas, open entity explorer")}>
          <span className="brand-mark" aria-hidden="true"><i /><i /><i /></span>
          <span className="brand-name"><strong>PhageRAG</strong><span>{t("知识图谱", "Knowledge Atlas")}</span></span>
        </button>
        <form
          className="search-form"
          role="search"
          onSubmit={submitSearch}
          onKeyDown={(event) => {
            if (event.key === "Escape") setCompletedSearch("");
          }}
        >
          <label className="sr-only" htmlFor="atlas-search">{t("搜索实体", "Search entities")}</label>
          <input
            id="atlas-search"
            value={search}
            onChange={(event) => {
              setSearch(event.target.value);
              setCompletedSearch("");
            }}
            placeholder={t("搜索实体、主题或缩写", "Search entities, topics, or abbreviations")}
            autoComplete="off"
          />
          <button type="submit" disabled={searching}>
            {searching ? t("检索中", "Searching") : t("检索", "Search")}
          </button>
          {completedSearch && (
            <div className="search-results" aria-label={t("检索结果", "Search results")}>
              {searchResults.length === 0 && <p role="status">{t("没有匹配的实体。", "No matching entities.")}</p>}
              {searchResults.map((result) => (
                <button
                  type="button"
                  className="search-result"
                  key={result.id}
                  onClick={() => {
                    openQuerySubgraph(result.source_id);
                  }}
                >
                  <span className="result-main">
                    <strong>{result.name}</strong>
                    <span>{result.entity_type || t("未分类实体", "Unclassified entity")}</span>
                  </span>
                  <span className="result-meta">
                    <em>{message(SEARCH_REASON_LABELS[result.match_reason])}</em>
                    <span>{t(`度数 ${formatNumber(result.degree)} · 证据 ${formatNumber(result.evidence_count)}`, `Degree ${formatNumber(result.degree)} · Evidence ${formatNumber(result.evidence_count)}`)}</span>
                  </span>
                </button>
              ))}
            </div>
          )}
        </form>
        <div className="header-actions">
          <div className="language-switch" role="group" aria-label={t("界面语言", "Interface language")}>
            <button type="button" lang="zh-CN" aria-pressed={locale === "zh-CN"} onClick={() => setLocale("zh-CN")}>中文</button>
            <button type="button" lang="en" aria-label="English" aria-pressed={locale === "en"} onClick={() => setLocale("en")}>EN</button>
          </div>
          <details className="service-popover">
            <summary className={`health-state ${readiness?.ready ? "is-ok" : ""}`}>
              <span className="health-dot" aria-hidden="true" />
              <span>{readinessLabel}</span>
              <span className="disclosure-mark" aria-hidden="true" />
            </summary>
            <section className="ops-card" aria-label={t("服务运行状态", "Service health")}>
              <div className="subsection-heading">
                <strong>{t("服务状态", "Service status")}</strong>
                <button type="button" onClick={() => void refreshOperationalStatus()}>{t("刷新", "Refresh")}</button>
              </div>
              <dl className="ops-grid">
                <div><dt>API</dt><dd>{live ? t("在线", "Online") : t("未连通", "Unreachable")}</dd></div>
                <div><dt>{t("发布版本", "Published version")}</dt><dd>{readyVersion ?? "—"}</dd></div>
                <div><dt>{t("HTTP 请求", "HTTP requests")}</dt><dd>{formatMetric(metrics?.request_count)}</dd></div>
                <div><dt>{t("指标请求耗时", "Metrics request time")}</dt><dd>{metrics?.available ? formatMetric(Math.round(metrics.latency_ms), " ms") : "—"}</dd></div>
              </dl>
              {readiness?.sync_in_progress && <p className="state-warn">{t("图谱同步进行中。", "Graph synchronization is in progress.")}</p>}
              {readiness?.schema_warnings.length ? (
                <p className="state-warn">{readiness.schema_warnings.join(" · ")}</p>
              ) : null}
              {statusError && <p className="state-bad">{message(statusError)}</p>}
            </section>
          </details>
        </div>
      </header>

      <div
        className={
          view.kind === "overview" || view.kind === "query" || view.kind === "rag"
            ? "workspace query-subgraph-workspace"
            : "workspace"
        }
      >
        <nav className="left-rail" aria-label={t("图谱视图", "Graph views")}>
          <div className="level-list">
            <button
              type="button"
              aria-current={view.kind === "overview" ? "page" : undefined}
              onClick={returnOverview}
            >
              <span className="nav-symbol nav-map" aria-hidden="true" />
              <span>{t("社区总览", "Overview")}</span>
            </button>
            <button
              type="button"
              aria-current={view.kind === "hierarchy" ? "page" : undefined}
              onClick={openHierarchy}
            >
              <span className="nav-symbol nav-hierarchy" aria-hidden="true" />
              <span>{t("层级浏览", "Hierarchy")}</span>
            </button>
            <button
              type="button"
              aria-current={view.kind === "query" ? "page" : undefined}
              onClick={() => openQuerySubgraph()}
            >
              <span className="nav-symbol nav-query" aria-hidden="true" />
              <span>{t("实体探索", "Explore")}</span>
            </button>
            <button
              type="button"
              aria-current={view.kind === "rag" ? "page" : undefined}
              onClick={openRagSearch}
            >
              <span className="nav-symbol nav-query" aria-hidden="true" />
              <span>{t("8分片 RAG", "RAG Search")}</span>
            </button>
            <button
              type="button"
              aria-current={view.kind === "core" ? "page" : undefined}
              onClick={() => void loadCoreSkeleton()}
            >
              <span className="nav-symbol nav-core" aria-hidden="true" />
              <span>{t("核心骨架", "Core")}</span>
            </button>
            <button
              type="button"
              aria-current={view.kind === "components" || view.kind === "component" ? "page" : undefined}
              onClick={() => void openComponentIndex()}
            >
              <span className="nav-symbol nav-components" aria-hidden="true" />
              <span>{t("连通分量", "Components")}</span>
            </button>
            <button
              type="button"
              aria-current={view.kind === "audit" ? "page" : undefined}
              onClick={() => void openQualityAudit()}
            >
              <span className="nav-symbol nav-audit" aria-hidden="true" />
              <span>{t("质量审计", "Audit")}</span>
            </button>
          </div>
        </nav>

        <main className="map-column" id="graph-workspace" tabIndex={-1} aria-labelledby="view-heading">
          {view.kind === "entity" || view.kind === "community" ? (
            <button className="back-link" type="button" onClick={returnOverview}>{t("返回社区总览", "Back to overview")}</button>
          ) : view.kind === "component" ? (
            <button className="back-link" type="button" onClick={() => void loadComponentPage(componentCursor, componentFilters)}>{t("返回分量列表", "Back to component index")}</button>
          ) : null}
          <div className="map-heading">
            <div>
              <h1 id="view-heading">{message(view.title)}</h1>
              <p>{message(view.subtitle)}</p>
            </div>
          </div>
          {(view.kind === "query" || view.kind === "overview") && stats && (
            <dl className="collection-stats" aria-label={t("图谱统计", "Graph statistics")}>
              <div><dt>{t("实体", "Entities")}</dt><dd>{formatNumber(stats.nodes)}</dd></div>
              <div><dt>{t("关系", "Relationships")}</dt><dd>{formatNumber(stats.edges)}</dd></div>
              <div><dt>{t("孤立实体", "Isolated entities")}</dt><dd>{formatNumber(stats.isolated_nodes)}</dd></div>
              <div><dt>{t("叶节点", "Leaf nodes")}</dt><dd>{formatNumber(stats.degree_one_nodes)}</dd></div>
            </dl>
          )}
          {view.kind !== "hierarchy" && view.kind !== "query" && (readinessVersionLag || analysisBehind) && (
            <p className="version-warning" role="status">
              {readinessVersionLag ? t("统计数据与已发布版本不一致。", "Statistics are out of sync with the published graph version.") : t("当前分析对应较早的图谱版本。", "This analysis was built for an earlier graph version.")}
            </p>
          )}
          {error && view.kind !== "query" && (
            <div className="error-banner" role="alert">
              <span>{message(error)}</span>
              {!overview && <button type="button" onClick={() => void loadInitial()}>{t("重新加载", "Reload")}</button>}
            </div>
          )}
          {view.kind === "overview" && overview?.topology && (
            <TopologyOverviewPanel topology={overview.topology} />
          )}
          {view.kind === "hierarchy" && (
            <HierarchyBrowser
              selectedEntityId={entityDetail?.id}
              entityLoading={loading}
              onOpenEntity={(id, graphVersion) =>
                void loadEntity(id, { keepView: true, openEvidence: true, graphVersion })}
            />
          )}
          {view.kind === "rag" && (
            <RagSearchPanel
              initialQuery={search}
              onExploreSubgraph={(q) => openQuerySubgraph(q)}
            />
          )}
          {view.kind === "query" && (
            <QuerySubgraph
              initialQuery={
                queryLaunch.query ||
                new URLSearchParams(window.location.search).get("q") ||
                undefined
              }
              requestToken={queryLaunch.token}
            />
          )}
          {view.kind === "audit" && (
            <section className="cursor-session browse-panel">
              <QualityFilterControls
                draft={qualityFilterDraft}
                loading={loading}
                onChange={setQualityFilterDraft}
                onApply={() => void applyQualityFilters()}
                onReset={() => void resetQualityFilters()}
              />
              <div className="browse-results">
                <div className="subsection-heading result-heading">
                  <span>{t("审计结果", "Audit results")}</span>
                  <small>
                    {formatNumber(qualityPage?.items.length)} /{" "}
                    {formatNumber(qualityPage?.total)}
                  </small>
                </div>
                <QualityEntityList
                  items={qualityPage?.items ?? []}
                  selectedId={selectedQualityEntity?.id}
                  onSelect={inspectQualityEntity}
                />
                {selectedQualityEntity && (
                  <a className="selected-details-link" href="#object-inspector">{t("查看所选实体详情", "View selected entity")}</a>
                )}
                <div className="cursor-nav">
                  <button
                    type="button"
                    onClick={() => void previousQualityPage()}
                    disabled={loading || qualityCursorStack.length === 0}
                  >
                    {t("上一页", "Previous")}
                  </button>
                  <span>{t(`第 ${qualityCursorStack.length + 1} 页`, `Page ${qualityCursorStack.length + 1}`)}</span>
                  <button
                    type="button"
                    onClick={() => void nextQualityPage()}
                    disabled={loading || !qualityPage?.next_cursor}
                  >
                    {t("下一页", "Next")}
                  </button>
                </div>
              </div>
            </section>
          )}

          {view.kind === "components" && (
            <section className="cursor-session browse-panel">
              <ComponentFilterControls
                draft={componentFilterDraft}
                loading={loading}
                onChange={setComponentFilterDraft}
                onApply={() => void openComponentIndex()}
                onReset={() => void resetComponentFilters()}
              />
              <div className="browse-results">
                <div className="subsection-heading result-heading">
                  <span>{t("分量结果", "Component results")}</span>
                  <small>
                    {formatNumber(componentPage?.items.length)} /{" "}
                    {formatNumber(componentPage?.total)}
                  </small>
                </div>
                <ComponentCursorList
                  items={componentPage?.items ?? []}
                  selectedId={selectedComponentId}
                  onSelect={selectComponent}
                />
                <div className="cursor-nav">
                  <button
                    type="button"
                    onClick={() => void previousComponentPage()}
                    disabled={loading || componentCursorStack.length === 0}
                  >
                    {t("上一页", "Previous")}
                  </button>
                  <span>{t(`第 ${componentCursorStack.length + 1} 页`, `Page ${componentCursorStack.length + 1}`)}</span>
                  <button
                    type="button"
                    onClick={() => void nextComponentPage()}
                    disabled={loading || !componentPage?.next_cursor}
                  >
                    {t("下一页", "Next")}
                  </button>
                </div>
              </div>
            </section>
          )}
          {showGraph && (
            <>
              {entityFiltersAvailable && (
                <div className="graph-filters" aria-label={t("筛选画布", "Graph filters")}>
                  <label htmlFor="type-filter">
                    <span>{t("实体类型", "Entity type")}</span>
                    <select id="type-filter" value={typeFilter} onChange={(event) => setTypeFilter(event.target.value)}>
                      <option value="">{t("全部类型", "All types")}</option>
                      {entityTypes.map((type) => <option key={type} value={type}>{type}</option>)}
                    </select>
                  </label>
                  <label htmlFor="shard-filter">
                    <span>{t("来源分片", "Source shard")}</span>
                    <select id="shard-filter" value={shardFilter} onChange={(event) => setShardFilter(event.target.value)}>
                      <option value="">{t("全部分片", "All shards")}</option>
                      {sourceShards.map((shard) => <option key={shard} value={shard}>{t(`分片 ${shard}`, `Shard ${shard}`)}</option>)}
                    </select>
                  </label>
                </div>
              )}
              <div className="canvas-frame" aria-busy={loading || (!overview && !error)}>
                {filteredGraph.nodes.length > 0 ? (
                  <>
                    <GraphCanvas
                      nodes={filteredGraph.nodes}
                      edges={filteredGraph.edges}
                      selectedNodeId={selectedNode?.id}
                      selectedEdgeId={selectedEdge?.id}
                      onNodeClick={handleNodeClick}
                      onEdgeClick={(edge) => void inspectRelationshipEvidence(edge)}
                      onStageClick={() => {
                        setSelectedNode(null);
                        setSelectedEdge(null);
                        setEvidence(null);
                      }}
                    />
                    <div className="map-legend" aria-label={t("图例", "Graph legend")}>
                      <span><i className="legend-dot" />{view.kind === "overview" ? t("社区", "Community") : t("实体", "Entity")}</span>
                      <span><i className="legend-line" />{t("连接", "Connection")}</span>
                    </div>
                  </>
                ) : (
                  <div className="empty-map" role="status">
                    <h2>{loading || (!overview && !error) ? t("正在载入图谱", "Loading graph") : t("当前视图没有节点", "This view has no nodes")}</h2>
                    {(typeFilter || shardFilter) && (
                      <button type="button" onClick={() => {
                        setTypeFilter("");
                        setShardFilter("");
                      }}>{t("清除画布筛选", "Clear graph filters")}</button>
                    )}
                  </div>
                )}
                {loading && filteredGraph.nodes.length > 0 && (
                  <div className="loading-ribbon" role="status">{t("正在载入视图…", "Loading view…")}</div>
                )}
              </div>
              <div className="canvas-footer">
                <span>{formatNumber(filteredGraph.nodes.length)} {view.kind === "overview"
                  ? t("个社区", filteredGraph.nodes.length === 1 ? "community" : "communities")
                  : t("个节点", filteredGraph.nodes.length === 1 ? "node" : "nodes")}</span>
                <span>{formatNumber(filteredGraph.edges.length)} {t("条连接", filteredGraph.edges.length === 1 ? "connection" : "connections")}</span>
                {(selectedNode || selectedEdge) && <a href="#object-inspector">{t("查看详情", "View details")}</a>}
                {overview && view.kind === "overview" && <span className="analysis-label">{t("分析版本", "Analysis version")} {overview.analysis_version}</span>}
              </div>
              {budgetNotice && view.kind !== "audit" && (
                <p className="budget-notice" role="status">{message(budgetNotice)}</p>
              )}
            </>
          )}
        </main>

        <aside className="detail-rail" id="object-inspector" tabIndex={-1} aria-label={t("对象详情", "Object details")}>
          <div className="rail-heading">
            <h2>{t("对象详情", "Details")}</h2>
            {entityDetail && <span className="degree-badge">{t("度数", "Degree")} {formatNumber(entityDetail.degree)}</span>}
          </div>
          {reviewNotice && (
            <div className="review-success" role="status">
              {message(reviewNotice)}
            </div>
          )}
          {view.kind === "hierarchy" && loading && (
            <p className="hierarchy-status" role="status">{t("正在加载实体或证据…", "Loading entity or evidence…")}</p>
          )}
          {!selectedNode && !selectedEdge && (view.kind !== "hierarchy" || !loading) && (
            <div className="detail-empty">
              <p>{view.kind === "hierarchy"
                ? t("选择实体以查看详情和原文证据。", "Select an entity to see its details and source evidence.")
                : view.kind === "components"
                  ? t("从列表选择一个分量，查看其子图。", "Select a component from the list to explore its subgraph.")
                  : t("点击图上的节点或连线查看详情。", "Select a node or edge to inspect it.")}</p>
            </div>
          )}

          {selectedNode?.kind === "community" && (
            <article className="entity-panel">
              <h3>{selectedNode.community_id === undefined ? selectedNode.label : message(communityTitle(selectedNode.community_id, selectedNode.label))}</h3>
              <p>{t(`此结构社区的实体数：${formatNumber(selectedNode.nodes)}`, `Entities in this structural community: ${formatNumber(selectedNode.nodes)}`)}</p>
              <div className="representative-list">
                {(selectedNode.representatives || []).map((item) => (
                  <button key={item.source_id} onClick={() => void loadEntity(item.source_id)}>
                    <span>{item.name}</span>
                    <small>{item.entity_type} · {t("度数", "Degree")} {formatNumber(item.degree)}</small>
                  </button>
                ))}
              </div>
              <button
                className="primary-action"
                onClick={() =>
                  selectedNode.community_id !== undefined &&
                  void loadCommunity(selectedNode.community_id, selectedNode.label)
                }
              >
                {t("进入社区实体图", "Open community")}
              </button>
            </article>
          )}

          {selectedNode?.kind === "entity" && entityDetail && (
            <article className="entity-panel">
              <h3>{entityDetail.name}</h3>
              <p className="source-id">{entityDetail.source_id}</p>
              <p>{entityDetail.description || t("此实体暂无描述。", "This entity has no description.")}</p>
              {selectedQualityEntity && (
                <QualityEntityDetails entity={selectedQualityEntity} />
              )}
              <div className="entity-facts">
                <div><span>{t("分片", "Shards")}</span><strong>{entityDetail.source_shards.join(" · ") || "—"}</strong></div>
                <div><span>{t("证据", "Evidence")}</span><strong>{formatNumber(entityDetail.evidence_count)}</strong></div>
                <div><span>{t("组件", "Component")}</span><strong>{entityDetail.component_id ?? "—"}</strong></div>
                <div><span>{t("社区", "Community")}</span><strong>{entityDetail.community_id ?? "—"}</strong></div>
                <div><span>{t("核心度", "Core")}</span><strong>{entityDetail.core_number ?? "—"}</strong></div>
                <div><span>{t("类型版本", "Type variants")}</span><strong>{entityDetail.entity_types.length}</strong></div>
              </div>
              <div className="action-row">
                <button
                  className="primary-action"
                  onClick={() => void inspectEntityEvidence(
                    entityDetail,
                    view.kind === "hierarchy" ? neighborPage?.graph_version : undefined
                  )}
                >
                  {t("查看实体证据", "View entity evidence")}
                </button>
                {view.kind !== "hierarchy" && neighborPage?.next_cursor && graph.nodes.length < 500 && (
                  <button onClick={() => void loadMoreNeighbors()} disabled={loading}>
                    {t("加载更多邻居", "Load more neighbors")}
                  </button>
                )}
              </div>
              <section className="alias-section">
                <h4>{t("别名与消歧候选", "Aliases and disambiguation")}</h4>
                {entityDetail.aliases.length === 0 && (
                  <p>{t("尚未登记别名或本体候选。", "No aliases or ontology candidates have been recorded.")}</p>
                )}
                {entityDetail.aliases.map((alias) => (
                  <div
                    className="alias-row"
                    key={`${alias.alias}-${alias.source}-${alias.review_status}`}
                  >
                    <div>
                      <strong>{alias.alias}</strong>
                      <span>
                        {message(ALIAS_RELATIONSHIPS[alias.relationship])} · {formatNumber(Math.round(alias.confidence * 100))}%
                      </span>
                    </div>
                    <em className={`alias-status ${alias.review_status}`}>
                      {alias.review_status === "approved"
                        ? t("已批准", "Approved")
                        : alias.review_status === "rejected"
                          ? t("已拒绝", "Rejected")
                          : t("待审核", "Awaiting review")}
                    </em>
                    <small>{alias.source || t("未标注来源", "Source unspecified")}</small>
                  </div>
                ))}
              </section>
              {neighborGroups && (
                <section className="group-section">
                  <h4>{t("邻居分组", "Neighbor groups")}</h4>
                  {neighborGroups.groups.map((group) => (
                    <div className="group-row" key={group.key}>
                      <span>{group.key || t("未分类", "Unspecified")}</span>
                      <strong>{formatNumber(group.count)}</strong>
                    </div>
                  ))}
                </section>
              )}
              {selectedQualityEntity && (
                <EntityReviewForm
                  entity={selectedQualityEntity}
                  submitting={reviewing}
                  onSubmit={submitEntityReview}
                />
              )}
            </article>
          )}

          {selectedNode?.kind === "entity" && !entityDetail && (
            <article className="entity-panel">
              <h3>{selectedNode.label}</h3>
              <p>{selectedNode.entity_type || t("未分类实体", "Unclassified entity")}</p>
              <div className="entity-facts">
                <div><span>{t("度数", "Degree")}</span><strong>{formatNumber(selectedNode.degree)}</strong></div>
                <div><span>{t("分片", "Shards")}</span><strong>{selectedNode.source_shards?.join(" · ") || "—"}</strong></div>
              </div>
              {selectedQualityEntity && (
                <QualityEntityDetails entity={selectedQualityEntity} />
              )}
            </article>
          )}

          {selectedEdge && (
            <article className="edge-panel">
              <h3>{selectedEdge.description || t("无描述关系", "Relationship without a description")}</h3>
              <div className="entity-facts">
                <div><span>{t("分片出现", "Shard occurrences")}</span><strong>{formatNumber(selectedEdge.occurrence_count)}</strong></div>
                <div><span>{t("证据", "Evidence")}</span><strong>{formatNumber(selectedEdge.evidence_count)}</strong></div>
                <div className="wide-fact">
                  <span>{t("关系来源分片", "Relationship source shards")}</span>
                  <strong>
                    {selectedEdge.relationship_source_shards?.join(" · ") || "—"}
                  </strong>
                </div>
                <div className="wide-fact">
                  <span>{t("关联键", "Join keys")}</span>
                  <strong>{selectedEdge.join_keys?.join(" · ") || "—"}</strong>
                </div>
              </div>
              <p className="relation-endpoints">
                <code>{selectedEdge.source}</code>
                <span>→</span>
                <code>{selectedEdge.target}</code>
              </p>
              <p className="relation-note">
                {t(
                  "该连接来自原文的共现抽取。判断因果、激活或治疗机制需要独立证据。",
                  "This edge reflects co-occurrence in the source text. Causation, activation, and treatment mechanisms require independent evidence."
                )}
              </p>
            </article>
          )}

          {evidence && (
            <section className="evidence-panel">
              <div className="evidence-heading">
                <div>
                  <h3>{message(evidenceTitle)}</h3>
                </div>
                <span>{formatNumber(evidence.total)} {t("条", evidence.total === 1 ? "item" : "items")}</span>
              </div>
              {evidence.items.length === 0 && <p>{t("未找到可读取的 Chunk 证据。", "No source chunks are available.")}</p>}
              {evidence.items.map((item) => (
                <article className="evidence-card" key={`${item.object_key}-${item.shard_id}-${item.chunk_id}`}>
                  <div className="evidence-meta">
                    <span>{t("分片", "Shard")} {item.shard_id}</span>
                    <span>{Object.hasOwn(EVIDENCE_STATUSES, item.status) ? message(EVIDENCE_STATUSES[item.status]) : item.status}</span>
                  </div>
                  <h4>{item.file_path || item.document_id || t("未标注来源", "Source unspecified")}</h4>
                  <p>{item.content ? `${item.content.slice(0, 520)}${item.content.length > 520 ? "…" : ""}` : t("Chunk 内容不可用。", "Chunk content is unavailable.")}</p>
                  <code>{item.chunk_id}</code>
                </article>
              ))}
            </section>
          )}
        </aside>
      </div>
    </div>
  );
}
