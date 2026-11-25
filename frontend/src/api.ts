import type {
  CommunityReportPage,
  ComponentCursorPage,
  ComponentPage,
  DocumentDetail,
  DocumentLookupTarget,
  EntityDetail,
  EntityPage,
  EntityReviewPayload,
  EvidencePage,
  GraphHealth,
  GraphSubset,
  HierarchyPage,
  LiveResponse,
  MetricsSummary,
  MetricsTextResponse,
  NeighborGroupPage,
  NeighborPage,
  OverviewResponse,
  QualityEntity,
  QualityEntityFilters,
  QualityEntityPage,
  QuerySubgraphOptions,
  QuerySubgraphResponse,
  QualitySummary,
  RagGatewayHealth,
  RagQueryRequest,
  RagQueryResponse,
  ReadinessResponse,
  SearchResult,
  TopologyOverview
} from "./types";

interface SearchPage {
  items: SearchResult[];
  total: number;
  graph_version: string;
  query: string;
}

export class HttpError extends Error {
  public readonly detail: string;

  constructor(
    public readonly status: number,
    detail: string,
    public readonly retryAfterSeconds?: number
  ) {
    super(detail);
    this.detail = detail;
  }
}

async function request<T>(
  path: string,
  init?: RequestInit,
  acceptedStatuses: number[] = []
): Promise<T> {
  const headers = new Headers(init?.headers);
  if (!headers.has("Accept")) {
    headers.set("Accept", "application/json");
  }
  const response = await fetch(path, {
    ...init,
    headers
  });
  if (!response.ok && !acceptedStatuses.includes(response.status)) {
    let detail = `${response.status} ${response.statusText}`;
    try {
      const payload = await response.json();
      detail =
        typeof payload.detail === "string"
          ? payload.detail
          : payload.detail
            ? JSON.stringify(payload.detail)
            : detail;
    } catch {
      // Keep the HTTP status when the server returned a non-JSON error.
    }
    const retryAfter = Number(response.headers.get("Retry-After"));
    const retryAfterSeconds =
      Number.isFinite(retryAfter) && retryAfter >= 0 ? retryAfter : undefined;
    throw new HttpError(response.status, detail, retryAfterSeconds);
  }
  return response.json() as Promise<T>;
}

function appendRepeated(
  params: URLSearchParams,
  key: string,
  values: readonly (string | number)[]
): void {
  values
    .map((value) => String(value).trim())
    .filter(Boolean)
    .forEach((value) => params.append(key, value));
}

function qualityQuery(
  filters: QualityEntityFilters,
  cursor: string | null,
  limit: number
): string {
  const params = new URLSearchParams();
  params.set("limit", String(limit));
  if (cursor) {
    params.set("cursor", cursor);
  }
  if (filters.text.trim()) {
    params.set("text", filters.text.trim());
  }
  appendRepeated(params, "degrees", filters.degrees);
  appendRepeated(params, "evidence_status", filters.evidence_statuses);
  appendRepeated(params, "conflicts", filters.conflicts);
  appendRepeated(params, "review_status", filters.review_statuses);
  appendRepeated(params, "shards", filters.shards);
  if (filters.conflict_only) {
    params.set("conflict_only", "true");
  }
  if (filters.quarantined !== null) {
    params.set("quarantined", String(filters.quarantined));
  }
  return params.toString();
}

function componentQuery(
  filters: { min_nodes: number; max_nodes: number | null; shards: string[] },
  cursor: string | null,
  limit: number
): string {
  const params = new URLSearchParams();
  params.set("limit", String(limit));
  params.set("min_nodes", String(filters.min_nodes));
  if (filters.max_nodes !== null) {
    params.set("max_nodes", String(filters.max_nodes));
  }
  appendRepeated(params, "shards", filters.shards);
  if (cursor) {
    params.set("cursor", cursor);
  }
  return params.toString();
}

export const api = {
  live: () => request<LiveResponse>("/live"),
  ready: () => request<ReadinessResponse>("/ready", undefined, [503]),
  metrics: async (): Promise<MetricsTextResponse> => {
    const startedAt = performance.now();
    const response = await fetch("/metrics", {
      headers: {
        Accept: "text/plain"
      }
    });
    if (!response.ok) {
      throw new Error(`${response.status} ${response.statusText}`);
    }
    return {
      checked_at: new Date().toISOString(),
      latency_ms: performance.now() - startedAt,
      text: await response.text()
    };
  },
  health: () => request<GraphHealth>("/api/health"),
  stats: () => request<QualitySummary>("/api/graph/stats"),
  overview: () => request<OverviewResponse>("/api/graph/overview"),
  topology: () => request<TopologyOverview>("/api/graph/topology"),
  ragHealth: (signal?: AbortSignal) => request<RagGatewayHealth>("/api/rag/health", { signal }),
  ragQuery: (payload: RagQueryRequest, signal?: AbortSignal) =>
    request<RagQueryResponse>("/api/rag/query", {
      method: "POST",
      headers: {
        "Content-Type": "application/json"
      },
      body: JSON.stringify(payload),
      signal
    }),
  ragQueryStream: async (
    payload: RagQueryRequest,
    handlers: {
      onStatus?: (stage: string) => void;
      onMeta?: (meta: Omit<RagQueryResponse, "answer" | "elapsed_seconds"> & { cached?: boolean }) => void;
      onChunk?: (delta: string) => void;
      onDone?: (info: { elapsed_seconds: number; cached?: boolean }) => void;
    },
    signal?: AbortSignal
  ): Promise<void> => {
    const response = await fetch("/api/rag/query/stream", {
      method: "POST",
      headers: {
        Accept: "text/event-stream",
        "Content-Type": "application/json"
      },
      body: JSON.stringify(payload),
      signal
    });
    if (!response.ok || !response.body) {
      let detail = `${response.status} ${response.statusText}`;
      try {
        const errBody = await response.json();
        if (typeof errBody.detail === "string") detail = errBody.detail;
      } catch {
        // ignore
      }
      throw new HttpError(response.status, detail);
    }
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    const dispatchEvent = (block: string) => {
      let eventName = "message";
      const dataLines: string[] = [];
      for (const rawLine of block.split("\n")) {
        const line = rawLine.replace(/\r$/, "");
        if (line.startsWith("event:")) {
          eventName = line.slice(6).trim();
        } else if (line.startsWith("data:")) {
          dataLines.push(line.slice(5).trimStart());
        }
      }
      if (dataLines.length === 0) return;
      const parsed = JSON.parse(dataLines.join("\n"));
      if (eventName === "status") {
        handlers.onStatus?.(String(parsed.stage || ""));
      } else if (eventName === "meta") {
        handlers.onMeta?.(parsed);
      } else if (eventName === "chunk") {
        handlers.onChunk?.(String(parsed.delta || ""));
      } else if (eventName === "done") {
        handlers.onDone?.(parsed);
      } else if (eventName === "error") {
        throw new Error(String(parsed.detail || "Stream failed"));
      }
    };
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let sepIndex = buffer.indexOf("\n\n");
      while (sepIndex !== -1) {
        const block = buffer.slice(0, sepIndex).trim();
        buffer = buffer.slice(sepIndex + 2);
        if (block) dispatchEvent(block);
        sepIndex = buffer.indexOf("\n\n");
      }
    }
    if (buffer.trim()) {
      dispatchEvent(buffer.trim());
    }
  },
  lookupDocument: (target: DocumentLookupTarget, signal?: AbortSignal) => {
    const params = new URLSearchParams();
    if (target.documentId) params.set("document_id", target.documentId);
    if (target.filePath) params.set("file_path", target.filePath);
    if (target.shardId) params.set("shard_id", target.shardId);
    return request<DocumentDetail>(`/api/documents/lookup?${params.toString()}`, { signal });
  },
  hierarchy: (parentId: string | null, cursor: string | null, signal: AbortSignal, limit = 50) => {
    const path = parentId === null
      ? "/api/hierarchy"
      : `/api/hierarchy/${encodeURIComponent(parentId)}/children`;
    const params = new URLSearchParams({ limit: String(limit) });
    if (cursor !== null) params.set("cursor", cursor);
    return request<HierarchyPage>(`${path}?${params}`, { signal });
  },
  communityReport: (targetId: string, signal?: AbortSignal) =>
    request<CommunityReportPage>(
      `/api/community-reports/${encodeURIComponent(targetId)}`,
      { signal }
    ),
  search: (query: string, limit = 20) =>
    request<SearchPage>(
      `/api/entities/search?q=${encodeURIComponent(query)}&limit=${limit}`
    ),
  entity: (identifier: string, signal?: AbortSignal) =>
    request<EntityDetail>(`/api/entity?identifier=${encodeURIComponent(identifier)}`, {
      signal
    }),
  neighbors: (
    identifier: string,
    cursor?: string | null,
    sort = "degree",
    limit = 30,
    queryText = "",
    signal?: AbortSignal
  ) =>
    request<NeighborPage>(
      `/api/entities/${encodeURIComponent(identifier)}/neighbors?limit=${limit}&sort=${sort}${
        queryText ? `&q=${encodeURIComponent(queryText)}` : ""
      }${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`,
      { signal }
    ),
  neighborGroups: (identifier: string) =>
    request<NeighborGroupPage>(
      `/api/entities/${encodeURIComponent(identifier)}/neighbor-groups`
    ),
  entityEvidence: (
    identifier: string,
    offset = 0,
    limit = 3,
    expectedGraphVersion?: string,
    signal?: AbortSignal
  ) =>
    request<EvidencePage>(
      `/api/entities/${encodeURIComponent(identifier)}/evidence?offset=${offset}&limit=${limit}${
        expectedGraphVersion
          ? `&expected_graph_version=${encodeURIComponent(expectedGraphVersion)}`
          : ""
      }`,
      { signal }
    ),
  relationshipEvidence: (
    edgeKey: string,
    offset = 0,
    limit = 3,
    expectedGraphVersion?: string,
    signal?: AbortSignal
  ) =>
    request<EvidencePage>(
      `/api/relationships/${encodeURIComponent(edgeKey)}/evidence?offset=${offset}&limit=${limit}${
        expectedGraphVersion
          ? `&expected_graph_version=${encodeURIComponent(expectedGraphVersion)}`
          : ""
      }`,
      { signal }
    ),
  querySubgraph: (
    query: string,
    options: QuerySubgraphOptions = {
      node_limit: 10,
      edge_limit: 20,
      max_hops: 1
    },
    signal?: AbortSignal
  ) => {
    const params = new URLSearchParams({
      q: query,
      node_limit: String(options.node_limit),
      edge_limit: String(options.edge_limit),
      max_hops: String(options.max_hops)
    });
    return request<QuerySubgraphResponse>(
      `/api/query-subgraph?${params.toString()}`,
      { signal }
    );
  },
  community: (
    communityId: number,
    analysisVersion?: string,
    nodeLimit = 50,
    edgeLimit = 100,
    signal?: AbortSignal
  ) => {
    const params = new URLSearchParams({
      node_limit: String(nodeLimit),
      edge_limit: String(edgeLimit)
    });
    if (analysisVersion) {
      params.set("analysis_version", analysisVersion);
    }
    return request<GraphSubset>(
      `/api/graph/communities/${communityId}?${params.toString()}`,
      { signal }
    );
  },
  qualityEntities: (
    filters: QualityEntityFilters,
    cursor: string | null = null,
    limit = 50
  ) =>
    request<QualityEntityPage>(
      `/api/quality/entities?${qualityQuery(filters, cursor, limit)}`
    ),
  reviewEntity: (
    identifier: string,
    payload: EntityReviewPayload,
    adminToken: string
  ) =>
    request<QualityEntity>(
      `/api/quality/entities/${encodeURIComponent(identifier)}/review`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${adminToken}`,
          "X-Admin-Token": adminToken
        },
        body: JSON.stringify(payload)
      }
    ),
  componentIndex: (
    filters: { min_nodes: number; max_nodes: number | null; shards: string[] },
    cursor: string | null = null,
    limit = 50
  ) =>
    request<ComponentCursorPage>(
      `/api/graph/components/cursor?${componentQuery(filters, cursor, limit)}`
    ),
  components: (limit = 50) =>
    request<ComponentPage>(`/api/graph/components?limit=${limit}`),
  component: (componentId: number, shards: readonly string[] = []) => {
    const params = new URLSearchParams({ node_limit: "500", edge_limit: "1500" });
    appendRepeated(params, "shards", shards);
    return request<GraphSubset>(`/api/graph/components/${componentId}?${params.toString()}`);
  },
  core: (minCore = 2) =>
    request<GraphSubset>(
      `/api/graph/core?min_core=${minCore}&node_limit=150&edge_limit=400`
    ),
  isolated: (offset = 0, limit = 100, text = "") =>
    request<EntityPage>(
      `/api/graph/isolated?offset=${offset}&limit=${limit}&text=${encodeURIComponent(text)}`
    )
};

function metricValue(text: string, name: string): number | undefined {
  const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const match = text.match(
    new RegExp(`^${escaped}(?:\\s+)([-+]?(?:\\d+(?:\\.\\d*)?|\\.\\d+)(?:e[-+]?\\d+)?)$`, "mi")
  );
  if (!match) {
    return undefined;
  }
  const value = Number(match[1]);
  return Number.isFinite(value) ? value : undefined;
}

export function summarizeMetrics(payload: MetricsTextResponse): MetricsSummary {
  const requestLines = payload.text
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.startsWith("lgp_http_requests_total"));
  const routes = new Set<string>();
  let requestCount = 0;
  let errorCount = 0;
  requestLines.forEach((line) => {
    const value = Number(line.slice(line.lastIndexOf(" ") + 1));
    if (Number.isFinite(value)) {
      requestCount += value;
    }
    const route = line.match(/route="((?:\\.|[^"])*)"/);
    if (route) {
      routes.add(route[1]);
    }
    const status = line.match(/status="([1-5]\d\d)"/);
    if (status && Number(status[1]) >= 500 && Number.isFinite(value)) {
      errorCount += value;
    }
  });
  const ready = metricValue(payload.text, "lgp_ready");
  const syncInProgress = metricValue(payload.text, "lgp_sync_in_progress");
  const uptime = metricValue(payload.text, "lgp_process_uptime_seconds");
  return {
    available: true,
    checked_at: payload.checked_at,
    latency_ms: payload.latency_ms,
    ready: ready === undefined ? undefined : ready >= 1,
    sync_in_progress:
      syncInProgress === undefined ? undefined : syncInProgress >= 1,
    uptime_seconds: uptime,
    request_count: requestCount,
    route_count: routes.size,
    error_count: errorCount,
    detail: ""
  };
}
