import { FormEvent, useEffect, useMemo, useRef, useState } from "react";

import { api } from "../api";
import { useLocale } from "../locale";
import type { Message } from "../locale";
import type {
  DocumentLookupTarget,
  EntityDetail,
  EvidencePage,
  GraphEdge,
  GraphNode,
  QuerySubgraphEdge,
  QuerySubgraphNode,
  QuerySubgraphOptions,
  QuerySubgraphResponse
} from "../types";
import { GraphCanvas } from "./GraphCanvas";
import { MarkdownRenderer } from "./MarkdownRenderer";
import {
  compactRelationLabel,
  graphTypeLegend,
  mergeSubgraphExpansion
} from "./smallGraph";
import "./query-subgraph.css";

const NODE_LIMIT_OPTIONS = [10, 25, 50] as const;
const EDGE_LIMIT_OPTIONS = [20, 50, 100] as const;
const HOP_OPTIONS = [1, 2] as const;
const DEFAULT_OPTIONS: QuerySubgraphOptions = {
  node_limit: 10,
  edge_limit: 20,
  max_hops: 1
};
const EVIDENCE_PAGE_SIZE = 3;

type RequestStatus = "idle" | "loading" | "ready" | "error";
type DetailStatus = "idle" | "loading" | "ready" | "error";

interface QuerySubgraphProps {
  initialQuery?: string;
  requestToken?: number;
  onOpenDocument?: (target: DocumentLookupTarget) => void;
}

interface ActiveRequest {
  query: string;
  options: QuerySubgraphOptions;
}

function urlValue(name: string): string | null {
  return new URLSearchParams(window.location.search).get(name);
}

function initialOption(
  name: string,
  options: readonly number[],
  fallback: number
): number {
  const value = Number(urlValue(name));
  return options.includes(value) ? value : fallback;
}

function failureMessage(error: unknown): Message {
  const detail =
    error instanceof Error && error.message
      ? error.message
      : "The request could not be completed.";
  return [`请求失败：${detail}`, `Request failed: ${detail}`];
}

function toGraph(result: QuerySubgraphResponse): {
  nodes: GraphNode[];
  edges: GraphEdge[];
} {
  const nodeIds = new Set(result.nodes.map((node) => node.id));
  return {
    nodes: result.nodes.map((node) => ({
      id: node.id,
      label: node.name || node.source_id || node.id,
      name: node.name,
      source_id: node.source_id,
      entity_type: node.entity_type,
      degree: node.degree,
      rank: node.rank,
      source_shards: node.source_shards,
      evidence_count: node.evidence_count,
      kind: "entity"
    })),
    edges: result.edges
      .filter((edge) => nodeIds.has(edge.start_id) && nodeIds.has(edge.end_id))
      .map((edge) => ({
        id: edge.edge_key,
        source: edge.start_id,
        target: edge.end_id,
        label: compactRelationLabel(edge.description, 24),
        description: edge.description,
        occurrence_count: edge.occurrence_count,
        evidence_count: edge.evidence_count,
        relationship_source_shards: edge.relationship_source_shards,
        weight: Math.max(1, edge.evidence_count)
      }))
  };
}

export function QuerySubgraph({
  initialQuery,
  requestToken,
  onOpenDocument
}: QuerySubgraphProps) {
  const { t, message, formatNumber } = useLocale();
  const [query, setQuery] = useState(() => initialQuery ?? urlValue("q") ?? "");
  const [nodeLimit, setNodeLimit] = useState(() =>
    initialOption("node_limit", NODE_LIMIT_OPTIONS, DEFAULT_OPTIONS.node_limit)
  );
  const [edgeLimit, setEdgeLimit] = useState(() =>
    initialOption("edge_limit", EDGE_LIMIT_OPTIONS, DEFAULT_OPTIONS.edge_limit)
  );
  const [maxHops, setMaxHops] = useState(() =>
    initialOption("max_hops", HOP_OPTIONS, DEFAULT_OPTIONS.max_hops)
  );
  const [status, setStatus] = useState<RequestStatus>("idle");
  const [result, setResult] = useState<QuerySubgraphResponse | null>(null);
  const [failure, setFailure] = useState<Message | null>(null);
  const [activeRequest, setActiveRequest] = useState<ActiveRequest | null>(null);
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);
  const [selectedEdgeId, setSelectedEdgeId] = useState<string | null>(null);
  const [entityDetail, setEntityDetail] = useState<EntityDetail | null>(null);
  const [evidence, setEvidence] = useState<EvidencePage | null>(null);
  const [detailStatus, setDetailStatus] = useState<DetailStatus>("idle");
  const [evidenceStatus, setEvidenceStatus] = useState<DetailStatus>("idle");
  const [detailFailure, setDetailFailure] = useState<Message | null>(null);
  const [evidenceFailure, setEvidenceFailure] = useState<Message | null>(null);
  const [evidenceLoadingMore, setEvidenceLoadingMore] = useState(false);
  const [expansionNotice, setExpansionNotice] = useState<Message | null>(null);
  const [expanding, setExpanding] = useState(false);
  const [entityFilter, setEntityFilter] = useState("");
  const controllerRef = useRef<AbortController | null>(null);
  const detailControllerRef = useRef<AbortController | null>(null);
  const expansionControllerRef = useRef<AbortController | null>(null);
  const selectionVersionRef = useRef(0);
  const presetTokenRef = useRef(requestToken ?? 0);

  const executeQuery = async (
    rawQuery: string,
    options: QuerySubgraphOptions,
    updateLocation = true
  ) => {
    const trimmedQuery = rawQuery.trim();
    controllerRef.current?.abort();
    const controller = new AbortController();
    controllerRef.current = controller;
    setSelectedNodeId(null);
    setSelectedEdgeId(null);
    setExpansionNotice(null);

    if (!trimmedQuery) {
      setResult(null);
      setStatus("error");
      setFailure([
        "请输入实体、主题或缩写后再构建子图。",
        "Enter an entity, topic, or abbreviation before building a subgraph."
      ]);
      return;
    }

    setStatus("loading");
    setFailure(null);
    setResult(null);
    setActiveRequest({ query: trimmedQuery, options });

    if (updateLocation) {
      const url = new URL(window.location.href);
      url.searchParams.set("view", "query-subgraph");
      url.searchParams.set("q", trimmedQuery);
      url.searchParams.set("node_limit", String(options.node_limit));
      url.searchParams.set("edge_limit", String(options.edge_limit));
      url.searchParams.set("max_hops", String(options.max_hops));
      window.history.replaceState(window.history.state, "", url);
    }

    try {
      const payload = await api.querySubgraph(trimmedQuery, options, controller.signal);
      if (controller.signal.aborted) return;
      setResult(payload);
      setStatus("ready");
    } catch (error) {
      if (controller.signal.aborted) return;
      setStatus("error");
      setFailure(failureMessage(error));
    } finally {
      if (controllerRef.current === controller) {
        controllerRef.current = null;
      }
    }
  };

  useEffect(() => {
    const initial = query.trim();
    if (initial) {
      void executeQuery(
        initial,
        { node_limit: nodeLimit, edge_limit: edgeLimit, max_hops: maxHops },
        false
      );
    }
    return () => {
      controllerRef.current?.abort();
      detailControllerRef.current?.abort();
      expansionControllerRef.current?.abort();
    };
    // The mount request captures URL-derived values once.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    const token = requestToken ?? 0;
    if (!initialQuery || token === presetTokenRef.current) return;
    presetTokenRef.current = token;
    setQuery(initialQuery);
    setNodeLimit(DEFAULT_OPTIONS.node_limit);
    setEdgeLimit(DEFAULT_OPTIONS.edge_limit);
    setMaxHops(DEFAULT_OPTIONS.max_hops);
    void executeQuery(initialQuery, DEFAULT_OPTIONS);
    // The token is the explicit reset signal from the application shell.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [initialQuery, requestToken]);

  const graph = useMemo(
    () => (result ? toGraph(result) : { nodes: [], edges: [] }),
    [result]
  );
  const typeLegend = useMemo(() => graphTypeLegend(graph.nodes), [graph.nodes]);
  const nodeById = useMemo(
    () => new Map(result?.nodes.map((node) => [node.id, node]) ?? []),
    [result]
  );
  const selectedNode = selectedNodeId
    ? nodeById.get(selectedNodeId) ?? null
    : null;
  const selectedEdge =
    result?.edges.find((edge) => edge.edge_key === selectedEdgeId) ?? null;
  const selectionNode = selectedNode ?? selectedEdge;
  const options = {
    node_limit: nodeLimit,
    edge_limit: edgeLimit,
    max_hops: maxHops
  };

  const edgeEndpoint = (identifier: string) => {
    const node = nodeById.get(identifier);
    return node?.name || node?.source_id || identifier;
  };

  useEffect(() => {
    detailControllerRef.current?.abort();
    selectionVersionRef.current += 1;
    const selectionVersion = selectionVersionRef.current;
    setEntityDetail(null);
    setEvidence(null);
    setDetailFailure(null);
    setEvidenceFailure(null);

    if (!result || !selectionNode) {
      setDetailStatus("idle");
      setEvidenceStatus("idle");
      return;
    }

    const controller = new AbortController();
    detailControllerRef.current = controller;
    setDetailStatus("loading");
    setEvidenceStatus("loading");

    void (async () => {
      if (selectedNode) {
        try {
          const detail = await api.entity(selectedNode.source_id, controller.signal);
          if (
            !controller.signal.aborted &&
            selectionVersion === selectionVersionRef.current
          ) {
            setEntityDetail(detail);
            setDetailStatus("ready");
          }
        } catch (error) {
          if (
            !controller.signal.aborted &&
            selectionVersion === selectionVersionRef.current
          ) {
            setDetailStatus("error");
            setDetailFailure(failureMessage(error));
          }
        }
      } else {
        setDetailStatus("ready");
      }

      try {
        const payload = selectedNode
          ? await api.entityEvidence(
              selectedNode.source_id,
              0,
              EVIDENCE_PAGE_SIZE,
              result.graph_version,
              controller.signal
            )
          : await api.relationshipEvidence(
              selectedEdge!.edge_key,
              0,
              EVIDENCE_PAGE_SIZE,
              result.graph_version,
              controller.signal
            );
        if (
          controller.signal.aborted ||
          selectionVersion !== selectionVersionRef.current
        ) {
          return;
        }
        if (payload.graph_version !== result.graph_version) {
          setEvidenceStatus("error");
          setEvidenceFailure([
            "图谱版本已更新，当前选中项的原文不能混入这个子图。",
            "The graph version changed. Evidence for this selection cannot be mixed into the current subgraph."
          ]);
          return;
        }
        setEvidence(payload);
        setEvidenceStatus("ready");
      } catch (error) {
        if (
          !controller.signal.aborted &&
          selectionVersion === selectionVersionRef.current
        ) {
          setEvidenceStatus("error");
          setEvidenceFailure(failureMessage(error));
        }
      } finally {
        if (detailControllerRef.current === controller) {
          detailControllerRef.current = null;
        }
      }
    })();
  }, [result, selectedEdge, selectedNode, selectionNode]);

  const loadMoreEvidence = async () => {
    if (!result || !selectionNode || !evidence?.truncated) return;
    setEvidenceLoadingMore(true);
    try {
      const payload = selectedNode
        ? await api.entityEvidence(
            selectedNode.source_id,
            evidence.items.length,
            EVIDENCE_PAGE_SIZE,
            result.graph_version
          )
        : await api.relationshipEvidence(
            selectedEdge!.edge_key,
            evidence.items.length,
            EVIDENCE_PAGE_SIZE,
            result.graph_version
          );
      if (payload.graph_version !== result.graph_version) {
        setEvidenceFailure([
          "图谱版本已更新，更多原文未并入当前结果。",
          "The graph version changed. Additional evidence was not merged."
        ]);
        return;
      }
      setEvidence({
        ...payload,
        items: [...evidence.items, ...payload.items],
        returned: evidence.returned + payload.returned
      });
    } catch (error) {
      setEvidenceFailure(failureMessage(error));
    } finally {
      setEvidenceLoadingMore(false);
    }
  };

  const expandSelectedNode = async () => {
    if (!result || !selectedNode) return;
    expansionControllerRef.current?.abort();
    const controller = new AbortController();
    expansionControllerRef.current = controller;
    setExpanding(true);
    setExpansionNotice(null);
    try {
      const page = await api.neighbors(
        selectedNode.source_id,
        null,
        "relevance",
        5,
        result.query,
        controller.signal
      );
      if (controller.signal.aborted) return;
      const merged = mergeSubgraphExpansion(result, page, {
        expectedVersion: result.graph_version,
        focusId: selectedNode.id,
        maxNewNodes: 5
      });
      if (merged.status === "stale") {
        setExpansionNotice([
          "图谱版本在展开期间发生变化，请重新运行查询。",
          "The graph version changed during expansion. Rerun the query."
        ]);
        return;
      }
      setResult(merged.result);
      if (merged.addedNodes === 0 && merged.addedEdges === 0) {
        setExpansionNotice([
          "当前预算内没有可加入的新邻居。",
          "No additional neighbors fit within the current budget."
        ]);
      } else {
        setExpansionNotice([
          `新增 ${formatNumber(merged.addedNodes)} 个节点和 ${formatNumber(merged.addedEdges)} 条关系。`,
          `Added ${formatNumber(merged.addedNodes)} nodes and ${formatNumber(merged.addedEdges)} relationships.`
        ]);
      }
    } catch (error) {
      if (!controller.signal.aborted) {
        setExpansionNotice(failureMessage(error));
      }
    } finally {
      if (expansionControllerRef.current === controller) {
        expansionControllerRef.current = null;
      }
      setExpanding(false);
    }
  };

  const selectNode = (node: QuerySubgraphNode | null) => {
    setSelectedNodeId(node?.id ?? null);
    setSelectedEdgeId(null);
  };

  const selectEdge = (edge: QuerySubgraphEdge | null) => {
    setSelectedEdgeId(edge?.edge_key ?? null);
    setSelectedNodeId(null);
  };

  const truncationSummary = (payload: QuerySubgraphResponse): string => {
    const reasons = payload.truncation_reasons ?? [];
    const messages: Message[] = [];
    if (reasons.includes("seed_limit")) {
      messages.push([
        "匹配结果较多，只使用了相关性最高的少量种子",
        "Only the highest-ranked small set of matches was used"
      ]);
    }
    if (reasons.includes("node_limit")) {
      messages.push(["达到节点上限", "The node limit was reached"]);
    }
    if (reasons.includes("edge_limit")) {
      messages.push(["达到关系上限", "The edge limit was reached"]);
    }
    if (reasons.includes("neighbor_page")) {
      messages.push(["邻居分页仍有未加入项", "Additional neighbor pages remain"]);
    }
    return messages.map((entry) => t(entry[0], entry[1])).join(t("；", "; "));
  };

  return (
    <div className="query-subgraph">
      <section className="query-subgraph-search" aria-labelledby="query-search-heading">
        <div className="query-search-intro">
          <p className="query-result-kicker">{t("实体探索", "Entity explorer")}</p>
          <h2 id="query-search-heading">
            {t("搜索实体，打开局部关系图", "Search an entity, open a focused graph")}
          </h2>
          <p>
            {t(
              "默认只显示 10 个节点、20 条关系与一跳邻居。选中节点或关系后，可在原位查看描述、来源和原文。",
              "The default view contains 10 nodes, 20 relationships, and one hop. Select a node or edge to inspect its description, source shards, and exact source text in place."
            )}
          </p>
        </div>

        <form
          className="query-subgraph-form"
          role="search"
          aria-busy={status === "loading"}
          onSubmit={(event: FormEvent) => {
            event.preventDefault();
            void executeQuery(query, options);
          }}
        >
          <div className="query-main-control">
            <label className="query-search-field" htmlFor="query-subgraph-input">
              <span>{t("实体 ID、名称、缩写或主题", "Entity ID, name, abbreviation, or topic")}</span>
              <span className="query-input-shell">
                <input
                  id="query-subgraph-input"
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                  placeholder={t("例如：噬菌体耐药机制", "For example: phage resistance mechanisms")}
                  maxLength={300}
                  autoComplete="off"
                  disabled={status === "loading"}
                />
                <span className="query-character-count" aria-hidden="true">
                  {formatNumber(query.length)} / 300
                </span>
              </span>
            </label>
            <button
              className="primary-action query-submit"
              type="submit"
              disabled={status === "loading" || !query.trim()}
            >
              {status === "loading" ? t("正在构建…", "Building…") : t("打开局部图", "Open graph")}
            </button>
          </div>

          <fieldset className="query-budget-group" disabled={status === "loading"}>
            <legend>{t("显示预算", "Display budget")}</legend>
            <label>
              <span>{t("节点上限", "Node limit")}</span>
              <select value={nodeLimit} onChange={(event) => setNodeLimit(Number(event.target.value))}>
                {NODE_LIMIT_OPTIONS.map((value) => (
                  <option key={value} value={value}>{formatNumber(value)}</option>
                ))}
              </select>
            </label>
            <label>
              <span>{t("关系上限", "Edge limit")}</span>
              <select value={edgeLimit} onChange={(event) => setEdgeLimit(Number(event.target.value))}>
                {EDGE_LIMIT_OPTIONS.map((value) => (
                  <option key={value} value={value}>{formatNumber(value)}</option>
                ))}
              </select>
            </label>
            <label>
              <span>{t("扩展深度", "Traversal")}</span>
              <select value={maxHops} onChange={(event) => setMaxHops(Number(event.target.value))}>
                {HOP_OPTIONS.map((value) => (
                  <option key={value} value={value}>
                    {formatNumber(value)} {t("跳", value === 1 ? "hop" : "hops")}
                  </option>
                ))}
              </select>
            </label>
            <p>
              {t(
                "服务端硬上限：50 个节点、100 条关系、2 跳。预算只随本次查询提交。",
                "Server hard limits: 50 nodes, 100 relationships, 2 hops. These values apply when the query is submitted."
              )}
            </p>
          </fieldset>
        </form>
      </section>

      {status === "loading" && activeRequest && (
        <section className="query-loading-state" role="status" aria-live="polite">
          <span className="query-loading-mark" aria-hidden="true" />
          <div>
            <h2>{t("正在构建局部图", "Building the focused graph")}</h2>
            <p>
              {t(
                `正在解析“${activeRequest.query}”并保留最相关的实体和邻居。`,
                `Resolving “${activeRequest.query}” and keeping the most relevant entities and neighbors.`
              )}
            </p>
          </div>
          <span className="query-loading-bar" aria-hidden="true" />
        </section>
      )}

      {status === "error" && failure && (
        <section className="query-error-state" role="alert">
          <div>
            <h2>{t("无法打开局部图", "Could not open the graph")}</h2>
            <p>{message(failure)}</p>
          </div>
          {activeRequest && (
            <button type="button" onClick={() => void executeQuery(activeRequest.query, activeRequest.options)}>
              {t("重试", "Retry")}
            </button>
          )}
        </section>
      )}

      {status === "idle" && (
        <section className="query-idle-state" aria-live="polite">
          <h2>{t("从一个实体开始", "Start from an entity")}</h2>
          <p>
            {t(
              "输入精确 ID、名称、缩写或研究主题。结果默认保持小而有信息量，可主动加入更多邻居。",
              "Enter an exact ID, name, abbreviation, or research topic. Results stay small by default and expand only when you ask."
            )}
          </p>
        </section>
      )}

      {status === "ready" && result && result.nodes.length === 0 && (
        <section className="query-empty-state" role="status" aria-live="polite">
          <h2>{t("没有匹配的实体", "No matching entities")}</h2>
          <p>
            {t(
              `“${result.query}”未返回可绘制的节点。尝试更宽泛的主题、实体名称或缩写。`,
              `“${result.query}” returned no drawable nodes. Try a broader topic, entity name, or abbreviation.`
            )}
          </p>
          <div className="query-empty-meta">
            <span>{t("图谱版本", "Graph version")}</span>
            <code>{result.graph_version}</code>
          </div>
        </section>
      )}

      {status === "ready" && result && result.nodes.length > 0 && (
        <>
          <section className="query-result" aria-labelledby="query-result-heading">
            <header className="query-result-heading">
              <div>
                <span className="query-result-kicker">{t("局部关系图", "Focused graph")}</span>
                <h2 id="query-result-heading">{t(`“${result.query}”`, `“${result.query}”`)}</h2>
              </div>
              <span className={`query-result-status ${result.truncated ? "is-truncated" : "is-complete"}`}>
                {result.truncated ? t("已按预算截断", "Bounded by budget") : t("当前预算内完整", "Complete within budget")}
              </span>
            </header>

            <dl className="query-result-stats">
              <div>
                <dt>{t("节点", "Nodes")}</dt>
                <dd>{formatNumber(result.nodes.length)} <span>/ {formatNumber(result.node_limit)}</span></dd>
              </div>
              <div>
                <dt>{t("关系", "Relationships")}</dt>
                <dd>{formatNumber(result.edges.length)} <span>/ {formatNumber(result.edge_limit)}</span></dd>
              </div>
              <div>
                <dt>{t("路径深度", "Path depth")}</dt>
                <dd>{formatNumber(result.max_hops)} <span>{t("跳", "hops")}</span></dd>
              </div>
              <div className="query-version-stat">
                <dt>{t("图谱版本", "Graph version")}</dt>
                <dd><code>{result.graph_version}</code></dd>
              </div>
            </dl>

            {result.truncated && (
              <p className="query-truncated-notice" role="status">
                {t("显示受限：", "Display limited: ")}
                {truncationSummary(result)}
                {t("。调整预算或收窄查询后重新构建。", ". Adjust the budget or narrow the query and rebuild.")}
              </p>
            )}
            {expansionNotice && (
              <p className="query-expansion-notice" role="status">{message(expansionNotice)}</p>
            )}
          </section>

          <div className="query-workbench">
            <section className="query-graph-section" aria-labelledby="query-graph-heading">
              <div className="query-section-heading">
                <div>
                  <h2 id="query-graph-heading">{t("关系视图", "Relationship view")}</h2>
                  <p>
                    {t(
                      "类型决定节点颜色，节点大小表示全图度数，线宽表示关系证据数。悬停可聚焦邻域，选中关系后显示关系文字并突出两端。",
                      "Type determines node color, node size reflects global degree, and line width reflects relationship evidence. Hover to focus a neighborhood, or select an edge to reveal its label and endpoints."
                    )}
                  </p>
                </div>
                <span>{t("点节点或关系查看详情", "Select a node or edge for details")}</span>
              </div>
              <div className="canvas-frame query-graph-canvas">
                <GraphCanvas
                  nodes={graph.nodes}
                  edges={graph.edges}
                  focusId={result.nodes[0]?.id}
                  selectedNodeId={selectedNodeId}
                  selectedEdgeId={selectedEdgeId}
                  onNodeClick={(node) => {
                    const subgraphNode = nodeById.get(node.id) ?? null;
                    selectNode(subgraphNode);
                  }}
                  onEdgeClick={(edge) => {
                    const subgraphEdge =
                      result.edges.find((item) => item.edge_key === edge.id) ?? null;
                    selectEdge(subgraphEdge);
                  }}
                  onStageClick={() => selectNode(null)}
                />
                <div className="map-legend query-graph-legend" aria-label={t("图例", "Graph legend")}>
                  {typeLegend.slice(0, 5).map((item) => (
                    <span key={item.type}>
                      <i className="legend-dot" style={{ background: item.color }} />
                      {compactRelationLabel(item.type, 20)}
                      <b>{formatNumber(item.count)}</b>
                    </span>
                  ))}
                  {typeLegend.length > 5 && (
                    <span>+{formatNumber(typeLegend.length - 5)}</span>
                  )}
                  <span><i className="legend-line" />{t("关系", "Relationship")}</span>
                </div>
              </div>
              <div className="query-canvas-footer">
                <span>{t(`${formatNumber(graph.nodes.length)} 个可视节点`, `${formatNumber(graph.nodes.length)} visible nodes`)}</span>
                <span>{t(`${formatNumber(graph.edges.length)} 条可视关系`, `${formatNumber(graph.edges.length)} visible relationships`)}</span>
                <span>{t("力导向布局", "Force-directed layout")}</span>
              </div>
            </section>

            <aside className="query-inspector" aria-label={t("所选对象详情", "Selected object details")}>
              {!selectedNode && !selectedEdge && (
                <div className="query-inspector-empty">
                  <h2>{t("对象详情", "Object details")}</h2>
                  <p>{t("从画布或下方列表选择一个节点或关系。", "Select a node or relationship from the canvas or the lists below.")}</p>
                </div>
              )}

              {selectedNode && (
                <article className="query-inspector-body">
                  <header>
                    <span>{t("实体", "Entity")}</span>
                    <h2>{selectedNode.name || selectedNode.source_id || selectedNode.id}</h2>
                    <p>{selectedNode.entity_type || t("未分类实体", "Unclassified entity")}</p>
                    <code>{selectedNode.source_id || selectedNode.id}</code>
                  </header>
                  {detailStatus === "loading" && <p className="query-panel-state" role="status">{t("正在加载实体详情与原文…", "Loading entity details and source text…")}</p>}
                  {detailStatus === "error" && detailFailure && <p className="query-panel-error" role="alert">{message(detailFailure)}</p>}
                  {entityDetail && (
                    entityDetail.description ? (
                      <div className="query-description">
                        <MarkdownRenderer markdown={entityDetail.description} compact />
                      </div>
                    ) : (
                      <p className="query-description">{t("此实体暂无描述。", "This entity has no description.")}</p>
                    )
                  )}
                  <dl className="query-detail-facts">
                    <div><dt>{t("可见关系", "Visible links")}</dt><dd>{formatNumber(graph.edges.filter((edge) => edge.source === selectedNode.id || edge.target === selectedNode.id).length)}</dd></div>
                    <div><dt>{t("全图度数", "Global degree")}</dt><dd>{formatNumber(selectedNode.degree)}</dd></div>
                    <div><dt>{t("实体证据", "Entity evidence")}</dt><dd>{formatNumber(selectedNode.evidence_count)}</dd></div>
                    <div><dt>{t("来源分片", "Source shards")}</dt><dd>{selectedNode.source_shards.join(" · ") || "—"}</dd></div>
                  </dl>
                  {entityDetail?.aliases.length ? (
                    <p className="query-aliases"><strong>{t("已登记别名", "Aliases")}:</strong> {entityDetail.aliases.map((alias) => alias.alias).join(" · ")}</p>
                  ) : null}
                  <div className="query-panel-actions">
                    <button type="button" onClick={() => void executeQuery(selectedNode.source_id, options)}>
                      {t("设为焦点", "Use as focus")}
                    </button>
                    <button type="button" onClick={() => void expandSelectedNode()} disabled={expanding}>
                      {expanding ? t("正在加入…", "Adding…") : t("加入 5 个邻居", "Add 5 neighbors")}
                    </button>
                  </div>
                </article>
              )}

              {selectedEdge && (
                <article className="query-inspector-body">
                  <header>
                    <span>{t("无向关系", "Undirected relationship")}</span>
                    {selectedEdge.description ? (
                      <div className="query-description">
                        <MarkdownRenderer markdown={selectedEdge.description} compact />
                      </div>
                    ) : (
                      <h2>{t("未描述关系", "Unlabelled relationship")}</h2>
                    )}
                    <p>{edgeEndpoint(selectedEdge.start_id)} — {edgeEndpoint(selectedEdge.end_id)}</p>
                    <code>{selectedEdge.edge_key}</code>
                  </header>
                  <dl className="query-detail-facts">
                    <div><dt>{t("关系证据", "Relationship evidence")}</dt><dd>{formatNumber(selectedEdge.evidence_count)}</dd></div>
                    <div><dt>{t("出现分片", "Occurrence shards")}</dt><dd>{formatNumber(selectedEdge.occurrence_count ?? 0)}</dd></div>
                    <div><dt>{t("来源分片", "Source shards")}</dt><dd>{(selectedEdge.relationship_source_shards ?? []).join(" · ") || "—"}</dd></div>
                    <div><dt>{t("图谱版本", "Graph version")}</dt><dd><code>{selectedEdge.graph_version}</code></dd></div>
                  </dl>
                  <div className="query-panel-actions">
                    <button type="button" onClick={() => void executeQuery(nodeById.get(selectedEdge.start_id)?.source_id ?? selectedEdge.start_id, options)}>
                      {t("以左端为焦点", "Focus left endpoint")}
                    </button>
                  </div>
                </article>
              )}

              {selectionNode && (
                <section className="query-evidence-panel" aria-labelledby="query-evidence-heading">
                  <header>
                    <div>
                      <span className="query-result-kicker">{t("原文证据", "Source evidence")}</span>
                      <h3 id="query-evidence-heading">{t("可回链的文本片段", "Traceable source chunks")}</h3>
                    </div>
                    {evidence && <span>{formatNumber(evidence.total)}</span>}
                  </header>
                  {evidenceStatus === "loading" && <p className="query-panel-state" role="status">{t("正在读取原文…", "Loading source text…")}</p>}
                  {evidenceStatus === "error" && evidenceFailure && <p className="query-panel-error" role="alert">{message(evidenceFailure)}</p>}
                  {evidenceStatus === "ready" && evidence && evidence.total === 0 && (
                    <p className="query-panel-empty">{t("这个对象当前没有已关联的原文。", "This object has no linked source chunks.")}</p>
                  )}
                  {evidence?.items.map((item) => (
                    <article className="query-evidence-item" key={`${item.chunk_id}-${item.object_key}`}>
                      <div>
                        <strong>{item.file_path || `${t("文档", "Document")} ${item.document_id}`}</strong>
                        <code>{t("分片", "Shard")} {item.shard_id} · {item.chunk_id}</code>
                      </div>
                      <blockquote>
                        <MarkdownRenderer
                          markdown={item.content}
                          documentFilePath={item.file_path}
                          compact
                        />
                      </blockquote>
                      {onOpenDocument && (item.document_id || item.file_path) && (
                        <button
                          type="button"
                          className="doc-open-btn"
                          onClick={() =>
                            onOpenDocument({
                              documentId: item.document_id,
                              filePath: item.file_path,
                              shardId: item.shard_id,
                              highlightChunkId: item.chunk_id
                            })
                          }
                        >
                          {t("渲染全文 (Markdown)", "Open document (Markdown)")}
                        </button>
                      )}
                    </article>
                  ))}
                  {evidence?.truncated && (
                    <button type="button" className="query-more-evidence" onClick={() => void loadMoreEvidence()} disabled={evidenceLoadingMore}>
                      {evidenceLoadingMore ? t("正在加载…", "Loading…") : t("加载更多原文", "Load more source text")}
                    </button>
                  )}
                </section>
              )}
            </aside>
          </div>

          <div className="query-entity-filter-bar" role="search" aria-label={t("筛选当前子图实体", "Filter entities in this subgraph")}>
            <input
              type="search"
              value={entityFilter}
              onChange={(event) => setEntityFilter(event.target.value)}
              placeholder={t(
                "搜索当前子图中的实体名称、类型或分片…",
                "Search entities by name, ID, type, or shard..."
              )}
            />
            {entityFilter.trim() && (
              <button type="button" onClick={() => setEntityFilter("")}>
                {t("清除筛选", "Clear")}
              </button>
            )}
          </div>

          {(() => {
            const needle = entityFilter.trim().toLowerCase();
            const filteredNodes = needle
              ? result.nodes.filter(
                  (node) =>
                    (node.name || "").toLowerCase().includes(needle) ||
                    (node.source_id || "").toLowerCase().includes(needle) ||
                    (node.entity_type || "").toLowerCase().includes(needle) ||
                    node.source_shards.some((s) => s.toLowerCase().includes(needle))
                )
              : result.nodes;
            const matchedNodeIds = new Set(filteredNodes.map((n) => n.id));
            const filteredEdges = needle
              ? result.edges.filter(
                  (edge) =>
                    matchedNodeIds.has(edge.start_id) ||
                    matchedNodeIds.has(edge.end_id) ||
                    (edge.description || "").toLowerCase().includes(needle)
                )
              : result.edges;

            return (
              <div className="query-tables-grid">
                <section className="query-data-card" aria-labelledby="query-nodes-heading">
                  <div className="query-data-heading">
                    <div>
                      <h2 id="query-nodes-heading">{t("节点", "Nodes")}</h2>
                      <p>{t("按查询相关性排序。选择节点即可查看详情与原文。", "Ranked by query relevance. Select a node to inspect details and source text.")}</p>
                    </div>
                    <span>
                      {needle
                        ? `${formatNumber(filteredNodes.length)} / ${formatNumber(result.nodes.length)}`
                        : formatNumber(result.nodes.length)}
                    </span>
                  </div>
                  {filteredNodes.length > 0 ? (
                    <div className="query-table-scroll" tabIndex={0} aria-label={t("节点结果表", "Node result table")}>
                      <table className="query-result-table query-node-table">
                        <caption className="sr-only">{t("查询子图节点结果", "Query subgraph node results")}</caption>
                        <thead>
                          <tr>
                            <th scope="col">{t("排名", "Rank")}</th>
                            <th scope="col">{t("实体", "Entity")}</th>
                            <th scope="col">{t("类型与分片", "Type and shards")}</th>
                            <th scope="col">{t("度数", "Degree")}</th>
                            <th scope="col">{t("证据", "Evidence")}</th>
                          </tr>
                        </thead>
                        <tbody>
                          {filteredNodes.map((node) => (
                            <tr className={node.id === selectedNodeId ? "is-selected" : undefined} key={node.id}>
                              <td><span className="query-rank">{formatNumber(node.rank)}</span></td>
                              <td>
                                <button type="button" className="query-object-button" onClick={() => selectNode(node)}>
                                  <strong>{node.name || node.source_id || node.id}</strong>
                                  <code>{node.source_id || node.id}</code>
                                </button>
                              </td>
                              <td>
                                <div className="query-type-value">
                                  <span>{node.entity_type || t("未分类实体", "Unclassified entity")}</span>
                                  <div className="query-shard-list">
                                    {node.source_shards.length > 0
                                      ? node.source_shards.map((shard) => <span key={shard}>{shard}</span>)
                                      : <span className="query-no-value">—</span>}
                                  </div>
                                </div>
                              </td>
                              <td className="query-number-cell">{formatNumber(node.degree)}</td>
                              <td className="query-number-cell">{formatNumber(node.evidence_count)}</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  ) : (
                    <p className="query-table-empty">{t("没有匹配当前搜索词的实体。", "No entities match the current filter.")}</p>
                  )}
                </section>

                <section className="query-data-card" aria-labelledby="query-edges-heading">
                  <div className="query-data-heading">
                    <div>
                      <h2 id="query-edges-heading">{t("关系", "Relationships")}</h2>
                      <p>{t("每个关系都显示无向端点、描述、来源分片和独立的关系证据数。", "Each relationship shows undirected endpoints, its description, source shards, and its own evidence count.")}</p>
                    </div>
                    <span>
                      {needle
                        ? `${formatNumber(filteredEdges.length)} / ${formatNumber(result.edges.length)}`
                        : formatNumber(result.edges.length)}
                    </span>
                  </div>
                  {filteredEdges.length > 0 ? (
                    <div className="query-table-scroll" tabIndex={0} aria-label={t("关系结果表", "Relationship result table")}>
                      <table className="query-result-table query-edge-table">
                        <caption className="sr-only">{t("查询子图关系结果", "Query subgraph relationship results")}</caption>
                        <thead>
                          <tr>
                            <th scope="col">{t("排名", "Rank")}</th>
                            <th scope="col">{t("关系", "Relationship")}</th>
                            <th scope="col">{t("端点", "Endpoints")}</th>
                            <th scope="col">{t("证据", "Evidence")}</th>
                          </tr>
                        </thead>
                        <tbody>
                          {filteredEdges.map((edge) => (
                            <tr className={edge.edge_key === selectedEdgeId ? "is-selected" : undefined} key={edge.edge_key}>
                              <td><span className="query-rank">{formatNumber(edge.rank)}</span></td>
                              <td>
                                <button type="button" className="query-object-button" onClick={() => selectEdge(edge)}>
                                  <strong>{compactRelationLabel(edge.description) || t("未描述关系", "Unlabelled relationship")}</strong>
                                  <code>{edge.edge_key}</code>
                                </button>
                              </td>
                              <td>
                                <div className="query-endpoints">
                                  <strong>{edgeEndpoint(edge.start_id)}</strong>
                                  <span aria-hidden="true">—</span>
                                  <strong>{edgeEndpoint(edge.end_id)}</strong>
                                </div>
                              </td>
                              <td className="query-number-cell">{formatNumber(edge.evidence_count)}</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  ) : (
                    <p className="query-table-empty">
                      {needle
                        ? t("没有匹配当前搜索词的关系。", "No relationships match the current filter.")
                        : t("当前预算内没有关系。", "No relationships were returned within the current budget.")}
                    </p>
                  )}
                </section>
              </div>
            );
          })()}
        </>
      )}
    </div>
  );
}
