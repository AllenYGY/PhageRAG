import { useCallback, useEffect, useMemo, useRef, useState } from "react";

import { api } from "../api";
import { useLocale } from "../locale";
import type {
  ComponentCursorFilters,
  ComponentCursorPage,
  ComponentCursorSummary,
  DocumentLookupTarget,
  EntityDetail,
  EvidencePage,
  GraphEdge,
  GraphNode,
  GraphSubset
} from "../types";
import { GraphCanvas } from "./GraphCanvas";
import { MarkdownRenderer } from "./MarkdownRenderer";
import "./components-explorer.css";

interface Props {
  onOpenDocument: (target: DocumentLookupTarget) => void;
  onOpenHierarchy: () => void;
}

type PresetKey = "medium" | "all" | "small" | "pairs" | "custom";

interface ScalePreset {
  key: Exclude<PresetKey, "custom">;
  label: [string, string];
  hint: [string, string];
  min_nodes: number;
  max_nodes: number | null;
}

const SCALE_PRESETS: ScalePreset[] = [
  {
    key: "medium",
    label: ["中型知识岛 (10–100)", "Medium islands (10–100)"],
    hint: [
      "与主图断连、含 10–100 个节点的独立子图（常见为单篇论文作者网或独立专题小网），适合整图直览。",
      "Disconnected subgraphs with 10–100 nodes (typically standalone paper author nets or niche topic clusters), ideal for full inspection."
    ],
    min_nodes: 10,
    max_nodes: 100
  },
  {
    key: "all",
    label: ["全部 (含主分量)", "All (incl. giant)"],
    hint: [
      "包含所有连通分量（≥2 节点），首位为占全库 ~92.8% 的巨型主连通分量，其余按规模降序排列。",
      "All connected components (≥2 nodes), starting with the ~92.8% giant component followed by smaller islands."
    ],
    min_nodes: 2,
    max_nodes: null
  },
  {
    key: "small",
    label: ["小型团簇 (3–9)", "Small clusters (3–9)"],
    hint: [
      "3–9 个节点的局部实体小团，通常是局部段落抽取出的独立概念组，尚未桥接到主网。",
      "Small 3–9 node local groups extracted from isolated passages that have not bridged into the main graph."
    ],
    min_nodes: 3,
    max_nodes: 9
  },
  {
    key: "pairs",
    label: ["双节点对 (2)", "Pairs (2)"],
    hint: [
      "仅由 2 个实体与 1 条关系组成的最小边缘弱关联碎片（A — B）。",
      "Minimal 2-node, 1-edge peripheral fragments (A — B)."
    ],
    min_nodes: 2,
    max_nodes: 2
  }
];

type ShapeKind = "giant" | "star" | "cluster" | "pair" | "mesh";

function classifyShape(item: ComponentCursorSummary): { kind: ShapeKind; label: [string, string] } {
  if (item.nodes >= 1000) {
    return { kind: "giant", label: ["主干 Giant", "Giant"] };
  }
  if (item.nodes <= 2) {
    return { kind: "pair", label: ["双节点 Pair", "Pair"] };
  }
  if (item.max_degree >= item.nodes - 2 && item.degree_one_nodes >= item.nodes - 2) {
    return { kind: "star", label: ["星状 Star", "Star"] };
  }
  if (item.min_degree >= 2 || item.degree_one_nodes / Math.max(1, item.nodes) <= 0.25) {
    return { kind: "cluster", label: ["紧密团簇", "Cluster"] };
  }
  return { kind: "mesh", label: ["网状 Mesh", "Mesh"] };
}

function graphFromSubset(subset: GraphSubset): { nodes: GraphNode[]; edges: GraphEdge[] } {
  const nodes: GraphNode[] = subset.nodes.map((node) => ({
    id: String(node.id || node.source_id || ""),
    kind: "entity",
    label: String(node.name || node.source_id || node.id || ""),
    source_id: String(node.source_id || ""),
    name: String(node.name || node.source_id || ""),
    entity_type: String(node.entity_type || ""),
    degree: Number(node.degree || 0),
    core_number: typeof node.core_number === "number" ? node.core_number : undefined,
    source_shards: Array.isArray(node.source_shards) ? node.source_shards.map(String) : [],
    evidence_count: Number(node.evidence_count || 0),
    x: typeof node.x === "number" ? node.x : undefined,
    y: typeof node.y === "number" ? node.y : undefined
  }));
  const edges: GraphEdge[] = subset.edges.map((edge, idx) => {
    const source = String(edge.source || edge.start_id || "");
    const target = String(edge.target || edge.end_id || "");
    return {
      id: String(edge.id || edge.edge_key || `${source}-${target}-${idx}`),
      source,
      target,
      label: String(edge.description || ""),
      description: String(edge.description || ""),
      occurrence_count: Number(edge.occurrence_count || 0),
      evidence_count: Number(edge.evidence_count || 0),
      source_shards: Array.isArray(edge.relationship_source_shards)
        ? edge.relationship_source_shards.map(String)
        : []
    };
  });
  return { nodes, edges };
}

function parseShards(value: string): string[] {
  return value
    .split(/[,\s]+/)
    .map((s) => s.trim())
    .filter(Boolean);
}

export function ComponentsExplorer({ onOpenDocument, onOpenHierarchy }: Props) {
  const { t, formatNumber } = useLocale();
  const [preset, setPreset] = useState<PresetKey>("medium");
  const [filters, setFilters] = useState<ComponentCursorFilters>({
    min_nodes: 10,
    max_nodes: 100,
    shards: []
  });
  const [draft, setDraft] = useState<ComponentCursorFilters>({
    min_nodes: 10,
    max_nodes: 100,
    shards: []
  });
  const [page, setPage] = useState<ComponentCursorPage | null>(null);
  const [cursor, setCursor] = useState<string | null>(null);
  const [cursorStack, setCursorStack] = useState<Array<string | null>>([]);
  const [listLoading, setListLoading] = useState(false);
  const [listError, setListError] = useState<string | null>(null);

  const [selectedComponent, setSelectedComponent] = useState<ComponentCursorSummary | null>(null);
  const [subset, setSubset] = useState<GraphSubset | null>(null);
  const [graphLoading, setGraphLoading] = useState(false);
  const [graphError, setGraphError] = useState<string | null>(null);

  const [selectedNode, setSelectedNode] = useState<GraphNode | null>(null);
  const [selectedEdge, setSelectedEdge] = useState<GraphEdge | null>(null);
  const [entityDetail, setEntityDetail] = useState<EntityDetail | null>(null);
  const [evidence, setEvidence] = useState<EvidencePage | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);

  const graphReqIdRef = useRef(0);
  const detailReqIdRef = useRef(0);

  const loadComponentGraph = useCallback(
    async (item: ComponentCursorSummary, activeShards: string[]) => {
      const reqId = ++graphReqIdRef.current;
      setSelectedComponent(item);
      setGraphLoading(true);
      setGraphError(null);
      setSelectedNode(null);
      setSelectedEdge(null);
      setEntityDetail(null);
      setEvidence(null);
      try {
        const result = await api.component(item.component_id, activeShards);
        if (graphReqIdRef.current !== reqId) return;
        setSubset(result);
      } catch (err) {
        if (graphReqIdRef.current !== reqId) return;
        setSubset(null);
        setGraphError(
          err instanceof Error ? err.message : t("连通分量子图加载失败", "Failed to load component subgraph")
        );
      } finally {
        if (graphReqIdRef.current === reqId) {
          setGraphLoading(false);
        }
      }
    },
    [t]
  );

  const loadPage = useCallback(
    async (
      nextCursor: string | null,
      nextFilters: ComponentCursorFilters,
      nextStack: Array<string | null>
    ) => {
      setListLoading(true);
      setListError(null);
      try {
        const loaded = await api.componentIndex(nextFilters, nextCursor, 25);
        setPage(loaded);
        setCursor(nextCursor);
        setCursorStack(nextStack);
        setFilters(nextFilters);
        if (loaded.items.length > 0) {
          void loadComponentGraph(loaded.items[0], nextFilters.shards);
        } else {
          setSelectedComponent(null);
          setSubset(null);
        }
      } catch (err) {
        setListError(
          err instanceof Error ? err.message : t("连通分量索引加载失败", "Failed to load component index")
        );
      } finally {
        setListLoading(false);
      }
    },
    [loadComponentGraph, t]
  );

  useEffect(() => {
    void loadPage(null, { min_nodes: 10, max_nodes: 100, shards: [] }, []);
  }, [loadPage]);

  const selectPreset = (item: ScalePreset) => {
    const next: ComponentCursorFilters = {
      min_nodes: item.min_nodes,
      max_nodes: item.max_nodes,
      shards: draft.shards
    };
    setPreset(item.key);
    setDraft(next);
    void loadPage(null, next, []);
  };

  const applyCustomFilters = () => {
    setPreset("custom");
    void loadPage(null, draft, []);
  };

  const resetFilters = () => {
    const base: ComponentCursorFilters = { min_nodes: 10, max_nodes: 100, shards: [] };
    setPreset("medium");
    setDraft(base);
    void loadPage(null, base, []);
  };

  const handleNodeClick = async (node: GraphNode) => {
    const reqId = ++detailReqIdRef.current;
    setSelectedNode(node);
    setSelectedEdge(null);
    setEntityDetail(null);
    setEvidence(null);
    setDetailLoading(true);
    try {
      const identifier = node.source_id || node.id;
      const [detail, ev] = await Promise.all([
        api.entity(identifier),
        api.entityEvidence(node.id, 0, 10)
      ]);
      if (detailReqIdRef.current !== reqId) return;
      setEntityDetail(detail);
      setEvidence(ev);
    } catch {
      // Keep basic node card even if extra evidence fails.
    } finally {
      if (detailReqIdRef.current === reqId) {
        setDetailLoading(false);
      }
    }
  };

  const handleEdgeClick = async (edge: GraphEdge) => {
    const reqId = ++detailReqIdRef.current;
    setSelectedEdge(edge);
    setSelectedNode(null);
    setEntityDetail(null);
    setEvidence(null);
    if (!edge.id) return;
    setDetailLoading(true);
    try {
      const ev = await api.relationshipEvidence(edge.id, 0, 10);
      if (detailReqIdRef.current !== reqId) return;
      setEvidence(ev);
    } catch {
      // Keep basic edge card.
    } finally {
      if (detailReqIdRef.current === reqId) {
        setDetailLoading(false);
      }
    }
  };

  const graph = useMemo(
    () => (subset ? graphFromSubset(subset) : { nodes: [], edges: [] }),
    [subset]
  );

  const activeShape = selectedComponent ? classifyShape(selectedComponent) : null;
  const activePreset = SCALE_PRESETS.find((item) => item.key === preset) ?? null;

  return (
    <section className="comp-explorer" aria-label={t("连通分量工作台", "Connected components workbench")}>
      <div className="comp-toolbar">
        <div className="comp-presets" role="group" aria-label={t("分量规模分桶", "Component size presets")}>
          {SCALE_PRESETS.map((item) => (
            <button
              key={item.key}
              type="button"
              className={preset === item.key ? "comp-preset-btn active" : "comp-preset-btn"}
              title={t(item.hint[0], item.hint[1])}
              onClick={() => selectPreset(item)}
              disabled={listLoading}
            >
              {t(item.label[0], item.label[1])}
            </button>
          ))}
        </div>
        <details className="comp-advanced">
          <summary>{t("高级筛选（自定义规模 / 分片）", "Advanced filters")}</summary>
          <div className="comp-advanced-fields">
            <label>
              <span>{t("最少节点", "Min nodes")}</span>
              <input
                type="number"
                min={1}
                value={draft.min_nodes}
                onChange={(e) =>
                  setDraft({ ...draft, min_nodes: Math.max(1, Number(e.target.value) || 1) })
                }
              />
            </label>
            <label>
              <span>{t("最多节点", "Max nodes")}</span>
              <input
                type="number"
                min={1}
                value={draft.max_nodes ?? ""}
                placeholder={t("不限", "Any")}
                onChange={(e) =>
                  setDraft({
                    ...draft,
                    max_nodes: e.target.value ? Math.max(1, Number(e.target.value)) : null
                  })
                }
              />
            </label>
            <label>
              <span>{t("来源分片", "Shards")}</span>
              <input
                value={draft.shards.join(",")}
                placeholder={t("例如 00,02", "e.g. 00,02")}
                onChange={(e) => setDraft({ ...draft, shards: parseShards(e.target.value) })}
              />
            </label>
            <div className="comp-advanced-actions">
              <button type="button" className="primary-action" onClick={applyCustomFilters} disabled={listLoading}>
                {t("应用", "Apply")}
              </button>
              <button type="button" onClick={resetFilters} disabled={listLoading}>
                {t("重置", "Reset")}
              </button>
            </div>
          </div>
        </details>
        {activePreset && (
          <p className="comp-preset-hint">
            <strong>{t(activePreset.label[0], activePreset.label[1])}：</strong>
            {t(activePreset.hint[0], activePreset.hint[1])}
          </p>
        )}
      </div>

      {listError && (
        <div className="error-banner" role="alert">
          <span>{listError}</span>
        </div>
      )}

      <div className="comp-split">
        <aside className="comp-list-pane" aria-label={t("分量列表", "Component list")}>
          <div className="comp-list-header">
            <strong>{t("匹配分量", "Matching components")}</strong>
            <span>
              {page ? `${formatNumber(page.items.length)} / ${formatNumber(page.total)}` : "—"}
            </span>
          </div>

          <div className="comp-list-scroll">
            {listLoading && !page && (
              <p className="comp-empty-state" role="status">{t("正在索引连通分量…", "Loading components…")}</p>
            )}
            {page && page.items.length === 0 && (
              <p className="comp-empty-state">{t("当前筛选下没有匹配的连通分量。", "No components match the current filters.")}</p>
            )}
            {page?.items.map((item) => {
              const shape = classifyShape(item);
              const isSelected = selectedComponent?.component_id === item.component_id;
              return (
                <button
                  key={item.component_id}
                  type="button"
                  className={isSelected ? "comp-card selected" : "comp-card"}
                  onClick={() => void loadComponentGraph(item, filters.shards)}
                >
                  <div className="comp-card-top">
                    <strong>#{formatNumber(item.component_id)}</strong>
                    <span className={`comp-shape-badge shape-${shape.kind}`}>
                      {t(shape.label[0], shape.label[1])}
                    </span>
                  </div>
                  <div className="comp-card-metrics">
                    <span>{formatNumber(item.nodes)} {t("节点", "nodes")}</span>
                    <span>{t("度", "deg")} {item.min_degree}–{formatNumber(item.max_degree)}</span>
                    <span>{formatNumber(item.degree_one_nodes)} {t("叶", "leaves")}</span>
                  </div>
                </button>
              );
            })}
          </div>

          <div className="comp-pager">
            <button
              type="button"
              disabled={listLoading || cursorStack.length === 0}
              onClick={() => {
                const prev = cursorStack[cursorStack.length - 1] ?? null;
                void loadPage(prev, filters, cursorStack.slice(0, -1));
              }}
            >
              {t("上一页", "Prev")}
            </button>
            <span>{t(`第 ${cursorStack.length + 1} 页`, `Page ${cursorStack.length + 1}`)}</span>
            <button
              type="button"
              disabled={listLoading || !page?.next_cursor}
              onClick={() => {
                if (page?.next_cursor) {
                  void loadPage(page.next_cursor, filters, [...cursorStack, cursor]);
                }
              }}
            >
              {t("下一页", "Next")}
            </button>
          </div>
        </aside>

        <div className="comp-stage-pane">
          {selectedComponent && (
            <div className="comp-stage-header">
              <div>
                <div className="comp-stage-title">
                  <h2>
                    {t("连通分量", "Component")} #{formatNumber(selectedComponent.component_id)}
                  </h2>
                  {activeShape && (
                    <span className={`comp-shape-badge shape-${activeShape.kind}`}>
                      {t(activeShape.label[0], activeShape.label[1])}
                    </span>
                  )}
                </div>
                <p>
                  {t(
                    `总规模 ${formatNumber(selectedComponent.nodes)} 节点 · 当前画布展示 ${formatNumber(graph.nodes.length)} 节点 / ${formatNumber(graph.edges.length)} 条关系 · 度数范围 ${selectedComponent.min_degree}–${formatNumber(selectedComponent.max_degree)}`,
                    `Total ${formatNumber(selectedComponent.nodes)} nodes · Canvas showing ${formatNumber(graph.nodes.length)} nodes / ${formatNumber(graph.edges.length)} edges · Degree ${selectedComponent.min_degree}–${formatNumber(selectedComponent.max_degree)}`
                  )}
                </p>
              </div>
              {selectedComponent.nodes >= 1000 && (
                <button type="button" className="comp-hierarchy-btn" onClick={onOpenHierarchy}>
                  {t("在 Hierarchy 中分层浏览主干 →", "Browse giant component in Hierarchy →")}
                </button>
              )}
            </div>
          )}

          {subset?.truncated && (
            <p className="comp-truncated-note" role="status">
              {t(
                "该分量超过单画布上限，当前优先展示核心度与度数最高的骨干节点。",
                "This component exceeds the canvas budget; showing the highest-degree / coreness backbone nodes."
              )}
            </p>
          )}

          {graphError && (
            <div className="error-banner" role="alert">
              <span>{graphError}</span>
            </div>
          )}

          <div className="comp-canvas-frame" aria-busy={graphLoading}>
            {graph.nodes.length > 0 ? (
              <GraphCanvas
                nodes={graph.nodes}
                edges={graph.edges}
                focusId={graph.nodes[0]?.id}
                selectedNodeId={selectedNode?.id}
                selectedEdgeId={selectedEdge?.id}
                onNodeClick={(n) => void handleNodeClick(n)}
                onEdgeClick={(e) => void handleEdgeClick(e)}
                onStageClick={() => {
                  setSelectedNode(null);
                  setSelectedEdge(null);
                  setEntityDetail(null);
                  setEvidence(null);
                }}
              />
            ) : (
              <div className="comp-empty-canvas">
                {graphLoading
                  ? t("正在加载分量子图…", "Loading component subgraph…")
                  : t("从左侧选择一个连通分量即可预览子图。", "Select a component on the left to preview its subgraph.")}
              </div>
            )}
            {graphLoading && graph.nodes.length > 0 && (
              <div className="loading-ribbon" role="status">{t("切换分量中…", "Loading component…")}</div>
            )}
          </div>

          {(selectedNode || selectedEdge) && (
            <section className="comp-inspector-card" aria-label={t("选中对象详情", "Selected object details")}>
              {selectedNode && (
                <div className="comp-inspector-head">
                  <div>
                    <h3>{entityDetail?.name || selectedNode.label}</h3>
                    <div className="comp-inspector-meta">
                      <span>{selectedNode.entity_type || t("未分类", "Unclassified")}</span>
                      <span>{t("度数", "Degree")}: {formatNumber(entityDetail?.degree ?? selectedNode.degree)}</span>
                      {selectedNode.source_shards && selectedNode.source_shards.length > 0 && (
                        <span>{t("分片", "Shards")}: {selectedNode.source_shards.join(", ")}</span>
                      )}
                    </div>
                  </div>
                  <button
                    type="button"
                    className="comp-close-btn"
                    onClick={() => {
                      setSelectedNode(null);
                      setEntityDetail(null);
                      setEvidence(null);
                    }}
                  >
                    {t("收起", "Dismiss")}
                  </button>
                </div>
              )}

              {selectedEdge && (
                <div className="comp-inspector-head">
                  <div>
                    <h3>{t("选中关系", "Selected relationship")}</h3>
                    <div className="comp-inspector-meta">
                      <span>{t("证据", "Evidence")}: {formatNumber(selectedEdge.evidence_count)}</span>
                    </div>
                  </div>
                  <button
                    type="button"
                    className="comp-close-btn"
                    onClick={() => {
                      setSelectedEdge(null);
                      setEvidence(null);
                    }}
                  >
                    {t("收起", "Dismiss")}
                  </button>
                </div>
              )}

              {detailLoading && (
                <p className="comp-empty-state">{t("正在加载详情与证据…", "Loading details and evidence…")}</p>
              )}

              {selectedNode && entityDetail?.description && (
                <div className="comp-inspector-desc">
                  <MarkdownRenderer markdown={entityDetail.description} compact />
                </div>
              )}

              {selectedEdge?.description && (
                <div className="comp-inspector-desc">
                  <MarkdownRenderer markdown={selectedEdge.description} compact />
                </div>
              )}

              {evidence && evidence.items.length > 0 && (
                <div className="comp-evidence-list">
                  <h4>{t(`原文证据 (${evidence.total})`, `Source evidence (${evidence.total})`)}</h4>
                  {evidence.items.slice(0, 4).map((item) => (
                    <article className="comp-evidence-item" key={`${item.shard_id}-${item.chunk_id}`}>
                      <div className="comp-evidence-top">
                        <strong>{item.file_path || item.document_id}</strong>
                        <span>{t("分片", "Shard")} {item.shard_id}</span>
                      </div>
                      <MarkdownRenderer
                        markdown={`${item.content.slice(0, 360)}${item.content.length > 360 ? "…" : ""}`}
                        documentFilePath={item.file_path}
                        compact
                      />
                      {(item.document_id || item.file_path) && (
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
                </div>
              )}
            </section>
          )}
        </div>
      </div>
    </section>
  );
}
