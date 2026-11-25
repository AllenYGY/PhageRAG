import { layerBorder } from "@sigma/node-border";
import { MultiDirectedGraph } from "graphology";
import Sigma, { DEFAULT_STYLES } from "sigma";
import { pathCurved, pathLine, sdfCircle } from "sigma/rendering";
import { useEffect, useRef, useState } from "react";

import { useLocale } from "../locale";
import type { GraphEdge, GraphNode } from "../types";
import {
  compactRelationLabel,
  computeSmallGraphLayout,
  denseLabelNodeIds,
  entityTypeColor,
  smallGraphNodeLabel
} from "./smallGraph";

interface Props {
  nodes: GraphNode[];
  edges: GraphEdge[];
  selectedNodeId?: string | null;
  selectedEdgeId?: string | null;
  focusId?: string | null;
  onNodeClick: (node: GraphNode) => void;
  onEdgeClick: (edge: GraphEdge) => void;
  onStageClick: () => void;
}

interface NodeAttributes extends GraphNode {
  borderColor?: string;
  borderSize?: number;
  labelVisibility?: "visible" | "hidden" | "auto";
}

interface EdgeAttributes extends GraphEdge {
  selectionLabel?: string;
}

const MAP_SURFACE = "rgba(0, 0, 0, 0)";
const MAP_INK = "#f3f6fc";
const MAP_MUTED = "#a9b8ce";
const MAP_ACCENT = "#f7d27a";

const GRAPH_PRIMITIVES = {
  nodes: {
    shapes: [sdfCircle()],
    layers: [
      layerBorder({
        borders: [
          {
            size: { attribute: "borderSize", default: 2.5 },
            color: { attribute: "borderColor", default: "#263750" },
            mode: "pixels"
          },
          {
            size: 0,
            color: { attribute: "color" },
            fill: true
          }
        ]
      })
    ]
  },
  edges: {
    paths: [
      pathLine(),
      pathCurved({
        curvature: { attribute: "curvature", default: 0.12 },
        segments: 18
      })
    ]
  }
};

function cameraMotion() {
  return { duration: window.matchMedia("(prefers-reduced-motion: reduce)").matches ? 0 : 180 };
}

function nodeSize(node: GraphNode, isFocus: boolean, totalNodes = 50): number {
  if (node.kind === "community") {
    return Math.min(15, 6.5 + Math.log10(Math.max(10, node.nodes || 10)) * 1.65);
  }
  const base = totalNodes <= 45 ? 8 : 5.5;
  return Math.min(18, base + Math.log2(Math.max(1, node.degree || 1)) * 1.65) + (isFocus ? 3 : 0);
}

function edgeSize(edge: GraphEdge): number {
  const evidence = edge.evidence_count || edge.weight || 1;
  return Math.min(3.4, 0.7 + Math.log2(evidence + 1) * 0.62);
}

function edgeCurvature(edge: GraphEdge, index: number): number {
  let hash = index % 7;
  for (let cursor = 0; cursor < edge.id.length; cursor += 1) {
    hash = (hash * 31 + edge.id.charCodeAt(cursor)) >>> 0;
  }
  return 0.07 + (hash % 5) * 0.018;
}

function edgeSelectionLabel(edge: GraphEdge): string {
  const label = compactRelationLabel(edge.description || edge.label || "Relationship", 72);
  const evidence = edge.evidence_count || edge.weight;
  return evidence ? `${label} · ${evidence} evidence` : label;
}

function labelPosition(
  position: { x: number; y: number },
  isFocus: boolean,
  compact: boolean
) {
  if (isFocus) return "below" as const;
  if (compact) return position.y >= 0 ? "above" as const : "below" as const;
  if (position.x > 0.2) return "right" as const;
  if (position.x < -0.2) return "left" as const;
  return position.y >= 0 ? "above" as const : "below" as const;
}

function graphLabelDensity(nodeCount: number, compact: boolean): number {
  if (compact) {
    if (nodeCount <= 10) return 0.92;
    if (nodeCount <= 20) return 0.6;
    return 0.5;
  }
  if (nodeCount <= 10) return 1;
  if (nodeCount <= 20) return 0.5;
  return 0.42;
}

function graphLabelGridSize(nodeCount: number, compact: boolean): number {
  if (compact) {
    if (nodeCount <= 10) return 96;
    if (nodeCount <= 20) return 118;
    if (nodeCount <= 30) return 138;
    return 164;
  }
  if (nodeCount <= 10) return 118;
  if (nodeCount <= 20) return 142;
  if (nodeCount <= 30) return 168;
  return 196;
}

function graphLabelLimit(nodeCount: number, compact: boolean): number {
  if (nodeCount <= 20) return nodeCount;
  if (nodeCount <= 30) return compact ? 10 : 16;
  return compact ? 6 : 12;
}

export function GraphCanvas({
  nodes,
  edges,
  selectedNodeId,
  selectedEdgeId,
  focusId,
  onNodeClick,
  onEdgeClick,
  onStageClick
}: Props) {
  const { t } = useLocale();
  const containerRef = useRef<HTMLDivElement>(null);
  const sigmaRef = useRef<Sigma | null>(null);
  const cameraRef = useRef<ReturnType<Sigma["getCamera"]> | null>(null);
  const hoveredNodeRef = useRef<string | null>(null);
  const hoveredEdgeRef = useRef<string | null>(null);
  const cameraStateRef = useRef<
    ReturnType<ReturnType<Sigma["getCamera"]>["getState"]> | null
  >(null);
  const fitRatioRef = useRef<number>(1);
  const previousFocusRef = useRef<string | null>(focusId ?? null);
  const previousGraphKeyRef = useRef<string>("");
  const selectionRef = useRef({ selectedNodeId, selectedEdgeId });
  const [renderError, setRenderError] = useState(false);
  const callbacks = useRef({ onNodeClick, onEdgeClick, onStageClick });
  const selectedEdge = edges.find((edge) => edge.id === selectedEdgeId) || null;
  selectionRef.current = { selectedNodeId, selectedEdgeId };
  callbacks.current = { onNodeClick, onEdgeClick, onStageClick };

  useEffect(() => {
    const container = containerRef.current;
    const graphKey = focusId
      ? `focus:${focusId}`
      : `set:${nodes.length}:${nodes[0]?.id ?? ""}:${nodes[nodes.length - 1]?.id ?? ""}`;
    if (
      previousFocusRef.current !== (focusId ?? null) ||
      previousGraphKeyRef.current !== graphKey
    ) {
      cameraStateRef.current = null;
      previousFocusRef.current = focusId ?? null;
      previousGraphKeyRef.current = graphKey;
      hoveredNodeRef.current = null;
      hoveredEdgeRef.current = null;
    }
    if (!container || nodes.length === 0) {
      return undefined;
    }
    const graph = new MultiDirectedGraph({ allowSelfLoops: true });
    const compact = container.clientWidth < 560;
    const aspectRatio =
      container.clientHeight > 0
        ? Math.max(1, Math.min(2.4, (container.clientWidth / container.clientHeight) * 0.88))
        : 1.6;
    const layout = computeSmallGraphLayout(nodes, edges, focusId, compact ? 1 : aspectRatio);
    const prioritizedLabels =
      nodes.length > 20
        ? denseLabelNodeIds(
            nodes,
            focusId,
            graphLabelLimit(nodes.length, compact),
            layout.nodes,
            compact
          )
        : null;
    nodes.forEach((node) => {
      const position = layout.nodes.get(node.id) || { x: 0, y: 0 };
      const isFocus = node.id === focusId;
      const displayName = node.name || node.label || node.id;
      graph.addNode(node.id, {
        ...node,
        shape: "circle",
        canvasLabel:
          compact && !isFocus && nodes.length > 1
            ? compactRelationLabel(displayName, 16)
            : smallGraphNodeLabel(node, nodes.length),
        x: position.x,
        y: position.y,
        labelPosition: labelPosition(position, isFocus, compact),
        labelSize: isFocus ? (compact ? 13 : 14) : compact ? 11 : nodes.length <= 20 ? 12 : 11,
        labelVisibility: prioritizedLabels
          ? prioritizedLabels.has(node.id)
            ? "visible"
            : "hidden"
          : nodes.length <= 10
            ? "visible"
            : "auto",
        size: nodeSize(node, isFocus, nodes.length),
        color:
          node.kind === "community"
            ? entityTypeColor("community")
            : entityTypeColor(node.entity_type),
        borderColor: isFocus ? MAP_ACCENT : "#263750",
        borderSize: isFocus ? 3 : 2.25,
        opacity: 1
      });
    });
    edges.forEach((edge, index) => {
      if (!graph.hasNode(edge.source) || !graph.hasNode(edge.target)) {
        return;
      }
      try {
        graph.addEdgeWithKey(edge.id, edge.source, edge.target, {
          ...edge,
          path: "curved",
          curvature: edgeCurvature(edge, index),
          label: compactRelationLabel(edge.description || edge.label || "", 44),
          selectionLabel: edgeSelectionLabel(edge),
          size: edgeSize(edge),
          color: "#8299c1",
          opacity: edges.length > 80 ? 0.16 : 0.38
        });
      } catch {
        // One malformed edge should not make the entire exploration unusable.
      }
    });

    const selectionLabel = (attributes: { selectionLabel?: string; label?: string }) =>
      attributes.selectionLabel || attributes.label || "";
    const connectedTo = (node: string, activeId: string | null): boolean => {
      if (!activeId || !graph.hasNode(activeId)) return false;
      return node === activeId || graph.hasEdge(activeId, node) || graph.hasEdge(node, activeId);
    };
    const edgeContains = (
      attributes: { source?: string; target?: string },
      activeId: string | null
    ): boolean =>
      Boolean(activeId && (attributes.source === activeId || attributes.target === activeId));

    let sigma: Sigma;
    try {
      sigma = new Sigma(graph, container, {
        primitives: GRAPH_PRIMITIVES,
        settings: {
          allowInvalidContainer: true,
          renderEdgeLabels: true,
          enableEdgeEvents: true,
          itemSizesReference: "screen",
          labelDensity: graphLabelDensity(nodes.length, compact),
          labelGridCellSize: graphLabelGridSize(nodes.length, compact),
          labelRenderedSizeThreshold: nodes.length <= 10 ? 2 : 7,
          minCameraRatio: 0.08,
          maxCameraRatio: 8,
          stagePadding: compact
            ? 32
            : Math.max(
                36,
                Math.min(54, Math.round(Math.min(container.clientWidth, container.clientHeight) * 0.11))
              )
        },
        nodeReducer: (node, data) => {
          const attributes = graph.getNodeAttributes(node) as NodeAttributes;
          const selection = selectionRef.current;
          const activeNode = selection.selectedNodeId || hoveredNodeRef.current;
          const hoveredEdge = hoveredEdgeRef.current
            ? graph.getEdgeAttributes(hoveredEdgeRef.current)
            : null;
          const selectedEdge = selection.selectedEdgeId
            ? graph.getEdgeAttributes(selection.selectedEdgeId)
            : null;
          const selected = selection.selectedNodeId === node;
          const hovered = hoveredNodeRef.current === node;
          const focus = focusId === node;
          const endpointOfHoveredEdge =
            hoveredEdge &&
            (hoveredEdge.source === node || hoveredEdge.target === node);
          const endpointOfSelectedEdge =
            selectedEdge &&
            (selectedEdge.source === node || selectedEdge.target === node);
          const forceLabel =
            selected ||
            hovered ||
            focus ||
            Boolean(endpointOfHoveredEdge) ||
            Boolean(endpointOfSelectedEdge);
          const related = !activeNode || connectedTo(node, activeNode);
          const borderColor =
            selected || endpointOfHoveredEdge
              ? MAP_ACCENT
              : hovered
                ? "#ffffff"
                : focus
                  ? MAP_ACCENT
                  : attributes.borderColor;
          return {
            ...data,
            size: data.size + (hovered ? 1.5 : 0),
            opacity: related ? 1 : 0.24,
            borderColor,
            borderSize:
              selected || hovered || endpointOfHoveredEdge ? 3 : attributes.borderSize,
            labelVisibility:
              activeNode && !related
                ? "hidden"
                : forceLabel
                  ? "visible"
                  : attributes.labelVisibility,
            labelColor: focus || selected || hovered ? "#ffffff" : MAP_INK,
            labelBackgroundColor: undefined,
            labelBackgroundPadding: undefined
          };
        },
        edgeReducer: (edge, data) => {
          const attributes = graph.getEdgeAttributes(edge) as EdgeAttributes;
          const selection = selectionRef.current;
          const activeNode = selection.selectedNodeId || hoveredNodeRef.current;
          const selected = selection.selectedEdgeId === edge;
          const hovered = hoveredEdgeRef.current === edge;
          const related = edgeContains(
            { source: graph.source(edge), target: graph.target(edge) },
            activeNode
          );
          return {
            ...data,
            color: selected || hovered ? MAP_ACCENT : related ? "#bcd0f1" : data.color,
            opacity: selected || hovered ? 1 : activeNode ? (related ? 0.9 : 0.08) : data.opacity,
            size: selected || hovered ? data.size + 1.2 : data.size,
            label: selectionLabel(attributes),
            labelVisibility: selected || hovered ? "visible" : "hidden",
            labelPosition: "above",
            labelColor: selected || hovered ? MAP_ACCENT : MAP_MUTED,
            labelBackgroundColor: selected || hovered ? "#101b30d9" : "rgba(0, 0, 0, 0)",
            labelBackgroundPadding: 4
          };
        },
        styles: {
          nodes: {
            ...DEFAULT_STYLES.nodes,
            backdropVisibility: "hidden",
            label: { attribute: "canvasLabel" },
            labelPosition: { attribute: "labelPosition" },
            labelSize: { attribute: "labelSize" },
            labelVisibility: { attribute: "labelVisibility" },
            labelColor: { attribute: "labelColor" },
            color: { attribute: "color" },
            opacity: { attribute: "opacity", defaultValue: 1 }
          },
          edges: {
            ...DEFAULT_STYLES.edges,
            path: { attribute: "path" },
            label: { attribute: "label" },
            labelPosition: { attribute: "labelPosition" },
            labelVisibility: { attribute: "labelVisibility" },
            labelColor: { attribute: "labelColor" },
            labelBackgroundColor: { attribute: "labelBackgroundColor" },
            labelBackgroundPadding: { attribute: "labelBackgroundPadding" },
            opacity: { attribute: "opacity", defaultValue: 0.38 }
          },
          stage: {
            background: MAP_SURFACE
          }
        }
      });
    } catch (error) {
      console.error("图谱画布初始化失败", error);
      setRenderError(true);
      return undefined;
    }
    setRenderError(false);
    const camera = sigma.getCamera();
    sigmaRef.current = sigma;
    cameraRef.current = camera;

    const layoutValues = [...layout.nodes.values()];
    const minX = Math.min(...layoutValues.map((p) => p.x));
    const maxX = Math.max(...layoutValues.map((p) => p.x));
    const minY = Math.min(...layoutValues.map((p) => p.y));
    const maxY = Math.max(...layoutValues.map((p) => p.y));
    const spanX = Math.max(maxX - minX, 0.001);
    const spanY = Math.max(maxY - minY, 0.001);
    const dataAspect = spanX / spanY;
    const containerAspect =
      container.clientHeight > 0 ? container.clientWidth / container.clientHeight : 1;
    const effectiveWide = Math.min(dataAspect, containerAspect);
    const fitRatio =
      !compact && nodes.length > 3 && effectiveWide > 1.15
        ? Math.max(nodes.length <= 45 ? 0.62 : 0.45, 1.14 / effectiveWide)
        : 1;
    fitRatioRef.current = fitRatio;

    if (cameraStateRef.current) {
      camera.setState(cameraStateRef.current);
    } else if (fitRatio < 0.98) {
      camera.setState({ x: 0.5, y: 0.5, ratio: fitRatio, angle: 0 });
    }

    sigma.on("clickNode", ({ node }) => {
      if (!graph.hasNode(node)) return;
      callbacks.current.onNodeClick(graph.getNodeAttributes(node) as GraphNode);
    });
    sigma.on("clickEdge", ({ edge }) => {
      if (!graph.hasEdge(edge)) return;
      callbacks.current.onEdgeClick(graph.getEdgeAttributes(edge) as GraphEdge);
    });
    sigma.on("clickStage", () => callbacks.current.onStageClick());
    sigma.on("enterNode", ({ node }) => {
      hoveredNodeRef.current = node;
      hoveredEdgeRef.current = null;
      sigma.refresh();
    });
    sigma.on("leaveNode", () => {
      hoveredNodeRef.current = null;
      sigma.refresh();
    });
    sigma.on("enterEdge", ({ edge }) => {
      hoveredEdgeRef.current = edge;
      hoveredNodeRef.current = null;
      sigma.refresh();
    });
    sigma.on("leaveEdge", () => {
      hoveredEdgeRef.current = null;
      sigma.refresh();
    });

    const observer = new ResizeObserver(([entry]) => {
      if (entry && entry.contentRect.width > 0 && entry.contentRect.height > 0) {
        sigma.resize();
        sigma.refresh();
      }
    });
    observer.observe(container);
    return () => {
      cameraStateRef.current = camera.getState();
      sigmaRef.current = null;
      cameraRef.current = null;
      hoveredNodeRef.current = null;
      hoveredEdgeRef.current = null;
      camera.cancelAnimation();
      observer.disconnect();
      sigma.kill();
    };
  }, [nodes, edges, focusId]);

  useEffect(() => {
    sigmaRef.current?.refresh();
  }, [selectedNodeId, selectedEdgeId]);

  return (
    <div className="graph-canvas">
      <div className="graph-renderer" ref={containerRef} />
      {selectedEdge && (
        <div className="graph-edge-callout" role="status">
          <span>{t("已选关系", "Selected relationship")}</span>
          <strong>
            {compactRelationLabel(
              selectedEdge.description || selectedEdge.label || t("未描述关系", "Unlabelled relationship"),
              150
            )}
          </strong>
          <small>
            {t(
              `${selectedEdge.evidence_count || selectedEdge.weight || 1} 条证据`,
              `${selectedEdge.evidence_count || selectedEdge.weight || 1} evidence`
            )}
          </small>
        </div>
      )}
      {renderError ? (
        <div className="empty-map" role="status">
          <h2>{t("图谱画布暂不可用", "The graph canvas is temporarily unavailable")}</h2>
          <p>{t("仍可通过搜索和结果列表打开实体详情。", "You can still open entity details from search results.")}</p>
        </div>
      ) : (
        <div className="graph-tools" role="group" aria-label={t("图谱缩放", "Graph zoom")}>
          <button type="button" aria-label={t("放大图谱", "Zoom in on graph")} onClick={() => void cameraRef.current?.zoomIn(cameraMotion())}>
            <span className="zoom-plus" aria-hidden="true" />
          </button>
          <button type="button" aria-label={t("缩小图谱", "Zoom out on graph")} onClick={() => void cameraRef.current?.zoomOut(cameraMotion())}>
            <span className="zoom-minus" aria-hidden="true" />
          </button>
          <button
            type="button"
            onClick={() =>
              void cameraRef.current?.animate(
                { x: 0.5, y: 0.5, ratio: fitRatioRef.current, angle: 0 },
                cameraMotion()
              )
            }
          >
            {t("适应", "Fit")}
          </button>
        </div>
      )}
    </div>
  );
}
