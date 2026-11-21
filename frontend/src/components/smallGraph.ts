import { MultiDirectedGraph } from "graphology";
import forceAtlas2 from "graphology-layout-forceatlas2";

import type {
  GraphEdge,
  GraphNode,
  NeighborPage,
  QuerySubgraphEdge,
  QuerySubgraphNode,
  QuerySubgraphResponse,
} from "../types.ts";

interface ExpansionOptions {
  expectedVersion: string;
  focusId: string;
  maxNewNodes: number;
}

interface ExpansionResult {
  status: "merged" | "stale";
  result: QuerySubgraphResponse;
  addedNodes: number;
  addedEdges: number;
}

export interface GraphPosition {
  x: number;
  y: number;
}

export interface SmallGraphLayout {
  nodes: Map<string, GraphPosition>;
  focus: GraphPosition | null;
}

export interface GraphTypeLegendItem {
  type: string;
  count: number;
  color: string;
}

const TYPE_COLORS = {
  protein: "#ff8f70",
  gene: "#5dc8c0",
  disease: "#e8bd55",
  process: "#8fa9ff",
  chemical: "#e69ac8",
  organism: "#93c977",
  community: "#a9b8d8",
  other: "#8ea5c9",
} as const;

const FALLBACK_TYPE_COLORS = [
  "#78a7ff",
  "#62d2b4",
  "#f0c66b",
  "#ff9875",
  "#c59cff",
  "#72cad7",
  "#ea9fc4",
  "#b4cf72",
  "#91b6e9",
  "#d6a86b"
] as const;

function normalizedType(type?: string): string {
  const normalized = (type || "").trim().toLocaleLowerCase();
  return !normalized || normalized === "unknown" ? "unclassified" : normalized;
}

function colorBucket(type?: string): keyof typeof TYPE_COLORS {
  const normalized = normalizedType(type);
  if (/protein|enzyme|receptor/.test(normalized)) return "protein";
  if (/gene|operon|sequence/.test(normalized)) return "gene";
  if (/disease|phenotype|infection/.test(normalized)) return "disease";
  if (/process|pathway|function|mechanism/.test(normalized)) return "process";
  if (/chemical|compound|drug|molecule/.test(normalized)) return "chemical";
  if (/organism|species|strain|bacter|phage|virus/.test(normalized)) return "organism";
  if (/community/.test(normalized)) return "community";
  return "other";
}

export function entityTypeColor(type?: string): string {
  const bucket = colorBucket(type);
  if (bucket !== "other") return TYPE_COLORS[bucket];
  const normalized = normalizedType(type);
  let hash = 0;
  for (let index = 0; index < normalized.length; index += 1) {
    hash = (hash * 31 + normalized.charCodeAt(index)) >>> 0;
  }
  return FALLBACK_TYPE_COLORS[hash % FALLBACK_TYPE_COLORS.length];
}

export function graphTypeLegend(nodes: GraphNode[]): GraphTypeLegendItem[] {
  const counts = new Map<string, number>();
  for (const node of nodes) {
    if (node.kind !== "entity") continue;
    const type = (node.entity_type || "unclassified").trim() || "unclassified";
    counts.set(type, (counts.get(type) || 0) + 1);
  }
  return [...counts.entries()]
    .map(([type, count]) => ({ type, count, color: entityTypeColor(type) }))
    .sort((left, right) => right.count - left.count || left.type.localeCompare(right.type));
}

export function denseLabelNodeIds(
  nodes: GraphNode[],
  focusId: string | null | undefined,
  limit: number,
  positions?: Map<string, GraphPosition>,
  compact = false
): Set<string> {
  const boundedLimit = Math.max(0, Math.min(limit, nodes.length));
  const ranked = nodes
    .slice()
    .sort((left, right) => {
      const focusOrder = Number(right.id === focusId) - Number(left.id === focusId);
      if (focusOrder !== 0) return focusOrder;
      const leftRank = Number.isFinite(left.rank) ? Number(left.rank) : Number.MAX_SAFE_INTEGER;
      const rightRank = Number.isFinite(right.rank) ? Number(right.rank) : Number.MAX_SAFE_INTEGER;
      return (
        leftRank - rightRank ||
        (right.degree || 0) - (left.degree || 0) ||
        (right.evidence_count || 0) - (left.evidence_count || 0) ||
        left.id.localeCompare(right.id)
      );
    });
  if (!positions) {
    return new Set(ranked.slice(0, boundedLimit).map((node) => node.id));
  }

  const positionValues = [...positions.values()];
  const minX = Math.min(...positionValues.map((position) => position.x));
  const maxX = Math.max(...positionValues.map((position) => position.x));
  const minY = Math.min(...positionValues.map((position) => position.y));
  const maxY = Math.max(...positionValues.map((position) => position.y));
  const centerNodeX = (minX + maxX) / 2;
  const centerNodeY = (minY + maxY) / 2;
  const positionSpan = Math.max(maxX - minX, maxY - minY, 1);
  const selected: string[] = [];
  const boxes: Array<{ left: number; right: number; top: number; bottom: number }> = [];
  const labelWidth = compact ? 82 : 150;
  const labelHeight = compact ? 14 : 16;
  const horizontalScale = compact ? 150 : 300;
  const verticalScale = compact ? 110 : 180;
  for (const node of ranked) {
    const position = positions.get(node.id);
    if (!position) continue;
    const centerX = ((position.x - centerNodeX) / positionSpan) * horizontalScale;
    const centerY =
      ((position.y - centerNodeY) / positionSpan) * verticalScale +
      (position.y >= centerNodeY ? -12 : 12);
    const box = {
      left: centerX - labelWidth / 2,
      right: centerX + labelWidth / 2,
      top: centerY - labelHeight / 2,
      bottom: centerY + labelHeight / 2
    };
    const overlaps = boxes.some(
      (placed) =>
        box.left < placed.right + 4 &&
        box.right > placed.left - 4 &&
        box.top < placed.bottom + 3 &&
        box.bottom > placed.top - 3
    );
    if (overlaps) continue;
    selected.push(node.id);
    boxes.push(box);
    if (selected.length >= boundedLimit) break;
  }
  return new Set(selected);
}

export function smallGraphNodeLabel(node: GraphNode, total = 1): string {
  const name = node.name || node.label || node.id;
  if (total > 25 || node.kind === "community") {
    return name.length > 34 ? `${name.slice(0, 33)}…` : name;
  }
  if (total > 12) {
    return name.length > 28 ? `${name.slice(0, 27)}…` : name;
  }
  const compactName = compactRelationLabel(name, 28);
  return typeof node.degree === "number"
    ? `${compactName} · ${node.degree}°`
    : compactName;
}

function radialPosition(index: number, total: number, focusId?: string | null): GraphPosition {
  if (total <= 1) return { x: 0, y: 0 };
  const focusOffset = focusId ? 1 : 0;
  const angle =
    (2 * Math.PI * (index - focusOffset)) / Math.max(total - focusOffset, 1) +
    (focusId ? -Math.PI / 2 : 0);
  const radius = 0.82 + 0.25 * Math.sqrt((index + focusOffset) / total);
  return {
    x: Math.cos(angle) * radius,
    y: Math.sin(angle) * radius
  };
}

function rounded(position: GraphPosition): GraphPosition {
  return {
    x: Math.round(position.x * 1_000_000) / 1_000_000,
    y: Math.round(position.y * 1_000_000) / 1_000_000
  };
}

function seedPositions(
  nodes: GraphNode[],
  focusId?: string | null
): Map<string, GraphPosition> {
  const positions = new Map<string, GraphPosition>();
  if (nodes.length === 1) {
    positions.set(nodes[0].id, { x: 0, y: 0 });
    return positions;
  }

  const groups = new Map<string, GraphNode[]>();
  for (const node of nodes) {
    if (node.id === focusId) continue;
    const key = normalizedType(node.entity_type);
    const group = groups.get(key) || [];
    group.push(node);
    groups.set(key, group);
  }
  const orderedGroups = [...groups.entries()].sort(
    ([leftType, leftNodes], [rightType, rightNodes]) =>
      rightNodes.length - leftNodes.length || leftType.localeCompare(rightType)
  );
  const groupCount = Math.max(orderedGroups.length, 1);
  const sector = (Math.PI * 2) / groupCount;

  orderedGroups.forEach(([, group], groupIndex) => {
    const centerAngle = groupIndex * sector - Math.PI / 2;
    group
      .slice()
      .sort((left, right) => (right.degree || 0) - (left.degree || 0) || left.id.localeCompare(right.id))
      .forEach((node, nodeIndex) => {
        const localOffset = group.length === 1 ? 0 : (nodeIndex / (group.length - 1) - 0.5) * sector * 0.72;
        const radius = 0.84 + 0.16 * (nodeIndex % 3);
        const angle = centerAngle + localOffset;
        positions.set(node.id, {
          x: Math.cos(angle) * radius,
          y: Math.sin(angle) * radius
        });
      });
  });

  if (focusId && nodes.some((node) => node.id === focusId)) {
    positions.set(focusId, { x: 0, y: 0 });
  }
  return positions;
}

export function computeSmallGraphLayout(
  nodes: GraphNode[],
  edges: GraphEdge[],
  focusId?: string | null
): SmallGraphLayout {
  if (nodes.length === 0) {
    return { nodes: new Map(), focus: null };
  }

  const hasExplicitPositions = nodes.some(
    (node) => typeof node.x === "number" && typeof node.y === "number"
  );
  if (hasExplicitPositions) {
    const positions = new Map<string, GraphPosition>();
    nodes.forEach((node, index) => {
      positions.set(
        node.id,
        typeof node.x === "number" && typeof node.y === "number"
          ? { x: node.x, y: node.y }
          : radialPosition(index, nodes.length, focusId)
      );
    });
    return {
      nodes: positions,
      focus: focusId && positions.has(focusId) ? positions.get(focusId) || null : null
    };
  }

  const seeded = seedPositions(nodes, focusId);
  const graph = new MultiDirectedGraph();
  nodes.forEach((node) => {
    const position = seeded.get(node.id) || radialPosition(graph.order, nodes.length, focusId);
    graph.addNode(node.id, {
      x: position.x,
      y: position.y
    });
  });
  edges.forEach((edge) => {
    if (!graph.hasNode(edge.source) || !graph.hasNode(edge.target)) return;
    try {
      graph.addEdgeWithKey(edge.id, edge.source, edge.target, {
        weight: Math.max(0.25, Math.min(6, edge.weight || edge.evidence_count || 1))
      });
    } catch {
      // Duplicate or malformed links should not prevent the small graph from rendering.
    }
  });

  if (graph.order > 1 && graph.size > 0) {
    const iterations = graph.order <= 12 ? 180 : graph.order <= 25 ? 140 : 100;
    forceAtlas2.assign(graph, {
      iterations,
      getEdgeWeight: "weight",
      settings: {
        ...forceAtlas2.inferSettings(graph.order),
        adjustSizes: true,
        barnesHutOptimize: false,
        edgeWeightInfluence: 0.55,
        gravity: 0.55,
        linLogMode: true,
        scalingRatio: 14,
        strongGravityMode: true
      }
    });
  }

  const focusNode = focusId && graph.hasNode(focusId) ? focusId : graph.nodes()[0];
  const focusNeighbors = new Set<string>();
  if (graph.hasNode(focusNode)) {
    graph.forEachNeighbor(focusNode, (neighbor) => focusNeighbors.add(neighbor));
  }
  const nonFocusNodes = graph.nodes().filter((node) => node !== focusNode);
  const starDominance =
    nonFocusNodes.length > 0
      ? nonFocusNodes.filter((node) => focusNeighbors.has(node) && graph.degree(node) <= 1).length /
        nonFocusNodes.length
      : 0;
  const focusAttributes = graph.getNodeAttributes(focusNode);
  const offsetX = focusAttributes.x;
  const offsetY = focusAttributes.y;
  const positions = new Map<string, GraphPosition>();
  nodes.forEach((node) => {
    const attributes = graph.getNodeAttributes(node.id);
    const seed = seeded.get(node.id) || { x: 0, y: 0 };
    const force = {
      x: attributes.x - offsetX,
      y: attributes.y - offsetY
    };
    const blend = graph.size > 0 && starDominance < 0.8 ? 0.68 : 0;
    positions.set(node.id, rounded({
      x: force.x * blend + seed.x * (1 - blend),
      y: force.y * blend + seed.y * (1 - blend)
    }));
  });
  if (focusId && positions.has(focusId)) {
    positions.set(focusId, { x: 0, y: 0 });
  }

  return {
    nodes: positions,
    focus: positions.get(focusNode) || null
  };
}

export function mergeSubgraphExpansion(
  current: QuerySubgraphResponse,
  page: NeighborPage,
  options: ExpansionOptions
): ExpansionResult {
  if (page.graph_version !== options.expectedVersion) {
    return {
      status: "stale",
      result: current,
      addedNodes: 0,
      addedEdges: 0,
    };
  }

  const nodes = [...current.nodes];
  const edges = [...current.edges];
  const seenNodes = new Set(nodes.map((node) => node.id));
  const seenEdges = new Set(edges.map((edge) => edge.edge_key));
  const reasons = new Set(current.truncation_reasons);
  let addedNodes = 0;
  let addedEdges = 0;
  let omittedNeighbor = false;

  for (const neighbor of page.items) {
    let edgeEndpointIds = new Set(nodes.map((node) => node.id));
    if (!seenNodes.has(neighbor.id)) {
      const canAddNode =
        nodes.length < current.node_limit &&
        addedNodes < Math.max(0, options.maxNewNodes);
      if (!canAddNode) {
        omittedNeighbor = true;
        if (nodes.length >= current.node_limit) reasons.add("node_limit");
        continue;
      }
      const node: QuerySubgraphNode = {
        id: neighbor.id,
        source_id: neighbor.source_id,
        name: neighbor.name,
        entity_type: neighbor.entity_type,
        degree: neighbor.degree,
        source_shards: neighbor.source_shards,
        evidence_count:
          neighbor.entity_evidence_count ?? neighbor.evidence_count,
        evidence_href: `/api/entities/${encodeURIComponent(neighbor.id)}/evidence`,
        rank: nodes.length + 1,
        graph_version: current.graph_version,
      };
      nodes.push(node);
      seenNodes.add(node.id);
      addedNodes += 1;
      edgeEndpointIds = new Set(nodes.map((item) => item.id));
    }

    if (!seenEdges.has(neighbor.edge_key)) {
      const hasEndpoints =
        edgeEndpointIds.has(neighbor.start_id) &&
        edgeEndpointIds.has(neighbor.end_id);
      if (!hasEndpoints) {
        omittedNeighbor = true;
        continue;
      }
      if (edges.length >= current.edge_limit) {
        reasons.add("edge_limit");
        continue;
      }
      const edge: QuerySubgraphEdge = {
        edge_key: neighbor.edge_key,
        start_id: neighbor.start_id,
        end_id: neighbor.end_id,
        description: neighbor.description,
        evidence_count: neighbor.evidence_count,
        occurrence_count: neighbor.occurrence_count,
        relationship_source_shards: neighbor.relationship_source_shards,
        evidence_href: `/api/relationships/${encodeURIComponent(neighbor.edge_key)}/evidence`,
        rank: edges.length + 1,
        graph_version: current.graph_version,
      };
      edges.push(edge);
      seenEdges.add(edge.edge_key);
      addedEdges += 1;
    }
  }

  if (page.truncated || page.next_cursor || omittedNeighbor) {
    reasons.add("neighbor_page");
  }

  return {
    status: "merged",
    result: {
      ...current,
      nodes,
      edges,
      truncated: current.truncated || reasons.size > 0,
      truncation_reasons: [...reasons],
    },
    addedNodes,
    addedEdges,
  };
}

export function compactRelationLabel(description: string, limit = 40): string {
  const normalized = description.trim().replace(/\s+/g, " ");
  if (normalized.length <= limit) return normalized;
  return `${normalized.slice(0, Math.max(1, limit - 1))}…`;
}
