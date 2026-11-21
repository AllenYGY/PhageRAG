import assert from "node:assert/strict";
import test from "node:test";

import {
  compactRelationLabel,
  computeSmallGraphLayout,
  denseLabelNodeIds,
  entityTypeColor,
  graphTypeLegend,
  mergeSubgraphExpansion,
  smallGraphNodeLabel,
} from "../src/components/smallGraph.ts";
import type {
  GraphEdge,
  GraphNode,
  NeighborPage,
  QuerySubgraphResponse,
} from "../src/types.ts";

function response(): QuerySubgraphResponse {
  return {
    query: "hub",
    graph_version: "v1",
    nodes: [
      {
        id: "e:hub",
        source_id: "hub",
        name: "Hub",
        entity_type: "protein",
        degree: 3,
        source_shards: ["06"],
        evidence_count: 4,
        evidence_href: "/api/entities/e%3Ahub/evidence",
        rank: 1,
        graph_version: "v1",
      },
      {
        id: "e:existing",
        source_id: "existing",
        name: "Existing",
        entity_type: "gene",
        degree: 1,
        source_shards: ["06"],
        evidence_count: 2,
        evidence_href: "/api/entities/e%3Aexisting/evidence",
        rank: 2,
        graph_version: "v1",
      },
    ],
    edges: [],
    truncated: false,
    truncation_reasons: [],
    node_limit: 10,
    edge_limit: 20,
    max_hops: 1,
  };
}

test("expansion merges complete neighbors within a five-node batch", () => {
  const page: NeighborPage = {
    items: [
      {
        id: "e:neighbor-a",
        source_id: "neighbor-a",
        name: "Neighbor A",
        entity_type: "protein",
        description: "short",
        degree: 1,
        source_shards: ["06"],
        evidence_count: 6,
        entity_evidence_count: 2,
        edge_key: "edge-a",
        start_id: "e:hub",
        end_id: "e:neighbor-a",
        occurrence_count: 1,
        relationship_source_shards: ["06"],
        join_keys: ["edge-a"],
      },
      {
        id: "e:neighbor-b",
        source_id: "neighbor-b",
        name: "Neighbor B",
        entity_type: "gene",
        description: "second",
        degree: 1,
        source_shards: ["06"],
        evidence_count: 3,
        entity_evidence_count: 1,
        edge_key: "edge-b",
        start_id: "e:hub",
        end_id: "e:neighbor-b",
        occurrence_count: 1,
        relationship_source_shards: ["06"],
        join_keys: ["edge-b"],
      },
    ],
    next_cursor: "next",
    total: 8,
    graph_version: "v1",
    truncated: true,
  };

  const merged = mergeSubgraphExpansion(response(), page, {
    expectedVersion: "v1",
    focusId: "e:hub",
    maxNewNodes: 1,
  });

  assert.equal(merged.status, "merged");
  assert.equal(merged.result.nodes.length, 3);
  assert.equal(merged.result.edges.length, 1);
  assert.equal(merged.addedNodes, 1);
  assert.equal(merged.result.nodes[2].evidence_count, 2);
  assert.equal(merged.result.edges[0].evidence_count, 6);
  assert.ok(merged.result.truncation_reasons.includes("neighbor_page"));
});

test("stale expansion does not alter the current graph", () => {
  const current = response();
  const page: NeighborPage = {
    items: [],
    next_cursor: null,
    total: 0,
    graph_version: "v2",
    truncated: false,
  };

  const merged = mergeSubgraphExpansion(current, page, {
    expectedVersion: "v1",
    focusId: "e:hub",
    maxNewNodes: 5,
  });

  assert.equal(merged.status, "stale");
  assert.equal(merged.result, current);
});

test("compact relationship labels preserve short text and bound long text", () => {
  assert.equal(compactRelationLabel("binds receptor"), "binds receptor");
  assert.equal(compactRelationLabel("x".repeat(80)), `${"x".repeat(39)}…`);
  assert.equal(compactRelationLabel("  "), "");
});

function layoutGraph(): { nodes: GraphNode[]; edges: GraphEdge[] } {
  const nodes: GraphNode[] = [
    {
      id: "focus",
      label: "CRISPR array",
      name: "CRISPR array",
      entity_type: "protein",
      degree: 8,
      evidence_count: 5,
      kind: "entity",
    },
    {
      id: "gene-1",
      label: "cas9",
      name: "cas9",
      entity_type: "gene",
      degree: 5,
      evidence_count: 4,
      kind: "entity",
    },
    {
      id: "gene-2",
      label: "cas1",
      name: "cas1",
      entity_type: "gene",
      degree: 3,
      evidence_count: 2,
      kind: "entity",
    },
    {
      id: "process-1",
      label: "adaptation",
      name: "adaptation",
      entity_type: "biological process",
      degree: 2,
      evidence_count: 3,
      kind: "entity",
    },
  ];
  const edges: GraphEdge[] = [
    { id: "e1", source: "focus", target: "gene-1", weight: 3 },
    { id: "e2", source: "focus", target: "gene-2", weight: 1 },
    { id: "e3", source: "focus", target: "process-1", weight: 2 },
    { id: "e4", source: "gene-1", target: "gene-2", weight: 1 },
  ];
  return { nodes, edges };
}

test("small graph layout is deterministic and keeps the focus at the origin", () => {
  const { nodes, edges } = layoutGraph();
  const first = computeSmallGraphLayout(nodes, edges, "focus");
  const second = computeSmallGraphLayout(nodes, edges, "focus");

  assert.deepEqual(first, second);
  assert.deepEqual(first.focus, { x: 0, y: 0 });
  assert.equal(first.nodes.size, nodes.length);

  const positions = [...first.nodes.values()];
  assert.ok(positions.every((position) => Number.isFinite(position.x) && Number.isFinite(position.y)));
  assert.equal(new Set(positions.map(({ x, y }) => `${x.toFixed(5)}:${y.toFixed(5)}`)).size, nodes.length);
});

test("small graph labels expose type and degree below the dense threshold", () => {
  const [focus, gene] = layoutGraph().nodes;
  assert.equal(smallGraphNodeLabel(focus), "CRISPR array · 8°");
  assert.equal(smallGraphNodeLabel(gene, 12), "cas9 · 5°");
  assert.equal(smallGraphNodeLabel(gene, 25), "cas9");
  assert.equal(smallGraphNodeLabel(gene, 50), "cas9");
});

test("dense label selection is deterministic and prioritizes focus, rank, and degree", () => {
  const nodes: GraphNode[] = Array.from({ length: 50 }, (_, index) => ({
    id: `node-${String(index).padStart(2, "0")}`,
    label: `Node ${index}`,
    name: `Node ${index}`,
    entity_type: index % 2 === 0 ? "protein" : "gene",
    degree: index === 49 ? 500 : 49 - index,
    evidence_count: index,
    rank: index + 1,
    kind: "entity",
  }));
  nodes[31].rank = 2;

  const desktop = denseLabelNodeIds(nodes, "node-49", 12);
  const mobile = denseLabelNodeIds(nodes, "node-49", 6);

  assert.equal(desktop.size, 12);
  assert.equal(mobile.size, 6);
  assert.deepEqual([...desktop], [...denseLabelNodeIds(nodes, "node-49", 12)]);
  assert.ok(desktop.has("node-49"));
  assert.ok(desktop.has("node-31"));
  assert.ok(desktop.has("node-00"));
  assert.ok(mobile.has("node-49"));
  assert.ok(mobile.has("node-31"));
});

test("dense label selection skips labels whose projected boxes collide", () => {
  const nodes: GraphNode[] = Array.from({ length: 4 }, (_, index) => ({
    id: `node-${index}`,
    label: `Node ${index}`,
    entity_type: "protein",
    degree: 4 - index,
    rank: index + 1,
    kind: "entity",
  }));
  const positions = new Map([
    ["node-0", { x: 0, y: 0 }],
    ["node-1", { x: 0.01, y: 0.01 }],
    ["node-2", { x: 0.2, y: 0.9 }],
    ["node-3", { x: -0.2, y: -0.9 }],
  ]);

  const selected = denseLabelNodeIds(nodes, "node-0", 4, positions, true);

  assert.equal(selected.size, 3);
  assert.ok(selected.has("node-0"));
  assert.ok(selected.has("node-2"));
  assert.ok(selected.has("node-3"));
  assert.ok(!selected.has("node-1"));
});

test("type legend is compact, count ordered, and uses the same stable colors", () => {
  const legend = graphTypeLegend(layoutGraph().nodes);

  assert.deepEqual(
    legend.map(({ type, count }) => ({ type, count })),
    [
      { type: "gene", count: 2 },
      { type: "biological process", count: 1 },
      { type: "protein", count: 1 },
    ],
  );
  assert.equal(legend[0].color, entityTypeColor("gene"));
  assert.notEqual(entityTypeColor("gene"), entityTypeColor("protein"));
  assert.notEqual(entityTypeColor("concept"), entityTypeColor("method"));
  assert.equal(entityTypeColor("unknown"), entityTypeColor(""));
});
