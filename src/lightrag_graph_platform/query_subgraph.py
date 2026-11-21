"""Build a bounded, query-oriented subgraph from the published online graph."""

from __future__ import annotations

import time
from collections import deque
from typing import Literal, Protocol
from urllib.parse import quote

from lightrag_graph_platform.models import (
    NeighborPage,
    NeighborSummary,
    QuerySubgraphEdge,
    QuerySubgraphNode,
    QuerySubgraphProfile,
    QuerySubgraphResponse,
    SearchPage,
    SearchPhaseProfile,
    SearchProfile,
    SearchResult,
)


class QueryGraphStore(Protocol):
    async def search(
        self,
        query: str,
        *,
        limit: int,
        include_alias: bool = True,
        profile: bool = False,
        connected_only: bool = False,
    ) -> SearchPage: ...

    async def neighbors(
        self,
        identifier: str,
        *,
        limit: int,
        cursor: str | None,
        sort: str,
        query_text: str,
    ) -> NeighborPage | None: ...

    async def neighbors_many(
        self,
        identifiers: list[str],
        *,
        limit: int,
        sort: str,
        query_text: str,
        known_ids: list[str],
        allow_new_nodes: bool,
    ) -> list[NeighborPage | None]: ...


class QuerySubgraphError(ValueError):
    pass


TruncationReason = Literal["seed_limit", "node_limit", "edge_limit", "neighbor_page"]


class _SubgraphProfiler:
    def __init__(self, enabled: bool) -> None:
        self.enabled = enabled
        self.started = time.perf_counter()
        self.phases: list[SearchPhaseProfile] = []

    def record(
        self,
        name: str,
        started: float,
        *,
        record_count: int,
    ) -> None:
        if not self.enabled:
            return
        self.phases.append(
            SearchPhaseProfile(
                name=name,
                duration_ms=round((time.perf_counter() - started) * 1000, 3),
                record_count=record_count,
                status="attempted",
            )
        )

    def finish(
        self,
        graph_version: str,
        search_profile: SearchProfile | None,
    ) -> QuerySubgraphProfile | None:
        if not self.enabled:
            return None
        return QuerySubgraphProfile(
            phases=self.phases,
            total_server_ms=round((time.perf_counter() - self.started) * 1000, 3),
            graph_version=graph_version,
            search_profile=search_profile,
        )


async def build_query_subgraph(
    store: QueryGraphStore,
    query: str,
    *,
    node_limit: int = 50,
    edge_limit: int = 100,
    max_hops: int = 2,
    include_alias: bool = True,
    profile: bool = False,
) -> QuerySubgraphResponse:
    query = query.strip()
    if not query:
        raise QuerySubgraphError("query cannot be empty")
    if not 1 <= node_limit <= 50:
        raise QuerySubgraphError("node_limit must be between 1 and 50")
    if not 1 <= edge_limit <= 100:
        raise QuerySubgraphError("edge_limit must be between 1 and 100")
    if not 1 <= max_hops <= 2:
        raise QuerySubgraphError("max_hops must be between 1 and 2")

    profiler = _SubgraphProfiler(profile)
    phase_started = time.perf_counter()
    seeds = await store.search(
        query,
        limit=min(node_limit, 10),
        include_alias=include_alias,
        profile=profile,
        connected_only=True,
    )
    profiler.record("search", phase_started, record_count=len(seeds.items))
    graph_version = seeds.graph_version
    phase_started = time.perf_counter()
    seed_results = _select_seed_results(seeds.items, node_limit=node_limit)
    profiler.record("seed_selection", phase_started, record_count=len(seed_results))
    nodes: list[QuerySubgraphNode] = []
    edges: list[QuerySubgraphEdge] = []
    seen_nodes: set[str] = set()
    seen_edges: set[str] = set()
    truncation_reasons: set[TruncationReason] = set()
    frontier: deque[tuple[str, int]] = deque()
    for result in seed_results:
        if result.id in seen_nodes:
            continue
        nodes.append(_seed_node(result, rank=len(nodes) + 1, graph_version=graph_version))
        seen_nodes.add(result.id)
        frontier.append((result.id, 0))

    truncated = len(seed_results) < max(len(seeds.items), seeds.total)
    if truncated:
        truncation_reasons.add("seed_limit")
    while frontier and len(edges) < edge_limit:
        hop = frontier[0][1]
        if hop >= max_hops:
            frontier.popleft()
            continue

        layer: list[str] = []
        while frontier and frontier[0][1] == hop:
            identifier, _ = frontier.popleft()
            layer.append(identifier)

        batch_new_node_budget = max(
            0,
            node_limit - len(nodes) - (len(layer) - 1 if hop == 0 else 0),
        )
        phase_started = time.perf_counter()
        pages = await store.neighbors_many(
            layer,
            limit=min(50, max(1, edge_limit - len(edges))),
            sort="relevance",
            query_text=query,
            known_ids=list(seen_nodes),
            allow_new_nodes=batch_new_node_budget > 0,
        )
        profiler.record(
            f"neighbors_hop_{hop}",
            phase_started,
            record_count=len(pages),
        )
        if len(pages) != len(layer):
            raise QuerySubgraphError("neighbor batch returned an unexpected page count")

        for identifier, page in zip(layer, pages, strict=True):
            if page is None:
                raise QuerySubgraphError(
                    f"entity {identifier} disappeared during subgraph construction"
                )
            if page.graph_version != graph_version:
                raise QuerySubgraphError(
                    "published graph changed during subgraph construction"
                )
            if page.next_cursor is not None or page.truncated:
                truncated = True
                truncation_reasons.add("neighbor_page")

            for neighbor in page.items:
                if len(edges) >= edge_limit:
                    truncated = True
                    truncation_reasons.add("edge_limit")
                    break
                new_node = neighbor.id not in seen_nodes
                if new_node and batch_new_node_budget <= 0:
                    truncated = True
                    truncation_reasons.add("node_limit")
                    continue
                candidate_nodes = seen_nodes | {neighbor.id}
                if (
                    neighbor.start_id not in candidate_nodes
                    or neighbor.end_id not in candidate_nodes
                ):
                    truncated = True
                    continue
                if new_node:
                    nodes.append(
                        _neighbor_node(
                            neighbor,
                            rank=len(nodes) + 1,
                            graph_version=graph_version,
                        )
                    )
                    seen_nodes.add(neighbor.id)
                    batch_new_node_budget -= 1
                    if hop + 1 < max_hops:
                        frontier.append((neighbor.id, hop + 1))
                if neighbor.edge_key and neighbor.edge_key not in seen_edges:
                    edges.append(
                        _edge(neighbor, rank=len(edges) + 1, graph_version=graph_version)
                    )
                    seen_edges.add(neighbor.edge_key)
    if frontier:
        truncated = True
        truncation_reasons.add("neighbor_page")
    return QuerySubgraphResponse(
        query=query,
        graph_version=graph_version,
        nodes=nodes,
        edges=edges,
        truncated=truncated,
        truncation_reasons=sorted(truncation_reasons),
        node_limit=node_limit,
        edge_limit=edge_limit,
        max_hops=max_hops,
        profile=profiler.finish(graph_version, seeds.profile),
    )


def _select_seed_results(
    results: list[SearchResult], *, node_limit: int
) -> list[SearchResult]:
    if not results:
        return []
    if node_limit == 1:
        return results[:1]
    seed_capacity = min(3, node_limit - 1)
    if results[0].match_reason in {"exact_id", "exact_name", "alias"}:
        seed_capacity = 1
    selected: list[SearchResult] = []
    seen_ids: set[str] = set()
    for result in results:
        if result.id in seen_ids:
            continue
        selected.append(result)
        seen_ids.add(result.id)
        if len(selected) >= seed_capacity:
            break
    return selected


def _seed_node(
    result: SearchResult,
    *,
    rank: int,
    graph_version: str,
) -> QuerySubgraphNode:
    return QuerySubgraphNode(
        id=result.id,
        source_id=result.source_id,
        name=result.name,
        entity_type=result.entity_type,
        degree=result.degree,
        source_shards=result.source_shards,
        evidence_count=result.evidence_count,
        evidence_href=f"/api/entities/{quote(result.id, safe='')}/evidence",
        rank=rank,
        graph_version=graph_version,
    )


def _neighbor_node(
    neighbor: NeighborSummary,
    *,
    rank: int,
    graph_version: str,
) -> QuerySubgraphNode:
    return QuerySubgraphNode(
        id=neighbor.id,
        source_id=neighbor.source_id,
        name=neighbor.name,
        entity_type=neighbor.entity_type,
        degree=neighbor.degree,
        source_shards=neighbor.source_shards,
        evidence_count=(
            neighbor.entity_evidence_count
            if neighbor.entity_evidence_count is not None
            else neighbor.evidence_count
        ),
        evidence_href=f"/api/entities/{quote(neighbor.id, safe='')}/evidence",
        rank=rank,
        graph_version=graph_version,
    )


def _edge(
    neighbor: NeighborSummary,
    *,
    rank: int,
    graph_version: str,
) -> QuerySubgraphEdge:
    return QuerySubgraphEdge(
        edge_key=neighbor.edge_key,
        start_id=neighbor.start_id,
        end_id=neighbor.end_id,
        description=neighbor.description,
        evidence_count=neighbor.evidence_count,
        occurrence_count=neighbor.occurrence_count,
        relationship_source_shards=neighbor.relationship_source_shards,
        evidence_href=f"/api/relationships/{quote(neighbor.edge_key, safe='')}/evidence",
        rank=rank,
        graph_version=graph_version,
    )
