from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any, cast

import pytest
from fastapi.testclient import TestClient

from lightrag_graph_platform.alias_state import AliasProjectionState
from lightrag_graph_platform.api import create_app
from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.models import NeighborPage, NeighborSummary, SearchPage, SearchResult
from lightrag_graph_platform.query_subgraph import QuerySubgraphError, build_query_subgraph


class GraphFixture:
    def __init__(self) -> None:
        self.graph_version = "v1"
        self.last_include_alias = True
        self.last_connected_only = False
        self.batch_calls = 0

    async def search(
        self,
        query: str,
        *,
        limit: int,
        include_alias: bool = True,
        profile: bool = False,
        connected_only: bool = False,
    ) -> SearchPage:
        self.last_include_alias = include_alias
        self.last_connected_only = connected_only
        return SearchPage(
            items=[
                SearchResult(
                    id="e:seed",
                    source_id="Seed",
                    name=query,
                    entity_type="concept",
                    description="",
                    degree=3,
                    source_shards=["06"],
                    evidence_count=1,
                    score=1.0,
                    match_reason="exact_name",
                )
            ],
            total=1,
            graph_version=self.graph_version,
            query=query,
        )

    async def neighbors(
        self,
        identifier: str,
        *,
        limit: int,
        cursor: str | None,
        sort: str,
        query_text: str,
    ) -> NeighborPage | None:
        _ = identifier, cursor, sort, query_text
        items = [
            NeighborSummary(
                id=f"e:n{index}",
                source_id=f"N{index}",
                name=f"Neighbor {index}",
                entity_type="concept",
                degree=1,
                edge_key=f"edge-{index}",
                start_id="e:seed",
                end_id=f"e:n{index}",
                description="",
                occurrence_count=1,
                evidence_count=1,
                source_shards=["06"],
            )
            for index in range(min(limit, 4))
        ]
        return NeighborPage(
            items=items,
            next_cursor="more" if items else None,
            total=12,
            graph_version=self.graph_version,
        )

    async def neighbors_many(
        self,
        identifiers: list[str],
        *,
        limit: int,
        sort: str,
        query_text: str,
        known_ids: list[str],
        allow_new_nodes: bool,
    ) -> list[NeighborPage | None]:
        _ = known_ids, allow_new_nodes
        self.batch_calls += 1
        return [
            await self.neighbors(
                identifier,
                limit=limit,
                cursor=None,
                sort=sort,
                query_text=query_text,
            )
            for identifier in identifiers
        ]


class VanishingGraph(GraphFixture):
    async def neighbors(
        self,
        identifier: str,
        *,
        limit: int,
        cursor: str | None,
        sort: str,
        query_text: str,
    ) -> NeighborPage | None:
        _ = identifier, limit, cursor, sort, query_text
        return None


class TopicFixture(GraphFixture):
    async def search(
        self,
        query: str,
        *,
        limit: int,
        include_alias: bool = True,
        profile: bool = False,
        connected_only: bool = False,
    ) -> SearchPage:
        _ = include_alias, profile, connected_only
        return SearchPage(
            items=[
                SearchResult(
                    id=f"e:seed{index}",
                    source_id=f"Seed {index}",
                    name=f"Seed {index}",
                    entity_type="concept",
                    description="",
                    degree=2,
                    source_shards=["06"],
                    evidence_count=1,
                    score=1.0 - index * 0.01,
                    match_reason="fulltext",
                )
                for index in range(min(limit, 10))
            ],
            total=10,
            graph_version=self.graph_version,
            query=query,
        )

    async def neighbors(
        self,
        identifier: str,
        *,
        limit: int,
        cursor: str | None,
        sort: str,
        query_text: str,
    ) -> NeighborPage | None:
        _ = cursor, sort, query_text
        suffix = identifier.removeprefix("e:seed")
        items = [
            NeighborSummary(
                id=f"e:neighbor{suffix}-{index}",
                source_id=f"Neighbor {suffix}-{index}",
                name=f"Neighbor {suffix}-{index}",
                entity_type="concept",
                degree=1,
                edge_key=f"edge-{suffix}-{index}",
                start_id=identifier,
                end_id=f"e:neighbor{suffix}-{index}",
                description="related",
                occurrence_count=1,
                evidence_count=1,
                source_shards=["06"],
            )
            for index in range(min(limit, 2))
        ]
        return NeighborPage(
            items=items,
            next_cursor=None,
            total=len(items),
            graph_version=self.graph_version,
            truncated=False,
        )


class EvidenceCountFixture(GraphFixture):
    async def neighbors(
        self,
        identifier: str,
        *,
        limit: int,
        cursor: str | None,
        sort: str,
        query_text: str,
    ) -> NeighborPage | None:
        _ = identifier, limit, cursor, sort, query_text
        item = SimpleNamespace(
            id="e:neighbor",
            source_id="Neighbor",
            name="Neighbor",
            entity_type="concept",
            degree=1,
            edge_key="edge-neighbor",
            start_id="e:seed",
            end_id="e:neighbor",
            description="supports",
            occurrence_count=1,
            evidence_count=2,
            entity_evidence_count=8,
            source_shards=["06"],
            relationship_source_shards=["06"],
        )
        return NeighborPage.model_construct(
            items=[item],
            next_cursor=None,
            total=1,
            graph_version=self.graph_version,
            truncated=False,
        )


def test_query_subgraph_respects_node_and_edge_bounds() -> None:
    response = asyncio.run(
        build_query_subgraph(
            cast(Any, GraphFixture()),
            "phage resistance",
            node_limit=3,
            edge_limit=2,
            max_hops=1,
        )
    )
    assert response.graph_version == "v1"
    assert len(response.nodes) == 3
    assert len(response.edges) == 2
    assert response.truncated is True
    assert response.nodes[0].id == "e:seed"
    assert all(edge.graph_version == "v1" for edge in response.nodes)


def test_topic_seeds_leave_neighbor_budget_and_visible_edges() -> None:
    response = asyncio.run(
        build_query_subgraph(
            cast(Any, TopicFixture()),
            "phage resistance",
            node_limit=10,
            edge_limit=20,
            max_hops=1,
        )
    )

    assert len(response.edges) > 0
    assert {node.id for node in response.nodes[:3]} == {
        "e:seed0",
        "e:seed1",
        "e:seed2",
    }
    assert "e:neighbor0-0" in {node.id for node in response.nodes}
    assert "e:seed3" not in {node.id for node in response.nodes}


def test_two_hop_expansion_uses_one_batch_per_frontier_level() -> None:
    fixture = TopicFixture()
    response = asyncio.run(
        build_query_subgraph(
            cast(Any, fixture),
            "phage resistance",
            node_limit=50,
            edge_limit=100,
            max_hops=2,
        )
    )

    assert len(response.nodes) > 3
    assert fixture.batch_calls == 2


def test_neighbor_and_edge_expose_separate_evidence_counts() -> None:
    response = asyncio.run(
        build_query_subgraph(
            cast(Any, EvidenceCountFixture()),
            "Seed",
            node_limit=2,
            edge_limit=1,
            max_hops=1,
        )
    )

    assert response.nodes[1].evidence_count == 8
    assert response.edges[0].evidence_count == 2
    edge_payload = response.edges[0].model_dump()
    assert edge_payload["relationship_source_shards"] == ["06"]
    assert edge_payload["occurrence_count"] == 1


def test_query_subgraph_reports_seed_and_node_truncation() -> None:
    response = asyncio.run(
        build_query_subgraph(
            cast(Any, TopicFixture()),
            "phage resistance",
            node_limit=4,
            edge_limit=1,
            max_hops=1,
        )
    )

    payload = response.model_dump()
    assert payload["truncation_reasons"]
    assert "seed_limit" in payload["truncation_reasons"]
    assert "node_limit" in payload["truncation_reasons"]


def test_query_subgraph_never_returns_edges_with_missing_endpoints() -> None:
    response = asyncio.run(
        build_query_subgraph(
            cast(Any, GraphFixture()),
            "phage resistance",
            node_limit=2,
            edge_limit=100,
            max_hops=1,
        )
    )

    node_ids = {node.id for node in response.nodes}

    assert len(response.nodes) == 2
    assert len(response.edges) == 1
    assert all(
        edge.start_id in node_ids and edge.end_id in node_ids
        for edge in response.edges
    )
    assert response.truncated is True


def test_query_subgraph_aborts_if_a_seed_disappears_during_expansion() -> None:
    with pytest.raises(QuerySubgraphError, match="disappeared"):
        asyncio.run(
            build_query_subgraph(
                cast(Any, VanishingGraph()),
                "phage resistance",
                max_hops=1,
            )
        )


def test_query_subgraph_api_rejects_empty_or_unbounded_queries() -> None:
    graph = GraphFixture()
    app = create_app(Settings(), graph_store=cast(Any, graph))
    with TestClient(app) as client:
        assert client.get("/api/query-subgraph?q=").status_code == 422
        assert client.get(
            "/api/query-subgraph?q=phage&node_limit=51"
        ).status_code == 422
        result = client.get("/api/query-subgraph?q=phage&node_limit=3&edge_limit=2&max_hops=1")
    assert result.status_code == 200
    payload = result.json()
    assert payload["graph_version"] == "v1"
    assert len(payload["nodes"]) == 3
    assert len(payload["edges"]) == 2
    assert graph.last_connected_only


def test_query_subgraph_api_returns_optional_stage_profile() -> None:
    app = create_app(Settings(), graph_store=cast(Any, GraphFixture()))
    with TestClient(app) as client:
        response = client.get(
            "/api/query-subgraph"
            "?q=phage&node_limit=3&edge_limit=2&max_hops=1&profile=true"
        )
        default_response = client.get(
            "/api/query-subgraph?q=phage&node_limit=3&edge_limit=2&max_hops=1"
        )

    assert response.status_code == 200
    profile = response.json()["profile"]
    assert profile["total_server_ms"] >= 0
    assert [phase["name"] for phase in profile["phases"]] == [
        "search",
        "seed_selection",
        "neighbors_hop_0",
    ]
    assert default_response.status_code == 200
    assert "profile" not in default_response.json()


def test_query_subgraph_disables_aliases_when_projection_is_uncertain(
    tmp_path: Any,
) -> None:
    fixture = GraphFixture()
    app = create_app(
        Settings(ledger_path=tmp_path / "ledger.duckdb"),
        graph_store=cast(Any, fixture),
    )
    cast(AliasProjectionState, app.state.alias_projection).mark_uncertain(
        reason="projection interrupted",
        entity_key="e:seed",
        alias="seed alias",
    )
    with TestClient(app) as client:
        response = client.get(
            "/api/query-subgraph?q=phage&node_limit=3&edge_limit=2&max_hops=1"
        )

    assert response.status_code == 200
    assert fixture.last_include_alias is False
