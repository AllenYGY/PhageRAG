from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import Any, cast

import pytest
from neo4j import Query
from pydantic import SecretStr

from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.graph_store import GraphReadUnavailable, GraphStore
from lightrag_graph_platform.neo4j_schema import INDEXES, initialize_schema
from lightrag_graph_platform.semantic import EmbeddingConfig


def _entity(identifier: str, degree: int = 0) -> dict[str, Any]:
    return {
        "id": f"e:{identifier}",
        "source_id": identifier,
        "name": identifier,
        "entity_type": "Concept",
        "description": "",
        "degree": degree,
        "source_shards_json": "[]",
        "entity_types_json": "[]",
        "occurrence_shards": 1,
        "evidence_count": 1,
        "dataset_id": "lightrag-biomedical",
        "normalized_source_id": identifier.lower(),
        "normalized_name": identifier.lower(),
    }


def _rows_with_state(
    rows: Callable[
        [str, dict[str, Any] | None],
        Awaitable[list[dict[str, Any]]],
    ],
) -> Callable[
    [str, dict[str, Any] | None],
    Awaitable[list[dict[str, Any]]],
]:
    async def inner(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if "MATCH (s:GraphState {dataset_id:$dataset})" in query:
            return [
                {
                    "state": {
                        "graph_version": "v1",
                        "analysis_version": "analysis-1",
                        "sync_in_progress": False,
                    }
                }
            ]
        return await rows(query, parameters)

    return inner


def test_isolated_text_filter_is_applied_to_the_total_count() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = parameters or {}
        if "dataset" in params:
            assert params["dataset"] == "lightrag-biomedical"
        if "RETURN properties(e)" in query:
            return [{"entity": _entity("rare")}]
        if "RETURN count(e)" in query:
            return [{"count": 1 if "CONTAINS" in query else 100}]
        if "graph_version" in query.lower():
            return []
        raise AssertionError(query)

    object.__setattr__(store, "_rows", _rows_with_state(fake_rows))
    object.__setattr__(store, "graph_version", _async_value("v1"))

    try:
        page = asyncio.run(
            store.isolated_entities(offset=0, limit=10, text="rare")
        )
    finally:
        asyncio.run(store.close())
    assert page.total == 1
    assert [item.source_id for item in page.items] == ["rare"]


def test_community_subset_is_bound_to_analysis_and_stable_rank() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    observations: list[tuple[str, dict[str, Any]]] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = parameters or {}
        observations.append((query, params))
        if "RETURN properties(e) AS entity" in query:
            assert "analysis_version:$analysis_version" in query
            assert "ORDER BY e.community_rank, e.id" in query
            assert params["analysis_version"] == "analysis-1"
            assert params["community_id"] == 51
            assert params["limit"] == 1
            return [{"entity": _entity("representative", degree=17)}]
        if "RELATED_TO" in query:
            assert params["ids"] == ["e:representative"]
            return []
        raise AssertionError(query)

    object.__setattr__(store, "_rows", _rows_with_state(fake_rows))
    try:
        subset = asyncio.run(
            store.community_subset(
                51,
                analysis_version="analysis-1",
                node_limit=1,
                edge_limit=10,
            )
        )
        with pytest.raises(GraphReadUnavailable, match="analysis changed"):
            asyncio.run(
                store.community_subset(
                    51,
                    analysis_version="analysis-2",
                    node_limit=1,
                    edge_limit=10,
                )
            )
    finally:
        asyncio.run(store.close())

    assert [node["source_id"] for node in subset.nodes] == ["representative"]
    assert subset.truncated is True


def _async_value(value: str) -> Callable[[], Awaitable[str]]:
    async def inner() -> str:
        return value

    return inner


def test_hub_neighbors_are_limited_and_cursor_paginated() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    observations: list[dict[str, Any]] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = parameters or {}
        if "WHERE e.id = $identifier" in query:
            return [{"entity": _entity("hub", degree=500)}]
        if "MATCH (e)-[r:RELATED_TO]-(n:Entity" in query:
            observations.append(dict(params))
            if params["last_id"] is None:
                return [
                    {
                        "entity": _entity(f"neighbor-{index}", degree=10),
                        "rank": 500 - index,
                        "edge_key": f"edge-{index}",
                        "occurrence_count": 1,
                        "evidence_count": 1,
                        "start_id": "e:hub",
                        "end_id": f"e:neighbor-{index}",
                    }
                    for index in range(101)
                ]
            return [
                {
                    "entity": _entity("neighbor-100", degree=10),
                    "rank": 400,
                    "edge_key": "edge-100",
                    "occurrence_count": 1,
                    "evidence_count": 1,
                    "start_id": "e:hub",
                    "end_id": "e:neighbor-100",
                }
            ]
        raise AssertionError(query)

    object.__setattr__(store, "_rows", _rows_with_state(fake_rows))
    object.__setattr__(store, "graph_version", _async_value("v1"))
    try:
        first = asyncio.run(
            store.neighbors(
                "hub",
                limit=1_000,
                cursor=None,
                sort="degree",
            )
        )
        assert first is not None
        assert len(first.items) == 100
        assert first.next_cursor is not None
        assert first.truncated is True
        assert observations[0]["fetch"] == 101
        assert observations[0]["last_id"] is None

        second = asyncio.run(
            store.neighbors(
                "hub",
                limit=10,
                cursor=first.next_cursor,
                sort="degree",
            )
        )
        assert second is not None
        assert second.items[0].source_id == "neighbor-100"
        assert observations[1]["fetch"] == 11
        assert observations[1]["last_rank"] == 401
        assert observations[1]["last_id"] == "e:neighbor-99"
    finally:
        asyncio.run(store.close())


def test_batched_neighbors_preserve_source_order_and_missing_entities() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    observations: list[dict[str, Any]] = []
    captured_queries: list[str] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = parameters or {}
        captured_queries.append(query)
        observations.append(dict(params))
        if "WHERE e.id IN $entity_ids" in query:
            return [{"id": "e:omitted", "degree": 9}, {"id": "e:isolated", "degree": 0}]
        assert "source_node.id AS source_id" in query
        return [
            {
                "source_id": "e:hub",
                "source_degree": 2,
                "entity": _entity("neighbor-1", degree=3),
                "rank": 1,
                "edge_key": "edge-1",
                "relationship_description": "first relationship",
                "occurrence_count": 2,
                "evidence_count": 3,
                "relationship_source_shards_json": '["06"]',
                "start_id": "e:hub",
                "end_id": "e:neighbor-1",
            },
            {
                "source_id": "e:hub",
                "source_degree": 2,
                "entity": _entity("neighbor-2", degree=2),
                "rank": 0,
                "edge_key": "edge-2",
                "relationship_description": "second relationship",
                "occurrence_count": 1,
                "evidence_count": 1,
                "relationship_source_shards_json": "[]",
                "start_id": "e:neighbor-2",
                "end_id": "e:hub",
            },
        ]

    object.__setattr__(store, "_rows", fake_rows)
    object.__setattr__(store, "graph_version", _async_value("v1"))
    try:
        pages = asyncio.run(
            store.neighbors_many(
                ["e:hub", "missing", "e:omitted", "e:isolated"],
                limit=1,
                sort="degree",
                query_text="",
                known_ids=["e:hub", "e:neighbor-1", "e:neighbor-2"],
                allow_new_nodes=False,
            )
        )
    finally:
        asyncio.run(store.close())

    assert len(observations) == 2
    assert observations[0]["entity_ids"] == ["e:hub", "missing", "e:omitted", "e:isolated"]
    assert observations[0]["known_ids"] == ["e:hub", "e:neighbor-1", "e:neighbor-2"]
    assert observations[0]["allow_new_nodes"] is False
    assert observations[1]["entity_ids"] == ["missing", "e:omitted", "e:isolated"]
    assert all("properties(" not in query for query in captured_queries)
    assert all("embedding" not in query for query in captured_queries)
    assert observations[0]["fetch"] == 2
    assert pages[0] is not None
    assert pages[0].items[0].id == "e:neighbor-1"
    assert pages[0].next_cursor is None
    assert pages[0].truncated is True
    assert pages[0].graph_version == "v1"
    assert pages[1] is None
    assert pages[2] is not None
    assert pages[2].items == []
    assert pages[2].total == 9
    assert pages[3] is not None
    assert pages[3].items == []
    assert pages[3].total == 0


def test_batched_neighbors_resolve_both_endpoints_without_entity_lookup() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    captured_queries: list[str] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        assert parameters is not None
        captured_queries.append(query)
        assert "source_node.id AS source_id" in query
        return [
            {
                "source_id": "e:hub",
                "source_degree": 7,
                "entity": _entity("linked", degree=1),
                "rank": 1,
                "edge_key": "edge-1",
                "occurrence_count": 1,
                "evidence_count": 1,
                "start_id": "e:hub",
                "end_id": "e:linked",
            },
        ]

    object.__setattr__(store, "_rows", fake_rows)
    object.__setattr__(store, "graph_version", _async_value("v1"))
    try:
        pages = asyncio.run(
            store.neighbors_many(
                ["e:linked", "e:hub"],
                limit=2,
                sort="degree",
            )
        )
    finally:
        asyncio.run(store.close())

    assert len(captured_queries) == 1
    assert "source_node.id AS source_id" in captured_queries[0]
    assert pages[0] is not None
    assert pages[0].total == 1
    assert pages[0].items == []
    assert pages[1] is not None
    assert pages[1].total == 7
    assert [item.id for item in pages[1].items] == ["e:linked"]


def test_batched_neighbors_reject_version_change_during_entity_lookup() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    version = "v1"

    async def fake_graph_version() -> str:
        return version

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        nonlocal version
        if "WHERE e.id IN $entity_ids" in query:
            version = "v2"
            return [{"id": "e:isolated", "degree": 0}]
        assert "source_node.id AS source_id" in query
        return []

    object.__setattr__(store, "_rows", fake_rows)
    object.__setattr__(store, "graph_version", fake_graph_version)
    try:
        with pytest.raises(GraphReadUnavailable) as error:
            asyncio.run(
                store.neighbors_many(["e:isolated"], limit=2, sort="degree")
            )
    finally:
        asyncio.run(store.close())

    assert error.value.status == "unavailable"
    assert error.value.graph_version == "v2"


def test_search_uses_only_approved_aliases() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if "toLower(a.alias)" in query:
            assert "rel.review_status = 'approved'" in query
            return [
                {
                    "entity": _entity("E. coli", degree=1),
                    "reason": "alias",
                    "score": 0.95,
                }
            ]
        if " AS entity" in query:
            return []
        raise AssertionError(query)

    object.__setattr__(store, "_rows", _rows_with_state(fake_rows))
    object.__setattr__(store, "graph_version", _async_value("v1"))
    try:
        page = asyncio.run(store.search("Escherichia coli", limit=1))
    finally:
        asyncio.run(store.close())

    assert page.items[0].source_id == "E. coli"
    assert page.items[0].match_reason == "alias"
    assert page.items[0].score > 0


def test_semantic_embedding_failure_returns_lexical_results_with_warning() -> None:
    store = GraphStore(
        Settings(
            neo4j_password=SecretStr("test"),
            semantic_search_enabled=True,
            embedding_endpoint="https://embedding.example/v1",
            embedding_model="test-embedding",
            embedding_dimension=3,
        )
    )

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        _ = parameters
        return await _rows_with_state(lambda _query, _parameters: _empty_rows())(
            query,
            parameters,
        )

    async def fail_embedding(_query: str) -> tuple[float, ...]:
        raise ConnectionError("embedding service unavailable")

    object.__setattr__(store, "_rows", fake_rows)
    object.__setattr__(store, "graph_version", _async_value("v1"))
    object.__setattr__(store.embedding_client, "embed_query", fail_embedding)
    try:
        page = asyncio.run(store.search("phage therapy", limit=20))
    finally:
        asyncio.run(store.close())

    assert page.items == []
    assert page.warnings == [
        "semantic recall is temporarily unavailable; "
        "exact and full-text results remain available"
    ]


async def _empty_rows() -> list[dict[str, Any]]:
    return []


def test_schema_initializes_configured_vector_index() -> None:
    statements: list[str] = []

    class FakeDriver:
        async def execute_query(
            self,
            query_: Any,
            parameters_: dict[str, Any] | None = None,
            database_: str | None = None,
        ) -> SimpleNamespace:
            _ = parameters_, database_
            statements.append(str(query_))
            return SimpleNamespace(records=[{"updated": 0}])

    warnings = asyncio.run(
        initialize_schema(
            FakeDriver(),  # type: ignore[arg-type]
            "neo4j",
            vector_dimension=1024,
            vector_index_name="entity_embeddings",
        )
    )

    assert warnings == []
    vector_statement = next(
        statement
        for statement in statements
        if "CREATE VECTOR INDEX entity_embeddings" in statement
    )
    backfill_statement = next(
        statement
        for statement in statements
        if "WITH e LIMIT 10000" in statement
    )
    assert "FOR (e:Entity) ON e.embedding" in vector_statement
    assert "`vector.dimensions`: 1024" in vector_statement
    assert "`vector.similarity_function`: 'cosine'" in vector_statement
    assert "e.normalized_source_id CONTAINS 'ς'" in backfill_statement
    assert "e.normalized_name CONTAINS 'ς'" in backfill_statement
    assert backfill_statement.count("replace(") == 2


def test_entity_detail_includes_aliases_and_analysis_metadata() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if "WHERE e.id = $identifier" in query:
            entity = _entity("orphan")
            entity.update(
                {
                    "component_id": 0,
                    "community_id": 4,
                    "core_number": 0,
                    "entity_types_json": '["Concept"]',
                }
            )
            return [{"entity": entity}]
        if "a.plain_alias AS alias" in query:
            return [
                {
                    "alias": "isolated concept",
                    "source": "manual",
                    "relationship": "exact",
                    "confidence": 0.9,
                    "review_status": "approved",
                }
            ]
        raise AssertionError(query)

    object.__setattr__(store, "_rows", _rows_with_state(fake_rows))
    try:
        detail = asyncio.run(store.entity_detail("orphan"))
    finally:
        asyncio.run(store.close())

    assert detail is not None
    assert detail.degree == 0
    assert detail.component_id == 0
    assert detail.community_id == 4
    assert detail.core_number == 0
    assert detail.entity_types == ["Concept"]
    assert detail.aliases[0].alias == "isolated concept"
    assert detail.aliases[0].review_status == "approved"


def test_component_and_core_subsets_clamp_query_budgets() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    limits: list[tuple[str, int]] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = parameters or {}
        if " AS entity" in query:
            limits.append(("nodes", int(params["limit"])))
            return [{"entity": _entity("member")}]
        if "startNode(r).id AS start" in query:
            limits.append(("edges", int(params["limit"])))
            return []
        raise AssertionError(query)

    object.__setattr__(store, "_rows", _rows_with_state(fake_rows))
    object.__setattr__(store, "graph_version", _async_value("v1"))
    try:
        component = asyncio.run(
            store.component_subset(1, node_limit=5_000, edge_limit=9_999)
        )
        core = asyncio.run(
            store.core_subset(minimum_core=2, node_limit=5_000, edge_limit=9_999)
        )
    finally:
        asyncio.run(store.close())

    assert limits == [
        ("nodes", 1_000),
        ("edges", 2_500),
        ("nodes", 1_000),
        ("edges", 2_500),
    ]
    assert component.nodes[0]["source_id"] == "member"
    assert core.nodes[0]["source_id"] == "member"


def test_database_queries_have_a_server_side_timeout() -> None:
    store = object.__new__(GraphStore)
    store.dataset_id = "dataset"
    store.database = "neo4j"
    store.query_timeout_seconds = 2.5
    calls: list[Any] = []

    class FakeDriver:
        async def execute_query(
            self,
            query_: Any,
            parameters_: dict[str, Any] | None = None,
            database_: str | None = None,
        ) -> SimpleNamespace:
            calls.append((query_, parameters_, database_))
            return SimpleNamespace(records=[])

    store.driver = FakeDriver()  # type: ignore[assignment]
    asyncio.run(store._rows("RETURN 1"))
    query, parameters, database = calls[0]
    assert isinstance(query, Query)
    assert query.timeout == 2.5
    assert parameters == {"dataset": "dataset"}
    assert database == "neo4j"


def test_neighbor_cursor_is_bound_to_version_entity_sort_and_query() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if "WHERE e.id = $identifier" in query:
            return [{"entity": _entity("hub", degree=3)}]
        return [
            {
                "entity": _entity("first"),
                "rank": 3,
                "edge_key": "edge-1",
                "occurrence_count": 1,
                "evidence_count": 1,
                "start_id": "e:hub",
                "end_id": "e:first",
            },
            {
                "entity": _entity("second"),
                "rank": 2,
                "edge_key": "edge-2",
                "occurrence_count": 1,
                "evidence_count": 1,
                "start_id": "e:hub",
                "end_id": "e:second",
            },
        ]

    object.__setattr__(store, "_rows", _rows_with_state(fake_rows))
    object.__setattr__(store, "graph_version", _async_value("v1"))
    try:
        first = asyncio.run(
            store.neighbors("hub", limit=1, cursor=None, sort="degree")
        )
        assert first is not None and first.next_cursor
        with pytest.raises(ValueError, match="invalid neighbor cursor"):
            asyncio.run(
                store.neighbors(
                    "hub",
                    limit=1,
                    cursor=first.next_cursor,
                    sort="name",
                )
            )
    finally:
        asyncio.run(store.close())


def test_path_search_clamps_and_reports_its_budget() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    observations: list[dict[str, Any]] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = parameters or {}
        if "WHERE e.id = $identifier" in query:
            identifier = str(params["identifier"])
            return [{"entity": _entity(identifier)}]
        if "UNWIND $frontier AS current" in query:
            observations.append(dict(params))
            return [
                {
                    "parent_id": "e:source",
                    "entity": _entity(f"visited-{index}"),
                    "relationship": {"edge_key": f"edge-{index}"},
                    "start_id": "e:source",
                    "end_id": f"e:visited-{index}",
                }
                for index in range(4)
            ]
        raise AssertionError(query)

    object.__setattr__(store, "_rows", _rows_with_state(fake_rows))
    object.__setattr__(store, "graph_version", _async_value("v1"))
    try:
        response = asyncio.run(
            store.shortest_path(
                "source",
                "target",
                max_hops=99,
                node_budget=2,
                edge_budget=3,
            )
        )
    finally:
        asyncio.run(store.close())

    assert response.found is False
    assert response.truncated is True
    assert observations[0]["limit"] == 3
    assert observations[0]["frontier"] == ["e:source"]
    assert len(observations[0]["visited"]) == 1


def test_batch_verification_reads_real_relationship_endpoints() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    expected_entity = _entity("A")
    expected_other = _entity("B")
    expected_edge = {
        "edge_key": "edge-ab",
        "start_id": expected_entity["id"],
        "end_id": expected_other["id"],
        "occurrence_count": 1,
        "evidence_count": 0,
        "description": "relation",
        "dataset_id": "lightrag-biomedical",
    }
    relationship_parameters: list[dict[str, Any]] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if " AS entity" in query:
            return [{"entity": expected_entity}]
        if "UNWIND $edges AS edge" in query:
            relationship_parameters.append(dict(parameters or {}))
            assert parameters == {
                "edges": [
                    {
                        "edge_key": "edge-ab",
                        "start_id": expected_entity["id"],
                        "end_id": expected_other["id"],
                    }
                ],
            }
            return [
                {
                    "relationship": {
                        "dataset_id": "lightrag-biomedical",
                        "edge_key": "edge-ab",
                        "occurrence_count": 1,
                        "evidence_count": 0,
                        "description": "relation",
                    },
                    "start_id": expected_entity["id"],
                    "end_id": expected_other["id"],
                }
            ]
        raise AssertionError(query)

    object.__setattr__(store, "_rows", _rows_with_state(fake_rows))
    try:
        verification = asyncio.run(
            store.verify_batch(
                entity_keys=[str(expected_entity["id"])],
                edge_keys=["edge-ab"],
                expected_entities={
                    str(expected_entity["id"]): expected_entity,
                },
                expected_edges={"edge-ab": expected_edge},
            )
        )
    finally:
        asyncio.run(store.close())

    assert verification["ok"] is True
    assert verification["edge_mismatch_count"] == 0
    assert len(relationship_parameters) == 1


def test_snapshot_entity_verification_reports_all_mismatches() -> None:
    store = object.__new__(GraphStore)
    store.dataset_id = "lightrag-biomedical"
    entity = _entity("A")
    expected_entity = {
        key: value
        for key, value in entity.items()
        if key not in {"normalized_source_id", "normalized_name"}
    }
    expected_entity["embedding"] = [1.0]
    missing = {f"e:{index}": _entity(str(index)) for index in range(25)}
    expected = {"e:A": expected_entity, **missing}

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        assert "UNWIND $keys AS key" in query
        assert "USING INDEX SEEK e:Entity(id)" in query
        assert "embedding" not in query
        assert "properties(" not in query
        assert "graph_version" not in query
        assert parameters == {"keys": list(expected)}
        return [
            {"key": "e:A", "record": {**entity, "degree": 0.0}},
            {"key": "e:A", "record": {**entity, "name": "B", "dataset_id": "other"}},
        ]

    store._rows = fake_rows  # type: ignore[method-assign]
    mismatches = asyncio.run(
        store.verify_snapshot_batch(kind="entity", expected=expected, graph_version=None)
    )

    assert mismatches[:2] == [
        {"key": "e:A", "reason": "duplicate", "count": 2},
        {"key": "e:A", "reason": "field_mismatch", "fields": ["name", "dataset_id"]},
    ]
    assert mismatches[2:] == [{"key": key, "reason": "missing"} for key in missing]


def test_snapshot_edge_verification_checks_direction_scope_and_version() -> None:
    store = object.__new__(GraphStore)
    store.dataset_id = "lightrag-biomedical"
    edge = {
        "edge_key": "ab",
        "start_id": "e:A",
        "end_id": "e:B",
        "occurrence_count": 1,
        "evidence_count": 0,
        "description": "relation",
        "keywords": "alpha<SEP>beta",
        "dataset_id": store.dataset_id,
    }

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        assert "MATCH (start)-[r:RELATED_TO]->(end)" in query
        assert "USING INDEX SEEK r:RELATED_TO(edge_key)" in query
        assert "WHERE r.edge_key = key" in query
        assert "start.id" in query and "end.id" in query
        assert "labels(start)" in query and "labels(end)" in query
        assert "start.dataset_id" in query and "end.dataset_id" in query
        assert "r.graph_version" in query
        assert "properties(" not in query
        assert parameters == {"keys": ["ab", "good", "changed"]}
        good = {
            **edge,
            "edge_key": "good",
            "keywords": "beta<SEP>alpha",
            "start_is_entity": True,
            "end_is_entity": True,
            "start_dataset_id": store.dataset_id,
            "end_dataset_id": store.dataset_id,
            "graph_version": "v1",
        }
        bad = {
            **good,
            "edge_key": "ab",
            "start_id": "e:B",
            "end_id": "e:A",
            "dataset_id": "other",
            "start_is_entity": False,
            "end_dataset_id": None,
            "graph_version": None,
        }
        return [
            {"key": "ab", "record": bad},
            {"key": "good", "record": good},
            {"key": "changed", "record": {**good, "edge_key": "changed", "keywords": "alpha"}},
        ]

    store._rows = fake_rows  # type: ignore[method-assign]
    mismatches = asyncio.run(
        store.verify_snapshot_batch(
            kind="edge",
            expected={
                "ab": edge,
                "good": {**edge, "edge_key": "good"},
                "changed": {**edge, "edge_key": "changed"},
            },
            graph_version="v1",
        )
    )

    assert mismatches == [
        {
            "key": "ab",
            "reason": "field_mismatch",
            "fields": [
                "start_id",
                "end_id",
                "dataset_id",
                "start_is_entity",
                "end_dataset_id",
                "graph_version",
            ],
        },
        {"key": "changed", "reason": "field_mismatch", "fields": ["keywords"]},
    ]


def test_snapshot_verification_enforces_outer_batch_limit() -> None:
    store = object.__new__(GraphStore)
    assert (
        asyncio.run(store.verify_snapshot_batch(kind="entity", expected={}, graph_version=None))
        == []
    )
    with pytest.raises(ValueError, match="1000"):
        asyncio.run(
            store.verify_snapshot_batch(
                kind="entity",
                expected={str(index): {} for index in range(1001)},
                graph_version=None,
            )
        )


def test_verification_database_returns_only_database_identity() -> None:
    store = object.__new__(GraphStore)

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        assert query == "CALL db.info() YIELD id, name RETURN id, name"
        assert parameters is None
        return [{"id": "database-id", "name": "neo4j", "creationDate": "omitted"}]

    store._rows = fake_rows  # type: ignore[method-assign]
    assert asyncio.run(store.verification_database()) == {
        "id": "database-id",
        "name": "neo4j",
    }


def test_exact_search_uses_normalized_index_without_full_scan_fallback() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    captured: list[tuple[str, dict[str, Any]]] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = parameters or {}
        if "MATCH (s:GraphState {dataset_id:$dataset})" in query:
            return [
                {
                    "state": {
                        "graph_version": "v1",
                        "sync_in_progress": False,
                    }
                }
            ]
        if "toLower(a.alias)" in query or "db.index.fulltext.queryNodes" in query:
            return []
        if " AS entity" not in query:
            raise AssertionError(query)
        captured.append((query, dict(params)))
        return [
            {
                "entity": _entity("E. coli", degree=1),
                "reason": "exact_id",
                "score": 1.0,
            }
        ]

    object.__setattr__(store, "_rows", fake_rows)
    try:
        page = asyncio.run(store.search("E. COLI", limit=2))
    finally:
        asyncio.run(store.close())

    assert [item.match_reason for item in page.items] == ["exact_id"]
    assert [item.degree for item in page.items] == [1]
    assert len(captured) == 1
    normalized_query = " ".join(captured[0][0].split())
    assert "e.normalized_source_id = $normalized_query" in normalized_query
    assert (
        "WHERE (e.normalized_source_id = $normalized_query "
        "OR e.normalized_name = $normalized_query)"
    ) in normalized_query
    assert "properties(e)" not in normalized_query
    assert "e.embedding" not in normalized_query
    assert "toLower(e.source_id)" not in captured[0][0]
    assert captured[0][1]["normalized_query"] == "e. coli"


def test_only_connected_search_excludes_degree_zero_from_lookup_channels() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    captured_queries: list[str] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        _ = parameters
        if "MATCH (s:GraphState {dataset_id:$dataset})" in query:
            return [
                {
                    "state": {
                        "graph_version": "v1",
                        "sync_in_progress": False,
                    }
                }
            ]
        if " AS entity" in query:
            captured_queries.append(query)
            if "CASE WHEN e.normalized_source_id" in query:
                return [
                    {
                        "entity": _entity("isolated", degree=0),
                        "reason": "exact_name",
                        "score": 1.0,
                    },
                    {
                        "entity": _entity("connected", degree=1),
                        "reason": "exact_name",
                        "score": 0.98,
                    },
                ]
            if "toLower(a.alias)" in query:
                return [
                    {
                        "entity": _entity("alias-isolated", degree=0),
                        "reason": "alias",
                        "score": 1.0,
                    },
                    {
                        "entity": _entity("alias-connected", degree=2),
                        "reason": "alias",
                        "score": 0.95,
                    },
                ]
            if "db.index.fulltext.queryNodes" in query:
                return [
                    {
                        "entity": _entity("fulltext-isolated", degree=0),
                        "reason": "fulltext",
                        "score": 1.0,
                    },
                    {
                        "entity": _entity("fulltext-connected", degree=3),
                        "reason": "fulltext",
                        "score": 0.9,
                    },
                ]
        raise AssertionError(query)

    object.__setattr__(store, "_rows", fake_rows)
    object.__setattr__(store, "graph_version", _async_value("v1"))
    try:
        general_page = asyncio.run(store.search("connected", limit=10))
        assert len(captured_queries) == 3
        assert all("coalesce(e.degree, 0) > 0" not in query for query in captured_queries)
        captured_queries.clear()
        page = asyncio.run(store.search("connected", limit=10, connected_only=True))
    finally:
        asyncio.run(store.close())

    assert {item.source_id for item in general_page.items if item.degree == 0} == {
        "isolated",
        "alias-isolated",
        "fulltext-isolated",
    }
    assert [item.source_id for item in page.items] == [
        "connected",
        "alias-connected",
        "fulltext-connected",
    ]
    assert all(item.degree > 0 for item in page.items)
    assert len(captured_queries) == 3
    assert all("coalesce(e.degree, 0) > 0" in query for query in captured_queries)


def test_upsert_entities_persist_normalized_lookup_fields() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    captured: list[dict[str, Any]] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        captured.append(dict(parameters or {}))
        return []

    object.__setattr__(store, "_rows", fake_rows)
    source = {
        "id": "e:abc",
        "source_id": "E. Coli",
        "name": "Escherichia Coli",
        "dataset_id": "lightrag-biomedical",
    }
    sigma = {
        "id": "e:sigma",
        "source_id": "μ_Σ",
        "name": "MATH1^IΣ^VII Mice",
        "dataset_id": "lightrag-biomedical",
    }
    try:
        asyncio.run(store.upsert_entities([source, sigma]))
    finally:
        asyncio.run(store.close())

    persisted_rows = cast(list[dict[str, Any]], captured[0]["rows"])
    persisted = persisted_rows[0]
    assert persisted["source_id"] == "E. Coli"
    assert persisted["normalized_source_id"] == "e. coli"
    assert persisted["normalized_name"] == "escherichia coli"
    assert persisted_rows[1]["normalized_source_id"] == "μ_σ"
    assert persisted_rows[1]["normalized_name"] == "math1^iσ^vii mice"
    assert source.get("normalized_source_id") is None


def test_neighbors_and_subsets_return_relationship_provenance() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if "MATCH (s:GraphState {dataset_id:$dataset})" in query:
            return [
                {
                    "state": {
                        "graph_version": "v1",
                        "sync_in_progress": False,
                    }
                }
            ]
        if "WHERE e.id = $identifier" in query:
            entity = _entity("hub", degree=1)
            entity["source_shards_json"] = '["09"]'
            return [{"entity": entity}]
        if "relationship_description" in query:
            neighbor = _entity("neighbor", degree=1)
            neighbor["source_shards_json"] = '["07"]'
            return [
                {
                    "entity": neighbor,
                    "rank": 1,
                    "edge_key": "edge-hub-neighbor",
                    "relationship_description": "relationship text",
                    "occurrence_count": 2,
                    "evidence_count": 3,
                    "relationship_source_shards_json": '["02","06"]',
                    "start_id": "e:hub",
                    "end_id": "e:neighbor",
                }
            ]
        if "RETURN r.edge_key AS edge_key" in query:
            return [
                {
                    "edge_key": "edge-hub-neighbor",
                    "start": "e:hub",
                    "end": "e:neighbor",
                    "relationship": {
                        "description": "relationship text",
                        "occurrence_count": 2,
                        "evidence_count": 3,
                        "source_shards_json": '["02","06"]',
                    },
                }
            ]
        raise AssertionError(query)

    object.__setattr__(store, "_rows", fake_rows)
    try:
        page = asyncio.run(
            store.neighbors("hub", limit=1, cursor=None, sort="degree")
        )
        subset = asyncio.run(
            store.neighborhood("hub", node_limit=2, edge_limit=1)
        )
    finally:
        asyncio.run(store.close())

    assert page is not None
    assert page.items[0].description == "relationship text"
    assert page.items[0].source_shards == ["07"]
    assert object.__getattribute__(
        page.items[0], "relationship_source_shards"
    ) == ["02", "06"]
    assert subset is not None
    assert subset.edges[0]["description"] == "relationship text"
    assert subset.edges[0]["relationship_source_shards"] == ["02", "06"]


def test_batch_verification_fails_closed_on_contract_field_mismatch() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    expected_entity = _entity("A")
    expected_entity.update(
        {
            "occurrence_shards": 2,
            "source_shards_json": '["01"]',
            "entity_types_json": '["Concept"]',
        }
    )
    actual_entity = dict(expected_entity)
    actual_entity.update(
        {
            "source_id": "changed",
            "name": "changed",
            "entity_type": "changed",
            "description": "changed",
            "occurrence_shards": 3,
            "degree": 2,
            "evidence_count": 4,
            "source_shards_json": '["02"]',
            "entity_types_json": '["Other"]',
            "normalized_source_id": "wrong",
            "normalized_name": "wrong",
            "dataset_id": "other-dataset",
        }
    )
    expected_edge = {
        "edge_key": "edge-ab",
        "start_id": "e:A",
        "end_id": "e:B",
        "occurrence_count": 2,
        "description": "expected relationship",
        "keywords": "alpha,beta",
        "average_weight": 0.7,
        "source_shards_json": '["01"]',
        "evidence_count": 3,
        "dataset_id": "lightrag-biomedical",
    }
    actual_edge = {
        "edge_key": "edge-ab",
        "start_id": "e:B",
        "end_id": "e:A",
        "occurrence_count": 4,
        "description": "changed relationship",
        "keywords": "gamma",
        "average_weight": 0.2,
        "source_shards_json": '["02"]',
        "evidence_count": 1,
        "dataset_id": "other-dataset",
    }

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if " AS entity" in query:
            return [{"entity": actual_entity}]
        if "RETURN properties(r) AS relationship" in query:
            return [
                {
                    "relationship": actual_edge,
                    "start_id": actual_edge["start_id"],
                    "end_id": actual_edge["end_id"],
                }
            ]
        raise AssertionError(query)

    object.__setattr__(store, "_rows", fake_rows)
    try:
        verification = asyncio.run(
            store.verify_batch(
                entity_keys=["e:A"],
                edge_keys=["edge-ab"],
                expected_entities={"e:A": expected_entity},
                expected_edges={"edge-ab": expected_edge},
            )
        )
    finally:
        asyncio.run(store.close())

    assert verification["ok"] is False
    entity_fields = set(verification["entity_mismatches"][0]["fields"])
    edge_fields = set(verification["edge_mismatches"][0]["fields"])
    assert {
        "occurrence_shards",
        "source_shards_json",
        "entity_types_json",
        "normalized_source_id",
        "normalized_name",
        "dataset_id",
    } <= entity_fields
    assert {
        "start_id",
        "end_id",
        "occurrence_count",
        "description",
        "keywords",
        "average_weight",
        "source_shards_json",
        "evidence_count",
        "dataset_id",
    } <= edge_fields


@pytest.mark.parametrize(
    "state", [{}, {"sync_in_progress": False}, {"graph_version": "unpublished"}]
)
def test_unpublished_graph_stays_unavailable_even_when_schema_is_ready(
    state: dict[str, Any]
) -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))

    async def rows(
        query: str, parameters: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        assert "MATCH (s:GraphState {dataset_id:$dataset})" in query
        return [{"state": state}] if state else []

    object.__setattr__(store, "_rows", rows)
    object.__setattr__(store, "_schema_initialized", True)
    try:
        assert asyncio.run(store.readiness()).ready is False
        with pytest.raises(GraphReadUnavailable, match="has not been published"):
            asyncio.run(store.search("hub", limit=1))
    finally:
        asyncio.run(store.close())


def test_read_gate_and_schema_warnings_are_explicit() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))

    async def syncing_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if "MATCH (s:GraphState {dataset_id:$dataset})" in query:
            return [
                {
                    "state": {
                        "graph_version": "v0",
                        "sync_in_progress": True,
                        "sync_job_id": "job-42",
                    }
                }
            ]
        raise AssertionError(query)

    object.__setattr__(store, "_rows", syncing_rows)
    try:
        with pytest.raises(GraphReadUnavailable) as raised:
            asyncio.run(store.search("hub", limit=1))
    finally:
        asyncio.run(store.close())

    assert raised.value.status == "busy"
    assert raised.value.retryable is True
    assert raised.value.job_id == "job-42"

    warning_store = GraphStore(Settings(neo4j_password=SecretStr("test")))

    async def healthy_state(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if "MATCH (s:GraphState {dataset_id:$dataset})" in query:
            return [
                {
                    "state": {
                        "graph_version": "v1",
                        "sync_in_progress": False,
                    }
                }
            ]
        raise AssertionError(query)

    object.__setattr__(warning_store, "_rows", healthy_state)
    object.__setattr__(warning_store, "_schema_initialized", True)
    object.__setattr__(
        warning_store,
        "_schema_warnings",
        ("relationship uniqueness constraint unavailable: Forbidden",),
    )
    try:
        readiness = asyncio.run(warning_store.readiness())
    finally:
        asyncio.run(warning_store.close())

    assert readiness.status == "ok"
    assert readiness.ready is True
    assert readiness.schema_status == "warning"
    assert readiness.schema_warnings
    assert "schema initialization warnings" in readiness.detail

    object.__setattr__(
        warning_store,
        "_schema_warnings",
        ("entity_search unavailable: Neo.DatabaseError.Schema.IndexAlreadyExists",),
    )
    try:
        blocking = asyncio.run(warning_store.readiness())
    finally:
        asyncio.run(warning_store.close())

    assert blocking.status == "degraded"
    assert blocking.ready is False


def test_quality_audit_filters_and_keyset_pagination_are_stable() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    observations: list[dict[str, Any]] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = parameters or {}
        if "MATCH (s:GraphState {dataset_id:$dataset})" in query:
            return [
                {
                    "state": {
                        "graph_version": "v1",
                        "sync_in_progress": False,
                    }
                }
            ]
        if "RETURN count(e)" in query:
            return [{"count": 3}]
        if " AS entity" in query:
            assert "NOT (coalesce(e.evidence_status, '') IN [" in query
            assert "NOT $conflict_only OR" in query
            observations.append(dict(params))
            first = _entity("audit-a")
            first.update(
                {
                    "evidence_status": "fallback",
                    "entity_type_conflict": True,
                    "audit_review_status": "needs_review",
                    "source_shards_json": '["06"]',
                }
            )
            second = _entity("audit-b", degree=1)
            second.update(
                {
                    "evidence_status": "fallback",
                    "audit_review_status": "needs_review",
                    "source_shards_json": '["06"]',
                }
            )
            if params["last_id"] is None:
                return [{"entity": first}, {"entity": second}]
            return [{"entity": second}]
        raise AssertionError(query)

    object.__setattr__(store, "_rows", fake_rows)
    try:
        first = asyncio.run(
            store.audit_entities(
                limit=1,
                evidence_statuses=["fallback"],
                conflicts=["entity_type"],
                review_statuses=["needs_review"],
                shards=["06"],
            )
        )
        assert first["next_cursor"]
        second = asyncio.run(
            store.audit_entities(
                limit=1,
                cursor=first["next_cursor"],
                evidence_statuses=["fallback"],
                conflicts=["entity_type"],
                review_statuses=["needs_review"],
                shards=["06"],
            )
        )
        assert second["items"][0]["id"] == "e:audit-b"
        with pytest.raises(ValueError, match="cursor filters"):
            asyncio.run(
                store.audit_entities(
                    limit=1,
                    cursor=first["next_cursor"],
                    degrees=[1],
                    evidence_statuses=["fallback"],
                    conflicts=["entity_type"],
                    review_statuses=["needs_review"],
                    shards=["06"],
                )
            )
    finally:
        asyncio.run(store.close())

    assert first["items"][0]["evidence_status"] == "fallback"
    assert first["items"][0]["review_status"] == "needs_review"
    assert first["total"] == 3
    assert first["truncated"] is True
    assert observations[0]["last_id"] is None
    assert observations[1]["last_id"] == "e:audit-a"
    assert observations[0]["shards"] == ["06"]


def test_component_index_cursor_browsing_and_shard_filters() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    observations: list[dict[str, Any]] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = parameters or {}
        if "MATCH (s:GraphState {dataset_id:$dataset})" in query:
            return [
                {
                    "state": {
                        "graph_version": "v1",
                        "sync_in_progress": False,
                    }
                }
            ]
        if "RETURN count(component_id)" in query:
            return [{"count": 2}]
        if "RETURN component_id, nodes" in query:
            observations.append(dict(params))
            rows = [
                {
                    "component_id": 1,
                    "nodes": 3,
                    "isolated_nodes": 0,
                    "degree_one_nodes": 1,
                    "min_degree": 1,
                    "max_degree": 2,
                },
                {
                    "component_id": 2,
                    "nodes": 2,
                    "isolated_nodes": 0,
                    "degree_one_nodes": 1,
                    "min_degree": 1,
                    "max_degree": 1,
                },
            ]
            return rows if params["last_nodes"] is None else rows[1:]
        raise AssertionError(query)

    object.__setattr__(store, "_rows", fake_rows)
    try:
        first = asyncio.run(
            store.component_index(limit=1, max_nodes=5, shards=["06"])
        )
        assert first["next_cursor"]
        second = asyncio.run(
            store.component_index(
                limit=1,
                cursor=first["next_cursor"],
                max_nodes=5,
                shards=["06"],
            )
        )
    finally:
        asyncio.run(store.close())

    assert first["items"][0]["component_id"] == 1
    assert first["items"][0]["is_largest"] is True
    assert second["items"][0]["component_id"] == 2
    assert first["total"] == 2
    assert observations[1]["last_nodes"] == 3
    assert observations[1]["last_component"] == 1
    assert observations[0]["shards"] == ["06"]


def test_review_and_quarantine_state_is_reversible() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    observations: list[dict[str, Any]] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = parameters or {}
        if "MATCH (s:GraphState {dataset_id:$dataset})" in query:
            return [
                {
                    "state": {
                        "graph_version": "v1",
                        "sync_in_progress": False,
                    }
                }
            ]
        if "SET e.audit_review_status" in query:
            observations.append(dict(params))
            entity = _entity("review")
            entity["audit_review_status"] = params["review_status"]
            entity["quarantined"] = params["quarantined"]
            return [{"entity": entity}]
        raise AssertionError(query)

    object.__setattr__(store, "_rows", fake_rows)
    try:
        quarantined = asyncio.run(
            store.set_entity_quarantine(
                "review",
                quarantined=True,
                reason="manual audit",
                actor="reviewer",
            )
        )
        released = asyncio.run(
            store.set_entity_quarantine(
                "review",
                quarantined=False,
                reason="audit completed",
                actor="reviewer",
                restore_status="approved",
            )
        )
    finally:
        asyncio.run(store.close())

    assert quarantined is not None and quarantined["quarantined"] is True
    assert released is not None and released["quarantined"] is False
    assert observations[0]["review_status"] == "quarantined"
    assert observations[1]["review_status"] == "approved"


def test_schema_defines_normalized_and_audit_indexes() -> None:
    statements = "\n".join(INDEXES)
    assert "entity_source_id_normalized" in statements
    assert "e.normalized_source_id" in statements
    assert "entity_name_normalized" in statements
    assert "e.normalized_name" in statements
    assert "entity_quarantine_status" in statements
    assert "entity_community_rank" in statements
    assert "e.dataset_id, e.analysis_version, e.community_id" in statements
    assert "e.community_rank" in statements


def test_hybrid_search_fuses_fulltext_and_vector_recall() -> None:
    store = GraphStore(
        Settings(
            neo4j_password=SecretStr("test"),
            semantic_search_enabled=True,
            embedding_endpoint="https://embedding.test/v1",
            embedding_model="text-embedding-v4",
            embedding_dimension=3,
        )
    )

    class FakeEmbeddingClient:
        config = EmbeddingConfig(
            endpoint="https://embedding.test/v1",
            model="text-embedding-v4",
            dimension=3,
        )

        async def embed_query(self, query: str) -> tuple[float, ...]:
            assert query == "treatment evidence"
            return (1.0, 0.0, 0.0)

    object.__setattr__(store, "embedding_client", FakeEmbeddingClient())

    captured_queries: list[str] = []

    async def fake_rows(
        query: str,
        parameters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if "MATCH (s:GraphState {dataset_id:$dataset})" in query:
            return [
                {
                    "state": {
                        "graph_version": "v1",
                        "sync_in_progress": False,
                    }
                }
            ]
        if "db.index.fulltext.queryNodes" in query:
            captured_queries.append(query)
            return [
                {
                    "entity": _entity("fulltext", degree=1),
                    "reason": "fulltext",
                    "score": 2.0,
                }
            ]
        if "db.index.vector.queryNodes" in query:
            captured_queries.append(query)
            assert parameters is not None
            assert parameters["index_name"] == "entity_embeddings"
            return [
                {
                    "entity": _entity("semantic", degree=1),
                    "reason": "semantic",
                    "score": 0.9,
                }
            ]
        if " AS entity" in query:
            return []
        raise AssertionError(query)

    object.__setattr__(store, "_rows", fake_rows)
    object.__setattr__(store, "graph_version", _async_value("v1"))
    try:
        page = asyncio.run(
            store.search("treatment evidence", limit=5, connected_only=True)
        )
    finally:
        asyncio.run(store.close())

    assert {item.id for item in page.items} == {"e:fulltext", "e:semantic"}
    assert {item.match_reason for item in page.items} == {"fulltext", "semantic"}
    assert page.warnings == []
    normalized_queries = [" ".join(query.split()) for query in captured_queries]
    assert len(normalized_queries) == 2
    assert all("coalesce(e.degree, 0) > 0" in query for query in normalized_queries)
    assert all("properties(e)" not in query for query in normalized_queries)
    assert all("e.embedding" not in query for query in normalized_queries)
