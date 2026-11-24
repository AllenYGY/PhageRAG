from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, cast

from fastapi.testclient import TestClient
from pydantic import SecretStr

import lightrag_graph_platform.api as api_module
from lightrag_graph_platform.api import create_app
from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.graph_store import GraphReadiness, GraphReadUnavailable, GraphStore
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.models import GraphHealth, GraphSubset, NeighborPage, SearchPage


class BoundedStore:
    async def initialize(self) -> list[str]:
        return []

    async def search(
        self,
        query: str,
        *,
        limit: int,
        include_alias: bool = True,
    ) -> SearchPage:
        _ = include_alias
        return SearchPage(
            items=[],
            total=0,
            graph_version="v1",
            query=query,
        )

    async def neighbors(self, *_args: object, **_kwargs: object) -> NeighborPage:
        return NeighborPage(
            items=[],
            next_cursor=None,
            total=0,
            graph_version="v1",
            truncated=False,
        )

    async def shortest_path(self, *_args: object, **_kwargs: object) -> Any:
        from lightrag_graph_platform.models import PathResponse

        return PathResponse(
            nodes=[],
            edges=[],
            truncated=False,
            graph_version="v1",
            found=False,
        )


def test_api_rejects_unbounded_neighbor_and_path_requests() -> None:
    app = create_app(Settings(), graph_store=cast(Any, BoundedStore()))
    with TestClient(app) as client:
        assert client.get(
            "/api/entities/hub/neighbors?limit=101"
        ).status_code == 422
        assert client.get(
            "/api/graph/path?source=A&target=B&max_hops=4"
        ).status_code == 422


def test_api_rejects_empty_and_oversized_search_queries() -> None:
    app = create_app(Settings(), graph_store=cast(Any, BoundedStore()))
    with TestClient(app) as client:
        assert client.get("/api/entities/search?q=").status_code == 422
        assert client.get(
            f"/api/entities/search?q={'x' * 301}"
        ).status_code == 422


def test_evidence_rejects_a_stale_expected_graph_version(
    monkeypatch: Any,
) -> None:
    class EvidenceStore(BoundedStore):
        async def entity(self, _identifier: str) -> dict[str, object]:
            return {"id": "e:seed", "source_id": "seed"}

    class FakeLedger:
        def __init__(self, _path: Path, *, read_only: bool) -> None:
            assert read_only is True

        def evidence_count_by_object(
            self,
            _dataset_id: str,
            _object_kind: str,
            _object_key: str,
        ) -> int:
            return 1

        def iter_chunks_by_object(
            self,
            *_args: object,
            **_kwargs: object,
        ) -> list[dict[str, object]]:
            return []

        def published_version(self, _dataset_id: str) -> str:
            return "v2"

        def close(self) -> None:
            return

    monkeypatch.setattr(api_module, "Ledger", FakeLedger)
    app = create_app(Settings(), graph_store=cast(Any, EvidenceStore()))
    with TestClient(app) as client:
        response = client.get(
            "/api/entities/e%3Aseed/evidence?expected_graph_version=v1"
        )

    assert response.status_code == 409
    assert response.json()["detail"]["current_graph_version"] == "v2"


def test_api_rejects_oversized_component_and_core_subgraphs() -> None:
    app = create_app(Settings(), graph_store=cast(Any, BoundedStore()))
    with TestClient(app) as client:
        assert client.get(
            "/api/graph/components/1?node_limit=1001"
        ).status_code == 422
        assert client.get(
            "/api/graph/core?edge_limit=2501"
        ).status_code == 422


def test_component_subgraph_filters_source_shards_before_limiting_nodes() -> None:
    class ComponentStore(GraphStore):
        async def initialize(self) -> list[str]:
            return []

        async def _rows(
            self, query: str, parameters: dict[str, Any] | None = None
        ) -> list[dict[str, Any]]:
            if "MATCH (s:GraphState" in query:
                return [{"state": {"graph_version": "v1"}}]
            if "RETURN properties(e) AS entity" in query:
                assert parameters is not None
                shards = parameters["shards"] if "e.source_shards_json" in query else []
                members = [("outside", "06"), ("first", "00"), ("second", "07")]
                rows = [
                    {"entity": {
                        "id": key,
                        "source_id": key,
                        "source_shards_json": f'["{shard}"]',
                    }}
                    for key, shard in members
                    if not shards or shard in shards
                ]
                return rows[: parameters["limit"]]
            if "RELATED_TO" in query:
                return []
            raise AssertionError(query)

    settings = Settings(neo4j_password=SecretStr("test"))
    store = ComponentStore(settings)
    try:
        with TestClient(create_app(settings, graph_store=store)) as client:
            unfiltered = client.get("/api/graph/components/731?node_limit=2")
            filtered = client.get(
                "/api/graph/components/731?node_limit=2&shards=07&shards=%2000%20"
            )
    finally:
        asyncio.run(store.close())

    assert unfiltered.status_code == filtered.status_code == 200
    assert [node["id"] for node in unfiltered.json()["nodes"]] == ["outside", "first"]
    assert [node["id"] for node in filtered.json()["nodes"]] == ["first", "second"]


def test_community_subset_rejects_stale_analysis_version() -> None:
    class CommunityStore(BoundedStore):
        current_analysis_version = "analysis-a"

        async def analysis_version(self) -> str:
            return self.current_analysis_version

        async def community_subset(
            self,
            community_id: int,
            *,
            analysis_version: str,
            node_limit: int,
            edge_limit: int,
        ) -> GraphSubset:
            assert community_id == 51
            assert analysis_version == "analysis-a"
            assert node_limit == 50
            assert edge_limit == 100
            return GraphSubset(
                nodes=[],
                edges=[],
                truncated=False,
                graph_version="v1",
            )

    store = CommunityStore()
    app = create_app(Settings(), graph_store=cast(Any, store))
    with TestClient(app) as client:
        current = client.get(
            "/api/graph/communities/51?analysis_version=analysis-a"
            "&node_limit=50&edge_limit=100"
        )
        store.current_analysis_version = "analysis-b"
        stale = client.get(
            "/api/graph/communities/51?analysis_version=analysis-a"
            "&node_limit=50&edge_limit=100"
        )
        invalid = client.get(
            "/api/graph/communities/51?analysis_version=not%2Fvalid"
            "&node_limit=50&edge_limit=100"
        )

    assert current.status_code == 200
    assert current.headers["X-Analysis-Version"] == "analysis-a"
    assert stale.status_code == 409
    assert stale.json()["detail"]["current_analysis_version"] == "analysis-b"
    assert invalid.status_code == 400


class AliasStore:
    def __init__(self, *, fail_approved: bool = False) -> None:
        self.fail_approved = fail_approved
        self.calls: list[str] = []

    async def initialize(self) -> list[str]:
        return []

    async def entity(self, identifier: str) -> dict[str, Any] | None:
        if identifier not in {"source:canonical", "entity:canonical"}:
            return None
        return {"id": "entity:canonical", "source_id": "source:canonical"}

    async def upsert_alias(
        self,
        *,
        entity_key: str,
        alias: str,
        source: str,
        relationship: str,
        confidence: float,
        review_status: str,
    ) -> bool:
        assert entity_key == "entity:canonical"
        self.calls.append(review_status)
        if self.fail_approved and review_status == "approved":
            raise ConnectionError("simulated projection failure")
        return True


def test_alias_write_requires_admin_token_and_approves_in_two_phases(
    tmp_path: Path,
) -> None:
    ledger_path = tmp_path / "ledger.duckdb"
    store = AliasStore()
    settings = Settings(
        ledger_path=ledger_path,
        admin_token=SecretStr("admin-secret"),
    )
    app = create_app(settings, graph_store=cast(Any, store))
    payload = {
        "entity_key": "source:canonical",
        "alias": "Escherichia coli",
        "source": "manual:curator",
        "relationship": "exact",
        "confidence": 0.99,
        "review_status": "approved",
    }
    with TestClient(app) as client:
        assert client.post("/api/aliases", json=payload).status_code == 401
        response = client.post(
            "/api/aliases",
            json=payload,
            headers={"Authorization": "Bearer admin-secret"},
        )
        assert response.status_code == 201
        assert response.json()["entity_key"] == "entity:canonical"
        assert store.calls == ["candidate", "approved"]

    ledger = Ledger(ledger_path, read_only=True)
    try:
        aliases = ledger.aliases("lightrag-biomedical")
    finally:
        ledger.close()
    assert aliases[0].review_status == "approved"


def test_alias_projection_failure_downgrades_approval_to_candidate(
    tmp_path: Path,
) -> None:
    ledger_path = tmp_path / "ledger.duckdb"
    store = AliasStore(fail_approved=True)
    settings = Settings(
        ledger_path=ledger_path,
        admin_token=SecretStr("admin-secret"),
    )
    app = create_app(settings, graph_store=cast(Any, store))
    payload = {
        "entity_key": "entity:canonical",
        "alias": "E. coli",
        "source": "manual:curator",
        "relationship": "abbreviation",
        "confidence": 0.95,
        "review_status": "approved",
    }
    with TestClient(app) as client:
        response = client.post(
            "/api/aliases",
            json=payload,
            headers={"X-Admin-Token": "admin-secret"},
        )
        assert response.status_code == 502

    ledger = Ledger(ledger_path, read_only=True)
    try:
        aliases = ledger.aliases("lightrag-biomedical")
    finally:
        ledger.close()
    assert aliases[0].review_status == "candidate"


class BrokenSchemaStore:
    async def initialize(self) -> list[str]:
        raise ConnectionError("schema unavailable")

    async def health(self) -> GraphHealth:
        return GraphHealth(
            status="ok",
            graph_version="v1",
            evidence_available=True,
        )


def test_schema_initialization_failure_cannot_report_healthy() -> None:
    app = create_app(
        Settings(),
        graph_store=cast(Any, BrokenSchemaStore()),
    )
    with TestClient(app) as client:
        assert client.get("/health").json()["status"] == "ok"
        response = client.get("/api/health")
    assert response.status_code == 200
    assert response.json()["status"] == "degraded"
    assert "schema initialization failed" in response.json()["detail"]


class OperationalStore(BoundedStore):
    def __init__(
        self,
        *,
        ready: bool = True,
        busy: bool = False,
        delay: float = 0.0,
    ) -> None:
        self.ready = ready
        self.busy = busy
        self.delay = delay
        self.review_calls: list[tuple[str, str, str]] = []

    async def readiness(self) -> GraphReadiness:
        return GraphReadiness(
            status="ok" if self.ready else "busy",
            ready=self.ready,
            graph_version="v9",
            sync_in_progress=self.busy,
            schema_initialized=True,
            schema_status="ok",
            schema_warnings=(),
            schema_error="",
            detail="" if self.ready else "graph synchronization is in progress",
        )

    async def search(
        self,
        query: str,
        *,
        limit: int,
        include_alias: bool = True,
    ) -> SearchPage:
        _ = include_alias
        if self.busy:
            raise GraphReadUnavailable(
                status="busy",
                graph_version="v9",
                detail="graph synchronization is in progress",
                job_id="job-1",
            )
        if self.delay:
            await asyncio.sleep(self.delay)
        return await super().search(query, limit=limit)

    async def component_index(self, **_kwargs: object) -> dict[str, object]:
        return {
            "items": [
                {
                    "component_id": 1,
                    "nodes": 1_233_880,
                    "isolated_nodes": 0,
                    "degree_one_nodes": 0,
                    "min_degree": 0,
                    "max_degree": 10_748,
                    "is_largest": True,
                }
            ],
            "total": 348_137,
            "next_cursor": "next",
            "truncated": True,
            "graph_version": "v9",
            "filters": {"min_nodes": 1},
        }

    async def audit_entities(self, **_kwargs: object) -> dict[str, object]:
        return {
            "items": [_audit_entity()],
            "total": 308_938,
            "next_cursor": "next-audit",
            "truncated": True,
            "graph_version": "v9",
            "filters": {"degrees": [0, 1]},
        }

    async def set_entity_review(
        self,
        identifier: str,
        *,
        review_status: str,
        reason: str,
        actor: str,
    ) -> dict[str, object] | None:
        self.review_calls.append((identifier, review_status, reason))
        if identifier == "missing":
            return None
        item = _audit_entity()
        item.update(
            {
                "review_status": review_status,
                "review_reason": reason,
                "reviewed_by": actor,
                "quarantined": review_status == "quarantined",
            }
        )
        return item


def test_operational_routes_expose_liveness_readiness_and_metrics() -> None:
    store = OperationalStore(ready=False, busy=True)
    app = create_app(Settings(), graph_store=cast(Any, store))
    with TestClient(app) as client:
        assert client.get("/health").json()["status"] == "ok"
        ready = client.get("/ready")
        assert ready.status_code == 503
        assert ready.json()["status"] == "busy"
        metrics = client.get("/metrics")
        assert metrics.status_code == 200
        assert "lgp_ready 0" in metrics.text
        assert "lgp_sync_in_progress 1" in metrics.text
        assert "lgp_graph_nodes 0" in metrics.text


def test_read_gate_and_request_deadline_map_to_retryable_http_errors() -> None:
    busy_app = create_app(Settings(), graph_store=cast(Any, OperationalStore(busy=True)))
    with TestClient(busy_app) as client:
        response = client.get("/api/entities/search?q=phage")
    assert response.status_code == 503
    assert response.headers["Retry-After"] == "5"
    assert response.json()["retryable"] is True
    assert response.json()["job_id"] == "job-1"

    slow_app = create_app(
        Settings(request_timeout_seconds=0.01),
        graph_store=cast(Any, OperationalStore(delay=0.2)),
    )
    with TestClient(slow_app) as client:
        response = client.get("/api/entities/search?q=phage")
    assert response.status_code == 504
    assert response.json()["detail"] == "request deadline exceeded"


def test_ledger_contention_returns_retryable_status(tmp_path: Path) -> None:
    ledger_path = tmp_path / "graph.duckdb"
    app = create_app(
        Settings(ledger_path=ledger_path), graph_store=cast(Any, OperationalStore())
    )
    with TestClient(app, raise_server_exceptions=False) as client:
        with Ledger(ledger_path):
            response = client.get("/api/aliases/search")
        assert response.status_code == 503
        assert response.headers["Retry-After"] == "1"
        assert response.json() == {"detail": "graph ledger is busy"}
        assert client.get("/api/aliases/search").status_code == 200


def test_optional_read_token_rate_limit_and_quality_admin_routes() -> None:
    store = OperationalStore()
    app = create_app(
        Settings(
            read_token=SecretStr("read-secret"),
            admin_token=SecretStr("admin-secret"),
            rate_limit_per_minute=100,
        ),
        graph_store=cast(Any, store),
    )
    with TestClient(app) as client:
        assert client.get("/api/entities/search?q=phage").status_code == 401
        first = client.get(
            "/api/entities/search?q=phage",
            headers={"Authorization": "Bearer read-secret"},
        )
        assert first.status_code == 200
        components = client.get(
            "/api/graph/components/cursor?min_nodes=1",
            headers={"X-Read-Token": "read-secret"},
        )
        assert components.status_code == 200
        assert components.json()["total"] == 348_137
        audit = client.get(
            "/api/quality/entities?degrees=0",
            headers={"X-Read-Token": "read-secret"},
        )
        assert audit.status_code == 200
        assert audit.json()["items"][0]["evidence_status"] == "missing"
        unauthorized = client.post(
            "/api/quality/entities/orphan/review",
            json={"review_status": "quarantined", "note": "manual audit"},
        )
        assert unauthorized.status_code == 401
        reviewed = client.post(
            "/api/quality/entities/orphan/review",
            json={"review_status": "quarantined", "note": "manual audit"},
            headers={"X-Admin-Token": "admin-secret"},
        )
        assert reviewed.status_code == 200
        assert reviewed.json()["review_status"] == "quarantined"
        quarantined = client.post(
            "/api/quality/entities/orphan/review",
            json={
                "review_status": "approved",
                "quarantined": True,
                "note": "frontend quarantine payload",
            },
            headers={"X-Admin-Token": "admin-secret"},
        )
        assert quarantined.status_code == 200
        assert quarantined.json()["review_status"] == "quarantined"
    assert store.review_calls == [
        ("orphan", "quarantined", "manual audit"),
        ("orphan", "quarantined", "frontend quarantine payload"),
    ]


def test_rate_limit_returns_retry_after() -> None:
    app = create_app(
        Settings(rate_limit_per_minute=1),
        graph_store=cast(Any, OperationalStore()),
    )
    with TestClient(app) as client:
        assert client.get("/api/entities/search?q=phage").status_code == 200
        limited = client.get("/api/entities/search?q=phage")
    assert limited.status_code == 429
    assert int(limited.headers["Retry-After"]) >= 1


def _audit_entity() -> dict[str, object]:
    return {
        "id": "e:orphan",
        "source_id": "orphan",
        "name": "orphan",
        "entity_type": "Concept",
        "description": "",
        "degree": 0,
        "component_id": 7,
        "community_id": None,
        "core_number": 0,
        "source_shards": ["06"],
        "entity_types": ["Concept"],
        "evidence_count": 0,
        "evidence_status": "missing",
        "evidence_fallback": False,
        "unresolved_evidence": False,
        "has_conflicts": False,
        "conflicts": [],
        "review_status": "unreviewed",
        "review_reason": "",
        "reviewed_by": "",
        "reviewed_at": "",
        "quarantined": False,
        "quarantine_status": "",
        "quarantine_reason": "",
        "quarantined_at": "",
    }
