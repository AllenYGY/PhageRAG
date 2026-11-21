from __future__ import annotations

import asyncio
from typing import Any, cast

from fastapi.testclient import TestClient
from pydantic import SecretStr

from lightrag_graph_platform.api import create_app
from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.graph_store import GraphStore
from lightrag_graph_platform.models import (
    SearchPage,
    SearchPhaseProfile,
    SearchProfile,
)


def _entity(source_id: str) -> dict[str, Any]:
    return {
        "id": f"e:{source_id}",
        "source_id": source_id,
        "name": source_id,
        "entity_type": "concept",
        "description": "",
        "degree": 1,
        "component_id": 1,
        "community_id": 1,
        "source_shards_json": '["06"]',
        "entity_types_json": '["concept"]',
        "evidence_count": 1,
    }


def test_graph_search_exposes_server_phase_profile() -> None:
    store = GraphStore(Settings(neo4j_password=SecretStr("test")))
    calls: list[str] = []

    async def fake_rows(
        query: str, parameters: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        _ = parameters
        if "MATCH (s:GraphState" in query:
            calls.append("state")
            return [
                {
                    "state": {
                        "graph_version": "v1",
                        "sync_in_progress": False,
                    }
                }
            ]
        if "e.normalized_source_id = $normalized_query" in query:
            calls.append("exact")
            return [{"entity": _entity("E. coli"), "reason": "exact_id", "score": 1.0}]
        if "toLower(a.alias)" in query:
            calls.append("alias")
            return []
        if "CALL db.index.fulltext" in query:
            calls.append("fulltext")
            return []
        raise AssertionError(query)

    object.__setattr__(store, "_rows", fake_rows)
    try:
        page = asyncio.run(store.search("E. coli", limit=1, profile=True))
    finally:
        asyncio.run(store.close())

    assert page.profile is not None
    phases = {phase.name: phase for phase in page.profile.phases}
    assert phases["exact_lookup"].status == "attempted"
    assert phases["exact_lookup"].record_count == 1
    assert phases["fallback_lookup"].record_count == 0
    assert phases["alias_lookup"].status == "attempted"
    assert phases["fulltext_lookup"].status == "attempted"
    assert page.profile.graph_version == "v1"
    assert page.profile.version_consistent is True
    assert page.profile.total_server_ms >= sum(
        phase.duration_ms for phase in page.profile.phases
    ) - 0.01
    assert calls == ["state", "exact", "alias", "fulltext", "state"]


class ProfiledStore:
    async def initialize(self) -> list[str]:
        return []

    async def search(
        self,
        query: str,
        *,
        limit: int,
        include_alias: bool = True,
        profile: bool = False,
    ) -> SearchPage:
        _ = limit, include_alias
        hint = None
        if profile:
            hint = SearchProfile(
                total_server_ms=1.25,
                graph_version="v1",
                version_consistent=True,
                phases=[
                    SearchPhaseProfile(
                        name="exact_lookup",
                        duration_ms=1.25,
                        record_count=0,
                        status="attempted",
                    )
                ],
            )
        return SearchPage(
            items=[],
            total=0,
            graph_version="v1",
            query=query,
            profile=hint,
        )


def test_search_api_only_requests_profile_when_opted_in() -> None:
    app = create_app(Settings(), graph_store=cast(Any, ProfiledStore()))
    with TestClient(app) as client:
        plain = client.get("/api/entities/search?q=phage").json()
        profiled = client.get("/api/entities/search?q=phage&profile=true").json()
    assert plain["profile"] is None
    assert profiled["profile"]["total_server_ms"] == 1.25
