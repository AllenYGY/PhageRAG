from __future__ import annotations

from typing import Any, cast

import httpx
from fastapi.testclient import TestClient
from pydantic import SecretStr

from lightrag_graph_platform.api import create_app
from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.models import SearchPage, SearchResult
from lightrag_graph_platform.rag_gateway import RagGatewayClient


class _LinkingStore:
    def __init__(self) -> None:
        self.search_calls: list[str] = []
        self.lookup_calls: list[list[str]] = []

    async def initialize(self) -> list[str]:
        return []

    async def search(
        self,
        query: str,
        *,
        limit: int,
        include_alias: bool = True,
    ) -> SearchPage:
        self.search_calls.append(query)
        raise AssertionError(
            "POST /api/rag/query must map LightRAG-returned entities via "
            "entities_by_names() instead of re-searching the natural-language query"
        )

    async def entities_by_names(
        self,
        names: list[str],
        *,
        limit: int = 12,
    ) -> list[SearchResult]:
        _ = limit
        self.lookup_calls.append(list(names))
        catalog = {
            "crispr": SearchResult(
                id="ent-1",
                source_id="CRISPR",
                name="CRISPR",
                entity_type="gene",
                description="Clustered regularly interspaced short palindromic repeats",
                degree=42,
                source_shards=["00", "07"],
                evidence_count=12,
                score=1.0,
                match_reason="exact_name",
            ),
            "lamb": SearchResult(
                id="ent-2",
                source_id="LamB",
                name="LamB",
                entity_type="protein",
                description="Maltoporin phage receptor",
                degree=18,
                source_shards=["02"],
                evidence_count=5,
                score=0.5,
                match_reason="exact_name",
            ),
        }
        return [
            catalog[name.casefold()]
            for name in names
            if name.casefold() in catalog
        ]


def test_rag_gateway_unconfigured_returns_503_on_query_and_unconfigured_health() -> None:
    app = create_app(Settings(rag_gateway_url=""), graph_store=cast(Any, _LinkingStore()))
    with TestClient(app) as client:
        health = client.get("/api/rag/health")
        assert health.status_code == 200
        assert health.json()["status"] == "unconfigured"
        assert health.json()["configured"] is False

        resp = client.post("/api/rag/query", json={"query": "CRISPR resistance"})
        assert resp.status_code == 503


def test_rag_gateway_proxies_8_shards_links_entities_and_flags_partial() -> None:
    captured_headers: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured_headers.update(dict(request.headers))
        if request.url.path == "/health":
            return httpx.Response(
                200,
                json={
                    "status": "healthy",
                    "shards_total": 8,
                    "shards_ok": 8,
                    "shards": [
                        {
                            "shard": f"{i:02d}",
                            "ok": True,
                            "status_code": 200,
                            "elapsed_seconds": 0.01,
                        }
                        for i in range(8)
                    ],
                },
            )
        if request.url.path == "/query":
            return httpx.Response(
                200,
                json={
                    "response": "CRISPR-Cas mediates phage immunity [1].",
                    "references": [
                        {"reference_id": "1", "file_path": "paper_a.md", "shard": "00"},
                        {"reference_id": "2", "file_path": "paper_b.md", "shard": "07"},
                    ],
                    "entities": [
                        {"entity_name": "CRISPR", "entity_type": "gene", "shards": ["00", "07"]},
                        {"entity_name": "LamB", "entity_type": "protein", "shards": ["02"]},
                        {"entity_name": "UnmappedTerm", "entity_type": "concept", "shards": ["00"]},
                    ],
                    "metadata": {
                        "shards_total": 8,
                        "shards_ok": 7,
                        "shard_results": [
                            {
                                "shard": f"{i:02d}",
                                "ok": i != 3,
                                "elapsed_seconds": 0.5,
                                "error": "timeout" if i == 3 else None,
                            }
                            for i in range(8)
                        ],
                    },
                },
            )
        return httpx.Response(404)

    settings = Settings(
        rag_gateway_url="http://gateway.local:9660",
        rag_gateway_api_key=SecretStr("secret-key"),
        read_token=SecretStr("read-secret"),
    )
    gateway = RagGatewayClient(settings, transport=httpx.MockTransport(handler))
    store = _LinkingStore()
    app = create_app(
        settings,
        graph_store=cast(Any, store),
        rag_gateway=gateway,
    )
    with TestClient(app) as client:
        # Read token is enforced on POST /api/rag/query too.
        unauth = client.post("/api/rag/query", json={"query": "CRISPR phage immunity"})
        assert unauth.status_code == 401

        auth_headers = {"Authorization": "Bearer read-secret"}
        health = client.get("/api/rag/health", headers=auth_headers)
        assert health.status_code == 200
        assert health.json()["status"] == "healthy"
        assert health.json()["shards_ok"] == 8

        result = client.post(
            "/api/rag/query",
            headers=auth_headers,
            json={
                "query": "What mediates phage resistance in bacteria?",
                "mode": "mix",
                "top_k": 3,
            },
        )
        assert result.status_code == 200
        body = result.json()
        assert captured_headers.get("x-api-key") == "secret-key"
        assert body["answer"] == "CRISPR-Cas mediates phage immunity [1]."
        assert body["shards_total"] == 8
        assert body["shards_ok"] == 7
        assert body["partial"] is True
        assert len(body["shards"]) == 8
        assert len(body["references"]) == 2
        # Linked KG entities come from LightRAG /query/data via exact lookup, never sentence search.
        assert store.search_calls == []
        assert store.lookup_calls == [["CRISPR", "LamB", "UnmappedTerm"]]
        assert [entity["name"] for entity in body["related_entities"]] == ["CRISPR", "LamB"]


def test_rag_gateway_stream_enriches_meta_with_linked_entities() -> None:
    sse_body = (
        'event: status\ndata: {"stage": "querying_shards"}\n\n'
        'event: meta\ndata: {"references": '
        '[{"reference_id": "1", "file_path": "paper_a.md", "shard": "00"}], '
        '"entities": [{"entity_name": "CRISPR"}], '
        '"metadata": {"shards_total": 2, "shards_ok": 2, "single_pass_keywords": true, '
        '"shard_results": [{"shard": "00", "ok": true, "elapsed_seconds": 0.4}, '
        '{"shard": "02", "ok": true, "elapsed_seconds": 0.5}]}}\n\n'
        'event: chunk\ndata: {"delta": "CRISPR-Cas "}\n\n'
        'event: chunk\ndata: {"delta": "blocks phage infection."}\n\n'
        'event: done\ndata: {"elapsed_seconds": 1.2, "cached": false}\n\n'
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/query/stream":
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                content=sse_body.encode("utf-8"),
            )
        return httpx.Response(404)

    settings = Settings(rag_gateway_url="http://gateway.local:9660")
    gateway = RagGatewayClient(settings, transport=httpx.MockTransport(handler))
    store = _LinkingStore()
    app = create_app(settings, graph_store=cast(Any, store), rag_gateway=gateway)
    with TestClient(app) as client:
        resp = client.post(
            "/api/rag/query/stream",
            json={"query": "How does CRISPR block phage?", "mode": "mix"},
        )
        assert resp.status_code == 200
        text = resp.text
        assert "event: meta" in text
        assert '"related_entities":' in text
        assert '"name": "CRISPR"' in text
        assert '"single_pass_keywords": true' in text
        assert "blocks phage infection." in text
        assert store.search_calls == []
