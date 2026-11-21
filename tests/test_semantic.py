from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from lightrag_graph_platform.semantic import (
    EmbeddingClient,
    EmbeddingConfig,
    reciprocal_rank_fusion,
)


def test_embedding_client_normalizes_openai_compatible_response() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://example.test/v1/embeddings"
        assert request.headers["authorization"] == "Bearer secret"
        assert json.loads(request.content)["input"] == "antibiotic resistance"
        return httpx.Response(200, json={"data": [{"embedding": [3.0, 4.0]}]})

    client = EmbeddingClient(
        EmbeddingConfig(
            endpoint="https://example.test/v1",
            model="text-embedding-v4",
            dimension=2,
            api_key="secret",
        ),
        transport=httpx.MockTransport(handler),
    )

    assert asyncio.run(client.embed_query("antibiotic resistance")) == (0.6, 0.8)


def test_embedding_client_rejects_wrong_dimension() -> None:
    async def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"data": [{"embedding": [1.0]}]})

    client = EmbeddingClient(
        EmbeddingConfig(
            endpoint="https://example.test/v1",
            model="text-embedding-v4",
            dimension=2,
        ),
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(ValueError, match="dimension mismatch"):
        asyncio.run(client.embed_query("query"))


def test_rrf_deduplicates_each_input_ranking() -> None:
    scores = reciprocal_rank_fusion(
        [
            ["a", "b", "a"],
            ["b", "c"],
        ],
        rank_constant=10,
    )

    assert scores["a"] == pytest.approx(1 / 11)
    assert scores["b"] == pytest.approx(1 / 12 + 1 / 11)
    assert scores["c"] == pytest.approx(1 / 12)
