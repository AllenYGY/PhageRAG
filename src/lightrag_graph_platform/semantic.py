"""OpenAI-compatible query embeddings and reciprocal-rank fusion helpers."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

import httpx


@dataclass(frozen=True)
class EmbeddingConfig:
    endpoint: str
    model: str
    dimension: int = 1024
    api_key: str = ""
    send_dimension: bool = False
    timeout_seconds: float = 12.0

    @property
    def enabled(self) -> bool:
        return bool(self.endpoint.strip() and self.model.strip() and self.dimension > 0)


class EmbeddingClient:
    def __init__(
        self,
        config: EmbeddingConfig,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = transport

    async def embed_query(self, query: str) -> tuple[float, ...]:
        if not self.config.enabled:
            raise RuntimeError("semantic search is not configured")
        payload: dict[str, Any] = {
            "model": self.config.model,
            "input": query,
        }
        if self.config.send_dimension:
            payload["dimensions"] = self.config.dimension
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        if self.config.api_key:
            headers["Authorization"] = f"Bearer {self.config.api_key}"
        async with httpx.AsyncClient(
            timeout=self.config.timeout_seconds,
            transport=self._transport,
        ) as client:
            response = await client.post(
                _embedding_endpoint(self.config.endpoint),
                json=payload,
                headers=headers,
            )
            response.raise_for_status()
            body = response.json()
        try:
            embedding = body["data"][0]["embedding"]
        except (KeyError, IndexError, TypeError) as error:
            raise ValueError("embedding response does not contain data[0].embedding") from error
        if not isinstance(embedding, list):
            raise ValueError("embedding response is not a numeric array")
        values = tuple(float(value) for value in embedding)
        if len(values) != self.config.dimension:
            raise ValueError(
                "embedding response dimension mismatch: "
                f"actual={len(values)}, expected={self.config.dimension}"
            )
        if not all(math.isfinite(value) for value in values):
            raise ValueError("embedding response contains a non-finite value")
        norm = math.sqrt(sum(value * value for value in values))
        if norm <= 0:
            raise ValueError("embedding response has zero norm")
        return tuple(value / norm for value in values)


def reciprocal_rank_fusion(
    ranked_lists: list[list[str]],
    *,
    rank_constant: int = 60,
    weights: list[float] | None = None,
) -> dict[str, float]:
    """Fuse candidate ID rankings without mixing provider-specific raw scores."""
    if rank_constant < 1:
        raise ValueError("rank_constant must be positive")
    if weights is not None and len(weights) != len(ranked_lists):
        raise ValueError("RRF weights must match the ranked-list count")
    if weights is not None and any(weight < 0 for weight in weights):
        raise ValueError("RRF weights cannot be negative")
    scores: dict[str, float] = {}
    for list_index, ranked in enumerate(ranked_lists):
        weight = weights[list_index] if weights is not None else 1.0
        seen: set[str] = set()
        for rank, candidate_id in enumerate(ranked, start=1):
            if candidate_id in seen:
                continue
            seen.add(candidate_id)
            scores[candidate_id] = scores.get(candidate_id, 0.0) + (
                weight / (rank_constant + rank)
            )
    return scores


def _embedding_endpoint(endpoint: str) -> str:
    normalized = endpoint.rstrip("/")
    if normalized.endswith("/embeddings"):
        return normalized
    return normalized + "/embeddings"
