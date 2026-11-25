"""Async client bridging FastAPI to the 8-shard LightRAG query gateway."""

from __future__ import annotations

import json
import time
from collections.abc import AsyncIterator
from typing import Any, Literal

import httpx

from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.models import (
    RagGatewayHealth,
    RagQueryRequest,
    RagQueryResponse,
    RagReference,
    RagShardStatus,
)


class RagGatewayUnavailable(RuntimeError):
    """Raised when the upstream 8-shard RAG gateway cannot satisfy a query."""

    def __init__(self, detail: str, *, status_code: int = 503) -> None:
        super().__init__(detail)
        self.detail = detail
        self.status_code = status_code


class RagGatewayClient:
    """Bounded async proxy to LightRAG's multi-shard fan-out query gateway."""

    def __init__(
        self,
        settings: Settings,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = settings.rag_gateway_url.strip().rstrip("/")
        self._api_key = settings.rag_gateway_api_key.get_secret_value().strip()
        self._timeout = float(settings.rag_gateway_timeout_seconds)
        self._health_timeout = float(settings.rag_gateway_health_timeout_seconds)
        self._transport = transport

    @property
    def configured(self) -> bool:
        return bool(self._base_url)

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self._api_key:
            headers["X-API-Key"] = self._api_key
        return headers

    async def health(self) -> RagGatewayHealth:
        if not self.configured:
            return RagGatewayHealth(
                configured=False,
                status="unconfigured",
                detail="LGP_RAG_GATEWAY_URL is not configured",
            )
        timeout = httpx.Timeout(self._health_timeout)
        try:
            async with httpx.AsyncClient(
                timeout=timeout, transport=self._transport
            ) as client:
                response = await client.get(
                    f"{self._base_url}/health", headers=self._headers()
                )
        except httpx.TimeoutException:
            return RagGatewayHealth(
                configured=True,
                status="unhealthy",
                detail="RAG gateway health check timed out",
            )
        except httpx.HTTPError as error:
            return RagGatewayHealth(
                configured=True,
                status="unhealthy",
                detail=f"RAG gateway unreachable: {error}",
            )

        if response.status_code != 200:
            return RagGatewayHealth(
                configured=True,
                status="unhealthy",
                detail=f"RAG gateway returned HTTP {response.status_code}",
            )
        payload = response.json()
        shards = _parse_shards(payload.get("shards"))
        shards_total = int(payload.get("shards_total", len(shards)))
        shards_ok = int(payload.get("shards_ok", sum(1 for s in shards if s.ok)))
        status: Literal["healthy", "degraded", "unhealthy"]
        if shards_total > 0 and shards_ok == shards_total:
            status = "healthy"
        elif shards_ok > 0:
            status = "degraded"
        else:
            status = "unhealthy"
        return RagGatewayHealth(
            configured=True,
            status=status,
            shards_total=shards_total,
            shards_ok=shards_ok,
            shards=shards,
        )

    async def query(self, request: RagQueryRequest) -> RagQueryResponse:
        response, _ = await self.query_with_entities(request)
        return response

    async def query_with_entities(
        self, request: RagQueryRequest
    ) -> tuple[RagQueryResponse, list[str]]:
        if not self.configured:
            raise RagGatewayUnavailable(
                "8-shard RAG gateway is not configured (set LGP_RAG_GATEWAY_URL)",
                status_code=503,
            )
        started = time.perf_counter()
        body: dict[str, Any] = {
            "query": request.query,
            "mode": request.mode,
            "top_k": request.top_k,
            "max_chunks": request.max_chunks,
            "max_references": request.max_references,
            "include_references": True,
        }
        timeout = httpx.Timeout(self._timeout)
        try:
            async with httpx.AsyncClient(
                timeout=timeout, transport=self._transport
            ) as client:
                response = await client.post(
                    f"{self._base_url}/query",
                    headers={**self._headers(), "Content-Type": "application/json"},
                    json=body,
                )
        except httpx.TimeoutException as error:
            raise RagGatewayUnavailable(
                "8-shard RAG query timed out", status_code=504
            ) from error
        except httpx.HTTPError as error:
            raise RagGatewayUnavailable(
                f"8-shard RAG gateway unreachable: {error}", status_code=502
            ) from error

        elapsed = round(time.perf_counter() - started, 3)
        if response.status_code in {401, 403}:
            raise RagGatewayUnavailable(
                "RAG gateway rejected API key", status_code=502
            )
        if response.status_code >= 400:
            detail = _extract_error_detail(response)
            raise RagGatewayUnavailable(
                f"RAG gateway query failed (HTTP {response.status_code}): {detail}",
                status_code=502,
            )

        payload = response.json()
        metadata = payload.get("metadata") if isinstance(payload, dict) else {}
        if not isinstance(metadata, dict):
            metadata = {}
        shards = _parse_shards(
            metadata.get("shards") or metadata.get("shard_results")
        )
        shards_total = int(metadata.get("shards_total", len(shards)))
        shards_ok = int(metadata.get("shards_ok", sum(1 for s in shards if s.ok)))
        references = _parse_references(payload.get("references"))
        entity_names = _parse_entity_names(payload.get("entities"))
        answer = str(payload.get("response") or "")
        partial = shards_total > 0 and shards_ok < shards_total
        return (
            RagQueryResponse(
                query=request.query,
                mode=request.mode,
                answer=answer,
                references=references,
                shards_total=shards_total,
                shards_ok=shards_ok,
                partial=partial,
                elapsed_seconds=elapsed,
                shards=shards,
            ),
            entity_names,
        )

    async def stream_events(
        self, request: RagQueryRequest
    ) -> AsyncIterator[tuple[str, dict[str, Any]]]:
        """Stream structured (event_name, payload_dict) tuples from gateway POST /query/stream."""
        if not self.configured:
            raise RagGatewayUnavailable(
                "Multi-shard RAG gateway is not configured (set LGP_RAG_GATEWAY_URL)",
                status_code=503,
            )
        body: dict[str, Any] = {
            "query": request.query,
            "mode": request.mode,
            "top_k": request.top_k,
            "max_chunks": request.max_chunks,
            "max_references": request.max_references,
            "include_references": True,
        }
        timeout = httpx.Timeout(self._timeout)
        try:
            async with (
                httpx.AsyncClient(timeout=timeout, transport=self._transport) as client,
                client.stream(
                    "POST",
                    f"{self._base_url}/query/stream",
                    headers={
                        **self._headers(),
                        "Accept": "text/event-stream",
                        "Content-Type": "application/json",
                    },
                    json=body,
                ) as response,
            ):
                if response.status_code in {401, 403}:
                    raise RagGatewayUnavailable(
                        "RAG gateway rejected API key", status_code=502
                    )
                if response.status_code >= 400:
                    await response.aread()
                    detail = _extract_error_detail(response)
                    raise RagGatewayUnavailable(
                        f"RAG gateway stream failed (HTTP {response.status_code}): {detail}",
                        status_code=502,
                    )
                event_name = "message"
                data_lines: list[str] = []
                async for line in response.aiter_lines():
                    if line == "":
                        if data_lines:
                            raw_data = "\n".join(data_lines)
                            try:
                                parsed = json.loads(raw_data)
                                if isinstance(parsed, dict):
                                    yield event_name, parsed
                            except json.JSONDecodeError:
                                pass
                            data_lines = []
                            event_name = "message"
                        continue
                    if line.startswith("event:"):
                        event_name = line[6:].strip() or "message"
                    elif line.startswith("data:"):
                        data_lines.append(line[5:].lstrip())
                if data_lines:
                    try:
                        parsed = json.loads("\n".join(data_lines))
                        if isinstance(parsed, dict):
                            yield event_name, parsed
                    except json.JSONDecodeError:
                        pass
        except httpx.TimeoutException as error:
            raise RagGatewayUnavailable(
                "Multi-shard RAG stream timed out", status_code=504
            ) from error
        except httpx.HTTPError as error:
            raise RagGatewayUnavailable(
                f"Multi-shard RAG gateway unreachable: {error}", status_code=502
            ) from error


def _parse_shards(raw: Any) -> list[RagShardStatus]:
    if not isinstance(raw, list):
        return []
    result: list[RagShardStatus] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        shard = str(item.get("shard") or "")
        if not shard:
            continue
        elapsed_raw = item.get("elapsed_seconds")
        status_raw = item.get("status_code")
        result.append(
            RagShardStatus(
                shard=shard,
                ok=bool(item.get("ok")),
                elapsed_seconds=float(elapsed_raw) if elapsed_raw is not None else None,
                status_code=int(status_raw) if status_raw is not None else None,
                error=str(item["error"]) if item.get("error") else None,
            )
        )
    return result


def _parse_references(raw: Any) -> list[RagReference]:
    if not isinstance(raw, list):
        return []
    result: list[RagReference] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        ref_id = str(item.get("reference_id") or "")
        file_path = str(item.get("file_path") or "")
        if not ref_id and not file_path:
            continue
        shard = str(item["shard"]) if item.get("shard") is not None else None
        result.append(
            RagReference(
                reference_id=ref_id,
                file_path=file_path,
                shard=shard,
            )
        )
    return result


def _parse_entity_names(raw: Any) -> list[str]:
    if not isinstance(raw, list):
        return []
    names: list[str] = []
    seen: set[str] = set()
    for item in raw:
        if isinstance(item, str):
            candidate = item.strip()
        elif isinstance(item, dict):
            candidate = str(
                item.get("entity_name")
                or item.get("name")
                or item.get("source_id")
                or ""
            ).strip()
        else:
            continue
        if not candidate:
            continue
        key = candidate.casefold()
        if key in seen:
            continue
        seen.add(key)
        names.append(candidate)
    return names


def _extract_error_detail(response: httpx.Response) -> str:
    try:
        data = response.json()
        if isinstance(data, dict) and "detail" in data:
            return str(data["detail"])[:300]
    except Exception:
        pass
    return (response.text or "")[:300]
