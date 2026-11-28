#!/usr/bin/env python3
"""Fan-out query gateway for sharded LightRAG services."""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
from collections import OrderedDict
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import StreamingResponse
from openai import AsyncOpenAI
from pydantic import BaseModel, Field


REPO_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(REPO_ROOT / ".env")


def env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return int(raw)


def env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return float(raw)


def build_shard_entries() -> list[tuple[str, str]]:
    """Return ordered (shard_id, base_url) pairs from env config.

    Supports either:
      - GATEWAY_SHARD_URLS="00=http://127.0.0.1:9650,02=http://127.0.0.1:9652"
      - GATEWAY_SHARD_URLS="http://127.0.0.1:9650,http://127.0.0.1:9652" (infers shard ID from port - port_base)
    """
    port_base = env_int("GATEWAY_PORT_BASE", env_int("PORT_BASE", 9650))
    explicit = os.getenv("GATEWAY_SHARD_URLS", "").strip()
    if explicit:
        entries: list[tuple[str, str]] = []
        for index, raw_item in enumerate(explicit.split(",")):
            item = raw_item.strip()
            if not item:
                continue
            if "=" in item and not item.startswith("http"):
                shard_id, url = item.split("=", 1)
                entries.append((shard_id.strip(), url.strip().rstrip("/")))
                continue
            url = item.rstrip("/")
            shard_id = f"{index:02d}"
            try:
                port_part = url.rsplit(":", 1)[-1].split("/", 1)[0]
                inferred = int(port_part) - port_base
                if 0 <= inferred <= 99:
                    shard_id = f"{inferred:02d}"
            except ValueError:
                pass
            entries.append((shard_id, url))
        return entries

    host = os.getenv("GATEWAY_SHARD_HOST", "127.0.0.1")
    shards = env_int("GATEWAY_SHARDS", env_int("SHARDS", 8))
    return [(f"{index:02d}", f"http://{host}:{port_base + index}") for index in range(shards)]


SHARD_ENTRIES = build_shard_entries()
SHARD_URLS = [url for _, url in SHARD_ENTRIES]
LIGHTRAG_API_KEY = os.getenv("LIGHTRAG_API_KEY", "")
GATEWAY_API_KEY = os.getenv("GATEWAY_API_KEY", LIGHTRAG_API_KEY)
SHARD_TIMEOUT = env_float("GATEWAY_SHARD_TIMEOUT", 90.0)
FINAL_TIMEOUT = env_float("GATEWAY_FINAL_TIMEOUT", env_float("LLM_TIMEOUT", 300.0))
DEFAULT_PER_SHARD_TOP_K = env_int("GATEWAY_PER_SHARD_TOP_K", 3)
DEFAULT_MAX_CHUNKS = env_int("GATEWAY_MAX_CHUNKS", 16)
DEFAULT_MAX_REFERENCES = env_int("GATEWAY_MAX_REFERENCES", 30)
DEFAULT_MAX_CONTEXT_CHARS = env_int("GATEWAY_MAX_CONTEXT_CHARS", 24000)
DEFAULT_MODE = os.getenv("GATEWAY_QUERY_MODE", "mix")
MAX_CONCURRENT_QUERIES = env_int("GATEWAY_MAX_CONCURRENT_QUERIES", 8)
QUEUE_TIMEOUT = env_float("GATEWAY_QUEUE_TIMEOUT", 20.0)
CACHE_TTL_SECONDS = env_float("GATEWAY_CACHE_TTL_SECONDS", 300.0)
CACHE_MAX_SIZE = env_int("GATEWAY_CACHE_MAX_SIZE", 256)
KEYWORD_EXTRACT_ENABLED = os.getenv("GATEWAY_SINGLE_PASS_KEYWORDS", "true").lower() in {
    "1",
    "true",
    "yes",
}
KEYWORD_EXTRACT_TIMEOUT = env_float("GATEWAY_KEYWORD_TIMEOUT", 12.0)

_QUERY_SEMAPHORE = asyncio.Semaphore(max(1, MAX_CONCURRENT_QUERIES))


class _TTLCache:
    def __init__(self, max_size: int, ttl_seconds: float) -> None:
        self._max_size = max(1, max_size)
        self._ttl = max(0.0, ttl_seconds)
        self._store: OrderedDict[str, tuple[float, Any]] = OrderedDict()

    def get(self, key: str) -> Any | None:
        if self._ttl <= 0:
            return None
        entry = self._store.get(key)
        if entry is None:
            return None
        expires_at, value = entry
        if time.monotonic() >= expires_at:
            self._store.pop(key, None)
            return None
        self._store.move_to_end(key)
        return value

    def set(self, key: str, value: Any) -> None:
        if self._ttl <= 0:
            return
        self._store[key] = (time.monotonic() + self._ttl, value)
        self._store.move_to_end(key)
        while len(self._store) > self._max_size:
            self._store.popitem(last=False)


_RESPONSE_CACHE = _TTLCache(CACHE_MAX_SIZE, CACHE_TTL_SECONDS)
_KEYWORD_CACHE = _TTLCache(CACHE_MAX_SIZE * 2, max(CACHE_TTL_SECONDS, 600.0))


class GatewayQueryRequest(BaseModel):
    query: str = Field(min_length=3)
    mode: str = DEFAULT_MODE
    top_k: int = Field(default=DEFAULT_PER_SHARD_TOP_K, ge=1)
    chunk_top_k: int | None = Field(default=None, ge=1)
    include_references: bool = True
    include_chunk_content: bool = False
    max_chunks: int = Field(default=DEFAULT_MAX_CHUNKS, ge=1)
    max_references: int = Field(default=DEFAULT_MAX_REFERENCES, ge=1)
    max_context_chars: int = Field(default=DEFAULT_MAX_CONTEXT_CHARS, ge=1000)
    response_type: str | None = None
    user_prompt: str | None = None
    hl_keywords: list[str] = Field(default_factory=list)
    ll_keywords: list[str] = Field(default_factory=list)
    enable_rerank: bool | None = None


class ShardResult(BaseModel):
    shard: str
    url: str
    ok: bool
    elapsed_seconds: float
    status_code: int | None = None
    error: str | None = None
    payload: dict[str, Any] | None = None


@dataclass(frozen=True)
class ContextItem:
    shard: str
    reference_id: str
    file_path: str
    content: str
    source_type: str


app = FastAPI(title="LightRAG Shard Query Gateway", version="0.1.0")


def require_api_key(x_api_key: str | None) -> None:
    if GATEWAY_API_KEY and x_api_key != GATEWAY_API_KEY:
        raise HTTPException(status_code=403, detail="Invalid or missing X-API-Key")


async def fetch_health(client: httpx.AsyncClient, url: str, shard_id: str) -> dict[str, Any]:
    started = time.perf_counter()
    try:
        response = await client.get(f"{url}/health")
        elapsed = time.perf_counter() - started
        return {
            "shard": shard_id,
            "url": url,
            "ok": response.status_code == 200,
            "status_code": response.status_code,
            "elapsed_seconds": round(elapsed, 3),
        }
    except Exception as exc:
        elapsed = time.perf_counter() - started
        return {
            "shard": shard_id,
            "url": url,
            "ok": False,
            "error": str(exc),
            "elapsed_seconds": round(elapsed, 3),
        }


def shard_query_payload(request: GatewayQueryRequest) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "query": request.query,
        "mode": request.mode,
        "top_k": request.top_k,
        "include_references": True,
        "include_chunk_content": True,
    }
    if request.chunk_top_k is not None:
        payload["chunk_top_k"] = request.chunk_top_k
    if request.response_type:
        payload["response_type"] = request.response_type
    if request.user_prompt:
        payload["user_prompt"] = request.user_prompt
    if request.hl_keywords:
        payload["hl_keywords"] = request.hl_keywords
    if request.ll_keywords:
        payload["ll_keywords"] = request.ll_keywords
    if request.enable_rerank is not None:
        payload["enable_rerank"] = request.enable_rerank
    return payload


async def query_shard(
    client: httpx.AsyncClient,
    url: str,
    shard_id: str,
    request: GatewayQueryRequest,
) -> ShardResult:
    started = time.perf_counter()
    try:
        response = await client.post(
            f"{url}/query/data",
            headers={"X-API-Key": LIGHTRAG_API_KEY} if LIGHTRAG_API_KEY else None,
            json=shard_query_payload(request),
        )
        elapsed = time.perf_counter() - started
        if response.status_code >= 400:
            return ShardResult(
                shard=shard_id,
                url=url,
                ok=False,
                elapsed_seconds=round(elapsed, 3),
                status_code=response.status_code,
                error=response.text[:1000],
            )
        payload = response.json()
        return ShardResult(
            shard=shard_id,
            url=url,
            ok=payload.get("status") == "success",
            elapsed_seconds=round(elapsed, 3),
            status_code=response.status_code,
            payload=payload,
            error=None if payload.get("status") == "success" else payload.get("message"),
        )
    except Exception as exc:
        elapsed = time.perf_counter() - started
        return ShardResult(
            shard=shard_id,
            url=url,
            ok=False,
            elapsed_seconds=round(elapsed, 3),
            error=str(exc),
        )


async def query_all_shards(request: GatewayQueryRequest) -> list[ShardResult]:
    timeout = httpx.Timeout(SHARD_TIMEOUT)
    limits = httpx.Limits(max_connections=max(16, len(SHARD_ENTRIES) * 2))
    async with httpx.AsyncClient(timeout=timeout, limits=limits) as client:
        tasks = [
            query_shard(client, url, shard_id, request)
            for shard_id, url in SHARD_ENTRIES
        ]
        return await asyncio.gather(*tasks)


def list_from_payload(result: ShardResult, key: str) -> list[dict[str, Any]]:
    if not result.payload:
        return []
    data = result.payload.get("data") or {}
    values = data.get(key) or []
    return values if isinstance(values, list) else []


def merge_query_data(
    request: GatewayQueryRequest, results: list[ShardResult]
) -> dict[str, Any]:
    entities: list[dict[str, Any]] = []
    relationships: list[dict[str, Any]] = []
    chunks: list[dict[str, Any]] = []
    references: list[dict[str, Any]] = []
    context_items: list[ContextItem] = []
    seen_refs: set[tuple[str, str]] = set()
    seen_chunks: set[str] = set()

    for result in results:
        if not result.ok:
            continue
        for key, target in (
            ("entities", entities),
            ("relationships", relationships),
            ("chunks", chunks),
        ):
            for item in list_from_payload(result, key):
                copied = dict(item)
                copied["shard"] = result.shard
                target.append(copied)

        for ref in list_from_payload(result, "references"):
            copied_ref = dict(ref)
            copied_ref["shard"] = result.shard
            ref_key = (result.shard, str(copied_ref.get("file_path") or ""))
            if ref_key not in seen_refs:
                seen_refs.add(ref_key)
                references.append(copied_ref)
            contents = copied_ref.get("content")
            if isinstance(contents, list):
                for content in contents:
                    if isinstance(content, str) and content.strip():
                        context_items.append(
                            ContextItem(
                                shard=result.shard,
                                reference_id=str(copied_ref.get("reference_id") or ""),
                                file_path=str(copied_ref.get("file_path") or ""),
                                content=content.strip(),
                                source_type="reference",
                            )
                        )

        for chunk in list_from_payload(result, "chunks"):
            content = (
                chunk.get("content")
                or chunk.get("chunk_content")
                or chunk.get("text")
                or chunk.get("description")
            )
            if not isinstance(content, str) or not content.strip():
                continue
            chunk_id = str(chunk.get("id") or chunk.get("chunk_id") or content[:160])
            chunk_key = f"{result.shard}:{chunk_id}"
            if chunk_key in seen_chunks:
                continue
            seen_chunks.add(chunk_key)
            context_items.append(
                ContextItem(
                    shard=result.shard,
                    reference_id=str(chunk.get("reference_id") or chunk.get("id") or ""),
                    file_path=str(chunk.get("file_path") or ""),
                    content=content.strip(),
                    source_type="chunk",
                )
            )

    context_items = context_items[: request.max_chunks]
    references = references[: request.max_references]

    return {
        "status": "success" if any(result.ok for result in results) else "failure",
        "message": "Merged shard query data",
        "data": {
            "entities": entities,
            "relationships": relationships,
            "chunks": chunks[: request.max_chunks],
            "references": references if request.include_references else [],
            "context_items": [item.__dict__ for item in context_items],
        },
        "metadata": {
            "shards_total": len(results),
            "shards_ok": sum(1 for result in results if result.ok),
            "shards_failed": sum(1 for result in results if not result.ok),
            "shard_results": [result.model_dump(exclude={"payload"}) for result in results],
            "query_mode": request.mode,
            "per_shard_top_k": request.top_k,
        },
    }


def render_context(context_items: list[dict[str, Any]], max_chars: int) -> str:
    blocks: list[str] = []
    used = 0
    for index, item in enumerate(context_items, start=1):
        header = (
            f"[{index}] shard={item.get('shard')} "
            f"file={item.get('file_path') or 'unknown'} "
            f"ref={item.get('reference_id') or 'unknown'}"
        )
        content = str(item.get("content") or "").strip()
        block = f"{header}\n{content}\n"
        if used + len(block) > max_chars:
            remaining = max_chars - used
            if remaining > 500:
                blocks.append(block[:remaining])
            break
        blocks.append(block)
        used += len(block)
    return "\n".join(blocks)


def _openai_llm_config() -> tuple[str, str | None, str]:
    binding = os.getenv("LLM_BINDING", "openai")
    if binding not in {"openai", "azure_openai"}:
        raise HTTPException(
            status_code=500,
            detail=f"Gateway LLM only supports openai-compatible LLM_BINDING, got {binding}",
        )
    api_key = os.getenv("LLM_BINDING_API_KEY") or os.getenv("OPENAI_API_KEY")
    if not api_key:
        raise HTTPException(status_code=500, detail="Missing LLM_BINDING_API_KEY")
    base_url = os.getenv("LLM_BINDING_HOST") or None
    model = os.getenv("LLM_MODEL") or os.getenv("OPENAI_MODEL") or "gpt-4o-mini"
    return api_key, base_url, model


async def extract_query_keywords(
    request: GatewayQueryRequest,
) -> tuple[list[str], list[str], bool]:
    """Extract high/low-level keywords once at the gateway to avoid N duplicate shard LLM calls."""
    if request.hl_keywords or request.ll_keywords:
        return list(request.hl_keywords), list(request.ll_keywords), False
    if not KEYWORD_EXTRACT_ENABLED or request.mode == "naive" or len(SHARD_ENTRIES) <= 1:
        return [], [], False

    cache_key = request.query.strip().lower()
    cached = _KEYWORD_CACHE.get(cache_key)
    if cached is not None:
        return list(cached[0]), list(cached[1]), True

    try:
        api_key, base_url, model = _openai_llm_config()
    except HTTPException:
        return [], [], False

    prompt = (
        "Extract search keywords from the biomedical research query as compact JSON with keys "
        '"high_level_keywords" (2-4 broad themes/concepts) and "low_level_keywords" '
        "(3-6 specific entities, genes, organisms, mechanisms). Return JSON only.\n\n"
        f"Query: {request.query}"
    )
    client = AsyncOpenAI(api_key=api_key, base_url=base_url, timeout=KEYWORD_EXTRACT_TIMEOUT)
    try:
        resp = await client.chat.completions.create(
            model=model,
            messages=[{"role": "user", "content": prompt}],
            temperature=0.0,
            max_tokens=180,
        )
        raw = (resp.choices[0].message.content or "").strip()
        match = re.search(r"\{.*\}", raw, re.S)
        if not match:
            return [], [], False
        data = json.loads(match.group(0))
        hl = [str(x).strip() for x in (data.get("high_level_keywords") or []) if str(x).strip()][:5]
        ll = [str(x).strip() for x in (data.get("low_level_keywords") or []) if str(x).strip()][:8]
        if hl or ll:
            _KEYWORD_CACHE.set(cache_key, (hl, ll))
            return hl, ll, True
    except Exception:
        pass
    finally:
        await client.close()
    return [], [], False


def _build_synthesis_messages(
    request: GatewayQueryRequest, merged: dict[str, Any]
) -> list[dict[str, str]] | None:
    context = render_context(
        merged["data"].get("context_items") or [], request.max_context_chars
    )
    if not context.strip():
        return None
    system_prompt = (
        "You are a RAG answer synthesizer. Answer using only the provided shard "
        "evidence. Be concise but complete. Format cleanly with Markdown headings or "
        "bullet points where helpful. Cite sources with bracket numbers from the context, "
        "and do not invent citations."
    )
    if request.user_prompt:
        system_prompt += f"\nAdditional user instruction: {request.user_prompt}"
    user_prompt = (
        f"Question:\n{request.query}\n\n"
        f"Evidence from sharded LightRAG stores:\n{context}\n\n"
        "Write the final answer."
    )
    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_prompt},
    ]


async def generate_final_answer(
    request: GatewayQueryRequest, merged: dict[str, Any]
) -> str:
    messages = _build_synthesis_messages(request, merged)
    if messages is None:
        return "No relevant evidence was retrieved from the available shards."
    api_key, base_url, model = _openai_llm_config()
    client = AsyncOpenAI(api_key=api_key, base_url=base_url, timeout=FINAL_TIMEOUT)
    try:
        response = await client.chat.completions.create(
            model=model,
            messages=messages,
            temperature=env_float("GATEWAY_LLM_TEMPERATURE", 0.2),
            max_tokens=env_int("GATEWAY_LLM_MAX_TOKENS", 1500),
        )
        return response.choices[0].message.content or ""
    finally:
        await client.close()


async def stream_final_answer(
    request: GatewayQueryRequest, merged: dict[str, Any]
) -> AsyncIterator[str]:
    messages = _build_synthesis_messages(request, merged)
    if messages is None:
        yield "No relevant evidence was retrieved from the available shards."
        return
    api_key, base_url, model = _openai_llm_config()
    client = AsyncOpenAI(api_key=api_key, base_url=base_url, timeout=FINAL_TIMEOUT)
    try:
        stream = await client.chat.completions.create(
            model=model,
            messages=messages,
            temperature=env_float("GATEWAY_LLM_TEMPERATURE", 0.2),
            max_tokens=env_int("GATEWAY_LLM_MAX_TOKENS", 1500),
            stream=True,
        )
        async for chunk in stream:
            if not chunk.choices:
                continue
            delta = chunk.choices[0].delta.content
            if delta:
                yield delta
    finally:
        await client.close()


def _query_cache_key(request: GatewayQueryRequest) -> str:
    shard_sig = ",".join(sid for sid, _ in SHARD_ENTRIES)
    return json.dumps(
        [
            request.query.strip().lower(),
            request.mode,
            request.top_k,
            request.max_chunks,
            request.max_references,
            request.max_context_chars,
            request.user_prompt or "",
            shard_sig,
        ],
        ensure_ascii=False,
    )


async def _acquire_query_slot() -> None:
    try:
        await asyncio.wait_for(_QUERY_SEMAPHORE.acquire(), timeout=QUEUE_TIMEOUT)
    except TimeoutError as exc:
        raise HTTPException(
            status_code=429,
            detail=f"RAG gateway busy ({MAX_CONCURRENT_QUERIES} concurrent queries active); retry shortly.",
        ) from exc


def _sse_event(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"


@app.get("/health")
async def health() -> dict[str, Any]:
    timeout = httpx.Timeout(10.0)
    async with httpx.AsyncClient(timeout=timeout) as client:
        rows = await asyncio.gather(
            *[fetch_health(client, url, shard_id) for shard_id, url in SHARD_ENTRIES]
        )
    return {
        "status": "healthy" if any(row["ok"] for row in rows) else "unhealthy",
        "shards_total": len(rows),
        "shards_ok": sum(1 for row in rows if row["ok"]),
        "shards": rows,
    }


@app.post("/query/data")
async def query_data(
    request: GatewayQueryRequest, x_api_key: str | None = Header(default=None)
) -> dict[str, Any]:
    require_api_key(x_api_key)
    results = await query_all_shards(request)
    merged = merge_query_data(request, results)
    if merged["status"] != "success":
        raise HTTPException(status_code=502, detail=merged)
    return merged


def summarize_entities(
    raw_entities: list[dict[str, Any]], limit: int = 24
) -> list[dict[str, Any]]:
    """Deduplicate entities already retrieved by LightRAG /query/data across shards."""
    ordered_keys: list[str] = []
    by_key: dict[str, dict[str, Any]] = {}
    counts: dict[str, int] = {}
    for item in raw_entities:
        if not isinstance(item, dict):
            continue
        name = str(
            item.get("entity_name")
            or item.get("name")
            or item.get("source_id")
            or ""
        ).strip()
        if not name:
            continue
        key = name.casefold()
        shard = str(item.get("shard") or "").strip()
        if key not in by_key:
            ordered_keys.append(key)
            counts[key] = 1
            by_key[key] = {
                "entity_name": name,
                "entity_type": str(item.get("entity_type") or ""),
                "description": str(item.get("description") or "")[:240],
                "shards": [shard] if shard else [],
            }
        else:
            counts[key] += 1
            if shard and shard not in by_key[key]["shards"]:
                by_key[key]["shards"].append(shard)
    ranked = sorted(
        ordered_keys,
        key=lambda k: (-counts[k], ordered_keys.index(k)),
    )
    return [by_key[k] for k in ranked[:limit]]


@app.post("/query")
async def query(
    request: GatewayQueryRequest, x_api_key: str | None = Header(default=None)
) -> dict[str, Any]:
    require_api_key(x_api_key)
    cache_key = _query_cache_key(request)
    cached = _RESPONSE_CACHE.get(cache_key)
    if cached is not None:
        return {**cached, "metadata": {**cached["metadata"], "cached": True}}

    await _acquire_query_slot()
    try:
        hl, ll, extracted = await extract_query_keywords(request)
        effective_req = (
            request.model_copy(update={"hl_keywords": hl, "ll_keywords": ll})
            if extracted
            else request
        )
        results = await query_all_shards(effective_req)
        merged = merge_query_data(effective_req, results)
        if merged["status"] != "success":
            raise HTTPException(status_code=502, detail=merged)
        merged["metadata"]["single_pass_keywords"] = extracted
        merged["metadata"]["cached"] = False
        answer = await generate_final_answer(effective_req, merged)
        payload = {
            "response": answer,
            "references": merged["data"].get("references", []),
            "entities": summarize_entities(merged["data"].get("entities", [])),
            "metadata": merged["metadata"],
        }
        _RESPONSE_CACHE.set(cache_key, payload)
        return payload
    finally:
        _QUERY_SEMAPHORE.release()


@app.post("/query/stream")
async def query_stream(
    request: GatewayQueryRequest, x_api_key: str | None = Header(default=None)
) -> StreamingResponse:
    require_api_key(x_api_key)
    cache_key = _query_cache_key(request)
    cached = _RESPONSE_CACHE.get(cache_key)

    async def event_generator() -> AsyncIterator[str]:
        started = time.perf_counter()
        if cached is not None:
            meta = {
                "references": cached["references"],
                "entities": cached["entities"],
                "metadata": {**cached["metadata"], "cached": True},
            }
            yield _sse_event("meta", meta)
            yield _sse_event("chunk", {"delta": cached["response"]})
            yield _sse_event(
                "done",
                {"elapsed_seconds": round(time.perf_counter() - started, 3), "cached": True},
            )
            return

        try:
            await _acquire_query_slot()
        except HTTPException as exc:
            yield _sse_event("error", {"detail": exc.detail, "status_code": exc.status_code})
            return

        try:
            yield _sse_event("status", {"stage": "extracting_keywords"})
            hl, ll, extracted = await extract_query_keywords(request)
            effective_req = (
                request.model_copy(update={"hl_keywords": hl, "ll_keywords": ll})
                if extracted
                else request
            )
            yield _sse_event(
                "status",
                {
                    "stage": "querying_shards",
                    "shards_total": len(SHARD_ENTRIES),
                    "single_pass_keywords": extracted,
                },
            )
            results = await query_all_shards(effective_req)
            merged = merge_query_data(effective_req, results)
            if merged["status"] != "success":
                yield _sse_event(
                    "error",
                    {"detail": "All shards failed to respond", "status_code": 502},
                )
                return

            merged["metadata"]["single_pass_keywords"] = extracted
            merged["metadata"]["cached"] = False
            entities = summarize_entities(merged["data"].get("entities", []))
            references = merged["data"].get("references", [])
            yield _sse_event(
                "meta",
                {
                    "references": references,
                    "entities": entities,
                    "metadata": merged["metadata"],
                },
            )

            parts: list[str] = []
            async for delta in stream_final_answer(effective_req, merged):
                parts.append(delta)
                yield _sse_event("chunk", {"delta": delta})

            full_answer = "".join(parts)
            _RESPONSE_CACHE.set(
                cache_key,
                {
                    "response": full_answer,
                    "references": references,
                    "entities": entities,
                    "metadata": merged["metadata"],
                },
            )
            yield _sse_event(
                "done",
                {"elapsed_seconds": round(time.perf_counter() - started, 3), "cached": False},
            )
        except Exception as exc:
            yield _sse_event("error", {"detail": str(exc)[:300], "status_code": 502})
        finally:
            _QUERY_SEMAPHORE.release()

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


if __name__ == "__main__":
    uvicorn.run(
        app,
        host=os.getenv("GATEWAY_HOST", "0.0.0.0"),
        port=env_int("GATEWAY_PORT", 9660),
        reload=False,
    )
