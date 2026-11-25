"""FastAPI transport for bounded graph exploration and cited evidence."""

from __future__ import annotations

import asyncio
import hmac
import logging
import re
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Annotated, Any, cast

from anyio import to_thread
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import (
    FileResponse,
    HTMLResponse,
    JSONResponse,
    PlainTextResponse,
    Response,
    StreamingResponse,
)
from fastapi.staticfiles import StaticFiles

from lightrag_graph_platform.alias_state import AliasProjectionState
from lightrag_graph_platform.community_reports import (
    CommunityReportError,
    CommunityReportPage,
    CommunityReportReader,
    community_report_page,
)
from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.graph_store import GraphReadUnavailable, GraphStore
from lightrag_graph_platform.hierarchy_browser import (
    HierarchyBrowser,
    HierarchyNotFound,
    HierarchyPage,
    HierarchyUnavailable,
    InvalidHierarchyCursor,
)
from lightrag_graph_platform.hierarchy_published import published_snapshot_identities
from lightrag_graph_platform.io import read_json
from lightrag_graph_platform.ledger import Ledger, LedgerLockBusyError
from lightrag_graph_platform.models import (
    AliasCreate,
    AliasRecord,
    AuditEntity,
    AuditEntityPage,
    ComponentCursorPage,
    ComponentPage,
    DocumentChunk,
    DocumentDetail,
    EntityDetail,
    EntityPage,
    EvidencePage,
    GraphCounts,
    GraphHealth,
    GraphSubset,
    LiveResponse,
    NeighborGroupPage,
    NeighborPage,
    OverviewResponse,
    PathResponse,
    QualityReviewRequest,
    QualitySummary,
    QuerySubgraphResponse,
    RagGatewayHealth,
    RagQueryRequest,
    RagQueryResponse,
    ReadinessResponse,
    ReadUnavailableResponse,
    SearchPage,
    TopologyOverview,
)
from lightrag_graph_platform.observability import FixedWindowRateLimiter, MetricsRegistry
from lightrag_graph_platform.query_subgraph import QuerySubgraphError, build_query_subgraph
from lightrag_graph_platform.rag_gateway import RagGatewayClient, RagGatewayUnavailable

ANALYSIS_VERSION_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
_LOGGER = logging.getLogger(__name__)


class EvidenceVersionMismatch(Exception):
    def __init__(self, current_graph_version: str) -> None:
        super().__init__("evidence graph version does not match the expected version")
        self.current_graph_version = current_graph_version


def create_app(
    settings: Settings | None = None,
    graph_store: GraphStore | None = None,
    rag_gateway: RagGatewayClient | None = None,
) -> FastAPI:
    runtime = settings or Settings()
    owned_store = graph_store is None
    store = graph_store or GraphStore(runtime)
    gateway = rag_gateway or RagGatewayClient(runtime)
    hierarchy = (
        HierarchyBrowser(runtime.hierarchy_bundle, runtime.dataset_id, runtime.local_edge_limit)
        if runtime.hierarchy_bundle is not None
        else None
    )
    report_hierarchy = (
        runtime.community_reports_hierarchy_dir
        or runtime.hierarchy_bundle
    )
    reports = (
        CommunityReportReader(
            runtime.community_reports_path,
            runtime.community_reports_frozen_dir,
            report_hierarchy,
        )
        if (
            runtime.community_reports_path is not None
            and runtime.community_reports_frozen_dir is not None
            and report_hierarchy is not None
        )
        else None
    )

    async def preload_hierarchy() -> str:
        if hierarchy is None:
            raise RuntimeError("hierarchy browser is not configured")
        deadline = time.monotonic() + 60.0
        while True:
            readiness = await store.readiness()
            if (
                readiness.ready
                and not readiness.sync_in_progress
                and readiness.graph_version
                not in {"", "unpublished", "unavailable"}
            ):
                graph_version = readiness.graph_version
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    readiness.detail or "published graph is unavailable for hierarchy preload"
                )
            await asyncio.sleep(1.0)
        expected_snapshots = None
        if runtime.ledger_path.is_file():
            expected_snapshots = await to_thread.run_sync(
                published_snapshot_identities,
                runtime.ledger_path,
                runtime.dataset_id,
                graph_version,
            )
        return await to_thread.run_sync(
            hierarchy.preload,
            graph_version,
            expected_snapshots,
        )

    async def initialize_hierarchy() -> None:
        try:
            hierarchy_version = await preload_hierarchy()
        except HierarchyNotFound as error:
            app.state.hierarchy_state = "missing"
            app.state.hierarchy_error = str(error)
        except Exception as error:
            app.state.hierarchy_state = "error"
            app.state.hierarchy_error = f"{type(error).__name__}: {error}"
            _LOGGER.warning("hierarchy preload failed: %s", app.state.hierarchy_error)
        else:
            app.state.hierarchy_state = "ready"
            app.state.hierarchy_version = hierarchy_version
            app.state.hierarchy_error = ""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = runtime
        app.state.graph_store = store
        app.state.schema_warnings = []
        app.state.schema_error = ""
        app.state.hierarchy_state = "disabled" if hierarchy is None else "pending"
        app.state.hierarchy_version = ""
        app.state.hierarchy_error = ""
        hierarchy_task: asyncio.Task[None] | None = None
        try:
            app.state.schema_warnings = await store.initialize()
        except Exception as error:
            app.state.schema_error = (
                f"schema initialization failed: {type(error).__name__}"
            )
        if hierarchy is not None:
            hierarchy_task = asyncio.create_task(initialize_hierarchy())
        try:
            yield
        finally:
            if hierarchy_task is not None:
                hierarchy_task.cancel()
                with suppress(asyncio.CancelledError):
                    await hierarchy_task
            if owned_store:
                await store.close()

    app = FastAPI(
        title="PhageRAG",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.settings = runtime
    app.state.graph_store = store
    app.state.metrics = MetricsRegistry()
    app.state.rate_limiter = FixedWindowRateLimiter(
        limit=runtime.rate_limit_per_minute,
        window_seconds=60.0,
    )
    app.state.alias_projection = AliasProjectionState(
        runtime.ledger_path,
        runtime.dataset_id,
    )

    @app.exception_handler(GraphReadUnavailable)
    async def graph_read_unavailable(
        _: Request,
        error: GraphReadUnavailable,
    ) -> JSONResponse:
        payload = ReadUnavailableResponse(
            status=error.status,
            detail=error.detail,
            graph_version=error.graph_version,
            job_id=error.job_id,
            retryable=error.retryable,
        )
        headers = {"Retry-After": "5"} if error.retryable else {}
        return JSONResponse(
            status_code=503,
            content=payload.model_dump(mode="json"),
            headers=headers,
        )

    @app.exception_handler(LedgerLockBusyError)
    async def ledger_busy(_: Request, _error: LedgerLockBusyError) -> JSONResponse:
        return JSONResponse(
            status_code=503,
            content={"detail": "graph ledger is busy"},
            headers={"Retry-After": "1"},
        )

    @app.middleware("http")
    async def protect_and_measure(
        request: Request,
        call_next: Any,
    ) -> Response:
        started = time.perf_counter()
        path = request.url.path
        metrics = cast(MetricsRegistry, app.state.metrics)
        response: Response
        if path not in {"/live", "/health", "/ready"}:
            client_host = request.client.host if request.client else "unknown"
            limiter = cast(FixedWindowRateLimiter, app.state.rate_limiter)
            allowed, retry_after = limiter.allow(client_host)
            if not allowed:
                response = JSONResponse(
                    status_code=429,
                    content={"detail": "request rate limit exceeded"},
                    headers={"Retry-After": str(max(1, int(retry_after + 0.999)))},
                )
                route = _request_route(request)
                metrics.observe(
                    request.method,
                    route,
                    response.status_code,
                    time.perf_counter() - started,
                )
                return response
        if (
            request.method == "GET"
            and (path == "/metrics" or path.startswith("/api/"))
        ) or (request.method == "POST" and path == "/api/rag/query"):
            try:
                _require_read_access(
                    runtime,
                    request.headers.get("authorization"),
                    request.headers.get("x-read-token"),
                )
            except HTTPException as error:
                response = JSONResponse(
                    status_code=error.status_code,
                    content={"detail": error.detail},
                )
                metrics.observe(
                    request.method,
                    _request_route(request),
                    response.status_code,
                    time.perf_counter() - started,
                )
                return response
        request_deadline = (
            max(runtime.request_timeout_seconds, runtime.rag_gateway_timeout_seconds + 5.0)
            if path == "/api/rag/query"
            else runtime.request_timeout_seconds
        )
        try:
            async with asyncio.timeout(request_deadline):
                response = cast(Response, await call_next(request))
        except TimeoutError:
            response = JSONResponse(
                status_code=504,
                content={"detail": "request deadline exceeded"},
            )
        route = _request_route(request)
        metrics.observe(
            request.method,
            route,
            response.status_code,
            time.perf_counter() - started,
        )
        response.headers["X-Request-Deadline"] = str(request_deadline)
        return response

    @app.get("/live", response_model=LiveResponse)
    @app.get("/health", response_model=LiveResponse)
    async def live() -> LiveResponse:
        return LiveResponse(detail="API process is accepting requests")

    async def base_readiness() -> ReadinessResponse:
        readiness = await store.readiness()
        alias_blocked = bool(
            cast(AliasProjectionState, app.state.alias_projection).blocked()
        )
        warnings = list(readiness.schema_warnings)
        detail = readiness.detail
        status = readiness.status
        is_ready = readiness.ready
        if alias_blocked:
            warnings.append("alias projection requires reconciliation")
            detail = "; ".join(item for item in (detail, warnings[-1]) if item)
            if status == "ok":
                status = "degraded"
            is_ready = False
        return ReadinessResponse(
            status=status,
            ready=is_ready,
            graph_version=readiness.graph_version,
            sync_in_progress=readiness.sync_in_progress,
            schema_initialized=readiness.schema_initialized,
            schema_status=readiness.schema_status,
            schema_warnings=warnings,
            schema_error=readiness.schema_error,
            detail=detail,
        )

    async def current_readiness() -> ReadinessResponse:
        payload = await base_readiness()
        hierarchy_state = cast(str, app.state.hierarchy_state)
        if hierarchy is None or hierarchy_state == "ready":
            return payload
        if hierarchy_state == "pending":
            status = "busy"
            detail = "; ".join(
                item for item in (payload.detail, "hierarchy bundle is loading") if item
            )
        elif hierarchy_state == "missing":
            status = "degraded" if payload.status == "ok" else payload.status
            detail = "; ".join(
                item
                for item in (payload.detail, "hierarchy bundle is missing")
                if item
            )
        else:
            status = "degraded" if payload.status == "ok" else payload.status
            detail = "; ".join(
                item
                for item in (payload.detail, app.state.hierarchy_error)
                if item
            )
        return payload.model_copy(
            update={"status": status, "ready": False, "detail": detail}
        )

    @app.get("/ready", response_model=ReadinessResponse)
    async def ready() -> Response:
        payload = await current_readiness()
        return JSONResponse(
            status_code=200 if payload.ready else 503,
            content=payload.model_dump(mode="json"),
            headers={} if payload.ready else {"Retry-After": "5"},
        )

    @app.get("/api/health", response_model=GraphHealth)
    async def api_health() -> GraphHealth:
        result = await store.health()
        result = result.model_copy(
            update={"evidence_available": runtime.ledger_path.is_file()}
        )
        if app.state.schema_error:
            return result.model_copy(
                update={"status": "degraded", "detail": app.state.schema_error}
            )
        return result

    @app.get("/metrics", response_class=PlainTextResponse)
    async def metrics() -> PlainTextResponse:
        readiness = await store.readiness()
        counts = await to_thread.run_sync(_published_counts, runtime)
        rendered = cast(MetricsRegistry, app.state.metrics).render(
            graph_version=readiness.graph_version,
            analysis_version=await to_thread.run_sync(
                _current_analysis_version_or_unknown,
                runtime.analytics_root,
            ),
            ready=readiness.ready,
            sync_in_progress=readiness.sync_in_progress,
            extra_gauges=(
                ("lgp_graph_nodes", float(counts.nodes)),
                ("lgp_graph_edges", float(counts.edges)),
                ("lgp_isolated_nodes", float(counts.isolated_nodes)),
                ("lgp_degree_one_nodes", float(counts.degree_one_nodes)),
                ("lgp_unresolved_evidence_refs", float(counts.unresolved_refs)),
            ),
        )
        return PlainTextResponse(
            rendered,
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    @app.get("/api/graph/stats", response_model=QualitySummary)
    async def graph_stats() -> QualitySummary:
        unresolved = await to_thread.run_sync(_unresolved_refs, runtime)
        return await store.quality_summary(unresolved_refs=unresolved)

    async def hierarchy_graph_version() -> str:
        readiness = await base_readiness()
        if (
            not readiness.ready
            or readiness.sync_in_progress
            or readiness.graph_version in {"", "unpublished", "unavailable"}
        ):
            raise GraphReadUnavailable(
                status="busy" if readiness.sync_in_progress else "unavailable",
                graph_version=readiness.graph_version,
                detail=readiness.detail or "published graph is unavailable",
            )
        return readiness.graph_version

    async def hierarchy_page(
        parent_id: str | None, cursor: str | None, limit: int
    ) -> HierarchyPage:
        if hierarchy is None:
            raise HTTPException(status_code=404, detail="hierarchy bundle not found")
        try:
            present = await to_thread.run_sync(hierarchy.path.exists)
        except OSError as error:
            raise HTTPException(
                status_code=503, detail="hierarchy bundle is unavailable"
            ) from error
        if not present:
            raise HTTPException(status_code=404, detail="hierarchy bundle not found")
        hierarchy_state = cast(str, app.state.hierarchy_state)
        if hierarchy_state == "pending":
            raise GraphReadUnavailable(
                status="busy",
                graph_version=str((await base_readiness()).graph_version),
                detail="hierarchy bundle is loading",
            )
        if hierarchy_state == "missing":
            raise HTTPException(status_code=404, detail="hierarchy bundle not found")
        if hierarchy_state == "error":
            raise GraphReadUnavailable(
                status="unavailable",
                graph_version=str((await base_readiness()).graph_version),
                detail=cast(str, app.state.hierarchy_error)
                or "hierarchy bundle failed validation",
            )

        graph_version = await hierarchy_graph_version()
        try:
            result = await to_thread.run_sync(
                hierarchy.page, graph_version, parent_id, cursor, limit
            )
        except HierarchyNotFound as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except InvalidHierarchyCursor as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except HierarchyUnavailable as error:
            raise GraphReadUnavailable(
                status="unavailable", graph_version=graph_version, detail=str(error)
            ) from error
        if await hierarchy_graph_version() != graph_version:
            raise GraphReadUnavailable(
                status="unavailable",
                graph_version=graph_version,
                detail="published graph changed during hierarchy request",
            )
        return result

    @app.get("/api/hierarchy", response_model=HierarchyPage, response_model_exclude_unset=True)
    async def hierarchy_root(
        cursor: str | None = None,
        limit: int = Query(default=30, ge=1, le=100),
    ) -> HierarchyPage:
        return await hierarchy_page(None, cursor, limit)

    @app.get(
        "/api/hierarchy/{node_id}/children",
        response_model=HierarchyPage,
        response_model_exclude_unset=True,
    )
    async def hierarchy_children(
        node_id: str,
        cursor: str | None = None,
        limit: int = Query(default=30, ge=1, le=100),
    ) -> HierarchyPage:
        return await hierarchy_page(node_id, cursor, limit)

    @app.get("/api/community-reports/{target_id}", response_model=CommunityReportPage)
    async def community_report(target_id: str) -> CommunityReportPage:
        if (
            runtime.community_reports_path is None
            or runtime.community_reports_frozen_dir is None
            or report_hierarchy is None
            or hierarchy is None
        ):
            raise HTTPException(
                status_code=404,
                detail="community reports are not configured",
            )
        if reports is None:
            raise HTTPException(
                status_code=503,
                detail="community report storage is not configured",
            )
        readiness = await current_readiness()
        if readiness.graph_version in {"", "unpublished", "unavailable"}:
            raise GraphReadUnavailable(
                status="unavailable",
                graph_version=readiness.graph_version,
                detail=readiness.detail or "published graph is unavailable",
            )
        try:
            active_hierarchy_version, target_present = await to_thread.run_sync(
                hierarchy.target_scope,
                target_id,
            )
        except HierarchyUnavailable as error:
            raise GraphReadUnavailable(
                status="unavailable",
                graph_version=readiness.graph_version,
                detail=str(error),
            ) from error
        if not target_present:
            raise HTTPException(
                status_code=404,
                detail="report target is absent from the active hierarchy",
            )
        try:
            bundle = await to_thread.run_sync(reports.load)
            return community_report_page(
                bundle,
                target_id,
                readiness.graph_version,
                active_hierarchy_version,
            )
        except CommunityReportError as error:
            if str(error).startswith("report target is absent"):
                raise HTTPException(status_code=404, detail=str(error)) from error
            raise HTTPException(
                status_code=503,
                detail="community report bundle failed validation",
            ) from error

    @app.get("/api/rag/health", response_model=RagGatewayHealth)
    async def rag_health() -> RagGatewayHealth:
        return await gateway.health()

    @app.post("/api/rag/query", response_model=RagQueryResponse)
    async def rag_query(payload: RagQueryRequest) -> RagQueryResponse:
        try:
            result, retrieved_entities = await gateway.query_with_entities(payload)
        except RagGatewayUnavailable as error:
            raise HTTPException(status_code=error.status_code, detail=error.detail) from error
        if payload.include_subgraph_links and retrieved_entities:
            try:
                linked = await store.entities_by_names(
                    retrieved_entities,
                    limit=12,
                )
                result = result.model_copy(update={"related_entities": linked})
            except Exception:
                # Best-effort KG entity linking must never fail a successful RAG answer.
                _LOGGER.debug("failed to link KG entities for rag query", exc_info=True)
        return result

    @app.post("/api/rag/query/stream")
    async def rag_query_stream(payload: RagQueryRequest) -> StreamingResponse:
        if not gateway.configured:
            raise HTTPException(
                status_code=503,
                detail="Multi-shard RAG gateway is not configured (set LGP_RAG_GATEWAY_URL)",
            )

        async def sse_proxy() -> AsyncIterator[str]:
            import json as _json

            from lightrag_graph_platform.rag_gateway import (
                _parse_entity_names,
                _parse_references,
                _parse_shards,
            )

            try:
                async for event_name, data in gateway.stream_events(payload):
                    if event_name == "meta":
                        raw_meta = data.get("metadata")
                        metadata: dict[str, Any] = (
                            raw_meta if isinstance(raw_meta, dict) else {}
                        )
                        shards = _parse_shards(
                            metadata.get("shards") or metadata.get("shard_results")
                        )
                        shards_total = int(metadata.get("shards_total", len(shards)))
                        shards_ok = int(
                            metadata.get("shards_ok", sum(1 for s in shards if s.ok))
                        )
                        references = _parse_references(data.get("references"))
                        entity_names = _parse_entity_names(data.get("entities"))
                        linked = []
                        if payload.include_subgraph_links and entity_names:
                            try:
                                linked = await store.entities_by_names(
                                    entity_names, limit=12
                                )
                            except Exception:
                                _LOGGER.debug(
                                    "failed to link KG entities for rag stream",
                                    exc_info=True,
                                )
                        enriched = {
                            "query": payload.query,
                            "mode": payload.mode,
                            "shards_total": shards_total,
                            "shards_ok": shards_ok,
                            "partial": shards_total > 0 and shards_ok < shards_total,
                            "cached": bool(metadata.get("cached", False)),
                            "single_pass_keywords": bool(
                                metadata.get("single_pass_keywords", False)
                            ),
                            "shards": [s.model_dump() for s in shards],
                            "references": [r.model_dump() for r in references],
                            "related_entities": [e.model_dump() for e in linked],
                        }
                        yield (
                            f"event: meta\n"
                            f"data: {_json.dumps(enriched, ensure_ascii=False)}\n\n"
                        )
                    else:
                        yield (
                            f"event: {event_name}\n"
                            f"data: {_json.dumps(data, ensure_ascii=False)}\n\n"
                        )
            except RagGatewayUnavailable as error:
                err_payload = {"detail": error.detail, "status_code": error.status_code}
                yield (
                    f"event: error\n"
                    f"data: {_json.dumps(err_payload, ensure_ascii=False)}\n\n"
                )

        return StreamingResponse(
            sse_proxy(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",
            },
        )

    @app.get("/api/entities/search", response_model=SearchPage)
    async def search_entities(
        q: str = Query(min_length=1, max_length=300),
        limit: int = Query(default=20, ge=1, le=100),
        profile: bool = Query(default=False),
    ) -> SearchPage:
        alias_blocked = cast(
            AliasProjectionState, app.state.alias_projection
        ).blocked()
        if profile:
            return await store.search(
                q,
                limit=limit,
                include_alias=not alias_blocked,
                profile=True,
            )
        return await store.search(q, limit=limit, include_alias=not alias_blocked)

    @app.get("/api/query-subgraph", response_model=QuerySubgraphResponse)
    async def query_subgraph(
        q: str = Query(min_length=1, max_length=300),
        node_limit: int = Query(default=50, ge=1, le=50),
        edge_limit: int = Query(default=100, ge=1, le=100),
        max_hops: int = Query(default=2, ge=1, le=2),
        profile: bool = Query(default=False),
    ) -> QuerySubgraphResponse:
        alias_blocked = cast(
            AliasProjectionState, app.state.alias_projection
        ).blocked()
        try:
            return await build_query_subgraph(
                store,
                q,
                node_limit=node_limit,
                edge_limit=edge_limit,
                max_hops=max_hops,
                include_alias=not alias_blocked,
                profile=profile,
            )
        except QuerySubgraphError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error

    @app.get("/api/entities/{identifier}/neighbor-groups", response_model=NeighborGroupPage)
    async def neighbor_groups(identifier: str) -> NeighborGroupPage:
        result = await store.neighbor_groups(identifier)
        if result is None:
            raise HTTPException(status_code=404, detail="entity not found")
        return result

    @app.get("/api/entities/{identifier}/neighbors", response_model=NeighborPage)
    async def neighbors(
        identifier: str,
        limit: int = Query(default=30, ge=1, le=100),
        cursor: str | None = None,
        sort: str = Query(
            default="degree",
            pattern="^(degree|evidence|occurrence|name|stable|relevance)$",
        ),
        q: str = Query(default="", max_length=300),
    ) -> NeighborPage:
        try:
            result = await store.neighbors(
                identifier,
                limit=limit,
                cursor=cursor,
                sort=sort,
                query_text=q,
            )
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        if result is None:
            raise HTTPException(status_code=404, detail="entity not found")
        return result

    @app.get("/api/entities/{identifier}/evidence", response_model=EvidencePage)
    async def entity_evidence(
        identifier: str,
        offset: int = Query(default=0, ge=0),
        limit: int = Query(default=50, ge=1, le=200),
        expected_graph_version: str | None = Query(default=None, max_length=200),
    ) -> EvidencePage:
        entity = await store.entity(identifier)
        if entity is None:
            raise HTTPException(status_code=404, detail="entity not found")
        try:
            return await to_thread.run_sync(
                _evidence_page,
                runtime,
                "entity",
                str(entity["id"]),
                offset,
                limit,
                expected_graph_version,
            )
        except EvidenceVersionMismatch as error:
            raise HTTPException(
                status_code=409,
                detail={
                    "detail": str(error),
                    "expected_graph_version": expected_graph_version,
                    "current_graph_version": error.current_graph_version,
                },
            ) from error

    @app.get(
        "/api/relationships/{edge_key}/evidence",
        response_model=EvidencePage,
    )
    async def relationship_evidence(
        edge_key: str,
        offset: int = Query(default=0, ge=0),
        limit: int = Query(default=50, ge=1, le=200),
        expected_graph_version: str | None = Query(default=None, max_length=200),
    ) -> EvidencePage:
        try:
            return await to_thread.run_sync(
                _evidence_page,
                runtime,
                "relation",
                edge_key,
                offset,
                limit,
                expected_graph_version,
            )
        except EvidenceVersionMismatch as error:
            raise HTTPException(
                status_code=409,
                detail={
                    "detail": str(error),
                    "expected_graph_version": expected_graph_version,
                    "current_graph_version": error.current_graph_version,
                },
            ) from error

    @app.get(
        "/api/documents/lookup",
        response_model=DocumentDetail,
    )
    async def lookup_document(
        document_id: str | None = Query(default=None, max_length=256),
        file_path: str | None = Query(default=None, max_length=1024),
        shard_id: str | None = Query(default=None, max_length=64),
    ) -> DocumentDetail:
        if not (document_id and document_id.strip()) and not (file_path and file_path.strip()):
            raise HTTPException(
                status_code=400,
                detail="document_id or file_path is required",
            )
        doc = await to_thread.run_sync(
            _load_document_detail,
            runtime,
            document_id,
            file_path,
            shard_id,
        )
        if doc is None:
            raise HTTPException(status_code=404, detail="document not found")
        return doc

    @app.get("/api/documents/assets")
    async def document_asset(
        path: str = Query(min_length=1, max_length=1024),
        file_path: str | None = Query(default=None, max_length=1024),
    ) -> FileResponse:
        resolved = _resolve_document_asset(runtime.document_assets_dir, path, file_path)
        if resolved is None:
            raise HTTPException(status_code=404, detail="document asset not found")
        return FileResponse(resolved)

    @app.get("/api/entity", response_model=EntityDetail)
    async def entity_by_query(identifier: str = Query(min_length=1)) -> EntityDetail:
        result = await store.entity_detail(identifier)
        if result is None:
            raise HTTPException(status_code=404, detail="entity not found")
        return result

    @app.get("/api/entities/{identifier}", response_model=EntityDetail)
    async def entity(identifier: str) -> EntityDetail:
        result = await store.entity_detail(identifier)
        if result is None:
            raise HTTPException(status_code=404, detail="entity not found")
        return result

    @app.get("/api/graph/neighborhood", response_model=GraphSubset)
    async def neighborhood(
        identifier: str = Query(min_length=1),
        node_limit: int = Query(default=51, ge=2, le=500),
        edge_limit: int = Query(default=100, ge=1, le=1_500),
    ) -> GraphSubset:
        result = await store.neighborhood(
            identifier,
            node_limit=node_limit,
            edge_limit=edge_limit,
        )
        if result is None:
            raise HTTPException(status_code=404, detail="entity not found")
        return result

    @app.get("/api/graph/path", response_model=PathResponse)
    async def path(
        source: str = Query(min_length=1),
        target: str = Query(min_length=1),
        max_hops: int = Query(default=3, ge=1, le=3),
        node_budget: int = Query(default=500, ge=2, le=1_000),
        edge_budget: int = Query(default=1_500, ge=1, le=2_500),
    ) -> PathResponse:
        return await store.shortest_path(
            source,
            target,
            max_hops=max_hops,
            node_budget=node_budget,
            edge_budget=edge_budget,
        )

    @app.get("/api/graph/components", response_model=ComponentPage)
    async def components(
        offset: int = Query(default=0, ge=0),
        limit: int = Query(default=50, ge=1, le=100),
    ) -> ComponentPage:
        return await store.components(offset=offset, limit=limit)

    @app.get(
        "/api/graph/components/cursor",
        response_model=ComponentCursorPage,
    )
    async def components_cursor(
        cursor: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=100),
        min_nodes: int = Query(default=1, ge=1),
        max_nodes: int | None = Query(default=None, ge=1),
        shards: Annotated[list[str] | None, Query()] = None,
    ) -> ComponentCursorPage:
        try:
            result = await store.component_index(
                cursor=cursor,
                limit=limit,
                min_nodes=min_nodes,
                max_nodes=max_nodes,
                shards=shards or (),
            )
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        return ComponentCursorPage.model_validate(result)

    @app.get(
        "/api/graph/components/{component_id}",
        response_model=GraphSubset,
    )
    async def component(
        component_id: int,
        node_limit: int = Query(default=500, ge=1, le=1_000),
        edge_limit: int = Query(default=1_500, ge=1, le=2_500),
        shards: Annotated[list[str] | None, Query()] = None,
    ) -> GraphSubset:
        return await store.component_subset(
            component_id,
            node_limit=node_limit,
            edge_limit=edge_limit,
            shards=shards or (),
        )

    @app.get("/api/graph/core", response_model=GraphSubset)
    async def core(
        min_core: int = Query(default=2, ge=1, le=100),
        node_limit: int = Query(default=500, ge=1, le=1_000),
        edge_limit: int = Query(default=1_500, ge=1, le=2_500),
    ) -> GraphSubset:
        return await store.core_subset(
            minimum_core=min_core,
            node_limit=node_limit,
            edge_limit=edge_limit,
        )

    @app.get("/api/graph/isolated", response_model=EntityPage)
    async def isolated(
        offset: int = Query(default=0, ge=0),
        limit: int = Query(default=50, ge=1, le=100),
        text: str = Query(default="", max_length=300),
    ) -> EntityPage:
        return await store.isolated_entities(offset=offset, limit=limit, text=text)

    @app.get("/api/graph/communities/{community_id}", response_model=GraphSubset)
    async def community(
        community_id: int,
        response: Response,
        analysis_version: str | None = Query(default=None, max_length=128),
        node_limit: int = Query(default=500, ge=1, le=1_000),
        edge_limit: int = Query(default=1_500, ge=1, le=2_500),
    ) -> GraphSubset:
        current_analysis_version = await store.analysis_version()
        if (
            analysis_version is not None
            and not ANALYSIS_VERSION_PATTERN.fullmatch(analysis_version)
        ):
            raise HTTPException(status_code=400, detail="invalid analysis version")
        if (
            analysis_version is not None
            and analysis_version != current_analysis_version
        ):
            raise HTTPException(
                status_code=409,
                detail={
                    "message": "community analysis changed",
                    "current_analysis_version": current_analysis_version,
                    "expected_analysis_version": analysis_version,
                },
            )
        result = await store.community_subset(
            community_id,
            analysis_version=current_analysis_version,
            node_limit=node_limit,
            edge_limit=edge_limit,
        )
        analysis_version_after = await store.analysis_version()
        if analysis_version_after != current_analysis_version:
            raise HTTPException(
                status_code=409,
                detail={
                    "message": "community analysis changed during the read",
                    "current_analysis_version": analysis_version_after,
                    "expected_analysis_version": current_analysis_version,
                },
            )
        response.headers["X-Analysis-Version"] = current_analysis_version
        return result

    @app.get("/api/graph/overview", response_model=OverviewResponse)
    async def overview(
        analysis_version: str | None = Query(default=None),
    ) -> OverviewResponse:
        version = analysis_version or await to_thread.run_sync(
            _current_analysis_version, runtime.analytics_root
        )
        if not version:
            raise HTTPException(status_code=404, detail="analysis overview is unavailable")
        if not ANALYSIS_VERSION_PATTERN.fullmatch(version):
            raise HTTPException(status_code=400, detail="invalid analysis version")
        path = runtime.analytics_root / version / "overview.json"
        if not path.is_file():
            raise HTTPException(status_code=404, detail="analysis overview is unavailable")
        payload = await to_thread.run_sync(read_json, path)
        if isinstance(payload, dict) and payload.get("topology") is None:
            topology_path = runtime.analytics_root / version / "topology.json"
            if topology_path.is_file():
                topo = await to_thread.run_sync(read_json, topology_path)
                payload = {**payload, "topology": topo}
        return OverviewResponse.model_validate(payload)

    @app.get("/api/graph/topology", response_model=TopologyOverview)
    async def topology(
        analysis_version: str | None = Query(default=None),
    ) -> TopologyOverview:
        version = analysis_version or await to_thread.run_sync(
            _current_analysis_version, runtime.analytics_root
        )
        if not version:
            raise HTTPException(status_code=404, detail="graph topology is unavailable")
        if not ANALYSIS_VERSION_PATTERN.fullmatch(version):
            raise HTTPException(status_code=400, detail="invalid analysis version")
        topology_path = runtime.analytics_root / version / "topology.json"
        if topology_path.is_file():
            topo_payload = await to_thread.run_sync(read_json, topology_path)
            return TopologyOverview.model_validate(topo_payload)
        overview_path = runtime.analytics_root / version / "overview.json"
        if overview_path.is_file():
            payload = await to_thread.run_sync(read_json, overview_path)
            if isinstance(payload, dict) and isinstance(payload.get("topology"), dict):
                return TopologyOverview.model_validate(payload["topology"])
        raise HTTPException(status_code=404, detail="graph topology is unavailable")

    @app.get("/api/quality/summary", response_model=QualitySummary)
    async def quality() -> QualitySummary:
        return await graph_stats()

    @app.get("/api/quality/entities", response_model=AuditEntityPage)
    async def quality_entities(
        cursor: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=100),
        text: str = Query(default="", max_length=300),
        degrees: Annotated[list[int] | None, Query()] = None,
        evidence_status: Annotated[list[str] | None, Query()] = None,
        conflicts: Annotated[list[str] | None, Query()] = None,
        conflict_only: bool = Query(default=False),
        review_status: Annotated[list[str] | None, Query()] = None,
        quarantined: bool | None = Query(default=None),
        shards: Annotated[list[str] | None, Query()] = None,
    ) -> AuditEntityPage:
        try:
            result = await store.audit_entities(
                cursor=cursor,
                limit=limit,
                text=text,
                degrees=degrees if degrees is not None else (0, 1),
                evidence_statuses=evidence_status or (),
                conflicts=conflicts or (),
                conflict_only=conflict_only,
                review_statuses=review_status or (),
                quarantined=quarantined,
                shards=shards or (),
            )
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        return AuditEntityPage.model_validate(result)

    @app.post(
        "/api/quality/entities/{identifier}/review",
        response_model=AuditEntity,
    )
    async def review_entity(
        identifier: str,
        payload: QualityReviewRequest,
        authorization: str | None = Header(default=None),
        x_admin_token: str | None = Header(default=None),
    ) -> AuditEntity:
        _require_admin(runtime, authorization, x_admin_token)
        requested_quarantine = (
            payload.review_status == "quarantined"
            if payload.quarantined is None
            else payload.quarantined
        )
        review_status = payload.review_status
        if requested_quarantine:
            review_status = "quarantined"
        elif review_status == "quarantined":
            review_status = "needs_review"
        result = await store.set_entity_review(
            identifier,
            review_status=review_status,
            reason=payload.note,
            actor="admin",
        )
        if result is None:
            raise HTTPException(status_code=404, detail="entity not found")
        return AuditEntity.model_validate(result)

    @app.get("/api/aliases/search", response_model=list[AliasRecord])
    async def aliases(
        q: str = Query(default="", max_length=300),
        review_status: str | None = None,
        limit: int = Query(default=50, ge=1, le=200),
    ) -> list[AliasRecord]:
        return await to_thread.run_sync(
            _aliases,
            runtime,
            q,
            review_status,
            limit,
        )

    @app.post("/api/aliases", response_model=AliasRecord, status_code=201)
    async def create_alias(
        payload: AliasCreate,
        authorization: str | None = Header(default=None),
        x_admin_token: str | None = Header(default=None),
    ) -> AliasRecord:
        _require_admin(runtime, authorization, x_admin_token)
        entity = await store.entity(payload.entity_key)
        if entity is None:
            raise HTTPException(status_code=404, detail="entity not found")
        record = AliasRecord(
            dataset_id=runtime.dataset_id,
            entity_key=str(entity["id"]),
            alias=payload.alias.strip(),
            source=payload.source.strip(),
            relationship=payload.relationship,
            confidence=payload.confidence,
            review_status=payload.review_status,
        )
        if not record.alias or not record.source:
            raise HTTPException(status_code=422, detail="alias and source must not be empty")
        projection = cast(AliasProjectionState, app.state.alias_projection)
        if record.review_status == "approved" and projection.blocked():
            raise HTTPException(
                status_code=409,
                detail="alias projection is uncertain; run alias reconciliation first",
            )
        prepared = (
            record.model_copy(update={"review_status": "candidate"})
            if record.review_status == "approved"
            else record
        )
        await to_thread.run_sync(_upsert_alias, runtime, prepared)
        if record.review_status == "approved":
            try:
                projection.mark_uncertain(
                    reason="approved alias projection is in progress",
                    entity_key=record.entity_key,
                    alias=record.alias,
                )
            except Exception as error:
                raise HTTPException(
                    status_code=503,
                    detail="could not establish the alias projection safety barrier",
                ) from error
        try:
            synced = await store.upsert_alias(
                entity_key=prepared.entity_key,
                alias=prepared.alias,
                source=prepared.source,
                relationship=prepared.relationship,
                confidence=prepared.confidence,
                review_status=prepared.review_status,
            )
            if synced and record.review_status == "approved":
                approved_synced = await store.upsert_alias(
                    entity_key=record.entity_key,
                    alias=record.alias,
                    source=record.source,
                    relationship=record.relationship,
                    confidence=record.confidence,
                    review_status=record.review_status,
                )
                if not approved_synced:
                    raise RuntimeError("approved alias projection was not updated")
                await to_thread.run_sync(_upsert_alias, runtime, record)
        except Exception as error:
            if record.review_status == "approved":
                reconciled = await _downgrade_alias(runtime, store, record)
                if reconciled:
                    projection.clear()
            raise HTTPException(
                status_code=502,
                detail="Neo4j alias synchronization failed; the alias is retained "
                "as a candidate",
            ) from error
        if not synced:
            if record.review_status == "approved":
                reconciled = await _downgrade_alias(runtime, store, record)
                if reconciled:
                    projection.clear()
                raise HTTPException(
                    status_code=502,
                    detail="entity alias was not synchronized; approval was downgraded",
                )
            raise HTTPException(status_code=502, detail="entity alias was not synchronized")
        if record.review_status == "approved":
            projection.clear()
        return record

    frontend = runtime.frontend_dist
    if frontend.is_dir() and (frontend / "index.html").is_file():
        app.mount("/", StaticFiles(directory=frontend, html=True), name="frontend")
    else:
        @app.get("/", response_class=HTMLResponse)
        async def root() -> str:
            return (
                "<main style='font-family: sans-serif;max-width:46rem;margin:4rem auto'>"
                "<h1>PhageRAG</h1>"
                "<p>The API is running. Build the frontend with "
                "<code>npm run build</code> or use the container image.</p>"
                "</main>"
            )

    return app


app = create_app()


def _current_analysis_version(root: Path) -> str | None:
    path = root / "current.json"
    if not path.is_file():
        return None
    payload = read_json(path)
    if not isinstance(payload, dict):
        return None
    version = payload.get("analysis_version")
    return str(version) if version else None


def _current_analysis_version_or_unknown(root: Path) -> str:
    return _current_analysis_version(root) or "unknown"


def _request_route(request: Request) -> str:
    route = request.scope.get("route")
    path = getattr(route, "path", None)
    if isinstance(path, str) and path:
        return path
    return "unmatched"


def _published_counts(settings: Settings) -> GraphCounts:
    if not settings.ledger_path.is_file():
        return GraphCounts()
    ledger = Ledger(settings.ledger_path, read_only=True)
    try:
        return ledger.published_counts(settings.dataset_id)
    finally:
        ledger.close()


def _evidence_page(
    settings: Settings,
    object_kind: str,
    object_key: str,
    offset: int,
    limit: int,
    expected_graph_version: str | None = None,
) -> EvidencePage:
    ledger = Ledger(settings.ledger_path, read_only=True)
    try:
        total = ledger.evidence_count_by_object(
            settings.dataset_id,
            cast(Any, object_kind),
            object_key,
        )
        items = ledger.iter_chunks_by_object(
            settings.dataset_id,
            cast(Any, object_kind),
            (object_key,),
            offset=offset,
            limit=limit,
        )
        version = ledger.published_version(settings.dataset_id)
        if expected_graph_version and version != expected_graph_version:
            raise EvidenceVersionMismatch(version)
    finally:
        ledger.close()
    return EvidencePage(
        items=items,
        total=total,
        returned=len(items),
        graph_version=version,
        truncated=offset + len(items) < total,
    )


_ALLOWED_ASSET_SUFFIXES = frozenset(
    {".png", ".jpg", ".jpeg", ".webp", ".gif", ".svg"}
)


def _extract_markdown_title(content: str, fallback: str) -> str:
    for line in content.splitlines()[:25]:
        stripped = line.strip()
        if stripped.startswith("#"):
            heading = stripped.lstrip("#").strip()
            if heading:
                return heading[:240]
    return fallback


def _load_document_detail(
    settings: Settings,
    document_id: str | None,
    file_path: str | None,
    shard_id: str | None,
) -> DocumentDetail | None:
    if not settings.ledger_path.is_file():
        return None
    ledger = Ledger(settings.ledger_path, read_only=True)
    try:
        found = ledger.document_chunks(
            settings.dataset_id,
            document_id=document_id,
            file_path=file_path,
            shard_id=shard_id,
        )
        if found is None:
            return None
        resolved_doc_id, resolved_file_path, resolved_shard_id, raw_chunks = found
        version = ledger.published_version(settings.dataset_id)
    finally:
        ledger.close()

    chunks = [
        DocumentChunk(chunk_id=cid, content=content, tokens=tokens)
        for cid, content, tokens in raw_chunks
    ]
    full_markdown = "\n\n".join(c.content.strip() for c in chunks if c.content.strip())
    title = _extract_markdown_title(full_markdown, resolved_file_path or resolved_doc_id)
    has_assets_dir = bool(
        settings.document_assets_dir is not None and settings.document_assets_dir.is_dir()
    )
    return DocumentDetail(
        document_id=resolved_doc_id,
        file_path=resolved_file_path,
        shard_id=resolved_shard_id,
        title=title,
        chunk_count=len(chunks),
        content_markdown=full_markdown,
        chunks=chunks,
        graph_version=version,
        has_assets_dir=has_assets_dir,
    )


def _resolve_document_asset(
    assets_root: Path | None,
    rel_path: str,
    doc_file_path: str | None = None,
) -> Path | None:
    if assets_root is None or not assets_root.is_dir():
        return None
    cleaned = rel_path.strip().replace("\\", "/").lstrip("/")
    if not cleaned or ".." in Path(cleaned).parts:
        return None
    root = assets_root.resolve()
    candidates: list[Path] = []
    if doc_file_path:
        doc_stem = Path(doc_file_path).stem
        if doc_stem and doc_stem not in {".", ".."}:
            candidates.append(root / doc_stem / cleaned)
    candidates.append(root / cleaned)

    for candidate in candidates:
        try:
            resolved = candidate.resolve(strict=True)
        except OSError:
            continue
        if not resolved.is_file():
            continue
        if not resolved.is_relative_to(root):
            continue
        if resolved.suffix.lower() not in _ALLOWED_ASSET_SUFFIXES:
            continue
        return resolved
    return None


def _unresolved_refs(settings: Settings) -> int:
    if not settings.ledger_path.is_file():
        return 0
    ledger = Ledger(settings.ledger_path, read_only=True)
    try:
        return ledger.published_counts(settings.dataset_id).unresolved_refs
    finally:
        ledger.close()


def _aliases(
    settings: Settings,
    text: str,
    review_status: str | None,
    limit: int,
) -> list[AliasRecord]:
    if not settings.ledger_path.is_file():
        return []
    ledger = Ledger(settings.ledger_path, read_only=True)
    try:
        return ledger.aliases(
            settings.dataset_id,
            text=text or None,
            review_status=review_status,
            limit=limit,
        )
    finally:
        ledger.close()


def _upsert_alias(settings: Settings, record: AliasRecord) -> None:
    ledger = Ledger(settings.ledger_path)
    try:
        ledger.upsert_alias(record)
    finally:
        ledger.close()


async def _downgrade_alias(
    settings: Settings,
    store: GraphStore,
    record: AliasRecord,
) -> bool:
    candidate = record.model_copy(update={"review_status": "candidate"})
    await to_thread.run_sync(_upsert_alias, settings, candidate)
    try:
        return await store.upsert_alias(
            entity_key=candidate.entity_key,
            alias=candidate.alias,
            source=candidate.source,
            relationship=candidate.relationship,
            confidence=candidate.confidence,
            review_status=candidate.review_status,
        )
    except Exception:
        return False


def _require_admin(
    settings: Settings,
    authorization: str | None,
    explicit_token: str | None,
) -> None:
    configured = settings.admin_token.get_secret_value()
    if not configured:
        raise HTTPException(
            status_code=503,
            detail="alias review is disabled because LGP_ADMIN_TOKEN is not configured",
        )
    provided = explicit_token or ""
    if not provided and authorization:
        scheme, _, value = authorization.partition(" ")
        if scheme.lower() == "bearer":
            provided = value
    if not provided or not hmac.compare_digest(provided, configured):
        raise HTTPException(status_code=401, detail="invalid administrator token")


def _require_read_access(
    settings: Settings,
    authorization: str | None,
    explicit_token: str | None,
) -> None:
    configured = settings.read_token.get_secret_value()
    if not configured:
        return
    provided = explicit_token or ""
    if not provided and authorization:
        scheme, _, value = authorization.partition(" ")
        if scheme.lower() == "bearer":
            provided = value
    if not provided or not hmac.compare_digest(provided, configured):
        raise HTTPException(status_code=401, detail="invalid graph read token")
