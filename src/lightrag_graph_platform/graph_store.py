"""Bounded, parameterized Neo4j queries used by the HTTP service."""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import math
import re
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, cast

from neo4j import AsyncDriver, AsyncGraphDatabase, Query

from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.models import (
    AliasRecord,
    ComponentPage,
    ComponentSummary,
    EntityDetail,
    EntityPage,
    EntitySummary,
    GraphHealth,
    GraphSubset,
    NeighborGroup,
    NeighborGroupPage,
    NeighborPage,
    NeighborSummary,
    PathResponse,
    QualitySummary,
    SearchPage,
    SearchPhaseProfile,
    SearchProfile,
    SearchResult,
)
from lightrag_graph_platform.neo4j_schema import initialize_schema
from lightrag_graph_platform.semantic import (
    EmbeddingClient,
    EmbeddingConfig,
    reciprocal_rank_fusion,
)

_ENTITY_SEARCH_PROJECTION = """{
    id: e.id,
    source_id: e.source_id,
    name: e.name,
    entity_type: e.entity_type,
    description: e.description,
    degree: e.degree,
    component_id: e.component_id,
    community_id: e.community_id,
    source_shards_json: e.source_shards_json,
    evidence_count: e.evidence_count
}"""

_ENTITY_NEIGHBOR_PROJECTION = """{
    id: n.id,
    source_id: n.source_id,
    name: n.name,
    entity_type: n.entity_type,
    degree: n.degree,
    source_shards_json: n.source_shards_json,
    evidence_count: n.evidence_count
}"""


class GraphReadUnavailable(RuntimeError):
    """Typed condition raised while graph reads cannot safely proceed."""

    def __init__(
        self,
        *,
        status: Literal["busy", "unavailable"],
        graph_version: str,
        detail: str,
        job_id: str = "",
    ) -> None:
        super().__init__(detail)
        self.status = status
        self.graph_version = graph_version
        self.detail = detail
        self.job_id = job_id
        self.retryable = status == "busy"


@dataclass(frozen=True)
class GraphReadiness:
    """Readiness snapshot that transport layers can map to HTTP status."""

    status: Literal["ok", "degraded", "busy", "unavailable"]
    ready: bool
    graph_version: str
    sync_in_progress: bool
    schema_initialized: bool
    schema_status: Literal["ok", "warning", "failed", "not_initialized"]
    schema_warnings: tuple[str, ...]
    schema_error: str
    detail: str


@dataclass
class _SearchProfiler:
    enabled: bool
    started: float = field(init=False)
    phases: list[SearchPhaseProfile] = field(init=False)

    def __post_init__(self) -> None:
        self.started = time.perf_counter()
        self.phases = []

    def record(
        self,
        name: str,
        started: float,
        *,
        record_count: int,
        status: Literal["attempted", "skipped", "failed"],
        detail: str = "",
    ) -> None:
        if self.enabled:
            self.phases.append(
                SearchPhaseProfile(
                    name=name,
                    duration_ms=round((time.perf_counter() - started) * 1000, 3),
                    record_count=record_count,
                    status=status,
                    detail=detail,
                )
            )

    def skip(self, name: str, detail: str) -> None:
        if self.enabled:
            self.phases.append(
                SearchPhaseProfile(
                    name=name,
                    duration_ms=0.0,
                    record_count=0,
                    status="skipped",
                    detail=detail,
                )
            )

    def finish(self, graph_version: str, consistent: bool) -> SearchProfile | None:
        if not self.enabled:
            return None
        return SearchProfile(
            phases=self.phases,
            total_server_ms=round((time.perf_counter() - self.started) * 1000, 3),
            graph_version=graph_version,
            version_consistent=consistent,
        )


class GraphStore:
    def __init__(self, settings: Settings) -> None:
        self.dataset_id = settings.dataset_id
        self.database = settings.neo4j_database
        self.query_timeout_seconds = settings.query_timeout_seconds
        self.semantic_search_enabled = settings.semantic_search_enabled
        self.embedding_index_name = settings.embedding_index_name
        self.embedding_search_top_k = settings.embedding_search_top_k
        self.embedding_client = EmbeddingClient(
            EmbeddingConfig(
                endpoint=settings.embedding_endpoint,
                model=settings.embedding_model,
                dimension=settings.embedding_dimension,
                api_key=settings.embedding_api_key.get_secret_value(),
                send_dimension=settings.embedding_send_dimension,
                timeout_seconds=settings.embedding_timeout_seconds,
            )
        )
        self.driver: AsyncDriver = AsyncGraphDatabase.driver(
            settings.neo4j_uri,
            auth=(
                settings.neo4j_user,
                settings.neo4j_password.get_secret_value(),
            ),
            connection_timeout=settings.query_timeout_seconds,
            max_connection_pool_size=32,
        )
        self._schema_initialized = False
        self._schema_warnings: tuple[str, ...] = ()
        self._schema_error = ""

    async def close(self) -> None:
        await self.driver.close()

    async def initialize(self) -> list[str]:
        try:
            warnings = await initialize_schema(
                self.driver,
                self.database,
                vector_dimension=(
                    self.embedding_client.config.dimension
                    if self.semantic_search_enabled
                    else None
                ),
                vector_index_name=self.embedding_index_name,
            )
        except Exception as error:
            self._schema_initialized = False
            self._schema_warnings = ()
            self._schema_error = (
                f"schema initialization failed: {type(error).__name__}: {error}"
            )
            raise
        self._schema_initialized = True
        self._schema_warnings = tuple(warnings)
        self._schema_error = ""
        return warnings

    async def readiness(self) -> GraphReadiness:
        try:
            state = await self._state()
        except Exception as error:
            detail = self._schema_error or (
                f"graph state is unavailable: {type(error).__name__}"
            )
            return GraphReadiness(
                status="unavailable",
                ready=False,
                graph_version="unavailable",
                sync_in_progress=False,
                schema_initialized=self._schema_initialized,
                schema_status=self._schema_status(),
                schema_warnings=self._schema_warnings,
                schema_error=self._schema_error,
                detail=detail,
            )

        graph_version = (
            str(state.get("graph_version") or "unpublished")
            if state
            else "unpublished"
        )
        sync_in_progress = bool(state.get("sync_in_progress"))
        schema_status = self._schema_status()
        details: list[str] = []
        if self._schema_error:
            details.append(self._schema_error)
        elif schema_status == "not_initialized":
            details.append("schema initialization has not run")
        if self._schema_warnings:
            details.append(
                "schema initialization warnings: "
                + "; ".join(self._schema_warnings)
            )
        semantic_misconfigured = (
            self.semantic_search_enabled and not self.embedding_client.config.enabled
        )
        blocking_schema_warnings = tuple(
            warning
            for warning in self._schema_warnings
            if _schema_warning_blocks_readiness(warning)
        )
        if semantic_misconfigured:
            details.append("semantic search is enabled but the embedding client is unconfigured")
        if sync_in_progress:
            details.append("graph synchronization is in progress")
        if graph_version == "unpublished":
            details.append("graph has not been published")

        if sync_in_progress:
            status: Literal["ok", "degraded", "busy", "unavailable"] = "busy"
        elif graph_version == "unpublished" or schema_status in {"failed", "not_initialized"}:
            status = "unavailable"
        elif blocking_schema_warnings or semantic_misconfigured:
            status = "degraded"
        else:
            status = "ok"
        return GraphReadiness(
            status=status,
            ready=status == "ok",
            graph_version=graph_version,
            sync_in_progress=sync_in_progress,
            schema_initialized=self._schema_initialized,
            schema_status=schema_status,
            schema_warnings=self._schema_warnings,
            schema_error=self._schema_error,
            detail="; ".join(details),
        )

    async def health(self) -> GraphHealth:
        readiness_state = await self.readiness()
        return GraphHealth(
            status="ok" if readiness_state.status == "ok" else "degraded",
            graph_version=readiness_state.graph_version,
            evidence_available=readiness_state.status != "unavailable",
            detail=readiness_state.detail,
        )

    def _schema_status(self) -> Literal["ok", "warning", "failed", "not_initialized"]:
        if self._schema_error:
            return "failed"
        if not self._schema_initialized:
            return "not_initialized"
        if self._schema_warnings:
            return "warning"
        return "ok"

    async def search(
        self,
        query: str,
        *,
        limit: int,
        include_alias: bool = True,
        profile: bool = False,
        connected_only: bool = False,
    ) -> SearchPage:
        query = query.strip()
        if not query:
            raise ValueError("search query cannot be empty")
        profiler = _SearchProfiler(profile)
        phase_started = time.perf_counter()
        state = await self._ensure_readable()
        profiler.record(
            "readiness_check",
            phase_started,
            record_count=1,
            status="attempted",
            detail=str(state.get("graph_version") or ""),
        )
        graph_version_before = str(state.get("graph_version") or "unpublished")
        limit = max(1, min(limit, 100))
        candidate_limit = min(max(limit * 2, 20), 200)
        candidates: dict[str, dict[str, Any]] = {}
        reasons: dict[str, Literal["exact_id", "exact_name", "alias", "fulltext", "semantic"]] = {}
        ranked_lists: list[list[str]] = []
        list_weights: list[float] = []
        warnings: list[str] = []
        normalized_query = _normalize_lookup(query)
        degree_filter = "AND coalesce(e.degree, 0) > 0" if connected_only else ""

        phase_started = time.perf_counter()
        exact_rows = await self._rows(
            f"""
            MATCH (e:Entity {{dataset_id:$dataset}})
            WHERE (e.normalized_source_id = $normalized_query
                   OR e.normalized_name = $normalized_query)
              {degree_filter}
            RETURN {_ENTITY_SEARCH_PROJECTION} AS entity,
                   CASE WHEN e.normalized_source_id = $normalized_query
                        THEN 'exact_id' ELSE 'exact_name' END AS reason,
                   CASE WHEN e.normalized_source_id = $normalized_query
                        THEN 1.0 ELSE 0.98 END AS score
            ORDER BY score DESC, e.degree DESC, e.id
            LIMIT $limit
            """,
            {"normalized_query": normalized_query, "limit": candidate_limit},
        )
        exact_ids = self._collect_search_candidates(
            exact_rows, candidates, reasons, connected_only=connected_only
        )
        profiler.record(
            "exact_lookup",
            phase_started,
            record_count=len(exact_rows),
            status="attempted",
        )
        # Schema initialization backfills normalized source and display names for
        # every entity before the graph becomes readable. Keeping a legacy
        # toLower() fallback here forced every search to scan the full graph.
        profiler.skip("fallback_lookup", "covered by normalized lookup indexes")
        exact_candidates = _deduplicate_ids(exact_ids)
        if exact_candidates:
            ranked_lists.append(exact_candidates)
            list_weights.append(3.0)

        if include_alias:
            phase_started = time.perf_counter()
            alias_rows = await self._rows(
                f"""
                MATCH (e:Entity {{dataset_id:$dataset}})
                      -[rel:HAS_ALIAS]->(a:EntityAlias)
                WHERE rel.review_status = 'approved'
                  AND toLower(a.alias) = toLower($query)
                  {degree_filter}
                RETURN {_ENTITY_SEARCH_PROJECTION} AS entity, 'alias' AS reason,
                       coalesce(rel.confidence, 0.9) AS score
                ORDER BY score DESC, e.degree DESC, e.id
                LIMIT $limit
                """,
                {"query": query, "limit": candidate_limit},
            )
            alias_ids = self._collect_search_candidates(
                alias_rows, candidates, reasons, connected_only=connected_only
            )
            profiler.record(
                "alias_lookup",
                phase_started,
                record_count=len(alias_rows),
                status="attempted",
            )
            if alias_ids:
                ranked_lists.append(alias_ids)
                list_weights.append(2.5)
        else:
            profiler.skip("alias_lookup", "alias projection is unavailable")

        if len(candidates) < candidate_limit:
            phase_started = time.perf_counter()
            fulltext_rows = await self._rows(
                f"""
                CALL db.index.fulltext.queryNodes('entity_search', $query)
                YIELD node AS e, score
                WHERE e.dataset_id = $dataset
                  {degree_filter}
                RETURN {_ENTITY_SEARCH_PROJECTION} AS entity,
                       'fulltext' AS reason,
                       score
                ORDER BY score DESC, e.degree DESC, e.id
                LIMIT $limit
                """,
                {"query": _lucene_phrase(query), "limit": candidate_limit},
            )
            fulltext_ids = self._collect_search_candidates(
                fulltext_rows,
                candidates,
                reasons,
                connected_only=connected_only,
            )
            profiler.record(
                "fulltext_lookup",
                phase_started,
                record_count=len(fulltext_rows),
                status="attempted",
            )
            if fulltext_ids:
                ranked_lists.append(fulltext_ids)
                list_weights.append(1.0)
        else:
            profiler.skip("fulltext_lookup", "candidate budget already full")

        if self.semantic_search_enabled and len(candidates) < candidate_limit:
            if not self.embedding_client.config.enabled:
                profiler.skip(
                    "semantic_lookup",
                    "embedding endpoint or model is not configured",
                )
                warnings.append(
                    "semantic recall is enabled but the embedding endpoint "
                    "or model is not configured"
                )
            else:
                phase_started = time.perf_counter()
                try:
                    embedding = await self.embedding_client.embed_query(query)
                    semantic_rows = await self._rows(
                        f"""
                        CALL db.index.vector.queryNodes(
                          $index_name, $top_k, $embedding
                        )
                        YIELD node AS e, score
                        WHERE e:Entity AND e.dataset_id = $dataset
                          {degree_filter}
                        RETURN {_ENTITY_SEARCH_PROJECTION} AS entity,
                               'semantic' AS reason,
                               score
                        ORDER BY score DESC, e.degree DESC, e.id
                        LIMIT $limit
                        """,
                        {
                            "index_name": self.embedding_index_name,
                            "top_k": self.embedding_search_top_k,
                            "embedding": list(embedding),
                            "limit": candidate_limit,
                        },
                    )
                    semantic_ids = self._collect_search_candidates(
                        semantic_rows,
                        candidates,
                        reasons,
                        connected_only=connected_only,
                    )
                    if semantic_ids:
                        ranked_lists.append(semantic_ids)
                        list_weights.append(1.2)
                    profiler.record(
                        "semantic_lookup",
                        phase_started,
                        record_count=len(semantic_rows),
                        status="attempted",
                    )
                except Exception:
                    profiler.record(
                        "semantic_lookup",
                        phase_started,
                        record_count=0,
                        status="failed",
                        detail="semantic recall unavailable",
                    )
                    warnings.append(
                        "semantic recall is temporarily unavailable; "
                        "exact and full-text results remain available"
                    )
        else:
            profiler.skip(
                "semantic_lookup",
                "disabled"
                if not self.semantic_search_enabled
                else "candidate budget already full",
            )

        phase_started = time.perf_counter()
        fused = reciprocal_rank_fusion(ranked_lists, weights=list_weights)
        ranked_ids = sorted(
            fused,
            key=lambda entity_id: (
                -(
                    fused[entity_id]
                    + min(
                        0.003,
                        math.log1p(
                            max(
                                0,
                                int(
                                    candidates[entity_id].get("evidence_count")
                                    or 0
                                ),
                            )
                        )
                        * 0.0003,
                    )
                ),
                -int(candidates[entity_id].get("degree") or 0),
                entity_id,
            ),
        )
        profiler.record(
            "fusion_ranking",
            phase_started,
            record_count=len(ranked_ids),
            status="attempted",
        )
        phase_started = time.perf_counter()
        items: list[SearchResult] = []
        for entity_id in ranked_ids[:limit]:
            entity = candidates[entity_id]
            items.append(
                SearchResult(
                    id=entity_id,
                    source_id=str(entity["source_id"]),
                    name=str(entity.get("name") or entity["source_id"]),
                    entity_type=str(entity.get("entity_type") or ""),
                    description=str(entity.get("description") or ""),
                    degree=int(entity.get("degree") or 0),
                    component_id=_optional_int(entity.get("component_id")),
                    community_id=_optional_int(entity.get("community_id")),
                    source_shards=cast(
                        list[str],
                        entity.get("source_shards") or [],
                    ),
                    evidence_count=int(entity.get("evidence_count") or 0),
                    score=fused[entity_id],
                    match_reason=reasons[entity_id],
                )
            )
        profiler.record(
            "result_serialization",
            phase_started,
            record_count=len(items),
            status="attempted",
        )
        phase_started = time.perf_counter()
        version = await self.graph_version()
        profiler.record(
            "version_check",
            phase_started,
            record_count=1,
            status="attempted",
            detail=version,
        )
        version_consistent = version == graph_version_before
        if not version_consistent:
            raise GraphReadUnavailable(
                status="unavailable",
                graph_version=version,
                detail="published graph changed during search",
            )
        return SearchPage(
            items=items,
            total=len(items),
            graph_version=version,
            query=query,
            warnings=warnings,
            profile=profiler.finish(version, version_consistent),
        )

    async def entity(self, identifier: str) -> dict[str, Any] | None:
        await self._ensure_readable()
        rows = await self._rows(
            """
            MATCH (e:Entity {dataset_id:$dataset})
            WHERE e.id = $identifier
            RETURN properties(e) AS entity
            ORDER BY e.id
            LIMIT 1
            """,
            {"identifier": identifier},
        )
        if not rows:
            normalized_identifier = _normalize_lookup(identifier)
            rows = await self._rows(
                """
                MATCH (e:Entity {dataset_id:$dataset})
                WHERE e.normalized_source_id = $normalized_identifier
                RETURN properties(e) AS entity
                ORDER BY e.degree DESC, e.id
                LIMIT 1
                """,
                {"normalized_identifier": normalized_identifier},
            )
        if not rows:
            normalized_identifier = _normalize_lookup(identifier)
            rows = await self._rows(
                """
                MATCH (e:Entity {dataset_id:$dataset})
                WHERE e.normalized_source_id IS NULL
                  AND toLower(e.source_id) = $normalized_identifier
                RETURN properties(e) AS entity
                ORDER BY e.degree DESC, e.id
                LIMIT 1
                """,
                {"normalized_identifier": normalized_identifier},
            )
        if not rows:
            return None
        return _entity_dict(cast(dict[str, Any], rows[0]["entity"]))

    async def entities_by_names(
        self,
        names: Sequence[str],
        *,
        limit: int = 12,
    ) -> list[SearchResult]:
        """Resolve exact entity names returned by LightRAG /query/data via indexed keys."""
        if not names or limit <= 0:
            return []
        await self._ensure_readable()
        ordered_keys: list[str] = []
        rank_by_key: dict[str, int] = {}
        for raw_name in names:
            cleaned = str(raw_name).strip()
            if not cleaned:
                continue
            key = _normalize_lookup(cleaned)
            if key and key not in rank_by_key:
                rank_by_key[key] = len(ordered_keys)
                ordered_keys.append(key)
        if not ordered_keys:
            return []

        source_rows = await self._rows(
            f"""
            UNWIND $keys AS key
            MATCH (e:Entity {{dataset_id:$dataset, normalized_source_id: key}})
            WHERE coalesce(e.degree, 0) > 0
            RETURN key, {_ENTITY_SEARCH_PROJECTION} AS entity
            """,
            {"keys": ordered_keys},
        )
        matched_keys: set[str] = set()
        candidates: dict[str, tuple[int, dict[str, Any]]] = {}
        for row in source_rows:
            key = str(row["key"])
            matched_keys.add(key)
            entity = _entity_dict(cast(dict[str, Any], row["entity"]))
            entity_id = str(entity["id"])
            rank = rank_by_key.get(key, len(ordered_keys))
            prev = candidates.get(entity_id)
            if prev is None or rank < prev[0]:
                candidates[entity_id] = (rank, entity)

        missing_keys = [key for key in ordered_keys if key not in matched_keys]
        if missing_keys:
            name_rows = await self._rows(
                f"""
                UNWIND $keys AS key
                MATCH (e:Entity {{dataset_id:$dataset, normalized_name: key}})
                WHERE coalesce(e.degree, 0) > 0
                RETURN key, {_ENTITY_SEARCH_PROJECTION} AS entity
                """,
                {"keys": missing_keys},
            )
            for row in name_rows:
                key = str(row["key"])
                entity = _entity_dict(cast(dict[str, Any], row["entity"]))
                entity_id = str(entity["id"])
                rank = rank_by_key.get(key, len(ordered_keys))
                prev = candidates.get(entity_id)
                if prev is None or rank < prev[0]:
                    candidates[entity_id] = (rank, entity)

        ranked = sorted(
            candidates.values(),
            key=lambda pair: (
                pair[0],
                -int(pair[1].get("degree") or 0),
                str(pair[1]["id"]),
            ),
        )
        results: list[SearchResult] = []
        for rank, entity in ranked[:limit]:
            results.append(
                SearchResult(
                    id=str(entity["id"]),
                    source_id=str(entity["source_id"]),
                    name=str(entity.get("name") or entity["source_id"]),
                    entity_type=str(entity.get("entity_type") or ""),
                    description=str(entity.get("description") or ""),
                    degree=int(entity.get("degree") or 0),
                    component_id=_optional_int(entity.get("component_id")),
                    community_id=_optional_int(entity.get("community_id")),
                    source_shards=cast(
                        list[str],
                        entity.get("source_shards") or [],
                    ),
                    evidence_count=int(entity.get("evidence_count") or 0),
                    score=round(1.0 / (rank + 1), 4),
                    match_reason="exact_name",
                )
            )
        return results

    async def entity_summary(self, identifier: str) -> EntitySummary | None:
        entity = await self.entity(identifier)
        if entity is None:
            return None
        return EntitySummary(
            id=str(entity["id"]),
            source_id=str(entity["source_id"]),
            name=str(entity.get("name") or entity["source_id"]),
            entity_type=str(entity.get("entity_type") or ""),
            description=str(entity.get("description") or ""),
            degree=int(entity.get("degree") or 0),
            source_shards=cast(list[str], entity.get("source_shards") or []),
            evidence_count=int(entity.get("evidence_count") or 0),
        )

    async def entity_detail(self, identifier: str) -> EntityDetail | None:
        entity = await self.entity(identifier)
        if entity is None:
            return None
        aliases = await self.entity_aliases(str(entity["id"]))
        return EntityDetail(
            id=str(entity["id"]),
            source_id=str(entity["source_id"]),
            name=str(entity.get("name") or entity["source_id"]),
            entity_type=str(entity.get("entity_type") or ""),
            description=str(entity.get("description") or ""),
            degree=int(entity.get("degree") or 0),
            component_id=_optional_int(entity.get("component_id")),
            community_id=_optional_int(entity.get("community_id")),
            core_number=_optional_int(entity.get("core_number")),
            source_shards=cast(list[str], entity.get("source_shards") or []),
            evidence_count=int(entity.get("evidence_count") or 0),
            entity_types=cast(list[str], entity.get("entity_types") or []),
            aliases=aliases,
        )

    async def entity_aliases(self, entity_id: str) -> list[AliasRecord]:
        await self._ensure_readable()
        rows = await self._rows(
            """
            MATCH (e:Entity {dataset_id:$dataset, id:$entity_id})
                  -[r:HAS_ALIAS]->(a:EntityAlias {dataset_id:$dataset})
            RETURN a.plain_alias AS alias,
                   coalesce(r.source, a.source, '') AS source,
                   coalesce(r.relationship, a.relationship, 'related') AS relationship,
                   coalesce(r.confidence, a.confidence, 0.5) AS confidence,
                   coalesce(r.review_status, a.review_status, 'candidate') AS review_status
            ORDER BY review_status, confidence DESC, alias
            LIMIT 100
            """,
            {"entity_id": entity_id},
        )
        allowed_relationships = {"exact", "abbreviation", "broader", "narrower", "related"}
        allowed_statuses = {"candidate", "approved", "rejected"}
        aliases: list[AliasRecord] = []
        for row in rows:
            relationship = str(row["relationship"])
            review_status = str(row["review_status"])
            aliases.append(
                AliasRecord(
                    dataset_id=self.dataset_id,
                    entity_key=entity_id,
                    alias=str(row["alias"]),
                    source=str(row["source"]),
                    relationship=cast(
                        Literal[
                            "exact",
                            "abbreviation",
                            "broader",
                            "narrower",
                            "related",
                        ],
                        relationship,
                    )
                    if relationship in allowed_relationships
                    else "related",
                    confidence=max(0.0, min(float(row["confidence"]), 1.0)),
                    review_status=cast(
                        Literal["candidate", "approved", "rejected"],
                        review_status,
                    )
                    if review_status in allowed_statuses
                    else "candidate",
                )
            )
        return aliases

    async def entity_page(
        self, *, text: str = "", offset: int = 0, limit: int = 20
    ) -> EntityPage:
        await self._ensure_readable()
        files = await self.search(text, limit=limit) if text else None
        if files is not None:
            return EntityPage(
                items=[
                    EntitySummary(
                        id=item.id,
                        source_id=item.source_id,
                        name=item.name,
                        entity_type=item.entity_type,
                        description=item.description,
                        degree=item.degree,
                        source_shards=item.source_shards,
                        evidence_count=item.evidence_count,
                    )
                    for item in files.items
                ],
                total=files.total,
                graph_version=files.graph_version,
            )
        rows = await self._rows(
            """
            MATCH (e:Entity {dataset_id:$dataset})
            RETURN properties(e) AS entity
            ORDER BY e.id SKIP $offset LIMIT $limit
            """,
            {"offset": offset, "limit": limit},
        )
        count = await self._count("MATCH (e:Entity {dataset_id:$dataset}) RETURN count(e)")
        return EntityPage(
            items=[
                _summary_from_entity(_entity_dict(cast(dict[str, Any], row["entity"])))
                for row in rows
            ],
            total=count,
            graph_version=await self.graph_version(),
        )

    async def neighbor_groups(self, identifier: str) -> NeighborGroupPage | None:
        entity = await self.entity(identifier)
        if entity is None:
            return None
        rows = await self._rows(
            """
            MATCH (e:Entity {dataset_id:$dataset, id:$entity_id})
            MATCH (e)-[:RELATED_TO]-(n:Entity {dataset_id:$dataset})
            WITH coalesce(n.entity_type, 'Unspecified') AS key,
                 count(DISTINCT n) AS count
            RETURN key, count
            ORDER BY count DESC, key
            LIMIT 100
            """,
            {"entity_id": str(entity["id"])},
        )
        return NeighborGroupPage(
            entity_id=str(entity["id"]),
            total_neighbors=int(entity.get("degree") or 0),
            groups=[
                NeighborGroup(key=str(row["key"]), count=int(row["count"])) for row in rows
            ],
            graph_version=await self.graph_version(),
        )

    async def neighbors(
        self,
        identifier: str,
        *,
        limit: int,
        cursor: str | None,
        sort: str,
        query_text: str = "",
    ) -> NeighborPage | None:
        entity = await self.entity(identifier)
        if entity is None:
            return None
        graph_version = await self.graph_version()
        limit = max(1, min(limit, 100))
        normalized_sort = sort.lower()
        normalized_query = query_text.strip()
        rank_expression, descending = _neighbor_rank(normalized_sort, normalized_query)
        last_rank, last_id = _decode_cursor(
            cursor,
            graph_version=graph_version,
            entity_id=str(entity["id"]),
            sort=normalized_sort,
            query_text=normalized_query,
        )
        if descending:
            boundary = "(rank < $last_rank OR (rank = $last_rank AND n.id > $last_id))"
        else:
            boundary = "(rank > $last_rank OR (rank = $last_rank AND n.id > $last_id))"
        order_direction = "DESC" if descending else "ASC"
        rows = await self._rows(
            f"""
            MATCH (e:Entity {{dataset_id:$dataset, id:$entity_id}})
            MATCH (e)-[r:RELATED_TO]-(n:Entity {{dataset_id:$dataset}})
            WITH n, r, {rank_expression} AS rank
            WHERE $last_id IS NULL OR {boundary}
            RETURN properties(n) AS entity, rank,
                   r.edge_key AS edge_key,
                   coalesce(r.description, '') AS relationship_description,
                   coalesce(r.occurrence_count, 0) AS occurrence_count,
                   coalesce(r.evidence_count, 0) AS evidence_count,
                   coalesce(r.source_shards_json, '[]') AS relationship_source_shards_json,
                   startNode(r).id AS start_id,
                   endNode(r).id AS end_id
            ORDER BY rank {order_direction}, n.id
            LIMIT $fetch
            """,
            {
                "entity_id": str(entity["id"]),
                "last_rank": last_rank,
                "last_id": last_id,
                "fetch": limit + 1,
                "query_text": normalized_query,
            },
        )
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        items = [_neighbor_summary_from_row(row) for row in page_rows]
        next_cursor = None
        if has_more and page_rows:
            last = page_rows[-1]
            last_entity = cast(dict[str, Any], last["entity"])
            next_cursor = _encode_cursor(
                last["rank"],
                str(last_entity["id"]),
                graph_version=graph_version,
                entity_id=str(entity["id"]),
                sort=normalized_sort,
                query_text=normalized_query,
            )
        return NeighborPage(
            items=items,
            next_cursor=next_cursor,
            total=int(entity.get("degree") or 0),
            graph_version=graph_version,
            truncated=has_more,
        )

    async def neighbors_many(
        self,
        identifiers: list[str],
        *,
        limit: int,
        sort: str,
        query_text: str = "",
        known_ids: list[str] | None = None,
        allow_new_nodes: bool = True,
    ) -> list[NeighborPage | None]:
        """Expand a frontier through one globally bounded relationship query."""
        if not identifiers:
            return []
        graph_version = await self.graph_version()
        limit = max(1, min(limit, 100))
        normalized_sort = sort.lower()
        normalized_query = query_text.strip()
        rank_expression, descending = _neighbor_rank(normalized_sort, normalized_query)
        order_direction = "DESC" if descending else "ASC"
        rows = await self._rows(
            f"""
            MATCH (a:Entity {{dataset_id:$dataset}})-[r:RELATED_TO]-
                  (b:Entity {{dataset_id:$dataset}})
            WHERE a.id IN $entity_ids
            WITH DISTINCT r, startNode(r) AS start_node, endNode(r) AS end_node
            WITH CASE
                   WHEN start_node.id IN $entity_ids THEN start_node
                   ELSE end_node
                 END AS source_node,
                 CASE
                   WHEN start_node.id IN $entity_ids THEN end_node
                   ELSE start_node
                 END AS neighbor,
                 r
            WHERE $allow_new_nodes OR neighbor.id IN $known_ids
            WITH source_node.id AS source_id, source_node.degree AS source_degree,
                 neighbor AS n, r
            WITH source_id, source_degree, n, r, {rank_expression} AS rank
            ORDER BY source_id, rank {order_direction}, n.id
            LIMIT $fetch
            RETURN source_id, source_degree,
                   {_ENTITY_NEIGHBOR_PROJECTION} AS entity, rank,
                   r.edge_key AS edge_key,
                   coalesce(r.description, '') AS relationship_description,
                   coalesce(r.occurrence_count, 0) AS occurrence_count,
                   coalesce(r.evidence_count, 0) AS evidence_count,
                   coalesce(r.source_shards_json, '[]')
                       AS relationship_source_shards_json,
                   startNode(r).id AS start_id,
                   endNode(r).id AS end_id
            """,
            {
                "entity_ids": identifiers,
                "known_ids": known_ids or [],
                "allow_new_nodes": allow_new_nodes,
                "fetch": limit + 1,
                "query_text": normalized_query,
            },
        )
        rows_by_source: dict[str, list[dict[str, Any]]] = {
            identifier: [] for identifier in identifiers
        }
        degrees: dict[str, int] = {}
        for row in rows:
            source_id = str(row["source_id"])
            if source_id in rows_by_source:
                rows_by_source[source_id].append(row)
                degrees[source_id] = int(row["source_degree"] or 0)
            neighbor = cast(dict[str, Any], row["entity"])
            neighbor_id = str(neighbor["id"])
            if neighbor_id in rows_by_source:
                degrees[neighbor_id] = int(neighbor.get("degree") or 0)
        # The relationship budget can omit an existing frontier entity.
        unresolved_ids = [
            identifier for identifier in rows_by_source if identifier not in degrees
        ]
        if unresolved_ids:
            entity_rows = await self._rows(
                """
                MATCH (e:Entity {dataset_id:$dataset})
                WHERE e.id IN $entity_ids
                RETURN e.id AS id, e.degree AS degree
                """,
                {"entity_ids": unresolved_ids},
            )
            degrees.update({str(row["id"]): int(row["degree"] or 0) for row in entity_rows})
        version_after_reads = await self.graph_version()
        if version_after_reads != graph_version:
            raise GraphReadUnavailable(
                status="unavailable",
                graph_version=version_after_reads,
                detail="published graph changed during batched neighbor expansion",
            )
        batch_truncated = len(rows) > limit
        pages: list[NeighborPage | None] = []
        for identifier in identifiers:
            degree = degrees.get(identifier)
            if degree is None:
                pages.append(None)
                continue
            neighbor_rows = rows_by_source[identifier][:limit]
            pages.append(
                NeighborPage(
                    items=[
                        _neighbor_summary_from_row(neighbor_row)
                        for neighbor_row in neighbor_rows
                    ],
                    next_cursor=None,
                    total=degree,
                    graph_version=graph_version,
                    truncated=batch_truncated,
                )
            )
        return pages

    async def neighborhood(
        self, identifier: str, *, node_limit: int, edge_limit: int
    ) -> GraphSubset | None:
        entity = await self.entity(identifier)
        if entity is None:
            return None
        page = await self.neighbors(
            identifier,
            limit=min(node_limit - 1, edge_limit),
            cursor=None,
            sort="degree",
        )
        if page is None:
            return None
        neighbor_ids = {item.id for item in page.items}
        edge_rows = await self._rows(
            """
            MATCH (a:Entity {dataset_id:$dataset})-[r:RELATED_TO]-(b:Entity {dataset_id:$dataset})
            WHERE a.id IN $ids AND b.id IN $ids
               OR (a.id = $center AND b.id IN $ids)
               OR (b.id = $center AND a.id IN $ids)
            RETURN r.edge_key AS edge_key, startNode(r).id AS start, endNode(r).id AS end,
                   properties(r) AS relationship
            LIMIT $limit
            """,
            {
                "ids": list(neighbor_ids),
                "center": entity["id"],
                "limit": edge_limit,
            },
        )
        nodes = [entity]
        nodes.extend(
            {
                "id": item.id,
                "source_id": item.source_id,
                "name": item.name,
                "entity_type": item.entity_type,
                "degree": item.degree,
                "source_shards": item.source_shards,
            }
            for item in page.items
        )
        edges = []
        for row in edge_rows:
            relationship = cast(dict[str, Any], row["relationship"])
            edges.append(
                _relationship_dict(
                    str(row["edge_key"]),
                    str(row["start"]),
                    str(row["end"]),
                    relationship,
                )
            )
        return GraphSubset(
            nodes=nodes[:node_limit],
            edges=edges[:edge_limit],
            truncated=page.truncated or len(edge_rows) >= edge_limit,
            graph_version=await self.graph_version(),
        )

    async def shortest_path(
        self,
        source: str,
        target: str,
        *,
        max_hops: int,
        node_budget: int = 500,
        edge_budget: int = 1_500,
    ) -> PathResponse:
        await self._ensure_readable()
        max_hops = max(1, min(max_hops, 3))
        node_budget = max(2, min(node_budget, 1_000))
        edge_budget = max(1, min(edge_budget, 2_500))
        version = await self.graph_version()
        source_entity = await self.entity(source)
        target_entity = await self.entity(target)
        if source_entity is None or target_entity is None:
            return PathResponse(
                nodes=[],
                edges=[],
                truncated=False,
                graph_version=version,
                found=False,
            )
        source_id = str(source_entity["id"])
        target_id = str(target_entity["id"])
        if source_id == target_id:
            return PathResponse(
                nodes=[source_entity],
                edges=[],
                truncated=False,
                graph_version=version,
                found=True,
            )

        frontier = [source_id]
        visited = {source_id}
        parents: dict[str, tuple[str, dict[str, Any], dict[str, Any]]] = {}
        traversed_edges: set[str] = set()
        truncated = False
        found = False
        for _depth in range(max_hops):
            remaining_edges = edge_budget - len(traversed_edges)
            if remaining_edges <= 0 or len(visited) >= node_budget:
                truncated = True
                break
            rows = await self._rows(
                """
                UNWIND $frontier AS current
                MATCH (a:Entity {dataset_id:$dataset, id:current})
                      -[r:RELATED_TO]-
                      (b:Entity {dataset_id:$dataset})
                WHERE NOT b.id IN $visited
                RETURN current AS parent_id, properties(b) AS entity,
                       properties(r) AS relationship,
                       startNode(r).id AS start_id,
                       endNode(r).id AS end_id
                ORDER BY r.edge_key, b.id
                LIMIT $limit
                """,
                {
                    "frontier": frontier,
                    "visited": list(visited),
                    "limit": remaining_edges,
                },
            )
            next_frontier: list[str] = []
            for row in rows:
                relationship = dict(cast(dict[str, Any], row["relationship"]))
                edge_key = str(relationship["edge_key"])
                if edge_key in traversed_edges:
                    continue
                if len(traversed_edges) >= edge_budget:
                    truncated = True
                    break
                entity = _entity_dict(cast(dict[str, Any], row["entity"]))
                entity_id = str(entity["id"])
                if entity_id in visited:
                    continue
                if len(visited) >= node_budget:
                    truncated = True
                    break
                parent_id = str(row["parent_id"])
                relationship = _relationship_dict(
                    edge_key,
                    str(row["start_id"]),
                    str(row["end_id"]),
                    relationship,
                )
                traversed_edges.add(edge_key)
                visited.add(entity_id)
                parents[entity_id] = (parent_id, relationship, entity)
                next_frontier.append(entity_id)
                if entity_id == target_id:
                    found = True
                    break
            if found:
                break
            if len(rows) >= remaining_edges:
                truncated = True
            if not next_frontier:
                break
            frontier = next_frontier

        if not found:
            return PathResponse(
                nodes=[],
                edges=[],
                truncated=truncated,
                graph_version=version,
                found=False,
            )

        nodes: list[dict[str, Any]] = []
        path_edges: list[dict[str, object]] = []
        cursor = target_id
        while cursor != source_id:
            parent_id, relationship, entity = parents[cursor]
            path_edges.append(relationship)
            nodes.append(entity)
            cursor = parent_id
        nodes.append(source_entity)
        nodes.reverse()
        path_edges.reverse()
        return PathResponse(
            nodes=nodes,
            edges=path_edges,
            truncated=False,
            graph_version=version,
            found=True,
            hops=len(path_edges),
        )

    async def components(self, *, offset: int, limit: int) -> ComponentPage:
        await self._ensure_readable()
        limit = max(1, min(limit, 100))
        rows = await self._rows(
            """
            MATCH (e:Entity {dataset_id:$dataset})
            WHERE e.component_id IS NOT NULL
            WITH e.component_id AS component_id, count(*) AS nodes
            ORDER BY nodes DESC, component_id
            SKIP $offset LIMIT $limit
            RETURN component_id, nodes
            """,
            {"offset": offset, "limit": limit},
        )
        total_row = await self._rows(
            """
            MATCH (e:Entity {dataset_id:$dataset})
            WHERE e.component_id IS NOT NULL
            RETURN count(DISTINCT e.component_id) AS total
            """
        )
        total = int(total_row[0]["total"]) if total_row else 0
        return ComponentPage(
            items=[
                ComponentSummary(
                    component_id=int(row["component_id"]),
                    nodes=int(row["nodes"]),
                    is_largest=index == 0 and offset == 0,
                )
                for index, row in enumerate(rows)
            ],
            total=total,
            graph_version=await self.graph_version(),
        )

    async def component_index(
        self,
        *,
        cursor: str | None = None,
        limit: int = 50,
        min_nodes: int = 1,
        max_nodes: int | None = None,
        shards: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Browse components with stable keyset pagination, including islands."""

        state = await self._ensure_readable()
        graph_version = (
            str(state.get("graph_version") or "unpublished")
            if state
            else "unpublished"
        )
        limit = max(1, min(limit, 100))
        min_nodes = max(1, int(min_nodes))
        if max_nodes is not None and int(max_nodes) < min_nodes:
            raise ValueError("max_nodes must be greater than or equal to min_nodes")
        normalized_shards = _normalize_shards(shards)
        filters = {
            "min_nodes": min_nodes,
            "max_nodes": int(max_nodes) if max_nodes is not None else None,
            "shards": normalized_shards,
        }
        last_nodes, last_component = _decode_component_cursor(
            cursor,
            graph_version=graph_version,
            filters=filters,
        )
        rows = await self._rows(
            f"""
            MATCH (e:Entity {{dataset_id:$dataset}})
            WHERE e.component_id IS NOT NULL
              AND {_shard_filter_expression()}
            WITH e.component_id AS component_id,
                 count(*) AS nodes,
                 sum(CASE WHEN coalesce(e.degree, 0) = 0 THEN 1 ELSE 0 END)
                   AS isolated_nodes,
                 sum(CASE WHEN coalesce(e.degree, 0) = 1 THEN 1 ELSE 0 END)
                   AS degree_one_nodes,
                 min(coalesce(e.degree, 0)) AS min_degree,
                 max(coalesce(e.degree, 0)) AS max_degree
            WHERE nodes >= $min_nodes
              AND ($max_nodes IS NULL OR nodes <= $max_nodes)
              AND (
                    $last_nodes IS NULL
                    OR nodes < $last_nodes
                    OR (nodes = $last_nodes AND component_id > $last_component)
                  )
            RETURN component_id, nodes, isolated_nodes, degree_one_nodes,
                   min_degree, max_degree
            ORDER BY nodes DESC, component_id ASC
            LIMIT $fetch
            """,
            {
                "last_nodes": last_nodes,
                "last_component": last_component,
                "fetch": limit + 1,
                "min_nodes": min_nodes,
                "max_nodes": int(max_nodes) if max_nodes is not None else None,
                "shards": list(normalized_shards),
            },
        )
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        items = [
            {
                "component_id": int(row["component_id"]),
                "nodes": int(row["nodes"]),
                "isolated_nodes": int(row["isolated_nodes"]),
                "degree_one_nodes": int(row["degree_one_nodes"]),
                "min_degree": int(row["min_degree"]),
                "max_degree": int(row["max_degree"]),
                "is_largest": not cursor and index == 0,
            }
            for index, row in enumerate(page_rows)
        ]
        next_cursor = None
        if has_more and page_rows:
            next_cursor = _encode_component_cursor(
                nodes=int(page_rows[-1]["nodes"]),
                component_id=int(page_rows[-1]["component_id"]),
                graph_version=graph_version,
                filters=filters,
            )
        total = await self._count(
            f"""
            MATCH (e:Entity {{dataset_id:$dataset}})
            WHERE e.component_id IS NOT NULL
              AND {_shard_filter_expression()}
            WITH e.component_id AS component_id, count(*) AS nodes
            WHERE nodes >= $min_nodes
              AND ($max_nodes IS NULL OR nodes <= $max_nodes)
            RETURN count(component_id)
            """,
            {
                "min_nodes": min_nodes,
                "max_nodes": int(max_nodes) if max_nodes is not None else None,
                "shards": list(normalized_shards),
            },
        )
        return {
            "items": items,
            "total": total,
            "next_cursor": next_cursor,
            "truncated": has_more,
            "graph_version": graph_version,
            "filters": filters,
        }

    async def community_subset(
        self,
        community_id: int,
        *,
        analysis_version: str,
        node_limit: int = 500,
        edge_limit: int = 1_500,
    ) -> GraphSubset:
        state = await self._ensure_readable()
        graph_version = str(state.get("graph_version") or "unpublished")
        if str(state.get("analysis_version") or "") != analysis_version:
            raise GraphReadUnavailable(
                status="unavailable",
                graph_version=graph_version,
                detail="graph analysis changed before the community subset was read",
            )
        node_rows = await self._rows(
            """
            MATCH (e:Entity {dataset_id:$dataset,
                             analysis_version:$analysis_version,
                             community_id:$community_id})
            RETURN properties(e) AS entity
            ORDER BY e.community_rank, e.id
            LIMIT $limit
            """,
            {
                "community_id": community_id,
                "analysis_version": analysis_version,
                "limit": min(node_limit, 1_000),
            },
        )
        nodes = [
            _entity_dict(cast(dict[str, Any], row["entity"])) for row in node_rows
        ]
        ids = [str(node["id"]) for node in nodes]
        edges: list[dict[str, object]] = []
        if ids:
            edge_rows = await self._rows(
                """
                MATCH (a:Entity {dataset_id:$dataset})
                      -[r:RELATED_TO]-
                      (b:Entity {dataset_id:$dataset})
                WHERE a.id IN $ids AND b.id IN $ids AND a.id < b.id
                RETURN r.edge_key AS edge_key, startNode(r).id AS start,
                       endNode(r).id AS end, properties(r) AS relationship
                ORDER BY a.id, b.id
                LIMIT $limit
                """,
                {"ids": ids, "limit": min(edge_limit, 2_500)},
            )
            for row in edge_rows:
                relationship = cast(dict[str, Any], row["relationship"])
                edges.append(
                    _relationship_dict(
                        str(row["edge_key"]),
                        str(row["start"]),
                        str(row["end"]),
                        relationship,
                    )
                )
        final_state = await self._ensure_readable()
        final_graph_version = str(final_state.get("graph_version") or "unpublished")
        if (
            final_graph_version != graph_version
            or str(final_state.get("analysis_version") or "") != analysis_version
        ):
            raise GraphReadUnavailable(
                status="unavailable",
                graph_version=final_graph_version,
                detail="graph version or analysis changed during the community subset read",
            )
        return GraphSubset(
            nodes=nodes,
            edges=edges,
            truncated=len(nodes) >= node_limit or len(edges) >= edge_limit,
            graph_version=final_graph_version,
        )

    async def analysis_version(self) -> str:
        state = await self._ensure_readable()
        version = str(state.get("analysis_version") or "")
        if not version:
            raise GraphReadUnavailable(
                status="unavailable",
                graph_version=str(state.get("graph_version") or "unpublished"),
                detail="graph analysis is unavailable",
            )
        return version

    async def component_subset(
        self,
        component_id: int,
        *,
        node_limit: int = 500,
        edge_limit: int = 1_500,
        shards: Sequence[str] = (),
    ) -> GraphSubset:
        await self._ensure_readable()
        node_limit = min(node_limit, 1_000)
        edge_limit = min(edge_limit, 2_500)
        node_rows = await self._rows(
            f"""
            MATCH (e:Entity {{dataset_id:$dataset}})
            WHERE e.component_id = $component_id
              AND {_shard_filter_expression()}
            RETURN properties(e) AS entity
            ORDER BY e.degree DESC, e.id
            LIMIT $limit
            """,
            {
                "component_id": component_id,
                "limit": node_limit,
                "shards": list(_normalize_shards(shards)),
            },
        )
        nodes = [
            _entity_dict(cast(dict[str, Any], row["entity"])) for row in node_rows
        ]
        ids = [str(node["id"]) for node in nodes]
        edges: list[dict[str, object]] = []
        if ids:
            edge_rows = await self._rows(
                """
                MATCH (a:Entity {dataset_id:$dataset})
                      -[r:RELATED_TO]-
                      (b:Entity {dataset_id:$dataset})
                WHERE a.id IN $ids AND b.id IN $ids AND a.id < b.id
                RETURN r.edge_key AS edge_key, startNode(r).id AS start,
                       endNode(r).id AS end, properties(r) AS relationship
                ORDER BY a.id, b.id
                LIMIT $limit
                """,
                {"ids": ids, "limit": edge_limit},
            )
            for row in edge_rows:
                relationship = cast(dict[str, Any], row["relationship"])
                edges.append(
                    _relationship_dict(
                        str(row["edge_key"]),
                        str(row["start"]),
                        str(row["end"]),
                        relationship,
                    )
                )
        return GraphSubset(
            nodes=nodes,
            edges=edges,
            truncated=len(nodes) >= node_limit or len(edges) >= edge_limit,
            graph_version=await self.graph_version(),
        )

    async def core_subset(
        self, *, minimum_core: int = 2, node_limit: int = 500, edge_limit: int = 1_500
    ) -> GraphSubset:
        await self._ensure_readable()
        node_limit = min(node_limit, 1_000)
        edge_limit = min(edge_limit, 2_500)
        node_rows = await self._rows(
            """
            MATCH (e:Entity {dataset_id:$dataset})
            WHERE e.core_number >= $minimum_core
            RETURN properties(e) AS entity
            ORDER BY e.core_number DESC, e.degree DESC, e.id
            LIMIT $limit
            """,
            {"minimum_core": minimum_core, "limit": node_limit},
        )
        nodes = [
            _entity_dict(cast(dict[str, Any], row["entity"])) for row in node_rows
        ]
        ids = [str(node["id"]) for node in nodes]
        edges: list[dict[str, object]] = []
        if ids:
            edge_rows = await self._rows(
                """
                UNWIND $ids AS src_id
                MATCH (a:Entity {id: src_id})-[r:RELATED_TO]-(b:Entity)
                WHERE b.dataset_id = $dataset AND b.id IN $ids AND a.id < b.id
                RETURN r.edge_key AS edge_key, startNode(r).id AS start,
                       endNode(r).id AS end, properties(r) AS relationship
                LIMIT $limit
                """,
                {"ids": ids, "limit": edge_limit},
            )
            for row in edge_rows:
                relationship = cast(dict[str, Any], row["relationship"])
                edges.append(
                    _relationship_dict(
                        str(row["edge_key"]),
                        str(row["start"]),
                        str(row["end"]),
                        relationship,
                    )
                )
        return GraphSubset(
            nodes=nodes,
            edges=edges,
            truncated=len(nodes) >= node_limit or len(edges) >= edge_limit,
            graph_version=await self.graph_version(),
        )

    async def isolated_entities(
        self, *, offset: int, limit: int, text: str = ""
    ) -> EntityPage:
        await self._ensure_readable()
        limit = max(1, min(limit, 100))
        rows = await self._rows(
            """
            MATCH (e:Entity {dataset_id:$dataset})
            WHERE e.degree = 0
              AND ($text = '' OR toLower(e.name) CONTAINS toLower($text)
                   OR toLower(e.source_id) CONTAINS toLower($text))
            RETURN properties(e) AS entity
            ORDER BY e.id SKIP $offset LIMIT $limit
            """,
            {"offset": offset, "limit": limit, "text": text},
        )
        count = await self._count(
            """
            MATCH (e:Entity {dataset_id:$dataset})
            WHERE e.degree = 0
              AND ($text = '' OR toLower(e.name) CONTAINS toLower($text)
                   OR toLower(e.source_id) CONTAINS toLower($text))
            RETURN count(e)
            """,
            {"text": text},
        )
        return EntityPage(
            items=[
                _summary_from_entity(_entity_dict(cast(dict[str, Any], row["entity"])))
                for row in rows
            ],
            total=count,
            graph_version=await self.graph_version(),
        )

    async def audit_entities(
        self,
        *,
        cursor: str | None = None,
        limit: int = 50,
        text: str = "",
        degrees: Sequence[int] = (0, 1),
        evidence_statuses: Sequence[str] = (),
        conflicts: Sequence[str] = (),
        conflict_only: bool = False,
        review_statuses: Sequence[str] = (),
        quarantined: bool | None = None,
        shards: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Return a stable, keyset-paginated quality-audit entity page."""

        state = await self._ensure_readable()
        graph_version = (
            str(state.get("graph_version") or "unpublished")
            if state
            else "unpublished"
        )
        limit = max(1, min(limit, 100))
        degree_values = sorted({int(degree) for degree in degrees})
        if any(degree not in {0, 1} for degree in degree_values):
            raise ValueError("quality audit degrees must be 0 or 1")
        normalized_evidence = _normalize_audit_values(
            evidence_statuses,
            {"missing", "fallback", "unresolved", "resolved"},
        )
        normalized_conflicts = _normalize_audit_values(
            conflicts,
            {"name", "entity_type", "description", "shards", "keywords"},
        )
        normalized_reviews = _normalize_audit_values(
            review_statuses,
            {"unreviewed", "needs_review", "approved", "quarantined"},
        )
        normalized_shards = _normalize_shards(shards)
        normalized_text = _normalize_lookup(text.strip())
        filters = {
            "text": normalized_text,
            "degrees": degree_values,
            "evidence_statuses": normalized_evidence,
            "conflicts": normalized_conflicts,
            "conflict_only": conflict_only,
            "review_statuses": normalized_reviews,
            "quarantined": quarantined,
            "shards": normalized_shards,
        }
        last_id = _decode_page_cursor(
            cursor,
            kind="entity_audit",
            graph_version=graph_version,
            filters=filters,
        )
        conflict_expression = _conflict_filter_expression(normalized_conflicts)
        where = f"""
            MATCH (e:Entity {{dataset_id:$dataset}})
            WHERE ($degrees = [] OR coalesce(e.degree, 0) IN $degrees)
              AND (
                    $text = ''
                    OR toLower(e.name) CONTAINS $text
                    OR toLower(e.source_id) CONTAINS $text
                  )
              AND (
                    $evidence_statuses = []
                    OR ANY(
                      status IN $evidence_statuses
                      WHERE CASE status
                        WHEN 'missing' THEN
                          coalesce(e.evidence_count, 0) = 0
                          OR coalesce(e.evidence_status, '') = 'missing'
                        WHEN 'fallback' THEN
                          coalesce(e.evidence_status, '') IN ['fallback', 'graphml_fallback']
                          OR coalesce(e.evidence_fallback, false)
                        WHEN 'unresolved' THEN
                          coalesce(e.evidence_status, '') IN ['unresolved', 'missing_chunk']
                          OR coalesce(e.unresolved_refs, 0) > 0
                        WHEN 'resolved' THEN
                          coalesce(e.evidence_count, 0) > 0
                          AND NOT (coalesce(e.evidence_status, '') IN [
                            'unresolved', 'missing_chunk', 'fallback',
                            'graphml_fallback'
                          ])
                        ELSE false
                      END
                    )
                  )
              AND ({conflict_expression})
              AND (
                    $review_statuses = []
                    OR CASE
                         WHEN coalesce(e.quarantined, false) THEN 'quarantined'
                         ELSE coalesce(e.audit_review_status, 'unreviewed')
                       END IN $review_statuses
                  )
              AND (
                    $quarantined IS NULL
                    OR coalesce(e.quarantined, false) = $quarantined
                  )
              AND {_shard_filter_expression()}
        """
        rows = await self._rows(
            where
            + """
            AND ($last_id IS NULL OR e.id > $last_id)
            RETURN properties(e) AS entity
            ORDER BY e.id
            LIMIT $fetch
            """,
            {
                "last_id": last_id,
                "fetch": limit + 1,
                "text": normalized_text,
                "degrees": degree_values,
                "evidence_statuses": list(normalized_evidence),
                "conflict_only": conflict_only,
                "review_statuses": list(normalized_reviews),
                "quarantined": quarantined,
                "shards": list(normalized_shards),
            },
        )
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        items = [
            _audit_entity_dict(
                _entity_dict(cast(dict[str, Any], row["entity"]))
            )
            for row in page_rows
        ]
        next_cursor = None
        if has_more and page_rows:
            next_cursor = _encode_page_cursor(
                kind="entity_audit",
                position=str(items[-1]["id"]),
                graph_version=graph_version,
                filters=filters,
            )
        total = await self._count(
            where + " RETURN count(e) ",
            {
                "text": normalized_text,
                "degrees": degree_values,
                "evidence_statuses": list(normalized_evidence),
                "conflict_only": conflict_only,
                "review_statuses": list(normalized_reviews),
                "quarantined": quarantined,
                "shards": list(normalized_shards),
            },
        )
        return {
            "items": items,
            "total": total,
            "next_cursor": next_cursor,
            "truncated": has_more,
            "graph_version": graph_version,
            "filters": filters,
        }

    async def set_entity_review(
        self,
        identifier: str,
        *,
        review_status: str,
        reason: str = "",
        actor: str = "",
    ) -> dict[str, Any] | None:
        """Set reversible review state and quarantine without hiding the entity."""

        await self._ensure_readable()
        normalized_status = review_status.strip().lower()
        allowed = {"unreviewed", "needs_review", "approved", "quarantined"}
        if normalized_status not in allowed:
            raise ValueError(
                "review status must be unreviewed, needs_review, approved, or quarantined"
            )
        quarantined = normalized_status == "quarantined"
        rows = await self._rows(
            """
            MATCH (e:Entity {dataset_id:$dataset})
            WHERE e.id = $identifier
               OR e.normalized_source_id = $normalized_identifier
               OR (
                    e.normalized_source_id IS NULL
                    AND toLower(e.source_id) = $normalized_identifier
                  )
            WITH e, CASE
              WHEN e.id = $identifier THEN 3
              WHEN e.normalized_source_id = $normalized_identifier THEN 2
              ELSE 1
            END AS match_priority
            ORDER BY match_priority DESC, e.degree DESC, e.id
            LIMIT 1
            SET e.audit_review_status = $review_status,
                e.audit_review_reason = $reason,
                e.audit_reviewed_by = $actor,
                e.audit_reviewed_at = datetime(),
                e.quarantined = $quarantined,
                e.quarantine_status = CASE
                  WHEN $quarantined THEN 'quarantined' ELSE 'released'
                END,
                e.quarantine_reason = $reason,
                e.quarantined_at = CASE
                  WHEN $quarantined THEN datetime() ELSE null
                END
            RETURN properties(e) AS entity
            """,
            {
                "identifier": identifier,
                "normalized_identifier": _normalize_lookup(identifier),
                "review_status": normalized_status,
                "reason": reason.strip(),
                "actor": actor.strip(),
                "quarantined": quarantined,
            },
        )
        if not rows:
            return None
        return _audit_entity_dict(
            _entity_dict(cast(dict[str, Any], rows[0]["entity"]))
        )

    async def set_entity_quarantine(
        self,
        identifier: str,
        *,
        quarantined: bool,
        reason: str = "",
        actor: str = "",
        restore_status: Literal[
            "unreviewed", "needs_review", "approved"
        ] = "needs_review",
    ) -> dict[str, Any] | None:
        """Reversibly quarantine or release an entity without removing edges."""

        review_status = "quarantined" if quarantined else restore_status
        return await self.set_entity_review(
            identifier,
            review_status=review_status,
            reason=reason,
            actor=actor,
        )

    async def quality_summary(self, *, unresolved_refs: int = 0) -> QualitySummary:
        await self._ensure_readable()
        state = await self._state()
        if state:
            return QualitySummary(
                nodes=int(state.get("nodes") or 0),
                edges=int(state.get("edges") or 0),
                isolated_nodes=int(state.get("isolated_nodes") or 0),
                degree_one_nodes=int(state.get("degree_one_nodes") or 0),
                unresolved_refs=int(unresolved_refs),
                shard_count=len(cast(list[str], state.get("shards") or [])),
                graph_version=str(state.get("graph_version") or "unpublished"),
            )
        node_count = await self._count(
            "MATCH (e:Entity {dataset_id:$dataset}) RETURN count(e)"
        )
        edge_count = await self._count(
            "MATCH ()-[r:RELATED_TO]->() WHERE r.dataset_id=$dataset RETURN count(r)"
        )
        isolated = await self._count(
            "MATCH (e:Entity {dataset_id:$dataset}) WHERE e.degree=0 RETURN count(e)"
        )
        degree_one = await self._count(
            "MATCH (e:Entity {dataset_id:$dataset}) WHERE e.degree=1 RETURN count(e)"
        )
        return QualitySummary(
            nodes=node_count,
            edges=edge_count,
            isolated_nodes=isolated,
            degree_one_nodes=degree_one,
            unresolved_refs=unresolved_refs,
            shard_count=0,
            graph_version=await self.graph_version(),
        )

    async def set_state(
        self,
        *,
        graph_version: str,
        nodes: int,
        edges: int,
        isolated_nodes: int,
        degree_one_nodes: int,
        shards: Sequence[str],
        analysis_version: str | None = None,
    ) -> None:
        await self._rows(
            """
            MERGE (s:GraphState {dataset_id:$dataset})
            WITH s, s.graph_version AS previous_graph_version,
                 s.analysis_version AS previous_analysis_version
            SET s.graph_version = $graph_version,
                s.nodes = $nodes,
                s.edges = $edges,
                s.isolated_nodes = $isolated_nodes,
                s.degree_one_nodes = $degree_one_nodes,
                s.shards = $shards,
                s.analysis_version = CASE
                    WHEN $analysis_version IS NOT NULL THEN $analysis_version
                    WHEN previous_graph_version = $graph_version
                    THEN previous_analysis_version
                    ELSE null
                END,
                s.updated_at = datetime()
            RETURN properties(s)
            """,
            {
                "graph_version": graph_version,
                "nodes": nodes,
                "edges": edges,
                "isolated_nodes": isolated_nodes,
                "degree_one_nodes": degree_one_nodes,
                "shards": list(shards),
                "analysis_version": analysis_version,
            },
        )

    async def apply_node_analysis(
        self,
        rows: Iterable[dict[str, Any]],
        *,
        analysis_version: str,
        batch_size: int = 5_000,
    ) -> int:
        batch: list[dict[str, Any]] = []
        updated = 0
        for row in rows:
            batch.append(row)
            if len(batch) >= batch_size:
                updated += await self._apply_analysis_batch(
                    batch, analysis_version=analysis_version
                )
                batch.clear()
        if batch:
            updated += await self._apply_analysis_batch(
                batch, analysis_version=analysis_version
            )
        return updated

    async def apply_communities(self, communities: Iterable[dict[str, Any]]) -> None:
        batch = list(communities)
        if not batch:
            return
        await self._rows(
            """
            UNWIND $rows AS row
            MERGE (c:Community {dataset_id:$dataset, id:row.id})
            SET c.label = row.label,
                c.nodes = row.nodes,
                c.degree_sum = row.degree_sum,
                c.representative_ids = row.representative_ids,
                c.analysis_version = row.analysis_version,
                c.updated_at = datetime()
            RETURN count(c)
            """,
            {"rows": batch},
        )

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
        rows = await self._rows(
            """
            MATCH (e:Entity {id:$entity_key, dataset_id:$dataset})
            MERGE (a:EntityAlias {dataset_id:$dataset, alias:normalize($alias)})
            SET a.plain_alias = $alias,
                a.updated_at = datetime()
            MERGE (e)-[r:HAS_ALIAS]->(a)
            SET r.source = $source,
                r.relationship = $relationship,
                r.confidence = $confidence,
                r.review_status = $review_status,
                r.updated_at = datetime()
            RETURN e.id AS id
            """,
            {
                "entity_key": entity_key,
                "alias": alias,
                "source": source,
                "relationship": relationship,
                "confidence": confidence,
                "review_status": review_status,
                "dataset_id": self.dataset_id,
            },
        )
        return bool(rows)

    async def remove_alias_projection(
        self,
        *,
        entity_key: str,
        alias: str,
    ) -> bool:
        rows = await self._rows(
            """
            MATCH (e:Entity {id:$entity_key, dataset_id:$dataset})
                  -[r:HAS_ALIAS]->
                  (a:EntityAlias {dataset_id:$dataset, alias:normalize($alias)})
            WITH e, a, collect(r) AS relationships
            FOREACH (relationship IN relationships | DELETE relationship)
            WITH e, a, size(relationships) AS removed
            WHERE NOT (a)<-[:HAS_ALIAS]-(:Entity)
            DELETE a
            RETURN removed
            """,
            {
                "entity_key": entity_key,
                "alias": alias,
                "dataset_id": self.dataset_id,
            },
        )
        return bool(rows and int(rows[0]["removed"]) > 0)

    async def set_sync_status(self, *, in_progress: bool, job_id: str = "") -> None:
        await self._rows(
            """
            MERGE (s:GraphState {dataset_id:$dataset})
            SET s.sync_in_progress = $in_progress,
                s.sync_job_id = $job_id,
                s.updated_at = datetime()
            RETURN properties(s)
            """,
            {"in_progress": in_progress, "job_id": job_id},
        )

    async def delete_edges(self, edge_keys: Sequence[str]) -> None:
        for offset in range(0, len(edge_keys), 2_000):
            batch = list(edge_keys[offset : offset + 2_000])
            await self._rows(
                """
                UNWIND $keys AS edge_key
                MATCH (:Entity {dataset_id:$dataset})-[r:RELATED_TO {edge_key:edge_key}]->()
                DELETE r
                RETURN count(*) AS deleted
                """,
                {"keys": batch},
            )

    async def upsert_entities(self, rows: Sequence[dict[str, Any]]) -> None:
        for offset in range(0, len(rows), 2_000):
            batch = []
            for row in rows[offset : offset + 2_000]:
                persisted = dict(row)
                persisted["normalized_source_id"] = _normalize_lookup(
                    str(persisted.get("source_id") or "")
                )
                persisted["normalized_name"] = _normalize_lookup(
                    str(
                        persisted.get("name")
                        or persisted.get("source_id")
                        or ""
                    )
                )
                batch.append(persisted)
            await self._rows(
                """
                UNWIND $rows AS row
                MERGE (e:Entity {dataset_id:$dataset, id:row.id})
                SET e += row,
                    e.updated_at = datetime()
                RETURN count(e) AS updated
                """,
                {"rows": batch},
            )

    async def upsert_edges(self, rows: Sequence[dict[str, Any]]) -> None:
        for offset in range(0, len(rows), 1_000):
            batch = list(rows[offset : offset + 1_000])
            await self._rows(
                """
                UNWIND $rows AS row
                MATCH (a:Entity {dataset_id:$dataset, id:row.start_id})
                MATCH (b:Entity {dataset_id:$dataset, id:row.end_id})
                MERGE (a)-[r:RELATED_TO {edge_key:row.edge_key}]->(b)
                SET r.occurrence_count = row.occurrence_count,
                    r.description = row.description,
                    r.keywords = row.keywords,
                    r.average_weight = row.average_weight,
                    r.source_shards_json = row.source_shards_json,
                    r.evidence_count = row.evidence_count,
                    r.dataset_id = row.dataset_id,
                    r.updated_at = datetime()
                RETURN count(r) AS updated
                """,
                {"rows": batch},
            )

    async def delete_entities(self, entity_keys: Sequence[str]) -> None:
        for offset in range(0, len(entity_keys), 1_000):
            batch = list(entity_keys[offset : offset + 1_000])
            await self._rows(
                """
                UNWIND $keys AS entity_key
                MATCH (e:Entity {dataset_id:$dataset, id:entity_key})
                DETACH DELETE e
                RETURN count(*) AS deleted
                """,
                {"keys": batch},
            )

    async def verify_counts(self, *, nodes: int, edges: int) -> dict[str, Any]:
        actual_nodes = await self._count(
            "MATCH (e:Entity {dataset_id:$dataset}) RETURN count(e)"
        )
        actual_edges = await self._count(
            "MATCH ()-[r:RELATED_TO]->() WHERE r.dataset_id=$dataset RETURN count(r)"
        )
        return {
            "expected_nodes": nodes,
            "actual_nodes": actual_nodes,
            "expected_edges": edges,
            "actual_edges": actual_edges,
            "nodes_match": actual_nodes == nodes,
            "edges_match": actual_edges == edges,
        }

    async def verify_batch(
        self,
        *,
        entity_keys: Sequence[str],
        edge_keys: Sequence[str],
        expected_entities: dict[str, dict[str, Any]],
        expected_edges: dict[str, dict[str, Any]],
    ) -> dict[str, Any]:
        entity_mismatches: list[dict[str, Any]] = []
        entity_mismatch_count = 0
        for offset in range(0, len(entity_keys), 2_000):
            chunk = list(entity_keys[offset : offset + 2_000])
            rows = await self._rows(
                """
                UNWIND $keys AS key
                MATCH (e:Entity {id:key})
                WHERE e.dataset_id = $dataset
                RETURN properties(e) AS entity
                """,
                {"keys": chunk},
            )
            actual_entities: dict[str, dict[str, Any]] = {}
            for row in rows:
                entity = _entity_dict(cast(dict[str, Any], row["entity"]))
                actual_entities[str(entity["id"])] = entity
            mismatches = _compare_records(
                chunk,
                expected_entities,
                actual_entities,
                _ENTITY_COMPARE_FIELDS,
            )
            entity_mismatch_count += len(mismatches)
            if len(entity_mismatches) < 20:
                entity_mismatches.extend(mismatches[: 20 - len(entity_mismatches)])

        edge_mismatches: list[dict[str, Any]] = []
        edge_mismatch_count = 0
        for offset in range(0, len(edge_keys), 1_000):
            chunk = list(edge_keys[offset : offset + 1_000])
            actual_edges: dict[str, dict[str, Any]] = {}
            endpoint_lookups = [
                {
                    "edge_key": key,
                    "start_id": str(expected_edges[key]["start_id"]),
                    "end_id": str(expected_edges[key]["end_id"]),
                }
                for key in chunk
                if key in expected_edges
                and expected_edges[key].get("start_id")
                and expected_edges[key].get("end_id")
            ]
            if endpoint_lookups:
                rows = await self._rows(
                    """
                    UNWIND $edges AS edge
                    MATCH (start:Entity {id:edge.start_id})
                          -[r:RELATED_TO {edge_key:edge.edge_key}]->
                          (end:Entity {id:edge.end_id})
                    WHERE start.dataset_id = $dataset
                      AND end.dataset_id = $dataset
                    RETURN properties(r) AS relationship,
                           startNode(r).id AS start_id,
                           endNode(r).id AS end_id
                    """,
                    {"edges": endpoint_lookups},
                )
                for row in rows:
                    relationship = dict(cast(dict[str, Any], row["relationship"]))
                    relationship["start_id"] = str(row["start_id"])
                    relationship["end_id"] = str(row["end_id"])
                    actual_edges[str(relationship["edge_key"])] = relationship

            absent_lookups = [
                key
                for key in chunk
                if key not in expected_edges
                or not expected_edges[key].get("start_id")
                or not expected_edges[key].get("end_id")
            ]
            if absent_lookups:
                rows = await self._rows(
                    """
                    UNWIND $keys AS key
                    MATCH ()-[r:RELATED_TO {edge_key:key}]->()
                    WHERE r.dataset_id = $dataset
                    RETURN properties(r) AS relationship,
                           startNode(r).id AS start_id,
                           endNode(r).id AS end_id
                    """,
                    {"keys": absent_lookups},
                )
                for row in rows:
                    relationship = dict(cast(dict[str, Any], row["relationship"]))
                    relationship["start_id"] = str(row["start_id"])
                    relationship["end_id"] = str(row["end_id"])
                    actual_edges[str(relationship["edge_key"])] = relationship
            mismatches = _compare_records(
                chunk,
                expected_edges,
                actual_edges,
                _EDGE_COMPARE_FIELDS,
            )
            edge_mismatch_count += len(mismatches)
            if len(edge_mismatches) < 20:
                edge_mismatches.extend(mismatches[: 20 - len(edge_mismatches)])

        return {
            "ok": not entity_mismatch_count and not edge_mismatch_count,
            "entity_mismatches": entity_mismatches,
            "edge_mismatches": edge_mismatches,
            "entity_mismatch_count": entity_mismatch_count,
            "edge_mismatch_count": edge_mismatch_count,
        }

    async def verify_snapshot_batch(
        self,
        *,
        kind: Literal["entity", "edge"],
        expected: dict[str, dict[str, Any]],
        graph_version: str | None,
    ) -> list[dict[str, Any]]:
        """Check at most 1000 expected keys without reading entity embeddings.

        Legacy edge aggregates may order the same <SEP>-delimited keyword
        tokens differently. Snapshot comparison ignores token order.
        """
        if len(expected) > 1000:
            raise ValueError("snapshot verification batches are limited to 1000 keys")
        if not expected:
            return []

        required: dict[str, Any] = {"dataset_id": self.dataset_id}
        if kind == "entity":
            fields = _SNAPSHOT_ENTITY_COMPARE_FIELDS
            match = """
                MATCH (e:Entity)
                USING INDEX SEEK e:Entity(id)
                WHERE e.id = key
            """
            projection = {field: f"e.{field}" for field in fields}
            version_property = "e.graph_version"
        else:
            fields = _EDGE_COMPARE_FIELDS
            # Bind endpoints from the stored direction, even if mislabeled or out of scope.
            match = """
                MATCH (start)-[r:RELATED_TO]->(end)
                USING INDEX SEEK r:RELATED_TO(edge_key)
                WHERE r.edge_key = key
            """
            projection = {
                field: f"r.{field}" for field in fields if field not in ("start_id", "end_id")
            }
            projection.update(
                start_id="start.id",
                end_id="end.id",
                start_is_entity="'Entity' IN labels(start)",
                end_is_entity="'Entity' IN labels(end)",
                start_dataset_id="start.dataset_id",
                end_dataset_id="end.dataset_id",
            )
            required.update(
                start_is_entity=True,
                end_is_entity=True,
                start_dataset_id=self.dataset_id,
                end_dataset_id=self.dataset_id,
            )
            version_property = "r.graph_version"
        if graph_version is not None:
            projection["graph_version"] = version_property
            required["graph_version"] = graph_version

        projected_fields = ", ".join(f"{field}: {value}" for field, value in projection.items())
        rows = await self._rows(
            f"""
            UNWIND $keys AS key
            {match}
            RETURN key, {{{projected_fields}}} AS record
            """,
            {"keys": list(expected)},
        )
        actual_by_key: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            actual_by_key.setdefault(row["key"], []).append(row["record"])

        mismatches: list[dict[str, Any]] = []
        for key, expected_record in expected.items():
            matches = actual_by_key.get(key)
            if not matches:
                mismatches.append({"key": key, "reason": "missing"})
                continue
            if len(matches) > 1:
                mismatches.append({"key": key, "reason": "duplicate", "count": len(matches)})
            if kind == "edge":
                expected_record = {
                    **expected_record,
                    "keywords": _snapshot_keywords(expected_record.get("keywords")),
                }
            for actual_record in matches:
                if kind == "edge":
                    actual_record["keywords"] = _snapshot_keywords(actual_record.get("keywords"))
                differing = _differing_fields(expected_record, actual_record, fields)
                differing.extend(
                    field
                    for field, value in required.items()
                    if actual_record.get(field) != value and field not in differing
                )
                if differing:
                    mismatches.append({"key": key, "reason": "field_mismatch", "fields": differing})
        return mismatches

    async def verification_database(self) -> dict[str, Any]:
        """Read the identity of the configured database for offline verification."""
        rows = await self._rows("CALL db.info() YIELD id, name RETURN id, name")
        if len(rows) == 1:
            database_id = rows[0].get("id")
            name = rows[0].get("name")
            if isinstance(database_id, str) and database_id and isinstance(name, str) and name:
                return {"id": database_id, "name": name}
        raise RuntimeError("db.info() did not return a database id and name")

    async def graph_version(self) -> str:
        state = await self._ensure_readable()
        return str(state["graph_version"])

    async def _ensure_readable(self) -> dict[str, Any]:
        try:
            state = await self._state()
        except Exception as error:
            raise GraphReadUnavailable(
                status="unavailable",
                graph_version="unavailable",
                detail=f"graph state is unavailable: {type(error).__name__}",
            ) from error
        graph_version = str(state.get("graph_version") or "unpublished")
        if bool(state.get("sync_in_progress")):
            job_id = str(state.get("sync_job_id") or "")
            raise GraphReadUnavailable(
                status="busy",
                graph_version=graph_version,
                job_id=job_id,
                detail="graph synchronization is in progress",
            )
        if graph_version == "unpublished":
            raise GraphReadUnavailable(
                status="unavailable",
                graph_version=graph_version,
                detail="graph has not been published",
            )
        return state

    async def _state(self) -> dict[str, Any]:
        rows = await self._rows(
            """
            MATCH (s:GraphState {dataset_id:$dataset})
            RETURN properties(s) AS state
            LIMIT 1
            """
        )
        return cast(dict[str, Any], rows[0]["state"]) if rows else {}

    async def _apply_analysis_batch(
        self, batch: list[dict[str, Any]], *, analysis_version: str
    ) -> int:
        rows = await self._rows(
            """
            UNWIND $rows AS row
            MATCH (e:Entity {dataset_id:$dataset, id:row.id})
            SET e.component_id = row.component_id,
                e.core_number = row.core_number,
                e.community_id = row.community_id,
                e.community_rank = row.community_rank,
                e.analysis_version = $analysis_version
            RETURN count(e) AS updated
            """,
            {"rows": batch, "analysis_version": analysis_version},
        )
        return int(rows[0]["updated"]) if rows else 0

    async def _count(
        self, query: str, parameters: dict[str, Any] | None = None
    ) -> int:
        payload = {"dataset": self.dataset_id, **(parameters or {})}
        rows = await self._rows(query, payload)
        if not rows:
            return 0
        value = next(iter(rows[0].values()))
        return int(value)

    async def _rows(
        self, query: str, parameters: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        result = await self.driver.execute_query(
            Query(query, timeout=self.query_timeout_seconds),
            parameters_={"dataset": self.dataset_id, **(parameters or {})},
            database_=self.database,
        )
        return [record.data() for record in result.records]

    def _collect_search_candidates(
        self,
        rows: list[dict[str, Any]],
        candidates: dict[str, dict[str, Any]],
        reasons: dict[
            str,
            Literal["exact_id", "exact_name", "alias", "fulltext", "semantic"],
        ],
        *,
        connected_only: bool,
    ) -> list[str]:
        entity_ids: list[str] = []
        for row in rows:
            entity = _entity_dict(cast(dict[str, Any], row["entity"]))
            if connected_only and int(entity.get("degree") or 0) <= 0:
                continue
            entity_id = str(entity["id"])
            if entity_id in entity_ids:
                continue
            entity_ids.append(entity_id)
            reason = cast(
                Literal["exact_id", "exact_name", "alias", "fulltext", "semantic"],
                row["reason"],
            )
            candidates.setdefault(entity_id, entity)
            reasons.setdefault(entity_id, reason)
        return entity_ids


def _entity_dict(entity: dict[str, Any]) -> dict[str, Any]:
    parsed = dict(entity)
    parsed["source_shards"] = _json_list(
        parsed.get("source_shards_json") or "[]"
    )
    parsed["entity_types"] = _json_list(
        parsed.get("entity_types_json") or "[]"
    )
    return parsed


def _neighbor_summary_from_row(row: dict[str, Any]) -> NeighborSummary:
    neighbor = _entity_dict(cast(dict[str, Any], row["entity"]))
    edge_key = str(row["edge_key"])
    return NeighborSummary(
        id=str(neighbor["id"]),
        source_id=str(neighbor["source_id"]),
        name=str(neighbor.get("name") or neighbor["source_id"]),
        entity_type=str(neighbor.get("entity_type") or ""),
        degree=int(neighbor.get("degree") or 0),
        edge_key=edge_key,
        start_id=str(row["start_id"]),
        end_id=str(row["end_id"]),
        description=str(row.get("relationship_description") or ""),
        occurrence_count=int(row["occurrence_count"]),
        evidence_count=int(row["evidence_count"]),
        entity_evidence_count=int(neighbor.get("evidence_count") or 0),
        source_shards=cast(list[str], neighbor.get("source_shards") or []),
        relationship_source_shards=_json_list(
            row.get("relationship_source_shards_json") or "[]"
        ),
        join_keys=[edge_key],
    )


def _summary_from_entity(entity: dict[str, Any]) -> EntitySummary:
    return EntitySummary(
        id=str(entity["id"]),
        source_id=str(entity["source_id"]),
        name=str(entity.get("name") or entity["source_id"]),
        entity_type=str(entity.get("entity_type") or ""),
        description=str(entity.get("description") or ""),
        degree=int(entity.get("degree") or 0),
        source_shards=cast(list[str], entity.get("source_shards") or []),
        evidence_count=int(entity.get("evidence_count") or 0),
    )


def _optional_int(value: object) -> int | None:
    if value is None:
        return None
    return int(cast(Any, value))


def _normalize_lookup(value: str) -> str:
    # Neo4j's toLower canonicalizes Greek capital sigma to standard sigma (σ),
    # while Python's context-sensitive lower() can emit final sigma (ς).
    return value.lower().replace("\u03c2", "\u03c3")


def _schema_warning_blocks_readiness(warning: str) -> bool:
    """Treat unsupported relationship uniqueness as advisory, not a read gate."""

    return not warning.startswith(
        "relationship uniqueness constraint unavailable:"
    )


def _deduplicate_ids(values: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for value in values:
        if value in seen:
            continue
        seen.add(value)
        result.append(value)
    return result


def _json_list(value: object) -> list[str]:
    if isinstance(value, list | tuple):
        return [str(item) for item in value]
    if not isinstance(value, str) or not value:
        return []
    try:
        parsed: object = json.loads(value)
    except json.JSONDecodeError:
        return []
    if not isinstance(parsed, list):
        return []
    return [str(item) for item in parsed]


def _relationship_dict(
    edge_key: str,
    start_id: str,
    end_id: str,
    relationship: dict[str, Any],
) -> dict[str, object]:
    average_weight = relationship.get("average_weight")
    return {
        "id": edge_key,
        "source": start_id,
        "target": end_id,
        "description": str(relationship.get("description") or ""),
        "keywords": str(relationship.get("keywords") or ""),
        "average_weight": None
        if average_weight is None
        else float(cast(Any, average_weight)),
        "occurrence_count": int(relationship.get("occurrence_count") or 0),
        "evidence_count": int(relationship.get("evidence_count") or 0),
        "relationship_source_shards": _json_list(
            relationship.get("source_shards_json") or "[]"
        ),
    }


def _audit_entity_dict(entity: dict[str, Any]) -> dict[str, Any]:
    source_shards = cast(list[str], entity.get("source_shards") or [])
    entity_types = cast(list[str], entity.get("entity_types") or [])
    evidence_count = int(entity.get("evidence_count") or 0)
    evidence_status = _audit_evidence_status(entity, evidence_count)
    conflict_types = _json_list(entity.get("conflict_types_json") or "[]")
    if isinstance(entity.get("conflict_types"), list | tuple):
        conflict_types.extend(
            str(item) for item in cast(Sequence[object], entity["conflict_types"])
        )
    for conflict in ("name", "entity_type", "description", "shards", "keywords"):
        flag_name = (
            "type_conflict" if conflict == "entity_type" else f"{conflict}_conflict"
        )
        if bool(entity.get(flag_name)) and conflict not in conflict_types:
            conflict_types.append(conflict)
    if len(entity_types) > 1 and "entity_type" not in conflict_types:
        conflict_types.append("entity_type")
    quarantined = bool(entity.get("quarantined"))
    review_status = (
        "quarantined"
        if quarantined
        else str(entity.get("audit_review_status") or "unreviewed")
    )
    return {
        "id": str(entity["id"]),
        "source_id": str(entity["source_id"]),
        "name": str(entity.get("name") or entity["source_id"]),
        "entity_type": str(entity.get("entity_type") or ""),
        "description": str(entity.get("description") or ""),
        "degree": int(entity.get("degree") or 0),
        "component_id": _optional_int(entity.get("component_id")),
        "community_id": _optional_int(entity.get("community_id")),
        "core_number": _optional_int(entity.get("core_number")),
        "source_shards": source_shards,
        "entity_types": entity_types,
        "evidence_count": evidence_count,
        "evidence_status": evidence_status,
        "evidence_fallback": evidence_status == "fallback",
        "unresolved_evidence": evidence_status == "unresolved",
        "has_conflicts": bool(conflict_types) or bool(entity.get("has_conflicts")),
        "conflicts": sorted(set(conflict_types)),
        "review_status": review_status,
        "review_reason": str(entity.get("audit_review_reason") or ""),
        "reviewed_by": str(entity.get("audit_reviewed_by") or ""),
        "reviewed_at": _temporal_string(entity.get("audit_reviewed_at")),
        "quarantined": quarantined,
        "quarantine_status": str(entity.get("quarantine_status") or ""),
        "quarantine_reason": str(entity.get("quarantine_reason") or ""),
        "quarantined_at": _temporal_string(entity.get("quarantined_at")),
    }


def _audit_evidence_status(
    entity: dict[str, Any], evidence_count: int
) -> Literal["missing", "fallback", "unresolved", "resolved"]:
    explicit = str(entity.get("evidence_status") or "").lower()
    if explicit in {"fallback", "graphml_fallback"} or bool(
        entity.get("evidence_fallback")
    ):
        return "fallback"
    if (
        explicit in {"unresolved", "missing_chunk"}
        or _int_or_zero(entity.get("unresolved_refs")) > 0
    ):
        return "unresolved"
    if explicit == "missing":
        return "missing"
    if evidence_count <= 0:
        return "missing"
    return "resolved"


def _temporal_string(value: object) -> str:
    if value is None:
        return ""
    iso_format = getattr(value, "iso_format", None)
    if callable(iso_format):
        return str(iso_format())
    return str(value)


def _int_or_zero(value: object) -> int:
    try:
        return int(cast(Any, value))
    except (TypeError, ValueError):
        return 0


def _normalize_audit_values(
    values: Sequence[str], allowed: set[str]
) -> tuple[str, ...]:
    normalized: set[str] = set()
    aliases = {
        "missing_chunk": "unresolved",
        "graphml_fallback": "fallback",
        "pending": "unreviewed",
        "type": "entity_type",
    }
    for value in values:
        item = aliases.get(str(value).strip().lower(), str(value).strip().lower())
        if item not in allowed:
            raise ValueError(
                f"unsupported quality audit filter {value!r}; "
                f"expected one of {sorted(allowed)}"
            )
        normalized.add(item)
    return tuple(sorted(normalized))


def _conflict_filter_expression(conflicts: Sequence[str]) -> str:
    any_conflict = (
        "coalesce(e.has_conflicts, false) "
        "OR ("
        "coalesce(e.conflict_types_json, '[]') <> '[]' "
        "AND coalesce(e.conflict_types_json, '') <> ''"
        ") "
        "OR size(coalesce(e.conflict_types, [])) > 0 "
        "OR coalesce(e.entity_types_json, '') CONTAINS ',' "
        "OR coalesce(e.name_conflict, false) "
        "OR coalesce(e.type_conflict, false) "
        "OR coalesce(e.description_conflict, false) "
        "OR coalesce(e.shards_conflict, false) "
        "OR coalesce(e.keywords_conflict, false)"
    )
    selected = [
        _conflict_property_expression(conflict)
        for conflict in conflicts
    ]
    if conflicts and selected:
        expression = "(" + " OR ".join(selected) + ")"
    else:
        expression = "true"
    return f"(NOT $conflict_only OR ({any_conflict})) AND {expression}"


def _conflict_property_expression(conflict: str) -> str:
    property_name = (
        "type_conflict" if conflict == "entity_type" else f"{conflict}_conflict"
    )
    entity_type_conflict = (
        "OR coalesce(e.entity_types_json, '') CONTAINS ',' "
        if conflict == "entity_type"
        else ""
    )
    return (
        f"coalesce(e.{property_name}, false) "
        f"OR coalesce(e.conflict_types_json, '[]') CONTAINS '\"{conflict}\"' "
        f"OR ANY(kind IN coalesce(e.conflict_types, []) WHERE kind = '{conflict}')"
        f" {entity_type_conflict}"
    )


def _normalize_shards(shards: Sequence[str]) -> tuple[str, ...]:
    return tuple(sorted({str(shard).strip() for shard in shards if str(shard).strip()}))


def _shard_filter_expression() -> str:
    return """
    (
      $shards = []
      OR ANY(
        shard IN $shards
        WHERE e.source_shards_json CONTAINS '"' + shard + '"'
           OR ANY(
             persisted IN coalesce(e.source_shards, [])
             WHERE persisted = shard
           )
      )
    )
    """


def _filters_hash(filters: dict[str, Any]) -> str:
    payload = json.dumps(
        filters,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    return hashlib.sha256(payload).hexdigest()


def _encode_page_cursor(
    *,
    kind: str,
    position: str,
    graph_version: str,
    filters: dict[str, Any],
) -> str:
    payload = json.dumps(
        {
            "kind": kind,
            "position": position,
            "version": graph_version,
            "filters": _filters_hash(filters),
        },
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    return base64.urlsafe_b64encode(payload).decode().rstrip("=")


def _decode_page_cursor(
    cursor: str | None,
    *,
    kind: str,
    graph_version: str,
    filters: dict[str, Any],
) -> str | None:
    if not cursor:
        return None
    payload = _decode_base64_cursor(cursor)
    expected = {
        "kind": kind,
        "version": graph_version,
        "filters": _filters_hash(filters),
    }
    for field_name, value in expected.items():
        if payload.get(field_name) != value:
            raise ValueError(
                f"{kind} cursor {field_name} does not match the current request"
            )
    position = payload.get("position")
    if not isinstance(position, str) or not position:
        raise ValueError(f"invalid {kind} cursor")
    return position


def _encode_component_cursor(
    *,
    nodes: int,
    component_id: int,
    graph_version: str,
    filters: dict[str, Any],
) -> str:
    payload = json.dumps(
        {
            "kind": "component_index",
            "nodes": nodes,
            "component_id": component_id,
            "version": graph_version,
            "filters": _filters_hash(filters),
        },
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    return base64.urlsafe_b64encode(payload).decode().rstrip("=")


def _decode_component_cursor(
    cursor: str | None,
    *,
    graph_version: str,
    filters: dict[str, Any],
) -> tuple[int | None, int | None]:
    if not cursor:
        return None, None
    payload = _decode_base64_cursor(cursor)
    expected = {
        "kind": "component_index",
        "version": graph_version,
        "filters": _filters_hash(filters),
    }
    for field_name, value in expected.items():
        if payload.get(field_name) != value:
            raise ValueError(
                f"component cursor {field_name} does not match the current request"
            )
    try:
        nodes = int(cast(Any, payload["nodes"]))
        component_id = int(cast(Any, payload["component_id"]))
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("invalid component cursor") from error
    return nodes, component_id


def _decode_base64_cursor(cursor: str) -> dict[str, Any]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded).decode())
        if not isinstance(payload, dict):
            raise ValueError
        return cast(dict[str, Any], payload)
    except (
        TypeError,
        ValueError,
        UnicodeDecodeError,
        binascii.Error,
        json.JSONDecodeError,
    ) as error:
        raise ValueError("invalid graph cursor") from error


def _neighbor_rank(sort: str, query_text: str) -> tuple[str, bool]:
    normalized = sort.lower()
    if normalized == "degree":
        return "coalesce(n.degree, 0)", True
    if normalized == "evidence":
        return "coalesce(r.evidence_count, 0)", True
    if normalized == "occurrence":
        return "coalesce(r.occurrence_count, 0)", True
    if normalized == "name":
        return "toLower(coalesce(n.name, n.source_id, n.id))", False
    if normalized == "stable":
        return "n.id", False
    if normalized == "relevance":
        if not query_text:
            raise ValueError("relevance sorting requires a non-empty query")
        return (
            "CASE WHEN toLower(coalesce(n.name, n.source_id, n.id)) "
            "CONTAINS toLower($query_text) "
            "OR toLower(coalesce(r.description, '')) "
            "CONTAINS toLower($query_text) THEN 1 ELSE 0 END",
            True,
        )
    raise ValueError(f"unsupported neighbor sort mode: {sort}")


def _encode_cursor(
    rank: object,
    neighbor_id: str,
    *,
    graph_version: str,
    entity_id: str,
    sort: str,
    query_text: str,
) -> str:
    payload = json.dumps(
        {
            "rank": rank,
            "id": neighbor_id,
            "version": graph_version,
            "entity": entity_id,
            "sort": sort,
            "query": query_text,
        },
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    return base64.urlsafe_b64encode(payload).decode().rstrip("=")


def _decode_cursor(
    cursor: str | None,
    *,
    graph_version: str,
    entity_id: str,
    sort: str,
    query_text: str,
) -> tuple[object | None, str | None]:
    if not cursor:
        return None, None
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded).decode())
        expected = {
            "version": graph_version,
            "entity": entity_id,
            "sort": sort,
            "query": query_text,
        }
        for field, value in expected.items():
            if payload.get(field) != value:
                raise ValueError(
                    f"neighbor cursor {field} does not match the current request"
                )
        return payload["rank"], str(payload["id"])
    except (
        KeyError,
        TypeError,
        ValueError,
        UnicodeDecodeError,
        binascii.Error,
        json.JSONDecodeError,
    ) as error:
        raise ValueError("invalid neighbor cursor") from error


def _lucene_phrase(value: str) -> str:
    escaped = re.sub(r'([+\-!(){}\[\]^~*?:/\\])', r"\\\1", value)
    escaped = escaped.replace('"', r"\"")
    return f'"{escaped}"'


_ENTITY_COMPARE_FIELDS = (
    "id",
    "source_id",
    "name",
    "entity_type",
    "description",
    "embedding",
    "occurrence_shards",
    "degree",
    "evidence_count",
    "source_shards_json",
    "entity_types_json",
    "normalized_source_id",
    "normalized_name",
    "dataset_id",
)
_SNAPSHOT_ENTITY_COMPARE_FIELDS = tuple(
    field for field in _ENTITY_COMPARE_FIELDS if field != "embedding"
)
_EDGE_COMPARE_FIELDS = (
    "edge_key",
    "start_id",
    "end_id",
    "occurrence_count",
    "description",
    "keywords",
    "average_weight",
    "source_shards_json",
    "evidence_count",
    "dataset_id",
)


def _compare_records(
    keys: Sequence[str],
    expected: dict[str, dict[str, Any]],
    actual: dict[str, dict[str, Any]],
    fields: Sequence[str],
) -> list[dict[str, Any]]:
    mismatches: list[dict[str, Any]] = []
    for key in keys:
        expected_record = expected.get(key)
        actual_record = actual.get(key)
        if expected_record is None:
            if actual_record is not None:
                mismatches.append({"key": key, "reason": "expected_absent"})
            continue
        if actual_record is None:
            mismatches.append({"key": key, "reason": "missing"})
            continue
        differing = _differing_fields(expected_record, actual_record, fields)
        if differing:
            mismatches.append(
                {
                    "key": key,
                    "reason": "field_mismatch",
                    "fields": differing,
                }
            )
    return mismatches


def _differing_fields(
    expected_record: dict[str, Any],
    actual_record: dict[str, Any],
    fields: Sequence[str],
) -> list[str]:
    return [
        field
        for field in fields
        if _normalized_property(_expected_compare_value(expected_record, field))
        != _normalized_property(actual_record.get(field))
    ]


def _snapshot_keywords(value: object) -> str:
    if value is None:
        return ""
    return "<SEP>".join(sorted(str(value).split("<SEP>")))


def _normalized_property(value: object) -> object:
    if value is None or value == "":
        return ""
    if isinstance(value, int | float):
        return float(value)
    if isinstance(value, (list, tuple)):
        return [str(item) for item in value]
    if isinstance(value, dict):
        return {str(key): str(item) for key, item in value.items()}
    return str(value)


def _expected_compare_value(record: dict[str, Any], field: str) -> object:
    if field == "normalized_source_id" and field not in record:
        return _normalize_lookup(str(record.get("source_id") or ""))
    if field == "normalized_name" and field not in record:
        return _normalize_lookup(
            str(record.get("name") or record.get("source_id") or "")
        )
    return record.get(field)
