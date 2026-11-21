"""Deterministic offline R1-R3 retrieval evaluation over a frozen 06 snapshot."""

from __future__ import annotations

import hashlib
import json
import math
import os
import random
import re
import shutil
import sqlite3
import tempfile
import time
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, cast

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel, ConfigDict, Field

from lightrag_graph_platform.io import (
    loads_json_strict,
    sha256_file,
    write_json_atomic,
)

RunGroup = Literal["R0", "R1", "R2", "R3"]
EvidenceSource = Literal["text", "graph", "community"]

_CANONICAL_CATEGORIES = {
    "exact_alias",
    "isolated_leaf",
    "local_relation",
    "multi_hop",
    "global",
    "unanswerable",
}
_REQUIRED_FROZEN = {
    "aliases.parquet",
    "chunks.parquet",
    "entities.parquet",
    "relationships.parquet",
    "evidence_refs.parquet",
}
_REQUIRED_HIERARCHY = {
    "community_membership.parquet",
    "hierarchy_nodes.parquet",
}
_TOKEN = re.compile(r"[^\W_]+", re.UNICODE)


class RagEvaluationError(ValueError):
    """A safe, actionable failure in the offline evaluation workflow."""


class Budgets(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    context_candidates: int = Field(default=100, ge=1, le=500)
    text_candidates: int = Field(default=50, ge=1, le=250)
    graph_candidates: int = Field(default=50, ge=1, le=250)
    context_tokens: int = Field(default=8000, ge=1, le=100_000)
    timeout_ms: int = Field(default=5000, ge=1, le=60_000)


class RagCase(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    query_id: str = Field(min_length=1, max_length=128)
    query: str = Field(min_length=1, max_length=300)
    category: str
    split: Literal["dev", "test"]
    answerable: bool = True
    expected_evidence_refs: tuple[str, ...] = ()
    expected_entity_ids: tuple[str, ...] = ()
    cluster_id: str | None = Field(default=None, min_length=1, max_length=128)


class ExternalRetrievalResult(BaseModel):
    """A version-frozen row from an upstream R0 retrieval run."""

    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    query_id: str = Field(min_length=1, max_length=128)
    evidence_refs: tuple[str, ...]
    entity_ids: tuple[str, ...]
    context_tokens: int = Field(ge=0)
    latency_ms: float = Field(ge=0.0)
    timed_out: bool = False


@dataclass(frozen=True)
class ValidatedInputs:
    frozen_dir: Path
    hierarchy_dir: Path
    questions: Path
    groups: tuple[RunGroup, ...]
    budgets: Budgets
    dataset_id: str
    graph_version: str
    hierarchy_version: str
    shard_id: str
    snapshot_id: str
    source_hashes: dict[str, str]
    questions_bytes: bytes
    r0_results_bytes: bytes | None
    r0_results_path: Path | None
    r0_results: tuple[ExternalRetrievalResult, ...]


@dataclass(frozen=True)
class Candidate:
    evidence_ref: str
    source: EvidenceSource
    score: float
    tokens: int
    sources: tuple[EvidenceSource, ...] = ()


@dataclass(frozen=True)
class RetrievalResult:
    evidence: list[Candidate]
    entity_ids: list[str]
    context_tokens: int
    latency_ms: float
    timed_out: bool


def run_rag_evaluation(config_path: Path, output: Path) -> dict[str, Any]:
    """Run validated R1-R3 retrieval and write an immutable experiment directory."""
    if output.exists():
        raise RagEvaluationError("output already exists")
    inputs, cases = load_rag_evaluation(config_path)
    output.parent.mkdir(parents=True, exist_ok=True)
    staging = output.with_name(f".{output.name}.{os.getpid()}.tmp")
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir()
    try:
        with tempfile.TemporaryDirectory(prefix="phagerag-rag-eval-") as scratch:
            database = Path(scratch) / "index.sqlite3"
            index = _RetrievalIndex(inputs, database)
            index.build()
            try:
                if inputs.r0_results:
                    index.validate_external_results(inputs.r0_results)
                results = index.evaluate(iter(cases))
            finally:
                index.close()
        if inputs.r0_results:
            results = _r0_rows(inputs, cases) + results
        metrics = _metrics(inputs, cases, results)
        (staging / "queries.jsonl").write_bytes(inputs.questions_bytes)
        if inputs.r0_results_bytes is not None:
            (staging / "r0_results.jsonl").write_bytes(inputs.r0_results_bytes)
        _write_json_lines(staging / "query_results.jsonl", metrics.pop("_rows"))
        write_json_atomic(
            staging / "run_config.json",
            {
                "schema_version": 1,
                "dataset_id": inputs.dataset_id,
                "graph_version": inputs.graph_version,
                "hierarchy_version": inputs.hierarchy_version,
                "shard_id": inputs.shard_id,
                "snapshot_id": inputs.snapshot_id,
                "groups": inputs.groups,
                "budgets": inputs.budgets.model_dump(),
                "source_hashes": inputs.source_hashes,
            },
        )
        write_json_atomic(staging / "metrics.json", metrics)
        artifact_names = [
            "queries.jsonl",
            "query_results.jsonl",
            "run_config.json",
            "metrics.json",
        ]
        if inputs.r0_results_path is not None:
            artifact_names.insert(1, "r0_results.jsonl")
        artifact_hashes = {
            name: sha256_file(staging / name)
            for name in artifact_names
        }
        write_json_atomic(
            staging / "manifest.json",
            {
                "schema_version": 1,
                "status": "complete",
                "graph_version": inputs.graph_version,
                "hierarchy_version": inputs.hierarchy_version,
                "artifacts": artifact_hashes,
            },
        )
        if output.exists():
            raise RagEvaluationError("output already exists")
        staging.rename(output)
        return metrics
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise


def load_rag_evaluation(config_path: Path) -> tuple[ValidatedInputs, list[RagCase]]:
    config, config_sha256 = _read_mapping_with_hash(config_path, "evaluation config")
    if config.get("schema_version") != 1:
        raise RagEvaluationError("evaluation config schema_version must be 1")
    frozen_dir = _required_path(config, "frozen_dir", config_path.parent)
    hierarchy_dir = _required_path(config, "hierarchy_dir", config_path.parent)
    questions = _required_path(config, "questions", config_path.parent)
    groups_value = config.get("groups")
    if not isinstance(groups_value, list) or not groups_value:
        raise RagEvaluationError("groups must be a nonempty list")
    groups: list[RunGroup] = []
    for value in groups_value:
        if value not in {"R0", "R1", "R2", "R3"}:
            raise RagEvaluationError("groups may contain only R0, R1, R2, and R3")
        group = cast(RunGroup, value)
        if group in groups:
            raise RagEvaluationError("groups must not contain duplicates")
        groups.append(group)
    try:
        budgets = Budgets.model_validate(config.get("budgets", {}))
    except ValueError as error:
        raise RagEvaluationError("invalid evaluation budgets") from error
    if budgets.text_candidates + budgets.graph_candidates > budgets.context_candidates:
        raise RagEvaluationError("text and graph candidate budgets exceed the context budget")

    hierarchy_manifest_path = hierarchy_dir / "manifest.json"
    hierarchy_manifest, hierarchy_manifest_sha256 = _read_mapping_with_hash(
        hierarchy_manifest_path,
        "hierarchy manifest",
    )
    if hierarchy_manifest.get("schema_version") != 1:
        raise RagEvaluationError("unsupported hierarchy manifest")
    if hierarchy_manifest.get("status") != "validated_offline":
        raise RagEvaluationError("hierarchy artifact is not validated offline")
    try:
        dataset_id = _string_field(hierarchy_manifest, "dataset_id")
        graph_version = _string_field(hierarchy_manifest, "graph_version")
        hierarchy_version = _string_field(hierarchy_manifest, "hierarchy_version")
        hierarchy_shard_id = _string_field(hierarchy_manifest, "shard_id")
        snapshot_id = _string_field(hierarchy_manifest, "snapshot_id")
    except RagEvaluationError as error:
        raise RagEvaluationError("hierarchy manifest identity is incomplete") from error
    frozen_manifest_path = _frozen_manifest_path(hierarchy_dir, frozen_dir)
    frozen_manifest_hash = sha256_file(frozen_manifest_path)
    if hierarchy_manifest.get("frozen_manifest_sha256") != frozen_manifest_hash:
        raise RagEvaluationError("hierarchy frozen manifest hash mismatch")
    frozen_manifest, verified_frozen_manifest_hash = _read_mapping_with_hash(
        frozen_manifest_path,
        "frozen manifest",
    )
    if verified_frozen_manifest_hash != frozen_manifest_hash:
        raise RagEvaluationError("frozen manifest changed during validation")
    if frozen_manifest.get("schema_version") != 1:
        raise RagEvaluationError("unsupported frozen manifest")
    frozen_identity = {
        "dataset_id": frozen_manifest.get("dataset_id"),
        "graph_version": frozen_manifest.get("graph_version"),
        "snapshot_id": frozen_manifest.get("snapshot_id"),
    }
    if frozen_identity != {
        "dataset_id": dataset_id,
        "graph_version": graph_version,
        "snapshot_id": snapshot_id,
    }:
        raise RagEvaluationError("frozen and hierarchy identities do not match")
    shard_id = _string_field(frozen_manifest, "shard_id")
    if hierarchy_shard_id != shard_id:
        raise RagEvaluationError("frozen and hierarchy shard identities do not match")
    source_hashes: dict[str, str] = {
        "evaluation-config.json": config_sha256,
        "frozen/manifest.json": frozen_manifest_hash,
        "hierarchy/manifest.json": hierarchy_manifest_sha256,
    }
    _validate_artifacts(
        frozen_dir,
        frozen_manifest,
        _REQUIRED_FROZEN,
        "frozen artifact hash mismatch",
        source_hashes,
        "frozen",
    )
    _validate_artifacts(
        hierarchy_dir,
        hierarchy_manifest,
        _REQUIRED_HIERARCHY,
        "hierarchy artifact hash mismatch",
        source_hashes,
        "hierarchy",
    )
    cases, questions_bytes = _load_cases(questions, shard_id)
    questions_sha256 = hashlib.sha256(questions_bytes).hexdigest()
    source_hashes["questions.jsonl"] = questions_sha256
    if "R0" in groups:
        bound_questions = config.get("r0_results_question_set_sha256")
        if (
            not isinstance(bound_questions, str)
            or re.fullmatch(r"[0-9a-f]{64}", bound_questions) is None
            or bound_questions != questions_sha256
        ):
            raise RagEvaluationError(
                "r0_results_question_set_sha256 must match the frozen question set"
            )
    r0_results_path = (
        _required_path(config, "r0_results", config_path.parent)
        if "R0" in groups
        else None
    )
    if r0_results_path is not None:
        r0_results, r0_results_bytes = _load_r0_results(
            r0_results_path,
            cases,
            shard_id,
            budgets,
        )
    else:
        r0_results = ()
        r0_results_bytes = None
    if r0_results_bytes is not None:
        source_hashes["r0_results.jsonl"] = hashlib.sha256(
            r0_results_bytes
        ).hexdigest()
    return (
        ValidatedInputs(
            frozen_dir=frozen_dir,
            hierarchy_dir=hierarchy_dir,
            questions=questions,
            groups=tuple(groups),
            budgets=budgets,
            dataset_id=dataset_id,
            graph_version=graph_version,
            hierarchy_version=hierarchy_version,
            shard_id=shard_id,
            snapshot_id=snapshot_id,
            source_hashes=source_hashes,
            questions_bytes=questions_bytes,
            r0_results_bytes=r0_results_bytes,
            r0_results_path=r0_results_path,
            r0_results=r0_results,
        ),
        cases,
    )


class _RetrievalIndex:
    def __init__(self, inputs: ValidatedInputs, path: Path) -> None:
        self.inputs = inputs
        self.connection = sqlite3.connect(path)
        self.connection.row_factory = sqlite3.Row

    def build(self) -> None:
        connection = self.connection
        connection.executescript(
            """
            PRAGMA journal_mode=OFF;
            PRAGMA synchronous=OFF;
            CREATE TABLE chunks (
              chunk_id TEXT PRIMARY KEY, document_id TEXT, content TEXT,
              tokens INTEGER, text_sha256 TEXT
            );
            CREATE VIRTUAL TABLE chunk_fts USING fts5(
              chunk_id UNINDEXED, content, tokenize='unicode61'
            );
            CREATE TABLE entities (
              entity_id TEXT PRIMARY KEY, normalized_entity_id TEXT,
              source_id TEXT, normalized_source_id TEXT,
              name TEXT, normalized_name TEXT,
              entity_type TEXT, description TEXT
            );
            CREATE VIRTUAL TABLE entity_fts USING fts5(
              entity_id UNINDEXED, name, description, tokenize='unicode61'
            );
            CREATE TABLE relationships (
              edge_id TEXT PRIMARY KEY, source_id TEXT, target_id TEXT
            );
            CREATE INDEX relationship_source ON relationships(source_id, edge_id);
            CREATE INDEX relationship_target ON relationships(target_id, edge_id);
            CREATE TABLE evidence_refs (
              object_kind TEXT, object_key TEXT, chunk_id TEXT, status TEXT
            );
            CREATE INDEX evidence_object ON evidence_refs(object_kind, object_key);
            CREATE INDEX evidence_chunk ON evidence_refs(chunk_id);
            CREATE TABLE communities (
              group_id TEXT, entity_id TEXT, degree INTEGER, core_number INTEGER
            );
            CREATE INDEX community_entity ON communities(entity_id);
            CREATE INDEX community_group ON communities(group_id, entity_id);
            CREATE TABLE aliases (
              entity_id TEXT, alias TEXT, normalized_alias TEXT,
              source TEXT, relationship TEXT,
              confidence REAL, review_status TEXT
            );
            CREATE INDEX alias_normalized ON aliases(normalized_alias);
            CREATE TABLE groups (
              group_id TEXT PRIMARY KEY
            );
            """
        )
        self._load_chunks()
        self._load_entities()
        self._load_relationships()
        self._load_evidence()
        self._load_communities()
        self._load_aliases()
        connection.commit()
        connection.execute("ANALYZE")

    def close(self) -> None:
        self.connection.close()

    def evaluate(self, cases: Iterable[RagCase]) -> list[dict[str, Any]]:
        case_list = list(cases)
        self._validate_gold_references(case_list)
        rows: list[dict[str, Any]] = []
        for case in case_list:
            for group in self.inputs.groups:
                if group == "R0":
                    continue
                result = self.retrieve(case, group)
                expected_evidence = set(case.expected_evidence_refs)
                expected_entities = set(case.expected_entity_ids)
                top_evidence = {candidate.evidence_ref for candidate in result.evidence[:10]}
                top_entities = set(result.entity_ids[:10])
                rows.append(
                    {
                        "query_id": case.query_id,
                        "query": case.query,
                        "category": case.category,
                        "split": case.split,
                        "cluster_id": case.cluster_id,
                        "answerable": case.answerable,
                        "group": group,
                        "retrieved_evidence_refs": [
                            candidate.evidence_ref for candidate in result.evidence
                        ],
                        "retrieved_sources": [candidate.source for candidate in result.evidence],
                        "retrieved_channels": [
                            list(candidate.sources or (candidate.source,))
                            for candidate in result.evidence
                        ],
                        "retrieved_entity_ids": result.entity_ids,
                        "expected_evidence_refs": list(case.expected_evidence_refs),
                        "expected_entity_ids": list(case.expected_entity_ids),
                        "evidence_recall_at_10": (
                            len(top_evidence & expected_evidence) / len(expected_evidence)
                            if expected_evidence
                            else 0.0
                        ),
                        "entity_recall_at_10": (
                            len(top_entities & expected_entities) / len(expected_entities)
                            if expected_entities
                            else 0.0
                        ),
                        "evidence_mrr_at_10": _mrr(result.evidence, expected_evidence, 10),
                        "evidence_ndcg_at_10": _ndcg(result.evidence, expected_evidence, 10),
                        "retrieval_empty": not result.evidence,
                        "correct_abstention": case.answerable is False
                        and not result.evidence
                        and not result.timed_out,
                        "context_tokens": result.context_tokens,
                        "latency_ms": round(result.latency_ms, 3),
                        "timed_out": result.timed_out,
                        "source_budgets": _source_budget(group, self.inputs.budgets),
                    }
                )
        return rows

    def validate_external_results(
        self,
        results: Sequence[ExternalRetrievalResult],
    ) -> None:
        for result in results:
            for evidence_ref in result.evidence_refs:
                _, _, chunk_id = evidence_ref.partition(":")
                row = self.connection.execute(
                    "SELECT 1 FROM chunks WHERE chunk_id = ?",
                    (chunk_id,),
                ).fetchone()
                if row is None:
                    raise RagEvaluationError(
                        f"R0 evidence reference for {result.query_id} "
                        "is absent from frozen chunks"
                    )
            for entity_id in result.entity_ids:
                row = self.connection.execute(
                    "SELECT 1 FROM entities WHERE entity_id = ?",
                    (entity_id,),
                ).fetchone()
                if row is None:
                    raise RagEvaluationError(
                        f"R0 entity ID for {result.query_id} "
                        "is absent from frozen entities"
                    )

    def retrieve(self, case: RagCase, group: RunGroup) -> RetrievalResult:
        started = time.perf_counter()
        deadline = started + self.inputs.budgets.timeout_ms / 1000.0
        budgets = _source_budget(group, self.inputs.budgets)
        text_candidates = self._text_candidates(case.query)
        graph_entities: list[str] = []
        graph_candidates: list[Candidate] = []
        community_entities: list[str] = []
        community_candidates: list[Candidate] = []
        if budgets["graph"] and time.perf_counter() < deadline:
            graph_entities, graph_candidates = self._graph_candidates(case.query)
        if budgets["community"] and time.perf_counter() < deadline:
            community_entities, community_candidates = self._community_candidates(
                case.query,
                graph_entities,
            )
        candidates = _assemble_candidates(
            text_candidates,
            graph_candidates,
            community_candidates,
            budgets,
            self.inputs.budgets,
        )
        elapsed = time.perf_counter() - started
        timed_out = elapsed >= self.inputs.budgets.timeout_ms / 1000.0
        entity_ids = _deduplicate(graph_entities + community_entities)[
            : self.inputs.budgets.context_candidates
        ]
        context_tokens = sum(candidate.tokens for candidate in candidates)
        return RetrievalResult(
            evidence=candidates,
            entity_ids=entity_ids,
            context_tokens=context_tokens,
            latency_ms=elapsed * 1000,
            timed_out=timed_out,
        )

    def _text_candidates(self, query: str) -> list[Candidate]:
        match = _fts_query(query)
        if match is None:
            return []
        rows = self.connection.execute(
            """
            SELECT chunk_id, bm25(chunk_fts) AS score, tokens
            FROM chunk_fts JOIN chunks USING(chunk_id)
            WHERE chunk_fts MATCH ?
            ORDER BY score, chunk_id
            LIMIT ?
            """,
            (match, self.inputs.budgets.text_candidates),
        ).fetchall()
        return [
            Candidate(
                evidence_ref=f"{self.inputs.shard_id}:{row['chunk_id']}",
                source="text",
                score=-float(row["score"]),
                tokens=int(row["tokens"]),
            )
            for row in rows
        ]

    def _graph_candidates(self, query: str) -> tuple[list[str], list[Candidate]]:
        matched = self._entity_seed_ids(query)
        graph_entities = list(matched)
        evidence_chunks: list[str] = []
        for entity_id in matched:
            evidence_chunks.extend(self._object_chunks("entity", entity_id))
            edge_rows = self.connection.execute(
                """
                SELECT edge_id, target_id FROM relationships
                WHERE source_id = ?
                UNION ALL
                SELECT edge_id, source_id AS target_id FROM relationships
                WHERE target_id = ?
                ORDER BY edge_id
                """,
                (entity_id, entity_id),
            ).fetchall()
            for edge in edge_rows:
                neighbor_id = str(edge["target_id"])
                graph_entities.append(neighbor_id)
                evidence_chunks.extend(self._object_chunks("relation", str(edge["edge_id"])))
                evidence_chunks.extend(self._object_chunks("entity", neighbor_id))
        graph_entities = _deduplicate(graph_entities)
        candidates = self._chunk_candidates(evidence_chunks, "graph")
        return graph_entities, candidates[: self.inputs.budgets.graph_candidates]

    def _entity_seed_ids(self, query: str) -> list[str]:
        normalized = _normalize_lookup(query)
        exact_rows = self.connection.execute(
            """
            SELECT entity_id, 0 AS rank
            FROM entities
            WHERE normalized_entity_id = ?
               OR normalized_source_id = ?
               OR normalized_name = ?
            ORDER BY entity_id
            LIMIT 10
            """,
            (normalized, normalized, normalized),
        ).fetchall()
        alias_rows = self.connection.execute(
            """
            SELECT entity_id, confidence, alias, source
            FROM aliases
            WHERE review_status = 'approved' AND normalized_alias = ?
            ORDER BY confidence DESC, alias, source, entity_id
            LIMIT 10
            """,
            (normalized,),
        ).fetchall()
        match = _fts_query(query)
        fulltext_rows = (
            self.connection.execute(
                """
                SELECT entity_id, bm25(entity_fts) AS score
                FROM entity_fts
                WHERE entity_fts MATCH ?
                ORDER BY score, entity_id
                LIMIT 10
                """,
                (match,),
            ).fetchall()
            if match is not None
            else []
        )
        ranked_lists = [
            (3.0, [str(row["entity_id"]) for row in exact_rows]),
            (2.5, [str(row["entity_id"]) for row in alias_rows]),
            (1.0, [str(row["entity_id"]) for row in fulltext_rows]),
        ]
        return _weighted_rrf_ids(ranked_lists)

    def _community_candidates(
        self, query: str, graph_entities: Sequence[str]
    ) -> tuple[list[str], list[Candidate]]:
        groups: dict[str, float] = defaultdict(float)
        for entity_id in graph_entities:
            row = self.connection.execute(
                "SELECT group_id FROM communities WHERE entity_id = ?",
                (entity_id,),
            ).fetchone()
            if row is not None:
                groups[str(row["group_id"])] += 1.0
        if not groups:
            match = _fts_query(query)
            if match is None:
                return [], []
            rows = self.connection.execute(
                """
                SELECT entity_id, bm25(entity_fts) AS score
                FROM entity_fts
                WHERE entity_fts MATCH ?
                ORDER BY score, entity_id
                LIMIT 20
                """,
                (match,),
            ).fetchall()
            for row in rows:
                group = self.connection.execute(
                    "SELECT group_id FROM communities WHERE entity_id = ?",
                    (row["entity_id"],),
                ).fetchone()
                if group is not None:
                    groups[str(group["group_id"])] += -float(row["score"])
        ordered = sorted(groups, key=lambda group_id: (-groups[group_id], group_id))
        entity_ids: list[str] = []
        chunks: list[str] = []
        for group_id in ordered:
            member_rows = self.connection.execute(
                """
                SELECT entity_id FROM communities
                WHERE group_id = ?
                ORDER BY degree DESC, entity_id
                LIMIT 500
                """,
                (group_id,),
            ).fetchall()
            members = [str(row["entity_id"]) for row in member_rows]
            entity_ids.extend(members)
            for entity_id in members:
                chunks.extend(self._object_chunks("entity", entity_id))
                edge_rows = self.connection.execute(
                    """
                    SELECT edge_id FROM relationships WHERE source_id = ?
                    UNION ALL
                    SELECT edge_id FROM relationships WHERE target_id = ?
                    ORDER BY edge_id
                    """,
                    (entity_id, entity_id),
                ).fetchall()
                for edge in edge_rows:
                    chunks.extend(self._object_chunks("relation", str(edge["edge_id"])))
            if len(chunks) >= _source_budget("R3", self.inputs.budgets)["community"]:
                break
        candidates = self._chunk_candidates(chunks, "community")
        community_budget = _source_budget("R3", self.inputs.budgets)["community"]
        return _deduplicate(entity_ids), candidates[:community_budget]

    def _object_chunks(self, kind: str, key: str) -> list[str]:
        rows = self.connection.execute(
            """
            SELECT DISTINCT chunk_id FROM evidence_refs
            WHERE object_kind = ? AND object_key = ? AND status = 'resolved'
            ORDER BY chunk_id
            """,
            (kind, key),
        ).fetchall()
        return [str(row["chunk_id"]) for row in rows]

    def _chunk_candidates(
        self, chunk_ids: Sequence[str], source: EvidenceSource
    ) -> list[Candidate]:
        ordered = _deduplicate(chunk_ids)
        if not ordered:
            return []
        rows: list[Candidate] = []
        for chunk_id in ordered:
            row = self.connection.execute(
                "SELECT tokens FROM chunks WHERE chunk_id = ?",
                (chunk_id,),
            ).fetchone()
            if row is not None:
                rows.append(
                    Candidate(
                        evidence_ref=f"{self.inputs.shard_id}:{chunk_id}",
                        source=source,
                        score=-float(len(rows)),
                        tokens=int(row["tokens"]),
                    )
                )
        return rows

    def _load_chunks(self) -> None:
        table = pq.read_table(self.inputs.frozen_dir / "chunks.parquet")
        batch: list[dict[str, Any]] = []
        for record in table.to_pylist():
            if record["status"] != "processed":
                continue
            token_count = int(record["tokens"])
            if token_count < 0:
                raise RagEvaluationError("frozen chunk token count must be nonnegative")
            content = str(record["content"])
            expected_hash = str(record["text_sha256"])
            if hashlib.sha256(content.encode()).hexdigest() != expected_hash:
                raise RagEvaluationError("frozen chunk text hash mismatch")
            batch.append(
                {
                    "chunk_id": str(record["chunk_id"]),
                    "document_id": str(record["document_id"]),
                    "content": content,
                    "tokens": token_count,
                    "text_sha256": expected_hash,
                }
            )
        self.connection.executemany(
            """
            INSERT INTO chunks(chunk_id, document_id, content, tokens, text_sha256)
            VALUES (:chunk_id, :document_id, :content, :tokens, :text_sha256)
            """,
            batch,
        )
        self.connection.execute(
            """
            INSERT INTO chunk_fts(rowid, chunk_id, content)
            SELECT rowid, chunk_id, content FROM chunks
            """
        )

    def _load_entities(self) -> None:
        table = pq.read_table(self.inputs.frozen_dir / "entities.parquet")
        for record in table.to_pylist():
            entity_id = str(record["entity_id"])
            source_id = str(record["source_id"])
            name = str(record["name"])
            self.connection.execute(
                """
                INSERT INTO entities(
                  entity_id, normalized_entity_id, source_id, normalized_source_id,
                  name, normalized_name, entity_type, description
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    entity_id,
                    _normalize_lookup(entity_id),
                    source_id,
                    _normalize_lookup(source_id),
                    name,
                    _normalize_lookup(name),
                    str(record["entity_type"]),
                    "",
                ),
            )
        self.connection.execute(
            """
            INSERT INTO entity_fts(rowid, entity_id, name, description)
            SELECT rowid, entity_id, name, description FROM entities
            """
        )

    def _load_relationships(self) -> None:
        table = pq.read_table(self.inputs.frozen_dir / "relationships.parquet")
        self.connection.executemany(
            "INSERT INTO relationships(edge_id, source_id, target_id) VALUES (?, ?, ?)",
            (
                (str(record["edge_id"]), str(record["source_id"]), str(record["target_id"]))
                for record in table.to_pylist()
            ),
        )

    def _load_evidence(self) -> None:
        table = pq.read_table(self.inputs.frozen_dir / "evidence_refs.parquet")
        self.connection.executemany(
            """
            INSERT INTO evidence_refs(object_kind, object_key, chunk_id, status)
            VALUES (?, ?, ?, ?)
            """,
            (
                (
                    str(record["object_kind"]),
                    str(record["object_key"]),
                    str(record["chunk_id"]),
                    str(record["status"]),
                )
                for record in table.to_pylist()
            ),
        )

    def _load_communities(self) -> None:
        table = pq.read_table(self.inputs.hierarchy_dir / "community_membership.parquet")
        self.connection.executemany(
            """
            INSERT INTO communities(group_id, entity_id, degree, core_number)
            VALUES (?, ?, ?, ?)
            """,
            (
                (
                    str(record["leaf_id"]),
                    str(record["entity_id"]),
                    int(record["degree"]),
                    int(record["core_number"]),
                )
                for record in table.to_pylist()
            ),
        )
        self.connection.execute(
            "INSERT INTO groups(group_id) SELECT DISTINCT group_id FROM communities"
        )

    def _load_aliases(self) -> None:
        table = pq.read_table(self.inputs.frozen_dir / "aliases.parquet")
        self.connection.executemany(
            """
            INSERT INTO aliases(
              entity_id, alias, normalized_alias, source, relationship,
              confidence, review_status
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                (
                    str(record["entity_key"]),
                    str(record["alias"]),
                    _normalize_lookup(str(record["alias"])),
                    str(record["source"]),
                    str(record["relationship"]),
                    float(record["confidence"]),
                    str(record["review_status"]),
                )
                for record in table.to_pylist()
            ),
        )

    def _validate_gold_references(self, cases: Sequence[RagCase]) -> None:
        for case in cases:
            for evidence_ref in case.expected_evidence_refs:
                _, _, chunk_id = evidence_ref.partition(":")
                row = self.connection.execute(
                    "SELECT 1 FROM chunks WHERE chunk_id = ?",
                    (chunk_id,),
                ).fetchone()
                if row is None:
                    raise RagEvaluationError(
                        f"gold evidence for {case.query_id} is absent from frozen chunks"
                    )
            for entity_id in case.expected_entity_ids:
                row = self.connection.execute(
                    "SELECT 1 FROM entities WHERE entity_id = ?",
                    (entity_id,),
                ).fetchone()
                if row is None:
                    raise RagEvaluationError(
                        f"gold entity for {case.query_id} is absent from frozen entities"
                    )


def _metrics(
    inputs: ValidatedInputs,
    cases: Sequence[RagCase],
    rows: list[dict[str, Any]],
) -> dict[str, Any]:
    group_rows: dict[str, dict[str, Any]] = {}
    for group in inputs.groups:
        selections = [row for row in rows if row["group"] == group]
        group_rows[group] = {
            "source_budgets": _source_budget(group, inputs.budgets),
            "metrics": _aggregate(selections),
            "queries": selections,
        }
    comparisons: dict[str, Any] = {}
    for left, right in (("R1", "R0"), ("R2", "R1"), ("R3", "R2")):
        if left in group_rows and right in group_rows:
            left_metrics = group_rows[left]["metrics"]
            right_metrics = group_rows[right]["metrics"]
            comparisons[f"{left}_minus_{right}"] = {
                "evidence_recall_at_10": round(
                    left_metrics["evidence_recall_at_10"]
                    - right_metrics["evidence_recall_at_10"],
                    6,
                ),
                "entity_recall_at_10": round(
                    left_metrics["entity_recall_at_10"]
                    - right_metrics["entity_recall_at_10"],
                    6,
                ),
                "context_tokens": round(
                    left_metrics["mean_context_tokens"] - right_metrics["mean_context_tokens"],
                    3,
                ),
            }
    gate = _gate(cases, rows, group_rows)
    return {
        "schema_version": 1,
        "status": "complete",
        "dataset_id": inputs.dataset_id,
        "graph_version": inputs.graph_version,
        "hierarchy_version": inputs.hierarchy_version,
        "ranking_method": "weighted_rrf",
        "groups": group_rows,
        "comparisons": comparisons,
        "gate": gate,
        "_rows": rows,
    }


def _aggregate(rows: Sequence[dict[str, Any]]) -> dict[str, Any]:
    if not rows:
        return {
            "queries": 0,
            "evidence_recall_at_10": 0.0,
            "entity_recall_at_10": 0.0,
            "evidence_mrr_at_10": 0.0,
            "evidence_ndcg_at_10": 0.0,
            "correct_abstention_rate": 0.0,
            "retrieval_empty_rate": 0.0,
            "mean_context_tokens": 0.0,
            "latency_p50_ms": 0.0,
            "latency_p95_ms": 0.0,
            "timed_out_rate": 0.0,
            "text": _source_aggregate(rows, "text"),
            "graph": _source_aggregate(rows, "graph"),
            "community": _source_aggregate(rows, "community"),
        }
    answerable = [row for row in rows if row["answerable"]]
    unanswerable = [row for row in rows if not row["answerable"]]
    return {
        "queries": len(rows),
        "evidence_recall_at_10": _mean(answerable, "evidence_recall_at_10"),
        "entity_recall_at_10": _mean(answerable, "entity_recall_at_10"),
        "evidence_mrr_at_10": _mean(answerable, "evidence_mrr_at_10"),
        "evidence_ndcg_at_10": _mean(answerable, "evidence_ndcg_at_10"),
        "correct_abstention_rate": _mean(unanswerable, "correct_abstention"),
        "retrieval_empty_rate": _mean(answerable, "retrieval_empty"),
        "mean_context_tokens": _mean(rows, "context_tokens"),
        "latency_p50_ms": _percentile([float(row["latency_ms"]) for row in rows], 0.50),
        "latency_p95_ms": _percentile([float(row["latency_ms"]) for row in rows], 0.95),
        "timed_out_rate": _mean(rows, "timed_out"),
        "text": _source_aggregate(answerable, "text"),
        "graph": _source_aggregate(answerable, "graph"),
        "community": _source_aggregate(answerable, "community"),
    }


def _source_aggregate(rows: Sequence[dict[str, Any]], source: EvidenceSource) -> dict[str, float]:
    if not rows:
        return {
            "evidence_recall_at_10": 0.0,
            "query_contribution_rate": 0.0,
        }
    recalls: list[float] = []
    contributed: list[float] = []
    for row in rows:
        expected = set(row["expected_evidence_refs"])
        channels = row.get("retrieved_channels") or [
            [item] for item in row.get("retrieved_sources", [])
        ]
        retrieved = _deduplicate(
            reference
            for reference, candidate_sources in zip(
                row["retrieved_evidence_refs"],
                channels,
                strict=False,
            )
            if source in candidate_sources
        )
        recalls.append(
            len(set(retrieved[:10]).intersection(expected)) / len(expected)
            if expected
            else 0.0
        )
        contributed.append(float(bool(retrieved[:10])))
    return {
        "evidence_recall_at_10": _mean(
            [{"value": value} for value in recalls],
            "value",
        ),
        "query_contribution_rate": _mean(
            [{"value": value} for value in contributed],
            "value",
        ),
    }


def _gate(
    cases: Sequence[RagCase],
    rows: list[dict[str, Any]],
    groups: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    if "R2" not in groups or "R3" not in groups:
        return {"status": "not_applicable", "reasons": ["R2 and R3 are both required"]}
    eligible_categories = {"global", "multi_hop"}
    eligible_cases = [
        case
        for case in cases
        if case.split == "test" and case.category in eligible_categories
    ]
    if any(case.cluster_id is None for case in eligible_cases):
        return {
            "status": "insufficient_evidence",
            "minimum_effect": 0.03,
            "reasons": ["eligible test questions require an explicit cluster_id"],
        }
    test_ids = {
        case.query_id
        for case in eligible_cases
    }
    eligible_clusters = {
        case.cluster_id
        for case in eligible_cases
    }
    if len(eligible_clusters) < 16:
        return {
            "status": "insufficient_evidence",
            "minimum_effect": 0.03,
            "reasons": ["fewer than 16 independent eligible test clusters"],
        }
    by_key = {(row["group"], row["query_id"]): row for row in rows}
    differences: dict[str, float] = {}
    for query_id in test_ids:
        differences[query_id] = (
            float(by_key[("R3", query_id)]["evidence_recall_at_10"])
            - float(by_key[("R2", query_id)]["evidence_recall_at_10"])
        )
    lower, upper = _cluster_bootstrap(differences, cases, seed=20261120)
    exact_regressions = _category_regressions(
        rows,
        cases,
        category="exact_alias",
        metric="entity_recall_at_10",
    )
    abstention_regressions = _abstention_regressions(rows, cases)
    reasons: list[str] = []
    coverage_reasons: list[str] = []
    if not any(
        case.split == "test" and case.category == "exact_alias"
        for case in cases
    ):
        coverage_reasons.append("no frozen exact ID or approved Alias test cases")
    if not any(
        case.split == "test"
        and case.category == "unanswerable"
        and not case.answerable
        for case in cases
    ):
        coverage_reasons.append("no frozen unanswerable test cases")
    if lower < 0.03:
        reasons.append("R3 Evidence Recall@10 lower bound is below 0.03")
    if exact_regressions:
        reasons.append("R3 regressed on exact ID or approved Alias cases")
    if abstention_regressions:
        reasons.append("R3 regressed on correct abstention")
    reasons.extend(coverage_reasons)
    status = (
        "insufficient_evidence"
        if coverage_reasons
        else "pass"
        if not reasons
        else "fail"
        if upper < 0.03 or exact_regressions or abstention_regressions
        else "insufficient_evidence"
    )
    return {
        "status": status,
        "eligible_test_queries": len(test_ids),
        "minimum_effect": 0.03,
        "bootstrap_95_lower": round(lower, 6),
        "bootstrap_95_upper": round(upper, 6),
        "exact_alias_regressions": exact_regressions,
        "abstention_regressions": abstention_regressions,
        "reasons": reasons,
    }


def _cluster_bootstrap(
    differences: dict[str, float],
    cases: Sequence[RagCase],
    *,
    seed: int,
) -> tuple[float, float]:
    cluster_for = {
        case.query_id: case.cluster_id
        for case in cases
        if case.cluster_id is not None
    }
    clusters: dict[str, list[float]] = defaultdict(list)
    for query_id, difference in differences.items():
        clusters[cluster_for[query_id]].append(difference)
    keys = sorted(clusters)
    randomizer = random.Random(seed)
    samples: list[float] = []
    for _ in range(2000):
        selected = [randomizer.choice(keys) for _ in keys]
        values = [value for key in selected for value in clusters[key]]
        samples.append(sum(values) / len(values))
    return _percentile(samples, 0.025), _percentile(samples, 0.975)


def _category_regressions(
    rows: Sequence[dict[str, Any]],
    cases: Sequence[RagCase],
    *,
    category: str,
    metric: str,
) -> list[str]:
    eligible = {
        case.query_id
        for case in cases
        if case.category == category and case.split == "test"
    }
    by_key = {(row["group"], row["query_id"]): row for row in rows}
    result: list[str] = []
    for query_id in sorted(eligible):
        r2 = float(by_key.get(("R2", query_id), {}).get(metric, 0.0))
        r3 = float(by_key.get(("R3", query_id), {}).get(metric, 0.0))
        if r3 < r2:
            result.append(query_id)
    return result


def _abstention_regressions(
    rows: Sequence[dict[str, Any]], cases: Sequence[RagCase]
) -> list[str]:
    unanswerable = {
        case.query_id
        for case in cases
        if not case.answerable and case.split == "test"
    }
    by_key = {(row["group"], row["query_id"]): row for row in rows}
    result: list[str] = []
    for query_id in sorted(unanswerable):
        r2 = bool(by_key.get(("R2", query_id), {}).get("correct_abstention", False))
        r3 = bool(by_key.get(("R3", query_id), {}).get("correct_abstention", False))
        if r2 and not r3:
            result.append(query_id)
    return result


def _assemble_candidates(
    text: Sequence[Candidate],
    graph: Sequence[Candidate],
    community: Sequence[Candidate],
    budgets: dict[str, int],
    limits: Budgets,
) -> list[Candidate]:
    ranked_lists = [
        (1.0, text[: budgets["text"]]),
        (1.2, graph[: budgets["graph"]]),
        (1.5, community[: budgets["community"]]),
    ]
    fused = _weighted_rrf_candidates(ranked_lists)
    selected: list[Candidate] = []
    token_count = 0
    for candidate in fused:
        if len(selected) >= limits.context_candidates:
            break
        if token_count + candidate.tokens > limits.context_tokens:
            continue
        selected.append(candidate)
        token_count += candidate.tokens
    return selected


def _source_budget(group: RunGroup, budgets: Budgets) -> dict[str, int]:
    if group == "R0":
        return {"external": 1, "text": 0, "graph": 0, "community": 0}
    if group == "R1":
        return {"text": budgets.text_candidates, "graph": 0, "community": 0}
    if group == "R2":
        return {
            "text": budgets.text_candidates,
            "graph": budgets.graph_candidates,
            "community": 0,
        }
    graph = budgets.graph_candidates // 2
    return {
        "text": budgets.text_candidates,
        "graph": graph,
        "community": budgets.graph_candidates - graph,
    }


def _load_r0_results(
    path: Path,
    cases: Sequence[RagCase],
    shard_id: str,
    budgets: Budgets,
) -> tuple[tuple[ExternalRetrievalResult, ...], bytes]:
    results: dict[str, ExternalRetrievalResult] = {}
    try:
        raw = path.read_bytes()
    except OSError:
        raise RagEvaluationError("r0_results is unavailable") from None
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise RagEvaluationError("r0_results is not UTF-8") from None
    for line_number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            payload = loads_json_strict(line)
            result = ExternalRetrievalResult.model_validate(payload)
        except ValueError:
            raise RagEvaluationError(
                f"invalid r0_results row at line {line_number}"
            ) from None
        if result.query_id in results:
            raise RagEvaluationError("r0_results query IDs must be unique")
        if len(result.evidence_refs) > budgets.context_candidates:
            raise RagEvaluationError(
                "r0_results evidence count exceeds the context budget"
            )
        if result.context_tokens > budgets.context_tokens:
            raise RagEvaluationError(
                "r0_results exceeds the shared context token budget"
            )
        for evidence_ref in result.evidence_refs:
            prefix, separator, chunk_id = evidence_ref.partition(":")
            if not separator or prefix != shard_id or not chunk_id:
                raise RagEvaluationError(
                    "r0_results contains an invalid evidence reference"
                )
        results[result.query_id] = result
    expected_ids = {case.query_id for case in cases}
    actual_ids = set(results)
    if expected_ids.difference(actual_ids):
        raise RagEvaluationError("r0_results is incomplete for the frozen question set")
    if actual_ids.difference(expected_ids):
        raise RagEvaluationError("r0_results contains unknown question IDs")
    return tuple(results[case.query_id] for case in cases), raw


def _r0_rows(
    inputs: ValidatedInputs,
    cases: Sequence[RagCase],
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for case, result in zip(cases, inputs.r0_results, strict=True):
        expected_evidence = set(case.expected_evidence_refs)
        expected_entities = set(case.expected_entity_ids)
        evidence_refs = list(result.evidence_refs)
        entity_ids = list(result.entity_ids)
        candidates = [
            Candidate(
                evidence_ref=evidence_ref,
                source="text",
                score=-float(index),
                tokens=0,
            )
            for index, evidence_ref in enumerate(evidence_refs)
        ]
        rows.append(
            {
                "query_id": case.query_id,
                "query": case.query,
                "category": case.category,
                "split": case.split,
                "cluster_id": case.cluster_id or case.query_id,
                "answerable": case.answerable,
                "group": "R0",
                "retrieved_evidence_refs": evidence_refs,
                "retrieved_sources": ["text" for _ in evidence_refs],
                "retrieved_channels": [["text"] for _ in evidence_refs],
                "retrieved_entity_ids": entity_ids,
                "expected_evidence_refs": list(case.expected_evidence_refs),
                "expected_entity_ids": list(case.expected_entity_ids),
                "evidence_recall_at_10": (
                    len(set(evidence_refs[:10]) & expected_evidence)
                    / len(expected_evidence)
                    if expected_evidence
                    else 0.0
                ),
                "entity_recall_at_10": (
                    len(set(entity_ids[:10]) & expected_entities)
                    / len(expected_entities)
                    if expected_entities
                    else 0.0
                ),
                "evidence_mrr_at_10": _mrr(candidates, expected_evidence, 10),
                "evidence_ndcg_at_10": _ndcg(candidates, expected_evidence, 10),
                "retrieval_empty": not evidence_refs,
                "correct_abstention": (
                    case.answerable is False
                    and not evidence_refs
                    and not result.timed_out
                ),
                "context_tokens": result.context_tokens,
                "latency_ms": round(result.latency_ms, 3),
                "timed_out": result.timed_out,
                "source_budgets": _source_budget("R0", inputs.budgets),
            }
        )
    return rows


def _load_cases(path: Path, shard_id: str) -> tuple[list[RagCase], bytes]:
    result: list[RagCase] = []
    seen: set[str] = set()
    try:
        raw = path.read_bytes()
    except OSError:
        raise RagEvaluationError("question set is unavailable") from None
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise RagEvaluationError("question set is not UTF-8") from None
    for line_number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            payload = loads_json_strict(line)
        except ValueError as error:
            raise RagEvaluationError(
                f"invalid JSON in questions at line {line_number}"
            ) from error
        if not isinstance(payload, dict):
            raise RagEvaluationError(f"question line {line_number} must be an object")
        try:
            case = RagCase.model_validate(payload)
        except ValueError as error:
            raise RagEvaluationError(f"invalid question at line {line_number}") from error
        if case.category not in _CANONICAL_CATEGORIES:
            raise RagEvaluationError(
                f"question {case.query_id} has unsupported category"
            )
        if case.query_id in seen:
            raise RagEvaluationError("question IDs must be unique")
        seen.add(case.query_id)
        if not case.answerable and case.expected_evidence_refs:
            raise RagEvaluationError(
                f"unanswerable question {case.query_id} cannot have gold evidence"
            )
        for evidence_ref in case.expected_evidence_refs:
            prefix, separator, chunk_id = evidence_ref.partition(":")
            if not separator or prefix != shard_id or not chunk_id:
                raise RagEvaluationError(
                    f"question {case.query_id} has an invalid evidence reference"
                )
        result.append(case)
    if not result:
        raise RagEvaluationError("question set is empty")
    cluster_splits: dict[str, set[str]] = defaultdict(set)
    for case in result:
        if case.cluster_id is not None:
            cluster_splits[case.cluster_id].add(case.split)
    crossed = sorted(
        cluster_id
        for cluster_id, splits in cluster_splits.items()
        if len(splits) > 1
    )
    if crossed:
        raise RagEvaluationError(
            f"question cluster crosses dev and test splits: {crossed[0]}"
        )
    return result, raw


def _validate_artifacts(
    root: Path,
    manifest: dict[str, Any],
    required: set[str],
    error_message: str,
    hashes: dict[str, str],
    scope: str,
) -> None:
    entries = manifest.get("files") if "files" in manifest else manifest.get("artifacts")
    if not isinstance(entries, dict):
        raise RagEvaluationError("manifest artifact registry is invalid")
    for name in required:
        entry = entries.get(name)
        expected_hash = (
            entry.get("sha256") if isinstance(entry, dict) else entry
        )
        if not isinstance(expected_hash, str):
            raise RagEvaluationError("manifest artifact registry is incomplete")
        path = root / name
        if not path.is_file() or sha256_file(path) != expected_hash:
            raise RagEvaluationError(error_message)
        if isinstance(entry, dict):
            expected_rows = entry.get("rows")
            if not isinstance(expected_rows, int) or isinstance(expected_rows, bool):
                raise RagEvaluationError("manifest row count is invalid")
            try:
                actual_rows = pq.ParquetFile(path).metadata.num_rows
            except (OSError, pa.ArrowException) as error:
                raise RagEvaluationError("manifest artifact cannot be read") from error
            if actual_rows != expected_rows:
                raise RagEvaluationError("manifest row count mismatch")
        hashes[f"{scope}/{name}"] = expected_hash


def _read_mapping_with_hash(
    path: Path,
    label: str,
) -> tuple[dict[str, Any], str]:
    try:
        raw = path.read_bytes()
        payload = loads_json_strict(raw.decode("utf-8"))
    except (OSError, UnicodeDecodeError, ValueError) as error:
        raise RagEvaluationError(f"{label} is unavailable or invalid") from error
    if not isinstance(payload, dict):
        raise RagEvaluationError(f"{label} must be an object")
    return payload, hashlib.sha256(raw).hexdigest()


def _required_path(config: dict[str, Any], key: str, base: Path) -> Path:
    value = config.get(key)
    if not isinstance(value, str) or not value:
        raise RagEvaluationError(f"{key} must be a nonempty path")
    path = Path(value)
    return path if path.is_absolute() else base / path


def _string_field(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise RagEvaluationError(f"{key} must be a nonempty string")
    return value


def _fts_query(query: str) -> str | None:
    terms = [term.casefold() for term in _TOKEN.findall(query)]
    if not terms:
        return None
    return " OR ".join(f'"{term}"' for term in terms)


def _mrr(candidates: Sequence[Candidate], expected: set[str], limit: int) -> float:
    for index, candidate in enumerate(candidates[:limit], start=1):
        if candidate.evidence_ref in expected:
            return 1.0 / index
    return 0.0


def _ndcg(candidates: Sequence[Candidate], expected: set[str], limit: int) -> float:
    gains = [
        1.0 if candidate.evidence_ref in expected else 0.0
        for candidate in candidates[:limit]
    ]
    dcg = sum(gain / math.log2(index + 2) for index, gain in enumerate(gains))
    ideal = sum(1.0 / math.log2(index + 2) for index in range(min(len(expected), limit)))
    return dcg / ideal if ideal else 0.0


def _deduplicate(values: Iterable[str]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for value in values:
        if value not in seen:
            seen.add(value)
            result.append(value)
    return result


def _normalize_lookup(value: str) -> str:
    return " ".join(value.strip().casefold().split())


def _weighted_rrf_ids(
    ranked_lists: Sequence[tuple[float, Sequence[str]]],
    *,
    rank_constant: int = 60,
) -> list[str]:
    scores: dict[str, float] = defaultdict(float)
    for weight, values in ranked_lists:
        for rank, value in enumerate(_deduplicate(values), start=1):
            scores[value] += weight / (rank_constant + rank)
    return sorted(scores, key=lambda value: (-scores[value], value))


def _weighted_rrf_candidates(
    ranked_lists: Sequence[tuple[float, Sequence[Candidate]]],
    *,
    rank_constant: int = 60,
) -> list[Candidate]:
    scores: dict[str, float] = defaultdict(float)
    channels: dict[str, list[EvidenceSource]] = defaultdict(list)
    tokens: dict[str, int] = {}
    weights: dict[EvidenceSource, float] = {}
    for weight, candidates in ranked_lists:
        if candidates:
            weights[candidates[0].source] = weight
        seen: set[str] = set()
        rank = 0
        for candidate in candidates:
            if candidate.evidence_ref in seen:
                continue
            seen.add(candidate.evidence_ref)
            rank += 1
            scores[candidate.evidence_ref] += weight / (rank_constant + rank)
            channels[candidate.evidence_ref].append(candidate.source)
            tokens[candidate.evidence_ref] = candidate.tokens
    result: list[Candidate] = []
    for evidence_ref in sorted(scores, key=lambda value: (-scores[value], value)):
        candidate_channels = tuple(dict.fromkeys(channels[evidence_ref]))
        primary = max(
            candidate_channels,
            key=lambda source: (weights.get(source, 0.0), -candidate_channels.index(source)),
        )
        result.append(
            Candidate(
                evidence_ref=evidence_ref,
                source=primary,
                score=scores[evidence_ref],
                tokens=tokens[evidence_ref],
                sources=candidate_channels,
            )
        )
    return result


def _frozen_manifest_path(hierarchy_dir: Path, frozen_dir: Path) -> Path:
    candidates = (
        hierarchy_dir / "frozen-manifest.json",
        frozen_dir / "frozen-manifest.json",
        frozen_dir / "manifest.json",
    )
    existing = [path for path in candidates if path.is_file()]
    if not existing:
        raise RagEvaluationError("frozen manifest is unavailable")
    first = existing[0]
    first_bytes = first.read_bytes()
    if any(path.read_bytes() != first_bytes for path in existing[1:]):
        raise RagEvaluationError("frozen manifest copies do not match")
    return first


def _mean(rows: Sequence[dict[str, Any]], key: str) -> float:
    return sum(float(row[key]) for row in rows) / len(rows) if rows else 0.0


def _percentile(values: Sequence[float], quantile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * quantile) - 1)]


def _write_json_lines(path: Path, rows: Sequence[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8", newline="\n") as stream:
        for row in rows:
            stream.write(json.dumps(row, ensure_ascii=False, sort_keys=True))
            stream.write("\n")
