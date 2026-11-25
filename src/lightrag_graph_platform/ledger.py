"""DuckDB occurrence ledger, version pointers, and deterministic Neo4j export."""

from __future__ import annotations

import csv
import errno
import fcntl
import hashlib
import json
import math
import os
import re
import time
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, Self, cast

import duckdb

from lightrag_graph_platform.io import write_json_atomic
from lightrag_graph_platform.models import (
    AliasRecord,
    BuildReport,
    ChangeSet,
    GraphCounts,
)
from lightrag_graph_platform.models import (
    ImportPaths as BaseImportPaths,
)

DEFAULT_EXPORT_BATCH_SIZE = 10_000
MAX_INCREMENTAL_EXPORT_KEYS = 10_000
_LOCK_POLL_SECONDS = 0.01
_DUCKDB_MEMORY_LIMIT = re.compile(
    r"[1-9][0-9]*(?:\.[0-9]+)?(?:KB|MB|GB|TB|KIB|MIB|GIB|TIB)",
    re.IGNORECASE,
)


class LedgerLockBusyError(RuntimeError):
    """Raised when another process holds an incompatible ledger lock."""


class LedgerLockTimeoutError(LedgerLockBusyError):
    """Raised when a bounded lock wait exhausts its timeout."""


LedgerBusyError = LedgerLockBusyError


def duckdb_resource_settings() -> tuple[str, int]:
    memory_limit = os.environ.get("LGP_DUCKDB_MEMORY_LIMIT", "2GiB").strip()
    if _DUCKDB_MEMORY_LIMIT.fullmatch(memory_limit) is None:
        raise ValueError("LGP_DUCKDB_MEMORY_LIMIT must be a positive size such as 16GB")
    threads = os.environ.get("LGP_DUCKDB_THREADS", "2").strip()
    if not threads.isascii() or not threads.isdecimal() or int(threads) < 1:
        raise ValueError("LGP_DUCKDB_THREADS must be a positive integer")
    return memory_limit, int(threads)


def _duckdb_connection_config() -> dict[str, str | bool | int | float | list[str]]:
    memory_limit, threads = duckdb_resource_settings()
    return {
        "memory_limit": memory_limit,
        "threads": str(threads),
    }


class ImportPaths(BaseImportPaths):
    """Ledger-owned import manifest with replayable alias projections."""

    aliases_csv: Path


SCHEMA = """
CREATE TABLE IF NOT EXISTS shard_snapshots (
  dataset_id VARCHAR NOT NULL,
  shard_id VARCHAR NOT NULL,
  snapshot_id VARCHAR NOT NULL,
  manifest_path VARCHAR NOT NULL,
  graph_sha256 VARCHAR NOT NULL,
  created_at TIMESTAMP NOT NULL,
  PRIMARY KEY (dataset_id, shard_id, snapshot_id)
);
CREATE TABLE IF NOT EXISTS current_snapshots (
  dataset_id VARCHAR NOT NULL,
  shard_id VARCHAR NOT NULL,
  snapshot_id VARCHAR NOT NULL,
  published_at TIMESTAMP NOT NULL,
  PRIMARY KEY (dataset_id, shard_id)
);
CREATE TABLE IF NOT EXISTS published_snapshots (
  dataset_id VARCHAR NOT NULL,
  shard_id VARCHAR NOT NULL,
  snapshot_id VARCHAR NOT NULL,
  published_at TIMESTAMP NOT NULL,
  PRIMARY KEY (dataset_id, shard_id)
);
CREATE TABLE IF NOT EXISTS prepared_versions (
  dataset_id VARCHAR PRIMARY KEY,
  graph_version VARCHAR NOT NULL,
  snapshots_json VARCHAR NOT NULL,
  created_at TIMESTAMP NOT NULL,
  state VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS entity_occurrences (
  dataset_id VARCHAR NOT NULL,
  shard_id VARCHAR NOT NULL,
  snapshot_id VARCHAR NOT NULL,
  source_id VARCHAR NOT NULL,
  entity_key VARCHAR NOT NULL,
  name VARCHAR NOT NULL,
  entity_type VARCHAR NOT NULL,
  description VARCHAR NOT NULL,
  source_chunk_ids VARCHAR NOT NULL,
  file_paths VARCHAR NOT NULL,
  created_at BIGINT,
  attribute_hash VARCHAR NOT NULL,
  PRIMARY KEY (dataset_id, shard_id, snapshot_id, entity_key)
);
CREATE TABLE IF NOT EXISTS edge_occurrences (
  dataset_id VARCHAR NOT NULL,
  shard_id VARCHAR NOT NULL,
  snapshot_id VARCHAR NOT NULL,
  source_id VARCHAR NOT NULL,
  target_id VARCHAR NOT NULL,
  source_key VARCHAR NOT NULL,
  target_key VARCHAR NOT NULL,
  edge_key VARCHAR NOT NULL,
  description VARCHAR NOT NULL,
  keywords VARCHAR NOT NULL,
  weight DOUBLE,
  source_chunk_ids VARCHAR NOT NULL,
  file_paths VARCHAR NOT NULL,
  created_at BIGINT,
  attribute_hash VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS chunks (
  dataset_id VARCHAR NOT NULL,
  shard_id VARCHAR NOT NULL,
  snapshot_id VARCHAR NOT NULL,
  chunk_id VARCHAR NOT NULL,
  document_id VARCHAR NOT NULL,
  file_path VARCHAR NOT NULL,
  content VARCHAR NOT NULL,
  tokens BIGINT,
  status VARCHAR NOT NULL,
  PRIMARY KEY (dataset_id, shard_id, snapshot_id, chunk_id)
);
CREATE TABLE IF NOT EXISTS evidence_refs (
  dataset_id VARCHAR NOT NULL,
  shard_id VARCHAR NOT NULL,
  snapshot_id VARCHAR NOT NULL,
  object_kind VARCHAR NOT NULL,
  object_key VARCHAR NOT NULL,
  chunk_id VARCHAR NOT NULL,
  document_id VARCHAR NOT NULL,
  status VARCHAR NOT NULL,
  mapping_source VARCHAR NOT NULL,
  PRIMARY KEY (
    dataset_id, shard_id, snapshot_id, object_kind, object_key, chunk_id
  )
);
CREATE TABLE IF NOT EXISTS entity_vectors (
  dataset_id VARCHAR NOT NULL,
  shard_id VARCHAR NOT NULL,
  snapshot_id VARCHAR NOT NULL,
  entity_key VARCHAR NOT NULL,
  record_id VARCHAR NOT NULL,
  entity_name VARCHAR NOT NULL,
  content VARCHAR NOT NULL,
  source_chunk_id VARCHAR NOT NULL,
  file_path VARCHAR NOT NULL,
  created_at BIGINT,
  embedding FLOAT[] NOT NULL,
  embedding_dim INTEGER NOT NULL,
  model VARCHAR NOT NULL,
  model_version VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS change_batches (
  batch_id VARCHAR PRIMARY KEY,
  dataset_id VARCHAR NOT NULL,
  shard_id VARCHAR NOT NULL,
  previous_snapshot_id VARCHAR,
  snapshot_id VARCHAR NOT NULL,
  state VARCHAR NOT NULL,
  payload_hash VARCHAR NOT NULL,
  created_at TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS change_batch_items (
  batch_id VARCHAR NOT NULL,
  sequence BIGINT NOT NULL,
  object_kind VARCHAR NOT NULL,
  change_kind VARCHAR NOT NULL,
  object_key VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS published_versions (
  dataset_id VARCHAR PRIMARY KEY,
  graph_version VARCHAR NOT NULL,
  analysis_version VARCHAR,
  published_at TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS dataset_policies (
  dataset_id VARCHAR PRIMARY KEY,
  min_degree INTEGER NOT NULL DEFAULT 0,
  updated_at TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS sync_jobs (
  job_id VARCHAR PRIMARY KEY,
  dataset_id VARCHAR NOT NULL,
  shard_id VARCHAR NOT NULL,
  snapshot_id VARCHAR NOT NULL,
  status VARCHAR NOT NULL,
  checkpoint BIGINT NOT NULL,
  updated_at TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS alias_candidates (
  dataset_id VARCHAR NOT NULL,
  entity_key VARCHAR NOT NULL,
  alias VARCHAR NOT NULL,
  source VARCHAR NOT NULL,
  relationship VARCHAR NOT NULL,
  confidence DOUBLE NOT NULL,
  review_status VARCHAR NOT NULL,
  PRIMARY KEY (dataset_id, entity_key, alias, source)
);
"""


CURRENT_ENTITY = """
SELECT e.*
FROM entity_occurrences e
JOIN current_snapshots c
  USING (dataset_id, shard_id, snapshot_id)
WHERE e.dataset_id = ?
"""

CURRENT_EDGE = """
SELECT e.*
FROM edge_occurrences e
JOIN current_snapshots c
  USING (dataset_id, shard_id, snapshot_id)
WHERE e.dataset_id = ?
"""

UNIQUE_EDGE = """
SELECT
  edge_key,
  least(min(source_key), min(target_key)) AS first_key,
  greatest(max(source_key), max(target_key)) AS second_key
FROM current_edge
GROUP BY edge_key
"""


class Ledger:
    """A file-locked DuckDB ledger.

    Every lifetime owns a stable cross-process lock. Writers take an exclusive
    lock, while read-only callers share a lock. Read-only opens fail fast by
    default so API requests cannot wait behind a long-running build.
    """

    def __init__(
        self,
        path: Path,
        *,
        read_only: bool = False,
        lock_timeout: float | None = None,
        nonblocking: bool = False,
    ) -> None:
        self.path = path
        self.read_only = read_only
        lock_target = path.expanduser().resolve(strict=False)
        self.lock_path = lock_target.with_name(f"{lock_target.name}.lock")
        self._lock_fd: int | None = None
        self._closed = False
        if not read_only:
            path.parent.mkdir(parents=True, exist_ok=True)
        if lock_timeout is not None and (
            not math.isfinite(lock_timeout) or lock_timeout < 0
        ):
            raise ValueError("lock_timeout must be a finite non-negative value")
        if nonblocking:
            effective_timeout = 0.0
        elif lock_timeout is not None:
            effective_timeout = lock_timeout
        elif read_only:
            effective_timeout = 0.0
        else:
            effective_timeout = None
        self._acquire_lock(effective_timeout)
        connection: duckdb.DuckDBPyConnection | None = None
        try:
            connection = duckdb.connect(
                str(path),
                read_only=read_only,
                config=_duckdb_connection_config(),
            )
            self.connection = connection
            if not read_only:
                self.connection.execute(SCHEMA)
                self.connection.execute(
                    """
                    ALTER TABLE evidence_refs
                    ADD COLUMN IF NOT EXISTS mapping_source VARCHAR
                    """
                )
                self.connection.execute(
                    """
                    UPDATE evidence_refs
                    SET mapping_source = 'authoritative'
                    WHERE mapping_source IS NULL
                    """
                )
        except Exception:
            try:
                if connection is not None:
                    with suppress(Exception):
                        connection.close()
            finally:
                self._release_lock()
                self._closed = True
            raise

    def close(self) -> None:
        if self._closed:
            return
        try:
            self.connection.close()
        finally:
            self._release_lock()
            self._closed = True

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _acquire_lock(self, timeout: float | None) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        descriptor = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        operation = fcntl.LOCK_SH if self.read_only else fcntl.LOCK_EX
        try:
            if timeout is None:
                fcntl.flock(descriptor, operation)
            else:
                deadline = time.monotonic() + timeout
                while True:
                    try:
                        fcntl.flock(descriptor, operation | fcntl.LOCK_NB)
                        break
                    except OSError as error:
                        if error.errno not in {errno.EACCES, errno.EAGAIN}:
                            raise
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            self._raise_lock_error(timeout)
                        time.sleep(min(_LOCK_POLL_SECONDS, remaining))
        except Exception:
            os.close(descriptor)
            raise
        self._lock_fd = descriptor

    def _raise_lock_error(self, timeout: float) -> None:
        access = "shared" if self.read_only else "exclusive"
        if timeout == 0:
            raise LedgerLockBusyError(
                f"ledger is busy; could not acquire {access} lock for {self.path}"
            )
        raise LedgerLockTimeoutError(
            f"timed out after {timeout:.3f}s waiting for {access} ledger lock "
            f"on {self.path}"
        )

    def _release_lock(self) -> None:
        descriptor = self._lock_fd
        self._lock_fd = None
        if descriptor is None:
            return
        try:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self.connection.execute("BEGIN TRANSACTION")
        try:
            yield
        except Exception:
            self.connection.execute("ROLLBACK")
            raise
        else:
            self.connection.execute("COMMIT")

    def register_snapshot(
        self,
        *,
        dataset_id: str,
        shard_id: str,
        snapshot_id: str,
        manifest_path: Path,
        graph_sha256: str,
        created_at: datetime,
    ) -> str | None:
        current = self.connection.execute(
            """
            SELECT c.snapshot_id, s.created_at
            FROM current_snapshots c
            JOIN shard_snapshots s USING (dataset_id, shard_id, snapshot_id)
            WHERE c.dataset_id = ? AND c.shard_id = ?
            """,
            [dataset_id, shard_id],
        ).fetchone()
        previous_id = str(current[0]) if current else None
        current_created_at = _as_utc_naive(current[1]) if current else None
        snapshot_created_at = _as_utc_naive(created_at)
        if (
            current
            and previous_id != snapshot_id
            and current_created_at is not None
            and snapshot_created_at < current_created_at
        ):
            raise ValueError(
                f"refusing stale snapshot {snapshot_id} for shard {shard_id}; "
                f"current snapshot is {previous_id}"
            )
        self.connection.execute(
            """
            INSERT INTO shard_snapshots (
              dataset_id, shard_id, snapshot_id, manifest_path, graph_sha256, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (dataset_id, shard_id, snapshot_id)
            DO UPDATE SET
              manifest_path = excluded.manifest_path,
              graph_sha256 = excluded.graph_sha256,
              created_at = excluded.created_at
            """,
            [
                dataset_id,
                shard_id,
                snapshot_id,
                str(manifest_path),
                graph_sha256,
                _as_utc_naive(created_at),
            ],
        )
        return previous_id

    def replace_snapshot_data(
        self,
        *,
        dataset_id: str,
        shard_id: str,
        snapshot_id: str,
        nodes_path: Path,
        edges_path: Path,
        chunks_path: Path,
        evidence_path: Path,
    ) -> None:
        with self.transaction():
            for table in ("entity_occurrences", "edge_occurrences", "chunks", "evidence_refs"):
                self.connection.execute(
                    f"DELETE FROM {table} "
                    "WHERE dataset_id = ? AND shard_id = ? AND snapshot_id = ?",
                    [dataset_id, shard_id, snapshot_id],
                )
            for table, path, select in (
                ("entity_occurrences", nodes_path, "SELECT *"),
                ("edge_occurrences", edges_path, "SELECT *"),
                ("chunks", chunks_path, "SELECT *"),
                ("evidence_refs", evidence_path, "SELECT DISTINCT *"),
            ):
                self.connection.execute(
                    f"INSERT INTO {table} {select} FROM read_parquet(?)",
                    [str(path)],
                )

    def replace_vector_data(
        self,
        *,
        dataset_id: str,
        shard_id: str,
        snapshot_id: str,
        vectors_path: Path,
    ) -> None:
        with self.transaction():
            self.connection.execute(
                "DELETE FROM entity_vectors "
                "WHERE dataset_id = ? AND shard_id = ? AND snapshot_id = ?",
                [dataset_id, shard_id, snapshot_id],
            )
            self.connection.execute(
                "INSERT INTO entity_vectors SELECT * FROM read_parquet(?)",
                [str(vectors_path)],
            )

    def activate_snapshots(
        self, dataset_id: str, snapshots: Mapping[str, str], published_at: datetime
    ) -> None:
        for shard_id, snapshot_id in snapshots.items():
            self.connection.execute(
                """
                INSERT INTO current_snapshots (
                  dataset_id, shard_id, snapshot_id, published_at
                )
                VALUES (?, ?, ?, ?)
                ON CONFLICT (dataset_id, shard_id)
                DO UPDATE SET
                  snapshot_id = excluded.snapshot_id,
                  published_at = excluded.published_at
                """,
                [dataset_id, shard_id, snapshot_id, _as_utc_naive(published_at)],
            )

    def set_published_version(
        self,
        dataset_id: str,
        graph_version: str,
        published_at: datetime,
        analysis_version: str | None = None,
    ) -> None:
        self.connection.execute(
            """
            INSERT INTO published_versions (
              dataset_id, graph_version, analysis_version, published_at
            )
            VALUES (?, ?, ?, ?)
            ON CONFLICT (dataset_id)
            DO UPDATE SET
              graph_version = excluded.graph_version,
              analysis_version = excluded.analysis_version,
              published_at = excluded.published_at
            """,
            [dataset_id, graph_version, analysis_version, _as_utc_naive(published_at)],
        )

    def stage_version(
        self,
        dataset_id: str,
        graph_version: str,
        snapshots: Mapping[str, str],
        prepared_at: datetime,
    ) -> None:
        self.connection.execute(
            """
            INSERT INTO prepared_versions (
              dataset_id, graph_version, snapshots_json, created_at, state
            )
            VALUES (?, ?, ?, ?, 'prepared')
            ON CONFLICT (dataset_id)
            DO UPDATE SET
              graph_version = excluded.graph_version,
              snapshots_json = excluded.snapshots_json,
              created_at = excluded.created_at,
              state = 'prepared'
            """,
            [
                dataset_id,
                graph_version,
                json.dumps(snapshots, sort_keys=True, separators=(",", ":")),
                _as_utc_naive(prepared_at),
            ],
        )

    def staged_version(self, dataset_id: str) -> str | None:
        row = self.connection.execute(
            """
            SELECT graph_version FROM prepared_versions
            WHERE dataset_id = ? AND state = 'prepared'
            """,
            [dataset_id],
        ).fetchone()
        return str(row[0]) if row else None

    def publish_staged_version(
        self, dataset_id: str, graph_version: str, published_at: datetime
    ) -> None:
        self.finalize_staged_version(
            dataset_id,
            graph_version,
            verified_batch_ids=(),
            published_at=published_at,
        )

    def finalize_staged_version(
        self,
        dataset_id: str,
        graph_version: str,
        *,
        verified_batch_ids: Sequence[str],
        published_at: datetime,
    ) -> None:
        """Publish only after every staged change batch has been verified."""

        pending = self.pending_batches(dataset_id)
        supplied = set(verified_batch_ids)
        if set(pending) != supplied:
            missing = sorted(set(pending) - supplied)
            unexpected = sorted(supplied - set(pending))
            raise ValueError(
                "cannot publish a graph version with unverified batches: "
                f"missing={missing[:10]} unexpected={unexpected[:10]}"
            )
        with self.transaction():
            staged = self.connection.execute(
                """
                SELECT graph_version FROM prepared_versions
                WHERE dataset_id = ? AND state = 'prepared'
                """,
                [dataset_id],
            ).fetchone()
            if staged is None:
                raise ValueError("no prepared graph version exists")
            if str(staged[0]) != graph_version:
                raise ValueError(
                    f"cannot publish {graph_version}; staged version is {staged[0]}"
                )
            for batch_id in supplied:
                self.connection.execute(
                    """
                    UPDATE change_batches
                    SET state = 'verified'
                    WHERE batch_id = ? AND dataset_id = ?
                    """,
                    [batch_id, dataset_id],
                )
            self.connection.execute(
                "DELETE FROM published_snapshots WHERE dataset_id = ?",
                [dataset_id],
            )
            self.connection.execute(
                """
                INSERT INTO published_snapshots (
                  dataset_id, shard_id, snapshot_id, published_at
                )
                SELECT dataset_id, shard_id, snapshot_id, ?
                FROM current_snapshots
                WHERE dataset_id = ?
                """,
                [_as_utc_naive(published_at), dataset_id],
            )
            self.connection.execute(
                """
                INSERT INTO published_versions (
                  dataset_id, graph_version, analysis_version, published_at
                )
                VALUES (?, ?, NULL, ?)
                ON CONFLICT (dataset_id)
                DO UPDATE SET
                  graph_version = excluded.graph_version,
                  published_at = excluded.published_at
                """,
                [dataset_id, graph_version, _as_utc_naive(published_at)],
            )
            self.connection.execute(
                """
                UPDATE prepared_versions
                SET state = 'published'
                WHERE dataset_id = ? AND graph_version = ?
                """,
                [dataset_id, graph_version],
            )

    def published_version(self, dataset_id: str) -> str:
        row = self.connection.execute(
            "SELECT graph_version FROM published_versions WHERE dataset_id = ?",
            [dataset_id],
        ).fetchone()
        return str(row[0]) if row else "unpublished"

    @staticmethod
    def _validate_min_degree(min_degree: int) -> int:
        if isinstance(min_degree, bool) or min_degree not in (0, 1):
            raise ValueError("min_degree must be 0 or 1")
        return int(min_degree)

    def min_degree(self, dataset_id: str) -> int:
        try:
            row = self.connection.execute(
                "SELECT min_degree FROM dataset_policies WHERE dataset_id = ?",
                [dataset_id],
            ).fetchone()
        except duckdb.CatalogException:
            return 0
        return int(row[0]) if row is not None else 0

    def has_policy(self, dataset_id: str) -> bool:
        try:
            row = self.connection.execute(
                "SELECT 1 FROM dataset_policies WHERE dataset_id = ?",
                [dataset_id],
            ).fetchone()
        except duckdb.CatalogException:
            return False
        return row is not None

    def set_min_degree(
        self,
        dataset_id: str,
        min_degree: int,
        updated_at: datetime | None = None,
    ) -> None:
        validated = self._validate_min_degree(min_degree)
        timestamp = _as_utc_naive(updated_at or datetime.now(UTC))
        self.connection.execute(
            """
            INSERT INTO dataset_policies (dataset_id, min_degree, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT (dataset_id)
            DO UPDATE SET
              min_degree = excluded.min_degree,
              updated_at = excluded.updated_at
            """,
            [dataset_id, validated, timestamp],
        )

    def prune_artifact_noise(
        self,
        dataset_id: str,
        *,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """Remove non-domain document-artifact / pipeline-leakage entities and incident edges.

        Intended for creating a clean derived graph version on an independent ledger copy
        while leaving the raw Parquet lake and prior graph versions untouched.
        """
        from lightrag_graph_platform.noise_filter import (
            NOISE_RULES,
            artifact_noise_sql_predicate,
        )

        predicate = (
            f"({artifact_noise_sql_predicate('name')} "
            f"OR {artifact_noise_sql_predicate('source_id')})"
        )
        matched_rows = self.connection.execute(
            f"""
            SELECT DISTINCT entity_key
            FROM entity_occurrences
            WHERE dataset_id = ? AND {predicate}
            """,
            [dataset_id],
        ).fetchall()
        matched_keys = [str(row[0]) for row in matched_rows]

        category_counts: dict[str, int] = {}
        for category, pattern in NOISE_RULES:
            escaped = pattern.replace("'", "''")
            cnt_row = self.connection.execute(
                f"""
                SELECT count(DISTINCT entity_key)
                FROM entity_occurrences
                WHERE dataset_id = ?
                  AND (
                    regexp_matches(trim(name), '{escaped}')
                    OR regexp_matches(trim(source_id), '{escaped}')
                  )
                """,
                [dataset_id],
            ).fetchone()
            category_counts[category] = int(cnt_row[0]) if cnt_row else 0

        before_counts = self.current_counts(dataset_id)
        if not matched_keys:
            return {
                "dataset_id": dataset_id,
                "dry_run": dry_run,
                "matched_entity_keys": 0,
                "pruned_entity_occurrences": 0,
                "pruned_edge_occurrences": 0,
                "pruned_evidence_refs": 0,
                "category_counts": category_counts,
                "before": before_counts.model_dump(),
                "after": before_counts.model_dump(),
            }

        self.connection.execute("DROP TABLE IF EXISTS _prune_noise_keys")
        self.connection.execute(
            f"""
            CREATE TEMP TABLE _prune_noise_keys AS
            SELECT DISTINCT entity_key
            FROM entity_occurrences
            WHERE dataset_id = ? AND {predicate}
            """,
            [dataset_id],
        )
        self.connection.execute("DROP TABLE IF EXISTS _prune_noise_edge_keys")
        self.connection.execute(
            """
            CREATE TEMP TABLE _prune_noise_edge_keys AS
            SELECT DISTINCT edge_key
            FROM edge_occurrences
            WHERE dataset_id = ?
              AND (
                source_key IN (SELECT entity_key FROM _prune_noise_keys)
                OR target_key IN (SELECT entity_key FROM _prune_noise_keys)
              )
            """,
            [dataset_id],
        )
        ent_occ_row = self.connection.execute(
            """
            SELECT count(*) FROM entity_occurrences
            WHERE dataset_id = ?
              AND entity_key IN (SELECT entity_key FROM _prune_noise_keys)
            """,
            [dataset_id],
        ).fetchone()
        edge_occ_row = self.connection.execute(
            """
            SELECT count(*) FROM edge_occurrences
            WHERE dataset_id = ?
              AND (
                source_key IN (SELECT entity_key FROM _prune_noise_keys)
                OR target_key IN (SELECT entity_key FROM _prune_noise_keys)
              )
            """,
            [dataset_id],
        ).fetchone()
        ev_row = self.connection.execute(
            """
            SELECT count(*) FROM evidence_refs
            WHERE dataset_id = ?
              AND (
                (object_kind = 'entity'
                 AND object_key IN (SELECT entity_key FROM _prune_noise_keys))
                OR (object_kind = 'edge'
                    AND object_key IN (SELECT edge_key FROM _prune_noise_edge_keys))
              )
            """,
            [dataset_id],
        ).fetchone()
        pruned_ent_occ = int(ent_occ_row[0]) if ent_occ_row else 0
        pruned_edge_occ = int(edge_occ_row[0]) if edge_occ_row else 0
        pruned_ev = int(ev_row[0]) if ev_row else 0

        if not dry_run:
            self.connection.execute("BEGIN TRANSACTION")
            try:
                self.connection.execute(
                    """
                    DELETE FROM evidence_refs
                    WHERE dataset_id = ?
                      AND (
                        (object_kind = 'entity'
                         AND object_key IN (SELECT entity_key FROM _prune_noise_keys))
                        OR (object_kind = 'edge'
                            AND object_key IN (SELECT edge_key FROM _prune_noise_edge_keys))
                      )
                    """,
                    [dataset_id],
                )
                self.connection.execute(
                    """
                    DELETE FROM edge_occurrences
                    WHERE dataset_id = ?
                      AND (
                        source_key IN (SELECT entity_key FROM _prune_noise_keys)
                        OR target_key IN (SELECT entity_key FROM _prune_noise_keys)
                      )
                    """,
                    [dataset_id],
                )
                self.connection.execute(
                    """
                    DELETE FROM entity_vectors
                    WHERE dataset_id = ?
                      AND entity_key IN (SELECT entity_key FROM _prune_noise_keys)
                    """,
                    [dataset_id],
                )
                self.connection.execute(
                    """
                    DELETE FROM entity_occurrences
                    WHERE dataset_id = ?
                      AND entity_key IN (SELECT entity_key FROM _prune_noise_keys)
                    """,
                    [dataset_id],
                )
                self.connection.execute("COMMIT")
            except Exception:
                self.connection.execute("ROLLBACK")
                raise

        self.connection.execute("DROP TABLE IF EXISTS _prune_noise_edge_keys")
        self.connection.execute("DROP TABLE IF EXISTS _prune_noise_keys")
        after_counts = self.current_counts(dataset_id)
        return {
            "dataset_id": dataset_id,
            "dry_run": dry_run,
            "matched_entity_keys": len(matched_keys),
            "pruned_entity_occurrences": pruned_ent_occ,
            "pruned_edge_occurrences": pruned_edge_occ,
            "pruned_evidence_refs": pruned_ev,
            "category_counts": category_counts,
            "before": before_counts.model_dump(),
            "after": after_counts.model_dump(),
        }

    def current_shards(self, dataset_id: str) -> tuple[str, ...]:
        rows = self.connection.execute(
            """
            SELECT shard_id FROM current_snapshots
            WHERE dataset_id = ?
            ORDER BY shard_id
            """,
            [dataset_id],
        ).fetchall()
        return tuple(str(row[0]) for row in rows)

    def published_shards(self, dataset_id: str) -> tuple[str, ...]:
        rows = self.connection.execute(
            """
            SELECT shard_id FROM published_snapshots
            WHERE dataset_id = ?
            ORDER BY shard_id
            """,
            [dataset_id],
        ).fetchall()
        return tuple(str(row[0]) for row in rows)

    def current_counts(
        self, dataset_id: str, *, min_degree: int | None = None
    ) -> GraphCounts:
        return self._counts_for_snapshots(
            dataset_id, "current_snapshots", min_degree=min_degree
        )

    def published_counts(
        self, dataset_id: str, *, min_degree: int | None = None
    ) -> GraphCounts:
        return self._counts_for_snapshots(
            dataset_id, "published_snapshots", min_degree=min_degree
        )

    def _counts_for_snapshots(
        self,
        dataset_id: str,
        snapshot_table: str,
        *,
        min_degree: int | None = None,
    ) -> GraphCounts:
        if snapshot_table not in {"current_snapshots", "published_snapshots"}:
            raise ValueError(f"unsupported snapshot table: {snapshot_table}")
        effective_min_degree = (
            self.min_degree(dataset_id)
            if min_degree is None
            else self._validate_min_degree(min_degree)
        )
        row = self.connection.execute(
            f"""
            WITH current_entity AS (
              SELECT e.entity_key
              FROM entity_occurrences e
              JOIN {snapshot_table} c USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
            ),
            current_edge AS (
              SELECT e.edge_key, e.source_key, e.target_key
              FROM edge_occurrences e
              JOIN {snapshot_table} c USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
            ),
            entity_set AS (SELECT DISTINCT entity_key FROM current_entity),
            unique_edge AS (
              SELECT edge_key,
                     least(min(source_key), min(target_key)) AS first_key,
                     greatest(max(source_key), max(target_key)) AS second_key
              FROM current_edge GROUP BY edge_key
            ),
            incident AS (
              SELECT first_key AS entity_key FROM unique_edge
              UNION ALL
              SELECT second_key AS entity_key FROM unique_edge
            ),
            node_degree AS (
              SELECT e.entity_key, coalesce(count(i.entity_key), 0) AS degree
              FROM entity_set e LEFT JOIN incident i USING (entity_key)
              GROUP BY e.entity_key
            ),
            eligible_entity AS (
              SELECT entity_key, degree
              FROM node_degree
              WHERE degree >= ?
            )
            SELECT
              (SELECT count(*) FROM eligible_entity),
              (SELECT count(*) FROM unique_edge),
              (SELECT count(*) FROM current_edge),
              (SELECT count(*) FROM eligible_entity WHERE degree = 0),
              (SELECT count(*) FROM eligible_entity WHERE degree = 1),
              (SELECT count(*) FROM unique_edge e
               WHERE NOT EXISTS (SELECT 1 FROM eligible_entity n WHERE n.entity_key=e.first_key)
                  OR NOT EXISTS (SELECT 1 FROM eligible_entity n WHERE n.entity_key=e.second_key)),
              (SELECT count(*) FROM evidence_refs r
               JOIN {snapshot_table} c USING (dataset_id, shard_id, snapshot_id)
               WHERE r.dataset_id = ?),
              (SELECT count(*) FROM evidence_refs r
               JOIN {snapshot_table} c USING (dataset_id, shard_id, snapshot_id)
               WHERE r.dataset_id = ? AND r.status <> 'resolved'),
              (SELECT count(*) FROM entity_vectors v
               JOIN {snapshot_table} c USING (dataset_id, shard_id, snapshot_id)
               JOIN eligible_entity n ON n.entity_key = v.entity_key
               WHERE v.dataset_id = ?),
              (SELECT count(DISTINCT v.entity_key) FROM entity_vectors v
               JOIN {snapshot_table} c USING (dataset_id, shard_id, snapshot_id)
               JOIN eligible_entity n ON n.entity_key = v.entity_key
               WHERE v.dataset_id = ?)
            """,
            [
                dataset_id,
                dataset_id,
                effective_min_degree,
                dataset_id,
                dataset_id,
                dataset_id,
                dataset_id,
            ],
        ).fetchone()
        if row is None:
            return GraphCounts()
        (
            nodes,
            edges,
            edge_records,
            isolated,
            degree_one,
            dangling,
            evidence,
            unresolved,
            vector_records,
            vector_entities,
        ) = row
        return GraphCounts(
            nodes=int(nodes),
            edges=int(edges),
            isolated_nodes=int(isolated),
            degree_one_nodes=int(degree_one),
            duplicate_edges_removed=int(edge_records) - int(edges),
            dangling_edges=int(dangling),
            evidence_refs=int(evidence),
            unresolved_refs=int(unresolved),
            vector_records=int(vector_records),
            vector_entities=int(vector_entities),
        )

    def export_current(
        self,
        dataset_id: str,
        output: Path,
        graph_version: str,
        *,
        batch_size: int = DEFAULT_EXPORT_BATCH_SIZE,
        min_degree: int | None = None,
    ) -> ImportPaths:
        if batch_size < 1:
            raise ValueError("export batch_size must be positive")
        effective_min_degree = (
            self.min_degree(dataset_id)
            if min_degree is None
            else self._validate_min_degree(min_degree)
        )
        output.mkdir(parents=True, exist_ok=True)
        entities_path = output / "entities.csv"
        relationships_path = output / "relationships.csv"
        aliases_path = output / "aliases.csv"
        entity_conflicts_path = output / "entity-conflicts.csv"
        edge_conflicts_path = output / "edge-conflicts.csv"

        with entities_path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(
                [
                    "id:ID",
                    ":LABEL",
                    "source_id",
                    "name",
                    "entity_type",
                    "description",
                    "embedding:double[]",
                    "occurrence_shards:long",
                    "degree:long",
                    "evidence_count:long",
                    "source_shards_json",
                    "entity_types_json",
                    "dataset_id",
                    "graph_version",
                ]
            )
            for row in self._entity_export_rows(
                dataset_id,
                batch_size=batch_size,
                min_degree=effective_min_degree,
            ):
                (
                    entity_id,
                    source_id,
                    name,
                    entity_type,
                    description,
                    embedding,
                    shard_count,
                    degree,
                    evidence_count,
                    shards,
                    entity_types,
                    source_id_count,
                ) = row
                if int(source_id_count) != 1:
                    raise ValueError(f"entity key collision detected for {entity_id}")
                writer.writerow(
                    [
                        entity_id,
                        "Entity",
                        source_id,
                        name,
                        entity_type,
                        description,
                        _vector_csv(embedding),
                        shard_count,
                        degree,
                        evidence_count,
                        _json_list(shards),
                        _json_list(entity_types),
                        dataset_id,
                        graph_version,
                    ]
                )

        with relationships_path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(
                [
                    ":START_ID",
                    ":END_ID",
                    ":TYPE",
                    "edge_key",
                    "occurrence_count:long",
                    "description",
                    "keywords",
                    "average_weight:double",
                    "source_shards_json",
                    "evidence_count:long",
                    "dataset_id",
                    "graph_version",
                    "source",
                    "relationship",
                    "confidence:double",
                    "review_status",
                ]
            )
            for row in self._edge_export_rows(dataset_id, batch_size=batch_size):
                (
                    edge_id,
                    first_key,
                    second_key,
                    shard_count,
                    description,
                    keywords,
                    average_weight,
                    shards,
                    evidence_count,
                    endpoint_count,
                ) = row
                if int(endpoint_count) != 1:
                    raise ValueError(f"edge key collision detected for {edge_id}")
                writer.writerow(
                    [
                        first_key,
                        second_key,
                        "RELATED_TO",
                        edge_id,
                        shard_count,
                        description,
                        keywords,
                        average_weight,
                        _json_list(shards),
                        evidence_count,
                        dataset_id,
                        graph_version,
                        "",
                        "",
                        "",
                        "",
                    ]
                )
            for row in self._approved_alias_rows(
                dataset_id,
                graph_version,
                batch_size=batch_size,
                min_degree=effective_min_degree,
            ):
                writer.writerow(row)

        with aliases_path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(
                [
                    "id:ID",
                    ":LABEL",
                    "dataset_id",
                    "alias",
                    "plain_alias",
                    "graph_version",
                ]
            )
            for alias_id, alias, plain_alias in self._alias_nodes(
                dataset_id,
                graph_version,
                batch_size=batch_size,
                min_degree=effective_min_degree,
            ):
                writer.writerow(
                    [
                        alias_id,
                        "EntityAlias",
                        dataset_id,
                        alias,
                        plain_alias,
                        graph_version,
                    ]
                )

        _write_conflict_csv(
            entity_conflicts_path,
            self._iter_query_rows(
                f"""
                WITH current_entity AS ({CURRENT_ENTITY}),
                conflict AS (
                  SELECT entity_key,
                         count(DISTINCT name) > 1 AS name_conflict,
                         count(DISTINCT entity_type) > 1 AS type_conflict,
                         count(DISTINCT description) > 1 AS description_conflict
                  FROM current_entity
                  GROUP BY entity_key
                )
                SELECT e.entity_key, e.source_id, 'name', e.name,
                       e.shard_id, e.snapshot_id
                FROM current_entity e JOIN conflict USING (entity_key)
                WHERE name_conflict
                UNION ALL
                SELECT e.entity_key, e.source_id, 'entity_type', e.entity_type,
                       e.shard_id, e.snapshot_id
                FROM current_entity e JOIN conflict USING (entity_key)
                WHERE type_conflict
                UNION ALL
                SELECT e.entity_key, e.source_id, 'description', e.description,
                       e.shard_id, e.snapshot_id
                FROM current_entity e JOIN conflict USING (entity_key)
                WHERE description_conflict
                ORDER BY 1, 3, 5
                """,
                [dataset_id],
                batch_size,
            ),
        )
        _write_conflict_csv(
            edge_conflicts_path,
            self._iter_query_rows(
                f"""
                WITH current_edge AS ({CURRENT_EDGE}),
                conflict AS (
                  SELECT edge_key,
                         count(DISTINCT description) > 1 AS description_conflict,
                         count(DISTINCT keywords) > 1 AS keywords_conflict
                  FROM current_edge
                  GROUP BY edge_key
                )
                SELECT e.edge_key, e.source_id || '<SEP>' || e.target_id,
                       'description', e.description,
                       e.shard_id, e.snapshot_id
                FROM current_edge e JOIN conflict USING (edge_key)
                WHERE description_conflict
                UNION ALL
                SELECT e.edge_key, e.source_id || '<SEP>' || e.target_id,
                       'keywords', e.keywords,
                       e.shard_id, e.snapshot_id
                FROM current_edge e JOIN conflict USING (edge_key)
                WHERE keywords_conflict
                ORDER BY 1, 3, 5
                """,
                [dataset_id],
                batch_size,
            ),
        )
        return ImportPaths(
            entities_csv=entities_path,
            relationships_csv=relationships_path,
            aliases_csv=aliases_path,
            entity_conflicts_csv=entity_conflicts_path,
            edge_conflicts_csv=edge_conflicts_path,
            ledger=self.path,
            report=output / "build-report.json",
        )

    def _entity_export_rows(
        self,
        dataset_id: str,
        filter_keys: Sequence[str] | None = None,
        *,
        batch_size: int = DEFAULT_EXPORT_BATCH_SIZE,
        include_embedding: bool = True,
        min_degree: int | None = None,
    ) -> Iterator[tuple[Any, ...]]:
        self._validate_incremental_keys(filter_keys)
        effective_min_degree = (
            self.min_degree(dataset_id)
            if min_degree is None
            else self._validate_min_degree(min_degree)
        )
        entity_filter = ""
        edge_filter = ""
        if filter_keys is not None:
            self._load_key_filter("entity_export_filter", filter_keys)
            entity_filter = (
                " AND e.entity_key IN (SELECT key FROM entity_export_filter)"
            )
            edge_filter = (
                " AND (e.source_key IN (SELECT key FROM entity_export_filter)"
                " OR e.target_key IN (SELECT key FROM entity_export_filter))"
            )
        current_entity = CURRENT_ENTITY + entity_filter
        current_edge = CURRENT_EDGE + edge_filter
        vector_cte = """
            , ranked_vector AS (
              SELECT v.entity_key, v.embedding,
                     row_number() OVER (
                       PARTITION BY v.entity_key
                       ORDER BY v.shard_id, v.record_id, v.entity_name
                     ) AS vector_rank
              FROM entity_vectors v
              JOIN current_snapshots c USING (dataset_id, shard_id, snapshot_id)
              WHERE v.dataset_id = ?
            )
        """ if include_embedding else ""
        vector_value = "v.embedding" if include_embedding else "NULL"
        vector_join = """
            LEFT JOIN ranked_vector v
              ON v.entity_key = b.entity_key AND v.vector_rank = 1
        """ if include_embedding else ""
        degree_where = "WHERE coalesce(d.degree, 0) >= ?" if effective_min_degree > 0 else ""
        parameters: list[Any] = [dataset_id] * (4 if include_embedding else 3)
        if effective_min_degree > 0:
            parameters.append(effective_min_degree)
        yield from self._iter_query_rows(
            f"""
            WITH current_entity AS ({current_entity}),
            current_edge AS ({current_edge}),
            unique_edge AS ({UNIQUE_EDGE}),
            entity_base AS (
              SELECT
                entity_key,
                min(source_id) AS source_id,
                min(name) AS name,
                min(entity_type) AS entity_type,
                min(description) AS description,
                count(DISTINCT shard_id) AS shard_count,
                list(DISTINCT shard_id ORDER BY shard_id) AS shards,
                list(DISTINCT entity_type ORDER BY entity_type) AS entity_types,
                count(DISTINCT source_id) AS source_id_count
              FROM current_entity
              GROUP BY entity_key
            ),
            incident AS (
              SELECT first_key AS entity_key FROM unique_edge
              UNION ALL
              SELECT second_key AS entity_key FROM unique_edge
            ),
            degree AS (
              SELECT entity_key, count(*) AS degree
              FROM incident GROUP BY entity_key
            ),
            evidence AS (
              SELECT r.object_key, count(DISTINCT r.shard_id || chr(31) || r.chunk_id) AS count
              FROM evidence_refs r
              JOIN current_snapshots c USING (dataset_id, shard_id, snapshot_id)
              WHERE r.dataset_id = ? AND r.object_kind = 'entity'
              GROUP BY r.object_key
            )
            {vector_cte}
            SELECT b.entity_key, b.source_id, b.name, b.entity_type, b.description,
                   {vector_value}, b.shard_count, coalesce(d.degree, 0), coalesce(e.count, 0),
                   b.shards, b.entity_types, b.source_id_count
            FROM entity_base b
            LEFT JOIN degree d USING (entity_key)
            LEFT JOIN evidence e ON e.object_key = b.entity_key
            {vector_join}
            {degree_where}
            ORDER BY b.entity_key
            """,
            parameters,
            batch_size,
        )

    def _edge_export_rows(
        self,
        dataset_id: str,
        filter_keys: Sequence[str] | None = None,
        *,
        batch_size: int = DEFAULT_EXPORT_BATCH_SIZE,
    ) -> Iterator[tuple[Any, ...]]:
        self._validate_incremental_keys(filter_keys)
        edge_filter = ""
        if filter_keys is not None:
            self._load_key_filter("edge_export_filter", filter_keys)
            edge_filter = " AND e.edge_key IN (SELECT key FROM edge_export_filter)"
        current_edge = CURRENT_EDGE + edge_filter
        yield from self._iter_query_rows(
            f"""
            WITH current_edge AS ({current_edge}),
            edge_base AS (
              SELECT
                edge_key,
                least(min(source_key), min(target_key)) AS first_key,
                greatest(max(source_key), max(target_key)) AS second_key,
                count(DISTINCT shard_id) AS shard_count,
                min(description) AS description,
                   string_agg(DISTINCT keywords, '<SEP>' ORDER BY keywords)
                     FILTER (WHERE keywords <> '') AS keywords,
                avg(weight) AS average_weight,
                list(DISTINCT shard_id ORDER BY shard_id) AS shards,
                count(
                  DISTINCT least(source_key, target_key)
                  || chr(31)
                  || greatest(source_key, target_key)
                ) AS endpoint_count
              FROM current_edge
              GROUP BY edge_key
            ),
            evidence AS (
              SELECT r.object_key, count(DISTINCT r.shard_id || chr(31) || r.chunk_id) AS count
              FROM evidence_refs r
              JOIN current_snapshots c USING (dataset_id, shard_id, snapshot_id)
              WHERE r.dataset_id = ? AND r.object_kind = 'relation'
              GROUP BY r.object_key
            )
            SELECT b.edge_key, b.first_key, b.second_key, b.shard_count,
                   b.description, coalesce(b.keywords, ''), b.average_weight,
                   b.shards, coalesce(e.count, 0), b.endpoint_count
            FROM edge_base b
            LEFT JOIN evidence e ON e.object_key = b.edge_key
            ORDER BY b.edge_key
            """,
            [dataset_id, dataset_id],
            batch_size,
        )

    def _approved_alias_rows(
        self,
        dataset_id: str,
        graph_version: str,
        *,
        batch_size: int,
        min_degree: int | None = None,
    ) -> Iterator[tuple[Any, ...]]:
        effective_min_degree = (
            self.min_degree(dataset_id)
            if min_degree is None
            else self._validate_min_degree(min_degree)
        )
        connected_cte = (
            """
            , connected_entity AS (
              SELECT DISTINCT source_key AS entity_key
              FROM edge_occurrences e
              JOIN current_snapshots c USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
              UNION
              SELECT DISTINCT target_key AS entity_key
              FROM edge_occurrences e
              JOIN current_snapshots c USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
            )
            """
            if effective_min_degree > 0
            else ""
        )
        connected_join = (
            "JOIN connected_entity USING (entity_key)"
            if effective_min_degree > 0
            else ""
        )
        params = (
            [dataset_id, dataset_id, dataset_id, dataset_id]
            if effective_min_degree > 0
            else [dataset_id, dataset_id]
        )
        rows = self._iter_query_rows(
            f"""
            WITH current_entity AS (
              SELECT DISTINCT entity_key
              FROM entity_occurrences e
              JOIN current_snapshots c
                USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
            )
            {connected_cte},
            approved AS (
              SELECT dataset_id, entity_key, alias,
                     lower(trim(alias)) AS alias_key,
                     source, relationship, confidence
              FROM alias_candidates
              WHERE dataset_id = ? AND review_status = 'approved'
            ),
            ranked AS (
              SELECT approved.*,
                     row_number() OVER (
                       PARTITION BY entity_key, alias_key
                       ORDER BY source, relationship, confidence DESC
                     ) AS position
              FROM approved
              JOIN current_entity USING (entity_key)
              {connected_join}
            )
            SELECT entity_key, alias_key, source, relationship, confidence
            FROM ranked
            WHERE position = 1
            ORDER BY entity_key, alias_key
            """,
            params,
            batch_size,
        )
        for entity_key_value, alias_key, source, relationship, confidence in rows:
            alias_id = _alias_projection_id(dataset_id, str(alias_key))
            yield (
                str(entity_key_value),
                alias_id,
                "HAS_ALIAS",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                dataset_id,
                graph_version,
                str(source),
                str(relationship),
                float(confidence),
                "approved",
            )

    def _alias_nodes(
        self,
        dataset_id: str,
        graph_version: str,
        *,
        batch_size: int,
        min_degree: int | None = None,
    ) -> Iterator[tuple[str, str, str]]:
        effective_min_degree = (
            self.min_degree(dataset_id)
            if min_degree is None
            else self._validate_min_degree(min_degree)
        )
        connected_cte = (
            """
            , connected_entity AS (
              SELECT DISTINCT source_key AS entity_key
              FROM edge_occurrences e
              JOIN current_snapshots c USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
              UNION
              SELECT DISTINCT target_key AS entity_key
              FROM edge_occurrences e
              JOIN current_snapshots c USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
            )
            """
            if effective_min_degree > 0
            else ""
        )
        connected_join = (
            "JOIN connected_entity USING (entity_key)"
            if effective_min_degree > 0
            else ""
        )
        params = (
            [dataset_id, dataset_id, dataset_id, dataset_id]
            if effective_min_degree > 0
            else [dataset_id, dataset_id]
        )
        rows = self._iter_query_rows(
            f"""
            WITH current_entity AS (
              SELECT DISTINCT entity_key
              FROM entity_occurrences e
              JOIN current_snapshots c
                USING (dataset_id, shard_id, snapshot_id)
              WHERE e.dataset_id = ?
            )
            {connected_cte}
            SELECT lower(trim(a.alias)) AS alias_key,
                   min(a.alias) AS plain_alias
            FROM alias_candidates a
            JOIN current_entity USING (entity_key)
            {connected_join}
            WHERE a.dataset_id = ? AND a.review_status = 'approved'
            GROUP BY lower(trim(a.alias))
            ORDER BY alias_key
            """,
            params,
            batch_size,
        )
        for alias_key, plain_alias in rows:
            yield (
                _alias_projection_id(dataset_id, str(alias_key)),
                str(alias_key),
                str(plain_alias),
            )

    def _iter_query_rows(
        self,
        query: str,
        parameters: Sequence[Any],
        batch_size: int,
    ) -> Iterator[tuple[Any, ...]]:
        if batch_size < 1:
            raise ValueError("query batch_size must be positive")
        self.connection.execute(query, parameters)
        while True:
            rows = self._fetch_export_batch(batch_size)
            if not rows:
                return
            yield from rows

    def _fetch_export_batch(self, batch_size: int) -> list[tuple[Any, ...]]:
        return self.connection.fetchmany(batch_size)

    @staticmethod
    def _validate_incremental_keys(filter_keys: Sequence[str] | None) -> None:
        if filter_keys is not None and len(filter_keys) > MAX_INCREMENTAL_EXPORT_KEYS:
            raise ValueError(
                f"incremental exports accept at most {MAX_INCREMENTAL_EXPORT_KEYS} keys"
            )

    def desired_entities(
        self, dataset_id: str, entity_keys: Sequence[str]
    ) -> list[dict[str, Any]]:
        return list(self._desired_entity_rows(dataset_id, entity_keys))

    def _desired_entity_rows(
        self,
        dataset_id: str,
        entity_keys: Sequence[str] | None,
        *,
        include_embedding: bool = True,
        batch_size: int = DEFAULT_EXPORT_BATCH_SIZE,
    ) -> Iterator[dict[str, Any]]:
        for row in self._entity_export_rows(
            dataset_id, entity_keys, include_embedding=include_embedding, batch_size=batch_size
        ):
            (
                entity_id,
                source_id,
                name,
                entity_type,
                description,
                embedding,
                shard_count,
                degree,
                evidence_count,
                shards,
                entity_types,
                source_id_count,
            ) = row
            if int(source_id_count) != 1:
                raise ValueError(f"entity key collision detected for {entity_id}")
            yield {
                "id": entity_id,
                "source_id": source_id,
                "name": name,
                "entity_type": entity_type,
                "description": description,
                "embedding": list(embedding) if embedding is not None else None,
                "occurrence_shards": shard_count,
                "degree": degree,
                "evidence_count": evidence_count,
                "source_shards_json": _json_list(shards),
                "entity_types_json": _json_list(entity_types),
                "dataset_id": dataset_id,
            }

    def desired_edges(
        self, dataset_id: str, edge_keys: Sequence[str]
    ) -> list[dict[str, Any]]:
        return list(self._desired_edge_rows(dataset_id, edge_keys))

    def _desired_edge_rows(
        self,
        dataset_id: str,
        edge_keys: Sequence[str] | None,
        *,
        batch_size: int = DEFAULT_EXPORT_BATCH_SIZE,
    ) -> Iterator[dict[str, Any]]:
        for row in self._edge_export_rows(dataset_id, edge_keys, batch_size=batch_size):
            (
                edge_id,
                first_key,
                second_key,
                shard_count,
                description,
                keywords,
                average_weight,
                shards,
                evidence_count,
                endpoint_count,
            ) = row
            if int(endpoint_count) != 1:
                raise ValueError(f"edge key collision detected for {edge_id}")
            yield {
                "edge_key": edge_id,
                "start_id": first_key,
                "end_id": second_key,
                "occurrence_count": shard_count,
                "description": description,
                "keywords": keywords,
                "average_weight": average_weight,
                "source_shards_json": _json_list(shards),
                "evidence_count": evidence_count,
                "dataset_id": dataset_id,
            }

    def verification_entities(
        self, dataset_id: str, batch_size: int
    ) -> Iterator[dict[str, Any]]:
        return self._desired_entity_rows(
            dataset_id, None, include_embedding=False, batch_size=batch_size
        )

    def verification_edges(
        self, dataset_id: str, batch_size: int
    ) -> Iterator[dict[str, Any]]:
        return self._desired_edge_rows(dataset_id, None, batch_size=batch_size)

    def verification_snapshots(self, dataset_id: str) -> list[tuple[str, str, Path, str]]:
        rows = self.connection.execute(
            """
            SELECT shard_id, snapshot_id, manifest_path, graph_sha256
            FROM current_snapshots JOIN shard_snapshots USING (dataset_id, shard_id, snapshot_id)
            WHERE dataset_id = ? ORDER BY shard_id
            """,
            [dataset_id],
        ).fetchall()
        return [
            (str(shard), str(snapshot), Path(path), str(digest))
            for shard, snapshot, path, digest in rows
        ]

    def batch_changes(self, batch_id: str) -> dict[str, Any]:
        row = self.connection.execute(
            """
            SELECT dataset_id, shard_id, previous_snapshot_id, snapshot_id, state
            FROM change_batches WHERE batch_id = ?
            """,
            [batch_id],
        ).fetchone()
        if row is None:
            raise KeyError(f"change batch does not exist: {batch_id}")
        item_rows = self.connection.execute(
            """
            SELECT object_kind, change_kind, object_key
            FROM change_batch_items
            WHERE batch_id = ?
            ORDER BY sequence
            """,
            [batch_id],
        ).fetchall()
        return {
            "batch_id": batch_id,
            "dataset_id": str(row[0]),
            "shard_id": str(row[1]),
            "previous_snapshot_id": str(row[2]) if row[2] is not None else None,
            "snapshot_id": str(row[3]),
            "state": str(row[4]),
            "items": [
                {
                    "object_kind": str(item[0]),
                    "change_kind": str(item[1]),
                    "object_key": str(item[2]),
                }
                for item in item_rows
            ],
        }

    def pending_batches(self, dataset_id: str) -> list[str]:
        rows = self.connection.execute(
            """
            SELECT batch_id FROM change_batches
            WHERE dataset_id = ? AND state IN ('prepared', 'applied', 'failed')
            ORDER BY created_at, batch_id
            """,
            [dataset_id],
        ).fetchall()
        return [str(row[0]) for row in rows]

    def replayable_batches(self, dataset_id: str) -> list[str]:
        rows = self.connection.execute(
            """
            SELECT batch_id FROM change_batches
            WHERE dataset_id = ? AND state IN ('prepared', 'failed')
            ORDER BY created_at, batch_id
            """,
            [dataset_id],
        ).fetchall()
        return [str(row[0]) for row in rows]

    def applied_batch_count(self, dataset_id: str) -> int:
        row = self.connection.execute(
            """
            SELECT count(*) FROM change_batches
            WHERE dataset_id = ? AND state = 'applied'
            """,
            [dataset_id],
        ).fetchone()
        return int(row[0]) if row else 0

    def batch_affected_keys(
        self, batch_id: str
    ) -> tuple[list[str], list[str]]:
        rows = self.connection.execute(
            """
            SELECT object_kind, change_kind, object_key
            FROM change_batch_items
            WHERE batch_id = ?
            ORDER BY sequence
            """,
            [batch_id],
        ).fetchall()
        entity_keys = {
            str(row[2])
            for row in rows
            if str(row[0]) == "entity"
        }
        edge_keys = {
            str(row[2])
            for row in rows
            if str(row[0]) == "relation"
        }
        if edge_keys:
            endpoint_rows = self.connection.execute(
                """
                SELECT DISTINCT source_key AS key FROM edge_occurrences
                WHERE list_contains(?, edge_key)
                UNION
                SELECT DISTINCT target_key AS key FROM edge_occurrences
                WHERE list_contains(?, edge_key)
                """,
                [list(edge_keys), list(edge_keys)],
            ).fetchall()
            entity_keys.update(str(row[0]) for row in endpoint_rows)
        return sorted(entity_keys), sorted(edge_keys)

    def _load_key_filter(self, table: str, keys: Sequence[str]) -> None:
        self.connection.execute(f"DROP TABLE IF EXISTS {table}")
        self.connection.execute(f"CREATE TEMP TABLE {table} (key VARCHAR NOT NULL)")
        if keys:
            self.connection.executemany(
                f"INSERT INTO {table} VALUES (?)",
                [[key] for key in keys],
            )

    def conflicts(self, dataset_id: str) -> dict[str, int]:
        entity_conflicts = self.connection.execute(
            f"""
            WITH current_entity AS ({CURRENT_ENTITY})
            SELECT count(*) FROM (
              SELECT entity_key FROM current_entity
              GROUP BY entity_key
              HAVING count(DISTINCT entity_type) > 1
                 OR count(DISTINCT description) > 1
                 OR count(DISTINCT name) > 1
            )
            """,
            [dataset_id],
        ).fetchone()
        edge_conflicts = self.connection.execute(
            f"""
            WITH current_edge AS ({CURRENT_EDGE})
            SELECT count(*) FROM (
              SELECT edge_key FROM current_edge
              GROUP BY edge_key
              HAVING count(DISTINCT description) > 1
                 OR count(DISTINCT keywords) > 1
            )
            """,
            [dataset_id],
        ).fetchone()
        return {
            "entity_conflicts": int(entity_conflicts[0] if entity_conflicts else 0),
            "edge_conflicts": int(edge_conflicts[0] if edge_conflicts else 0),
        }

    def diff_snapshots(
        self,
        dataset_id: str,
        shard_id: str,
        previous_snapshot_id: str | None,
        snapshot_id: str,
    ) -> ChangeSet:
        if previous_snapshot_id is None:
            def keys(table: str, value_column: str) -> set[str]:
                result = self.connection.execute(
                    f"""
                    SELECT DISTINCT {value_column}
                    FROM {table}
                    WHERE dataset_id = ? AND shard_id = ? AND snapshot_id = ?
                    """,
                    [dataset_id, shard_id, snapshot_id],
                ).fetchall()
                return {str(row[0]) for row in result}

            return ChangeSet(
                dataset_id=dataset_id,
                shard_id=shard_id,
                previous_snapshot_id=None,
                snapshot_id=snapshot_id,
                added_entity_keys=tuple(
                    sorted(keys("entity_occurrences", "entity_key"))
                ),
                added_edge_keys=tuple(
                    sorted(keys("edge_occurrences", "edge_key"))
                ),
            )

        def rows(table: str, value_column: str, snapshot: str) -> dict[str, str]:
            result = self.connection.execute(
                f"""
                SELECT {value_column}, list(attribute_hash ORDER BY attribute_hash) AS hashes
                FROM {table}
                WHERE dataset_id = ? AND shard_id = ? AND snapshot_id = ?
                GROUP BY {value_column}
                """,
                [dataset_id, shard_id, snapshot],
            ).fetchall()
            return {
                str(row[0]): json.dumps(row[1], separators=(",", ":"))
                for row in result
            }

        old_nodes = (
            rows("entity_occurrences", "entity_key", previous_snapshot_id)
            if previous_snapshot_id
            else {}
        )
        new_nodes = rows("entity_occurrences", "entity_key", snapshot_id)
        old_edges = (
            rows("edge_occurrences", "edge_key", previous_snapshot_id)
            if previous_snapshot_id
            else {}
        )
        new_edges = rows("edge_occurrences", "edge_key", snapshot_id)

        def evidence_hashes(snapshot: str) -> dict[tuple[str, str], str]:
            result = self.connection.execute(
                """
                SELECT object_kind, object_key,
                       list(
                         chunk_id || chr(31) || document_id || chr(31) || status
                         ORDER BY chunk_id, document_id, status
                       ) AS evidence
                FROM evidence_refs
                WHERE dataset_id = ? AND shard_id = ? AND snapshot_id = ?
                GROUP BY object_kind, object_key
                """,
                [dataset_id, shard_id, snapshot],
            ).fetchall()
            return {
                (str(row[0]), str(row[1])): json.dumps(
                    row[2], separators=(",", ":"), sort_keys=True
                )
                for row in result
            }

        old_evidence = (
            evidence_hashes(previous_snapshot_id) if previous_snapshot_id else {}
        )
        new_evidence = evidence_hashes(snapshot_id)
        changed_entity_keys = {
            key
            for key in set(old_nodes) & set(new_nodes)
            if old_nodes[key] != new_nodes[key]
        }
        changed_edge_keys = {
            key
            for key in set(old_edges) & set(new_edges)
            if old_edges[key] != new_edges[key]
        }
        for object_key in set(old_evidence) | set(new_evidence):
            if old_evidence.get(object_key) == new_evidence.get(object_key):
                continue
            object_kind, key = object_key
            if object_kind == "entity":
                changed_entity_keys.add(key)
            else:
                changed_edge_keys.add(key)
        return ChangeSet(
            dataset_id=dataset_id,
            shard_id=shard_id,
            previous_snapshot_id=previous_snapshot_id,
            snapshot_id=snapshot_id,
            added_entity_keys=tuple(sorted(set(new_nodes) - set(old_nodes))),
            removed_entity_keys=tuple(sorted(set(old_nodes) - set(new_nodes))),
            added_edge_keys=tuple(sorted(set(new_edges) - set(old_edges))),
            removed_edge_keys=tuple(sorted(set(old_edges) - set(new_edges))),
            changed_entity_keys=tuple(sorted(changed_entity_keys)),
            changed_edge_keys=tuple(sorted(changed_edge_keys)),
        )

    def record_change_batch(
        self,
        changes: ChangeSet,
        *,
        exporter_version: str,
        created_at: datetime,
    ) -> str:
        previous_snapshot = changes.previous_snapshot_id or "__initial__"
        batch_id = hashlib.sha256(
            (
                f"{changes.dataset_id}/{changes.shard_id}/"
                f"{previous_snapshot}/{changes.snapshot_id}/{exporter_version}"
            ).encode()
        ).hexdigest()
        payload_hash = _change_payload_hash(changes)
        with self.transaction():
            existing = self.connection.execute(
                "SELECT payload_hash FROM change_batches WHERE batch_id = ?",
                [batch_id],
            ).fetchone()
            if existing is not None:
                existing_hash = str(existing[0])
                if existing_hash != payload_hash and not self._matches_legacy_initial_batch(
                    changes, existing_hash
                ):
                    raise ValueError(
                        f"change batch id collision for {batch_id}; "
                        "the existing payload hash does not match"
                    )
                return batch_id
            self.connection.execute(
                """
                INSERT INTO change_batches (
                  batch_id, dataset_id, shard_id, previous_snapshot_id,
                  snapshot_id, state, payload_hash, created_at
                )
                VALUES (?, ?, ?, ?, ?, 'prepared', ?, ?)
                ON CONFLICT (batch_id) DO NOTHING
                """,
                [
                    batch_id,
                    changes.dataset_id,
                    changes.shard_id,
                    changes.previous_snapshot_id,
                    changes.snapshot_id,
                    payload_hash,
                    _as_utc_naive(created_at),
                ],
            )
            item_groups = (
                ("entity", "added", changes.added_entity_keys),
                ("entity", "removed", changes.removed_entity_keys),
                ("entity", "changed", changes.changed_entity_keys),
                ("relation", "added", changes.added_edge_keys),
                ("relation", "removed", changes.removed_edge_keys),
                ("relation", "changed", changes.changed_edge_keys),
            )
            sequence = 0
            for object_kind, change_kind, keys in item_groups:
                if not keys:
                    continue
                self.connection.execute(
                    """
                    INSERT INTO change_batch_items (
                      batch_id, sequence, object_kind, change_kind, object_key
                    )
                    SELECT
                      ?,
                      CAST(input.ordinality AS BIGINT) - 1 + ?,
                      ?,
                      ?,
                      input.object_key
                    FROM UNNEST(?::VARCHAR[]) WITH ORDINALITY
                      AS input(object_key, ordinality)
                    """,
                    [
                        batch_id,
                        sequence,
                        object_kind,
                        change_kind,
                        list(keys),
                    ],
                )
                sequence += len(keys)
        return batch_id

    def _matches_legacy_initial_batch(self, changes: ChangeSet, existing_hash: str) -> bool:
        if (
            changes.previous_snapshot_id is not None
            or changes.removed_entity_keys
            or changes.removed_edge_keys
            or changes.changed_entity_keys
            or changes.changed_edge_keys
        ):
            return False

        # Legacy initial diffs marked every object with evidence as changed.
        rows = self.connection.execute(
            """
            SELECT DISTINCT object_kind = 'entity' AS is_entity, object_key
            FROM evidence_refs
            WHERE dataset_id = ? AND shard_id = ? AND snapshot_id = ?
            """,
            [changes.dataset_id, changes.shard_id, changes.snapshot_id],
        ).fetchall()
        legacy_changes = changes.model_copy(
            update={
                "changed_entity_keys": tuple(sorted(key for is_entity, key in rows if is_entity)),
                "changed_edge_keys": tuple(sorted(key for is_entity, key in rows if not is_entity)),
            }
        )
        return _change_payload_hash(legacy_changes) == existing_hash

    def mark_change_batch(self, batch_id: str, state: str) -> None:
        if state not in {"prepared", "applied", "verified", "failed"}:
            raise ValueError(f"unsupported batch state: {state}")
        self.connection.execute(
            "UPDATE change_batches SET state = ? WHERE batch_id = ?", [state, batch_id]
        )

    def complete_change_batch(
        self,
        *,
        dataset_id: str,
        batch_id: str,
        job_id: str,
        checkpoint: int,
        updated_at: datetime,
    ) -> None:
        """Mark a verified mutation applied and persist its checkpoint atomically."""

        if checkpoint < 1:
            raise ValueError("checkpoint must be positive")
        with self.transaction():
            row = self.connection.execute(
                """
                SELECT state FROM change_batches
                WHERE batch_id = ? AND dataset_id = ?
                """,
                [batch_id, dataset_id],
            ).fetchone()
            if row is None:
                raise KeyError(f"change batch does not exist: {batch_id}")
            if str(row[0]) not in {"prepared", "failed"}:
                raise ValueError(
                    f"change batch {batch_id} cannot be completed from state {row[0]}"
                )
            job = self.connection.execute(
                "SELECT status FROM sync_jobs WHERE job_id = ? AND dataset_id = ?",
                [job_id, dataset_id],
            ).fetchone()
            if job is None:
                raise KeyError(f"sync job does not exist: {job_id}")
            self.connection.execute(
                """
                UPDATE change_batches
                SET state = 'applied'
                WHERE batch_id = ? AND dataset_id = ?
                """,
                [batch_id, dataset_id],
            )
            self.connection.execute(
                """
                UPDATE sync_jobs
                SET status = 'running', checkpoint = ?, updated_at = ?
                WHERE job_id = ?
                """,
                [checkpoint, _as_utc_naive(updated_at), job_id],
            )

    def start_sync_job(
        self,
        *,
        job_id: str,
        dataset_id: str,
        graph_version: str,
        updated_at: datetime,
        checkpoint: int | None = None,
    ) -> None:
        initial_checkpoint = (
            self.applied_batch_count(dataset_id) if checkpoint is None else checkpoint
        )
        if initial_checkpoint < 0:
            raise ValueError("checkpoint cannot be negative")
        self.connection.execute(
            """
            INSERT INTO sync_jobs (
              job_id, dataset_id, shard_id, snapshot_id, status, checkpoint, updated_at
            )
            VALUES (?, ?, '__all__', ?, 'running', ?, ?)
            ON CONFLICT (job_id)
            DO UPDATE SET
              status = 'running',
              snapshot_id = excluded.snapshot_id,
              checkpoint = excluded.checkpoint,
              updated_at = excluded.updated_at
            """,
            [
                job_id,
                dataset_id,
                graph_version,
                initial_checkpoint,
                _as_utc_naive(updated_at),
            ],
        )

    def update_sync_job(
        self,
        job_id: str,
        *,
        status: str,
        checkpoint: int,
        updated_at: datetime,
    ) -> None:
        if status not in {"running", "completed", "failed"}:
            raise ValueError(f"unsupported sync job state: {status}")
        self.connection.execute(
            """
            UPDATE sync_jobs
            SET status = ?, checkpoint = ?, updated_at = ?
            WHERE job_id = ?
            """,
            [status, checkpoint, _as_utc_naive(updated_at), job_id],
        )

    def sync_job(self, job_id: str) -> dict[str, Any] | None:
        row = self.connection.execute(
            """
            SELECT job_id, dataset_id, snapshot_id, status, checkpoint, updated_at
            FROM sync_jobs
            WHERE job_id = ?
            """,
            [job_id],
        ).fetchone()
        if row is None:
            return None
        return {
            "job_id": str(row[0]),
            "dataset_id": str(row[1]),
            "graph_version": str(row[2]),
            "status": str(row[3]),
            "checkpoint": int(row[4]),
            "updated_at": row[5],
        }

    def upsert_alias(self, record: AliasRecord) -> None:
        self.connection.execute(
            """
            INSERT INTO alias_candidates (
              dataset_id, entity_key, alias, source, relationship,
              confidence, review_status
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (dataset_id, entity_key, alias, source)
            DO UPDATE SET
              relationship = excluded.relationship,
              confidence = excluded.confidence,
              review_status = excluded.review_status
            """,
            [
                record.dataset_id,
                record.entity_key,
                record.alias,
                record.source,
                record.relationship,
                record.confidence,
                record.review_status,
            ],
        )

    def aliases(
        self,
        dataset_id: str,
        *,
        text: str | None = None,
        review_status: str | None = None,
        limit: int = 50,
    ) -> list[AliasRecord]:
        clauses = ["dataset_id = ?"]
        params: list[Any] = [dataset_id]
        if text:
            clauses.append("lower(alias) LIKE ?")
            params.append(f"%{text.lower()}%")
        if review_status:
            clauses.append("review_status = ?")
            params.append(review_status)
        params.append(limit)
        rows = self.connection.execute(
            f"""
            SELECT dataset_id, entity_key, alias, source, relationship,
                   confidence, review_status
            FROM alias_candidates
            WHERE {' AND '.join(clauses)}
            ORDER BY confidence DESC, alias, entity_key
            LIMIT ?
            """,
            params,
        ).fetchall()
        return [
            AliasRecord(
                dataset_id=str(row[0]),
                entity_key=str(row[1]),
                alias=str(row[2]),
                source=str(row[3]),
                relationship=row[4],
                confidence=float(row[5]),
                review_status=row[6],
            )
            for row in rows
        ]

    def iter_chunks_by_object(
        self,
        dataset_id: str,
        object_kind: Literal["entity", "relation"],
        object_keys: Iterable[str],
        *,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, object]]:
        keys = list(dict.fromkeys(object_keys))
        if not keys:
            return []
        rows = self.connection.execute(
            """
            SELECT r.object_key, r.object_kind, r.chunk_id, r.document_id,
                   c.file_path, c.content, c.tokens, r.status, r.shard_id
            FROM evidence_refs r
            JOIN published_snapshots s USING (dataset_id, shard_id, snapshot_id)
            LEFT JOIN chunks c USING (dataset_id, shard_id, snapshot_id, chunk_id)
            WHERE r.dataset_id = ?
              AND r.object_kind = ?
              AND list_contains(?, r.object_key)
            ORDER BY r.object_key, r.status, r.shard_id, r.chunk_id
            LIMIT ? OFFSET ?
            """,
            [dataset_id, object_kind, keys, limit, offset],
        ).fetchall()
        return [
            {
                "object_key": row[0],
                "object_kind": row[1],
                "chunk_id": row[2],
                "document_id": row[3],
                "file_path": row[4] or "",
                "content": row[5] or "",
                "tokens": row[6],
                "status": row[7],
                "shard_id": row[8],
            }
            for row in rows
        ]

    def evidence_count_by_object(
        self,
        dataset_id: str,
        object_kind: Literal["entity", "relation"],
        object_key: str,
    ) -> int:
        row = self.connection.execute(
            """
            SELECT count(*)
            FROM evidence_refs r
            JOIN published_snapshots s USING (dataset_id, shard_id, snapshot_id)
            WHERE r.dataset_id = ? AND r.object_kind = ? AND r.object_key = ?
            """,
            [dataset_id, object_kind, object_key],
        ).fetchone()
        return int(row[0]) if row else 0

    def document_chunks(
        self,
        dataset_id: str,
        *,
        document_id: str | None = None,
        file_path: str | None = None,
        shard_id: str | None = None,
    ) -> tuple[str, str, str, list[tuple[str, str, int | None]]] | None:
        """Fetch ordered chunks for a single source document from the ledger."""
        doc_id = (document_id or "").strip()
        fpath = (file_path or "").strip()
        shard = (shard_id or "").strip()
        if not doc_id and not fpath:
            return None

        for snap_table in ("published_snapshots", "current_snapshots"):
            target: tuple[str, str, str] | None = None
            if doc_id:
                params: list[Any] = [dataset_id, doc_id]
                shard_clause = ""
                if shard:
                    shard_clause = " AND c.shard_id = ?"
                    params.append(shard)
                row = self.connection.execute(
                    f"""
                    SELECT c.document_id, c.file_path, c.shard_id
                    FROM chunks c
                    JOIN {snap_table} s USING (dataset_id, shard_id, snapshot_id)
                    WHERE c.dataset_id = ? AND c.document_id = ?{shard_clause}
                    LIMIT 1
                    """,
                    params,
                ).fetchone()
                if row:
                    target = (str(row[0]), str(row[1]), str(row[2]))

            if target is None and fpath:
                basename = Path(fpath).name
                params = [dataset_id, fpath, basename]
                shard_clause = ""
                if shard:
                    shard_clause = " AND c.shard_id = ?"
                    params.append(shard)
                row = self.connection.execute(
                    f"""
                    SELECT c.document_id, c.file_path, c.shard_id
                    FROM chunks c
                    JOIN {snap_table} s USING (dataset_id, shard_id, snapshot_id)
                    WHERE c.dataset_id = ?
                      AND (c.file_path = ? OR c.file_path = ?){shard_clause}
                    LIMIT 1
                    """,
                    params,
                ).fetchone()
                if row:
                    target = (str(row[0]), str(row[1]), str(row[2]))

            if target is None:
                continue

            resolved_doc_id, resolved_file_path, resolved_shard_id = target
            rows = self.connection.execute(
                f"""
                SELECT c.chunk_id, c.content, c.tokens
                FROM chunks c
                JOIN {snap_table} s USING (dataset_id, shard_id, snapshot_id)
                WHERE c.dataset_id = ?
                  AND c.shard_id = ?
                  AND c.document_id = ?
                ORDER BY c.chunk_id ASC
                """,
                [dataset_id, resolved_shard_id, resolved_doc_id],
            ).fetchall()
            if rows:
                return (
                    resolved_doc_id,
                    resolved_file_path,
                    resolved_shard_id,
                    [
                        (
                            str(r[0]),
                            str(r[1] or ""),
                            int(r[2]) if r[2] is not None else None,
                        )
                        for r in rows
                    ],
                )
        return None


def publish_report(
    path: Path, report: BuildReport, conflicts: dict[str, int], paths: ImportPaths
) -> None:
    payload = report.model_dump(mode="json")
    payload["conflicts"] = conflicts
    payload["imports"] = {
        "entities_csv": str(paths.entities_csv),
        "relationships_csv": str(paths.relationships_csv),
        "aliases_csv": str(paths.aliases_csv),
        "entity_conflicts_csv": str(paths.entity_conflicts_csv),
        "edge_conflicts_csv": str(paths.edge_conflicts_csv),
        "ledger": str(paths.ledger),
    }
    write_json_atomic(path, payload)


def _json_list(value: object) -> str:
    if value is None:
        return "[]"
    if isinstance(value, list):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return json.dumps([value], ensure_ascii=False, separators=(",", ":"))


def _vector_csv(value: object) -> str:
    if value is None:
        return ""
    return ";".join(
        format(float(item), ".9g") for item in cast(Sequence[Any], value)
    )


def _alias_projection_id(dataset_id: str, normalized_alias: str) -> str:
    payload = json.dumps(
        [dataset_id, normalized_alias],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return f"a:{hashlib.sha256(payload.encode()).hexdigest()}"


def _write_conflict_csv(path: Path, rows: Iterable[tuple[Any, ...]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            ["object_key", "source_id", "field", "value", "shard_id", "snapshot_id"]
        )
        for row in rows:
            writer.writerow(row)


def _change_payload_hash(changes: ChangeSet) -> str:
    return hashlib.sha256(
        json.dumps(
            changes.model_dump(mode="json"),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()


def _as_utc_naive(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value
    return value.astimezone(UTC).replace(tzinfo=None)
