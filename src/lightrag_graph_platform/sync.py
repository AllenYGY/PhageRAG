"""Replayable application of prepared FULL_SNAPSHOT differences to Neo4j."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from lightrag_graph_platform.graph_store import GraphStore
from lightrag_graph_platform.ledger import MAX_INCREMENTAL_EXPORT_KEYS, Ledger


@dataclass(frozen=True)
class SyncResult:
    dataset_id: str
    batches: tuple[str, ...]
    nodes: int
    edges: int
    graph_version: str
    verified: bool


async def apply_pending(
    ledger_path: Path,
    dataset_id: str,
    graph_store: GraphStore,
    *,
    batch_size: int = 10_000,
    require_published: bool = False,
) -> SyncResult:
    ledger = Ledger(ledger_path)
    batches: list[str] = []
    graph_version = ledger.staged_version(dataset_id)
    replayable = ledger.replayable_batches(dataset_id)
    published_version = ledger.published_version(dataset_id)
    if require_published and published_version == "unpublished":
        ledger.close()
        raise RuntimeError("first publication requires state --mark-prepared-verified")
    target_is_staged = graph_version is not None
    if graph_version is None:
        if published_version == "unpublished":
            ledger.close()
            raise RuntimeError("no staged or published graph version exists")
        graph_version = published_version
        counts = ledger.published_counts(dataset_id)
    else:
        counts = ledger.current_counts(dataset_id)
    job_id = _stable_job_id(dataset_id, graph_version)
    checkpoint = 0
    job_started = False
    try:
        previous_job = ledger.sync_job(job_id)
        if target_is_staged:
            checkpoint = ledger.applied_batch_count(dataset_id)
        elif previous_job is not None:
            checkpoint = int(previous_job["checkpoint"])
        ledger.start_sync_job(
            job_id=job_id,
            dataset_id=dataset_id,
            graph_version=graph_version,
            updated_at=datetime.now(UTC),
            checkpoint=None if target_is_staged else checkpoint,
        )
        job_started = True
        await graph_store.set_sync_status(in_progress=True, job_id=job_id)
        if target_is_staged:
            if ledger.staged_version(dataset_id) is None:
                raise RuntimeError("prepared graph version disappeared before synchronization")
            for batch_id in replayable:
                try:
                    await _apply_batch(
                        ledger,
                        graph_store,
                        batch_id,
                        dataset_id,
                        batch_size,
                    )
                    await _verify_batch(
                        ledger,
                        graph_store,
                        batch_id,
                        dataset_id,
                        batch_size,
                    )
                    checkpoint += 1
                    ledger.complete_change_batch(
                        dataset_id=dataset_id,
                        batch_id=batch_id,
                        job_id=job_id,
                        checkpoint=checkpoint,
                        updated_at=datetime.now(UTC),
                    )
                    batches.append(batch_id)
                except Exception:
                    ledger.mark_change_batch(batch_id, "failed")
                    ledger.update_sync_job(
                        job_id,
                        status="failed",
                        checkpoint=checkpoint,
                        updated_at=datetime.now(UTC),
                    )
                    raise

        verification = await graph_store.verify_counts(
            nodes=counts.nodes,
            edges=counts.edges,
        )
        verified = bool(verification["nodes_match"] and verification["edges_match"])
        if verified:
            if target_is_staged:
                pending = ledger.pending_batches(dataset_id)
                ledger.finalize_staged_version(
                    dataset_id,
                    graph_version,
                    verified_batch_ids=pending,
                    published_at=datetime.now(UTC),
                )
            shards = ledger.published_shards(dataset_id)
            await graph_store.set_state(
                graph_version=graph_version,
                nodes=counts.nodes,
                edges=counts.edges,
                isolated_nodes=counts.isolated_nodes,
                degree_one_nodes=counts.degree_one_nodes,
                shards=shards,
            )
            if job_started:
                ledger.update_sync_job(
                    job_id,
                    status="completed",
                    checkpoint=checkpoint,
                    updated_at=datetime.now(UTC),
                )
            await graph_store.set_sync_status(in_progress=False, job_id=job_id)
            job_started = False
        elif job_started:
            ledger.update_sync_job(
                job_id,
                status="failed",
                checkpoint=checkpoint,
                updated_at=datetime.now(UTC),
            )
        return SyncResult(
            dataset_id=dataset_id,
            batches=tuple(batches),
            nodes=counts.nodes,
            edges=counts.edges,
            graph_version=graph_version,
            verified=verified,
        )
    except Exception:
        if job_started:
            ledger.update_sync_job(
                job_id,
                status="failed",
                checkpoint=ledger.applied_batch_count(dataset_id),
                updated_at=datetime.now(UTC),
            )
        raise
    finally:
        # A failed publish keeps sync_in_progress set so health cannot report the
        # graph as ready while ledger and Neo4j have different published states.
        ledger.close()


async def _apply_batch(
    ledger: Ledger,
    graph_store: GraphStore,
    batch_id: str,
    dataset_id: str,
    batch_size: int,
) -> int:
    batch_size = _bounded_batch_size(batch_size)
    changes = ledger.batch_changes(batch_id)
    if changes["dataset_id"] != dataset_id:
        raise ValueError("change batch dataset does not match synchronization dataset")
    entity_keys, edge_keys = ledger.batch_affected_keys(batch_id)
    await graph_store.delete_edges(edge_keys)

    desired_entity_ids: set[str] = set()
    for offset in range(0, len(entity_keys), batch_size):
        chunk = entity_keys[offset : offset + batch_size]
        rows = ledger.desired_entities(dataset_id, chunk)
        desired_entity_ids.update(str(row["id"]) for row in rows)
        if rows:
            await graph_store.upsert_entities(rows)

    for offset in range(0, len(edge_keys), batch_size):
        chunk = edge_keys[offset : offset + batch_size]
        rows = ledger.desired_edges(dataset_id, chunk)
        if rows:
            await graph_store.upsert_edges(rows)

    missing_entities = [
        key for key in entity_keys if key not in desired_entity_ids
    ]
    await graph_store.delete_entities(missing_entities)
    return len(entity_keys) + len(edge_keys)


async def _verify_batch(
    ledger: Ledger,
    graph_store: GraphStore,
    batch_id: str,
    dataset_id: str,
    batch_size: int,
) -> None:
    batch_size = _bounded_batch_size(batch_size)
    entity_keys, edge_keys = ledger.batch_affected_keys(batch_id)
    entity_mismatch_count = 0
    edge_mismatch_count = 0
    verification_ok = True
    for offset in range(0, len(entity_keys), batch_size):
        chunk = entity_keys[offset : offset + batch_size]
        expected_entities = {
            str(row["id"]): row
            for row in ledger.desired_entities(dataset_id, chunk)
        }
        verification = await graph_store.verify_batch(
            entity_keys=chunk,
            edge_keys=(),
            expected_entities=expected_entities,
            expected_edges={},
        )
        verification_ok = verification_ok and bool(verification["ok"])
        entity_mismatch_count += int(verification.get("entity_mismatch_count", 0))

    for offset in range(0, len(edge_keys), batch_size):
        chunk = edge_keys[offset : offset + batch_size]
        expected_edges = {
            str(row["edge_key"]): row
            for row in ledger.desired_edges(dataset_id, chunk)
        }
        verification = await graph_store.verify_batch(
            entity_keys=(),
            edge_keys=chunk,
            expected_entities={},
            expected_edges=expected_edges,
        )
        verification_ok = verification_ok and bool(verification["ok"])
        edge_mismatch_count += int(verification.get("edge_mismatch_count", 0))

    if not verification_ok or entity_mismatch_count or edge_mismatch_count:
        raise RuntimeError(
            "batch verification failed: "
            f"{entity_mismatch_count} entity and "
            f"{edge_mismatch_count} edge mismatches"
        )


def _bounded_batch_size(batch_size: int) -> int:
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    return min(batch_size, MAX_INCREMENTAL_EXPORT_KEYS)


async def verify_pending_batches(
    ledger_path: Path,
    dataset_id: str,
    graph_store: GraphStore,
    *,
    batch_size: int = 10_000,
) -> dict[str, Any]:
    ledger = Ledger(ledger_path)
    try:
        graph_version = ledger.staged_version(dataset_id)
        pending = ledger.pending_batches(dataset_id)
        replayable = ledger.replayable_batches(dataset_id)
        if graph_version is None:
            raise RuntimeError("no prepared graph version is available for verification")
        job_id = _stable_job_id(dataset_id, graph_version)
        checkpoint = 0
        ledger.start_sync_job(
            job_id=job_id,
            dataset_id=dataset_id,
            graph_version=graph_version,
            updated_at=datetime.now(UTC),
        )
        await graph_store.set_sync_status(in_progress=True, job_id=job_id)
        try:
            checkpoint = ledger.applied_batch_count(dataset_id)
            for batch_id in replayable:
                try:
                    await _verify_batch(
                        ledger,
                        graph_store,
                        batch_id,
                        dataset_id,
                        batch_size,
                    )
                except Exception:
                    ledger.mark_change_batch(batch_id, "failed")
                    raise
                checkpoint += 1
                ledger.complete_change_batch(
                    dataset_id=dataset_id,
                    batch_id=batch_id,
                    job_id=job_id,
                    checkpoint=checkpoint,
                    updated_at=datetime.now(UTC),
                )
            counts = ledger.current_counts(dataset_id)
            verification = await graph_store.verify_counts(
                nodes=counts.nodes,
                edges=counts.edges,
            )
            verified = bool(verification["nodes_match"] and verification["edges_match"])
            ledger.update_sync_job(
                job_id,
                status="completed" if verified else "failed",
                checkpoint=checkpoint,
                updated_at=datetime.now(UTC),
            )
            return {
                "batches": pending,
                "graph_version": graph_version,
                "verified": verified,
                "counts": counts,
                "verification": verification,
            }
        except Exception:
            ledger.update_sync_job(
                job_id,
                status="failed",
                checkpoint=checkpoint,
                updated_at=datetime.now(UTC),
            )
            raise
    finally:
        ledger.close()


def _stable_job_id(dataset_id: str, graph_version: str) -> str:
    return hashlib.sha256(f"{dataset_id}/{graph_version}".encode()).hexdigest()[:24]


def batch_diagnostics(ledger_path: Path, dataset_id: str) -> list[dict[str, Any]]:
    ledger = Ledger(ledger_path, read_only=True)
    try:
        rows = ledger.connection.execute(
            """
            SELECT batch_id, shard_id, previous_snapshot_id, snapshot_id,
                   state, payload_hash, created_at
            FROM change_batches
            WHERE dataset_id = ?
            ORDER BY created_at, batch_id
            """,
            [dataset_id],
        ).fetchall()
        return [
            {
                "batch_id": str(row[0]),
                "shard_id": str(row[1]),
                "previous_snapshot_id": str(row[2]) if row[2] else None,
                "snapshot_id": str(row[3]),
                "state": str(row[4]),
                "payload_hash": str(row[5]),
                "created_at": row[6],
            }
            for row in rows
        ]
    finally:
        ledger.close()
