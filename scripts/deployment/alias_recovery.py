#!/usr/bin/env python3
"""Export alias review records as CSV and replay them into a rebuilt graph."""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import sys
from pathlib import Path

from lightrag_graph_platform.alias_state import AliasProjectionState
from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.graph_store import GraphStore
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.models import AliasRecord

FIELDNAMES = (
    "dataset_id",
    "entity_key",
    "alias",
    "source",
    "relationship",
    "confidence",
    "review_status",
)


class AliasRecoveryError(RuntimeError):
    """Raised when an alias cannot be restored consistently."""


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="alias-recovery")
    subcommands = parser.add_subparsers(required=True)

    export = subcommands.add_parser("export")
    export.add_argument("--ledger", type=Path, required=True)
    export.add_argument("--dataset", required=True)
    export.add_argument("--output", type=Path, required=True)
    export.set_defaults(handler=_export)

    replay = subcommands.add_parser("replay")
    replay.add_argument("--ledger", type=Path, required=True)
    replay.add_argument("--dataset", required=True)
    replay.add_argument("--csv", type=Path, required=True)
    replay.set_defaults(handler=_replay)

    reconcile = subcommands.add_parser("reconcile")
    reconcile.add_argument("--ledger", type=Path, required=True)
    reconcile.add_argument("--dataset", required=True)
    reconcile.set_defaults(handler=_reconcile)
    return parser


def _export(args: argparse.Namespace) -> int:
    ledger = Ledger(args.ledger, read_only=True)
    try:
        rows = ledger.connection.execute(
            """
            SELECT dataset_id, entity_key, alias, source, relationship,
                   confidence, review_status
            FROM alias_candidates
            WHERE dataset_id = ?
            ORDER BY entity_key, alias, source
            """,
            [args.dataset],
        ).fetchall()
    finally:
        ledger.close()

    args.output.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.output.with_suffix(f"{args.output.suffix}.tmp")
    try:
        with temporary.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=FIELDNAMES)
            writer.writeheader()
            for row in rows:
                writer.writerow(dict(zip(FIELDNAMES, row, strict=True)))
        temporary.replace(args.output)
    finally:
        temporary.unlink(missing_ok=True)

    print(
        json.dumps(
            {
                "output": str(args.output),
                "aliases": len(rows),
                "dataset_id": args.dataset,
            },
            ensure_ascii=False,
        )
    )
    return 0


def _read_records(path: Path, dataset: str) -> list[AliasRecord]:
    records: list[AliasRecord] = []
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        if tuple(reader.fieldnames or ()) != FIELDNAMES:
            raise AliasRecoveryError(
                f"alias CSV columns must be exactly {', '.join(FIELDNAMES)}"
            )
        for line_number, row in enumerate(reader, start=2):
            if row["dataset_id"] != dataset:
                raise AliasRecoveryError(
                    f"{path}:{line_number} has dataset_id {row['dataset_id']!r}, "
                    f"expected {dataset!r}"
                )
            try:
                records.append(
                    AliasRecord(
                        dataset_id=row["dataset_id"],
                        entity_key=row["entity_key"],
                        alias=row["alias"],
                        source=row["source"],
                        relationship=row["relationship"],
                        confidence=float(row["confidence"]),
                        review_status=row["review_status"],
                    )
                )
            except (TypeError, ValueError) as error:
                raise AliasRecoveryError(
                    f"{path}:{line_number} is invalid: {error}"
                ) from error
    return records


async def _project(store: GraphStore, record: AliasRecord) -> bool:
    return await store.upsert_alias(
        entity_key=record.entity_key,
        alias=record.alias,
        source=record.source,
        relationship=record.relationship,
        confidence=record.confidence,
        review_status=record.review_status,
    )


async def _restore_record(
    store: GraphStore,
    ledger: Ledger,
    desired: AliasRecord,
) -> None:
    candidate = desired.model_copy(update={"review_status": "candidate"})
    if desired.review_status != "approved":
        if not await _project(store, desired):
            raise AliasRecoveryError(
                f"entity {desired.entity_key!r} does not exist in Neo4j"
            )
        ledger.upsert_alias(desired)
        return

    ledger.upsert_alias(candidate)
    if not await _project(store, candidate):
        raise AliasRecoveryError(
            f"entity {desired.entity_key!r} does not exist in Neo4j"
        )
    if not await _project(store, desired):
        raise AliasRecoveryError(
            f"approved alias projection failed for {desired.entity_key!r}"
        )
    try:
        ledger.upsert_alias(desired)
    except Exception as error:
        downgraded = await _project(store, candidate)
        detail = "downgrade succeeded" if downgraded else "downgrade failed"
        raise AliasRecoveryError(
            f"approved alias ledger write failed; {detail}"
        ) from error


async def _replay_async(
    settings: Settings,
    ledger: Ledger,
    records: list[AliasRecord],
) -> int:
    store = GraphStore(settings)
    restored = 0
    try:
        for record in records:
            await _restore_record(store, ledger, record)
            restored += 1
    finally:
        await store.close()
    return restored


def _replay(args: argparse.Namespace) -> int:
    records = _read_records(args.csv, args.dataset)
    settings = Settings().model_copy(
        update={"dataset_id": args.dataset, "ledger_path": args.ledger}
    )
    ledger = Ledger(args.ledger)
    try:
        restored = asyncio.run(_replay_async(settings, ledger, records))
    finally:
        ledger.close()
    print(
        json.dumps(
            {
                "csv": str(args.csv),
                "aliases": len(records),
                "restored": restored,
                "dataset_id": args.dataset,
            },
            ensure_ascii=False,
        )
    )
    return 0


async def _reconcile_alias(
    settings: Settings,
    ledger: Ledger,
    entity_key: str,
    alias: str,
) -> str:
    records = [
        record
        for record in ledger.aliases(
            settings.dataset_id,
            text=alias,
            limit=200,
        )
        if record.entity_key == entity_key and record.alias.casefold() == alias.casefold()
    ]
    status_rank = {"approved": 0, "candidate": 1, "rejected": 2}
    records.sort(
        key=lambda record: (
            status_rank[record.review_status],
            -record.confidence,
            record.source,
        )
    )
    store = GraphStore(settings)
    try:
        if not records:
            removed = await store.remove_alias_projection(
                entity_key=entity_key,
                alias=alias,
            )
            return "removed_stale_projection" if removed else "no_projection"
        desired = records[0]
        await _restore_record(store, ledger, desired)
        aliases = await store.entity_aliases(entity_key)
        projected = next(
            (
                item
                for item in aliases
                if item.alias.casefold() == alias.casefold()
            ),
            None,
        )
        if projected is None or projected.review_status != desired.review_status:
            raise AliasRecoveryError(
                "Neo4j alias projection did not match the ledger after replay"
            )
        return f"reconciled_{desired.review_status}"
    finally:
        await store.close()


def _reconcile(args: argparse.Namespace) -> int:
    state = AliasProjectionState(args.ledger, args.dataset)
    payload = state.read()
    if not payload or payload.get("dataset_id") != args.dataset:
        print(
            json.dumps(
                {
                    "dataset_id": args.dataset,
                    "status": "not_required",
                },
                ensure_ascii=False,
            )
        )
        return 0
    entity_key = str(payload.get("entity_key") or "")
    alias = str(payload.get("alias") or "")
    if not entity_key or not alias:
        raise AliasRecoveryError(
            "alias projection marker does not contain entity_key and alias"
        )
    settings = Settings().model_copy(
        update={"dataset_id": args.dataset, "ledger_path": args.ledger}
    )
    ledger = Ledger(args.ledger)
    try:
        outcome = asyncio.run(
            _reconcile_alias(settings, ledger, entity_key, alias)
        )
    finally:
        ledger.close()
    state.clear()
    print(
        json.dumps(
            {
                "dataset_id": args.dataset,
                "entity_key": entity_key,
                "alias": alias,
                "status": outcome,
                "projection_unblocked": True,
            },
            ensure_ascii=False,
        )
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        handler = args.handler
        return int(handler(args))
    except (AliasRecoveryError, FileNotFoundError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
