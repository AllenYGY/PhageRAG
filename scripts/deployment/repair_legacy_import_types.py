#!/usr/bin/env python3
"""Convert numeric CSV properties in an unpublished offline Neo4j import."""

from __future__ import annotations

import argparse
import asyncio
import json
from dataclasses import dataclass

from neo4j import Query

from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.graph_store import GraphStore
from lightrag_graph_platform.ledger import Ledger


@dataclass(frozen=True)
class Projection:
    name: str
    pattern: str
    integers: tuple[str, ...]
    decimals: tuple[str, ...] = ()


PROJECTIONS = (
    Projection("entities", "(item:Entity)", ("degree", "occurrence_shards", "evidence_count")),
    Projection(
        "relationships",
        "()-[item:RELATED_TO]->()",
        ("occurrence_count", "evidence_count"),
        ("average_weight",),
    ),
    Projection("aliases", "()-[item:HAS_ALIAS]->()", (), ("confidence",)),
)


async def inspect_projection(
    store: GraphStore, projection: Projection, version: str, *, apply: bool
) -> dict[str, int]:
    properties = {
        **dict.fromkeys(projection.integers, "toInteger"),
        **dict.fromkeys(projection.decimals, "toFloat"),
    }
    prefix = (
        f"MATCH {projection.pattern} "
        "WHERE item.dataset_id = $dataset AND item.graph_version = $version"
    )
    string_values = {field: f"(item.{field} IS :: STRING NOT NULL)" for field in properties}
    string_predicate = "(" + " OR ".join(string_values.values()) + ")"
    invalid = " OR ".join(
        (
            f"({string_values[field]} AND "
            f"(NOT item.{field} =~ $integer OR {convert}(item.{field}) IS NULL))"
            if field in projection.integers
            else f"({string_values[field]} AND {convert}(item.{field}) IS NULL)"
        )
        for field, convert in properties.items()
    )
    params = {
        "dataset": store.dataset_id,
        "version": version,
        "integer": r"[0-9]+",
    }
    rows = await store._rows(
        f"""
        {prefix}
        RETURN count(item) AS total,
               count(CASE WHEN {string_predicate} THEN 1 END) AS legacy,
               count(CASE WHEN {invalid} THEN 1 END) AS invalid
        """,
        params,
    )
    result = {key: int(value) for key, value in rows[0].items()}
    if apply and result["legacy"]:
        assignments = ",\n".join(
            f"item.{field} = CASE WHEN {string_values[field]} "
            f"THEN {convert}(item.{field}) ELSE item.{field} END"
            for field, convert in properties.items()
        )
        # This auto-commit query creates bounded write transactions on the Neo4j side.
        async with store.driver.session(database=store.database) as session:
            query = Query(
                f"""
                {prefix} AND {string_predicate}
                CALL (item) {{ SET {assignments} }}
                IN TRANSACTIONS OF 5000 ROWS
                """,
                timeout=900,
            )
            result["properties_set"] = (
                await (await session.run(query, params)).consume()
            ).counters.properties_set
    return result


async def repair(settings: Settings, version: str, database_id: str, apply: bool) -> None:
    dataset = settings.dataset_id
    with Ledger(settings.ledger_path, read_only=not apply, nonblocking=True) as ledger:
        if (
            ledger.staged_version(dataset) != version
            or ledger.published_version(dataset) != "unpublished"
        ):
            raise RuntimeError("the target must be the first prepared graph version")
        counts = ledger.current_counts(dataset)
        store = GraphStore(settings)
        try:
            identity = await store.verification_database()
            if identity["id"] != database_id:
                raise RuntimeError("Neo4j database ID differs from the requested database ID")
            state = await store._state()
            if not state.get("sync_in_progress") or state.get("graph_version"):
                raise RuntimeError("the target must be unpublished with the Neo4j read gate closed")
            before = {
                item.name: await inspect_projection(store, item, version, apply=False)
                for item in PROJECTIONS
            }
            if (
                before["entities"]["total"] != counts.nodes
                or before["relationships"]["total"] != counts.edges
            ):
                raise RuntimeError("offline import counts or graph version differ from the ledger")
            if any(item["invalid"] for item in before.values()):
                raise RuntimeError("the import contains unconvertible numeric strings")
            after = None
            if apply:
                for item in PROJECTIONS:
                    await inspect_projection(store, item, version, apply=True)
                after = {
                    item.name: await inspect_projection(store, item, version, apply=False)
                    for item in PROJECTIONS
                }
                if any(item["legacy"] for item in after.values()):
                    raise RuntimeError("legacy numeric strings remain after conversion")
            print(
                json.dumps(
                    {
                        "dataset_id": dataset,
                        "database": identity,
                        "graph_version": version,
                        "apply": apply,
                        "before": before,
                        "after": after,
                    },
                    indent=2,
                )
            )
        finally:
            await store.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--graph-version", required=True)
    parser.add_argument("--database-id", required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    asyncio.run(repair(Settings(), args.graph_version, args.database_id, args.apply))
