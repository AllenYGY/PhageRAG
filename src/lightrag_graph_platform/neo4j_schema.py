"""Neo4j schema used by both initial load and incremental synchronization."""

from __future__ import annotations

from typing import Any, cast

from neo4j import AsyncDriver, EagerResult
from neo4j.exceptions import Neo4jError

NODE_CONSTRAINTS = (
    """
    CREATE CONSTRAINT entity_id_unique IF NOT EXISTS
    FOR (e:Entity) REQUIRE e.id IS UNIQUE
    """,
    """
    CREATE CONSTRAINT alias_unique IF NOT EXISTS
    FOR (a:EntityAlias) REQUIRE (a.dataset_id, a.alias) IS UNIQUE
    """,
)

RELATIONSHIP_CONSTRAINT = """
CREATE CONSTRAINT relationship_edge_key_unique IF NOT EXISTS
FOR ()-[r:RELATED_TO]-() REQUIRE r.edge_key IS UNIQUE
"""

INDEXES = (
    """
    CREATE INDEX entity_source_id IF NOT EXISTS
    FOR (e:Entity) ON (e.source_id)
    """,
    """
    CREATE INDEX entity_source_id_normalized IF NOT EXISTS
    FOR (e:Entity) ON (e.normalized_source_id)
    """,
    """
    CREATE INDEX entity_name_normalized IF NOT EXISTS
    FOR (e:Entity) ON (e.normalized_name)
    """,
    """
    CREATE INDEX entity_type IF NOT EXISTS
    FOR (e:Entity) ON (e.entity_type)
    """,
    """
    CREATE INDEX entity_component IF NOT EXISTS
    FOR (e:Entity) ON (e.component_id)
    """,
    """
    CREATE INDEX entity_community IF NOT EXISTS
    FOR (e:Entity) ON (e.community_id)
    """,
    """
    CREATE INDEX entity_community_rank IF NOT EXISTS
    FOR (e:Entity) ON (e.dataset_id, e.analysis_version, e.community_id,
                       e.community_rank)
    """,
    """
    CREATE INDEX entity_degree IF NOT EXISTS
    FOR (e:Entity) ON (e.degree)
    """,
    """
    CREATE INDEX entity_core_number IF NOT EXISTS
    FOR (e:Entity) ON (e.dataset_id, e.core_number, e.degree)
    """,
    """
    CREATE INDEX entity_audit_review_status IF NOT EXISTS
    FOR (e:Entity) ON (e.audit_review_status)
    """,
    """
    CREATE INDEX entity_quarantine_status IF NOT EXISTS
    FOR (e:Entity) ON (e.quarantine_status)
    """,
    """
    CREATE INDEX entity_evidence_status IF NOT EXISTS
    FOR (e:Entity) ON (e.evidence_status)
    """,
    """
    CREATE INDEX relationship_edge_key IF NOT EXISTS
    FOR ()-[r:RELATED_TO]-() ON (r.edge_key)
    """,
    """
    CREATE INDEX relationship_occurrence_count IF NOT EXISTS
    FOR ()-[r:RELATED_TO]-() ON (r.occurrence_count)
    """,
    """
    CREATE INDEX relationship_evidence_count IF NOT EXISTS
    FOR ()-[r:RELATED_TO]-() ON (r.evidence_count)
    """,
)

FULLTEXT_INDEX = """
CREATE FULLTEXT INDEX entity_search IF NOT EXISTS
FOR (e:Entity) ON EACH [
  e.name,
  e.source_id,
  e.description,
  e.entity_type
]
"""


async def initialize_schema(
    driver: AsyncDriver,
    database: str,
    *,
    vector_dimension: int | None = None,
    vector_index_name: str = "entity_embeddings",
) -> list[str]:
    warnings: list[str] = []
    for statement in NODE_CONSTRAINTS:
        await _execute(driver, database, statement)
    try:
        await _execute(driver, database, RELATIONSHIP_CONSTRAINT)
    except Neo4jError as error:
        warnings.append(f"relationship uniqueness constraint unavailable: {error.code}")
    await _backfill_normalized_fields(driver, database)
    for statement in INDEXES + (FULLTEXT_INDEX,):
        try:
            await _execute(driver, database, statement)
        except Neo4jError as error:
            warnings.append(
                f"{_schema_object_name(statement)} unavailable: {error.code}"
            )
    if vector_dimension is not None:
        statement = (
            f"CREATE VECTOR INDEX {vector_index_name} IF NOT EXISTS "
            "FOR (e:Entity) ON e.embedding "
            "OPTIONS {indexConfig: {"
            f"`vector.dimensions`: {vector_dimension}, "
            "`vector.similarity_function`: 'cosine'}}"
        )
        try:
            await _execute(driver, database, statement)
        except Neo4jError as error:
            warnings.append(f"{vector_index_name} unavailable: {error.code}")
    await driver.execute_query(
        "CALL db.awaitIndexes(60)",
        database_=database,
        parameters_={},
    )
    return warnings


async def _backfill_normalized_fields(driver: AsyncDriver, database: str) -> None:
    while True:
        rows: Any = await driver.execute_query(
            """
            MATCH (e:Entity)
            WHERE e.normalized_source_id IS NULL
               OR e.normalized_name IS NULL
               OR e.normalized_source_id CONTAINS 'ς'
               OR e.normalized_name CONTAINS 'ς'
            WITH e LIMIT 10000
            SET e.normalized_source_id = replace(
                  coalesce(
                    e.normalized_source_id,
                    toLower(coalesce(e.source_id, ''))
                  ),
                  'ς',
                  'σ'
                ),
                e.normalized_name = replace(
                  coalesce(
                    e.normalized_name,
                    toLower(
                      CASE
                        WHEN e.name IS NULL OR e.name = '' THEN e.source_id
                        ELSE e.name
                      END
                    )
                  ),
                  'ς',
                  'σ'
                )
            RETURN count(e) AS updated
            """,
            database_=database,
            parameters_={},
        )
        records = rows.records
        if not records or int(records[0]["updated"]) == 0:
            return


async def _execute(driver: AsyncDriver, database: str, statement: str) -> EagerResult:
    result: Any = await driver.execute_query(
        statement,
        database_=database,
        parameters_={},
    )
    return cast(EagerResult, result)


def _schema_object_name(statement: str) -> str:
    for line in statement.splitlines():
        tokens = line.strip().split()
        if tokens[:2] == ["CREATE", "INDEX"] and len(tokens) >= 3:
            return tokens[2]
        if tokens[:3] == ["CREATE", "FULLTEXT", "INDEX"] and len(tokens) >= 4:
            return tokens[3]
    return "schema object"


def schema_statements() -> tuple[str, ...]:
    return NODE_CONSTRAINTS + (RELATIONSHIP_CONSTRAINT,) + INDEXES + (FULLTEXT_INDEX,)

