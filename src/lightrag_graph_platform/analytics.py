"""Versioned offline graph analysis with igraph."""

from __future__ import annotations

import hashlib
import heapq
import math
import os
import shutil
import tempfile
from collections import Counter, defaultdict
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import igraph
import pyarrow as pa
import pyarrow.parquet as pq

from lightrag_graph_platform.io import read_json, write_json_atomic
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.models import AnalysisReport

NODE_ANALYTICS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("source_id", pa.string()),
        ("degree", pa.int64()),
        ("component_id", pa.int64()),
        ("core_number", pa.int64()),
        ("community_id", pa.int64()),
        ("community_rank", pa.int64()),
    ]
)


def run_analysis(
    ledger_path: Path,
    output_root: Path,
    dataset_id: str,
    *,
    analysis_version: str | None = None,
    leiden: bool = True,
    resolution: float = 1.0,
    leiden_iterations: int = 2,
    max_overview_communities: int = 250,
    max_representatives: int = 5,
) -> AnalysisReport:
    started = datetime.now(UTC)
    ledger = Ledger(ledger_path, read_only=True)
    try:
        graph_version = ledger.published_version(dataset_id)
        if graph_version == "unpublished":
            raise RuntimeError("publish a graph version before running graph analysis")
        counts = ledger.published_counts(dataset_id)
        node_ids, edges = _load_graph(ledger, dataset_id)
    finally:
        ledger.close()

    version = analysis_version or _analysis_version(
        graph_version,
        leiden=leiden,
        resolution=resolution,
        leiden_iterations=leiden_iterations,
        max_overview_communities=max_overview_communities,
        max_representatives=max_representatives,
    )
    output_root.mkdir(parents=True, exist_ok=True)
    output = output_root / version
    completed_report = output / "analysis-report.json"
    if completed_report.is_file():
        existing = AnalysisReport.model_validate(read_json(completed_report))
        if analysis_version is not None:
            raise ValueError(f"immutable analysis version already exists: {version}")
        if existing.graph_version != graph_version:
            raise ValueError(
                f"analysis version {version} belongs to graph version "
                f"{existing.graph_version}, not {graph_version}"
            )
        return existing
    if output.exists():
        raise RuntimeError(
            f"analysis version {version} has an incomplete output directory; "
            "inspect and remove it before retrying"
        )

    edge_index = {node_id: index for index, node_id in enumerate(node_ids)}
    edge_pairs = [
        (edge_index[source], edge_index[target])
        for source, target in edges
    ]
    graph = igraph.Graph(
        n=len(node_ids),
        edges=edge_pairs,
        directed=False,
    )
    if graph.vcount() != counts.nodes or graph.ecount() != counts.edges:
        raise ValueError(
            "in-memory graph does not match ledger counts: "
            f"{graph.vcount()}/{graph.ecount()} != {counts.nodes}/{counts.edges}"
        )

    components = graph.connected_components(mode="weak")
    component_membership = components.membership
    component_sizes = components.sizes()
    largest_component_index = max(range(len(component_sizes)), key=component_sizes.__getitem__)
    largest_component_nodes = component_sizes[largest_component_index]
    core_numbers = graph.coreness()
    degrees = graph.degree()

    community_membership = [-1] * graph.vcount()
    community_count = 0
    if leiden and largest_component_nodes > 1:
        lcc_vertices = [
            vertex
            for vertex, component_id in enumerate(component_membership)
            if component_id == largest_component_index
        ]
        lcc = graph.induced_subgraph(lcc_vertices)
        partition = lcc.community_leiden(
            objective_function="modularity",
            resolution=resolution,
            n_iterations=leiden_iterations,
        )
        lcc_membership = partition.membership
        for vertex, community_id in zip(lcc_vertices, lcc_membership, strict=True):
            community_membership[vertex] = int(community_id)
        community_count = len(partition)
    community_size_counts = Counter(
        community_id for community_id in community_membership if community_id >= 0
    )
    community_members: dict[int, list[int]] = defaultdict(list)
    for index, community_id in enumerate(community_membership):
        if community_id >= 0:
            community_members[community_id].append(index)
    community_ranks: list[int | None] = [None] * graph.vcount()
    for members in community_members.values():
        members.sort(key=lambda index: (-degrees[index], node_ids[index]))
        for rank, index in enumerate(members):
            community_ranks[index] = rank

    staging_root = output_root / ".staging"
    staging_root.mkdir(parents=True, exist_ok=True)
    staging = Path(
        tempfile.mkdtemp(prefix=f"{version}.", dir=str(staging_root))
    )
    node_analytics_path = staging / "nodes.parquet"

    community_tops: dict[int, list[tuple[int, str, str, str]]] = defaultdict(list)
    community_type_counts: dict[int, Counter[str]] = defaultdict(Counter)
    writer = pq.ParquetWriter(node_analytics_path, NODE_ANALYTICS_SCHEMA, compression="zstd")
    try:
        ledger = Ledger(ledger_path, read_only=True)
        try:
            cursor = ledger.connection.execute(
                """
                SELECT entity_key, source_id, name, entity_type
                FROM (
                  SELECT entity_key,
                         min(source_id) AS source_id,
                         min(name) AS name,
                         min(entity_type) AS entity_type
                  FROM entity_occurrences e
                  JOIN published_snapshots c USING (dataset_id, shard_id, snapshot_id)
                  WHERE e.dataset_id = ?
                  GROUP BY entity_key
                )
                ORDER BY entity_key
                """,
                [dataset_id],
            )
            rows: list[dict[str, Any]] = []
            expected_index = 0
            for row in cursor.fetchall():
                entity_id, source_id, name, entity_type = row
                if expected_index >= len(node_ids) or entity_id != node_ids[expected_index]:
                    raise ValueError("ledger node ordering changed between analysis passes")
                degree = int(degrees[expected_index])
                component_id = int(component_membership[expected_index])
                core_number = int(core_numbers[expected_index])
                community_id = int(community_membership[expected_index])
                community_rank = community_ranks[expected_index]
                rows.append(
                    {
                        "id": str(entity_id),
                        "source_id": str(source_id),
                        "degree": degree,
                        "component_id": component_id,
                        "core_number": core_number,
                        "community_id": community_id,
                        "community_rank": community_rank,
                    }
                )
                if community_id >= 0:
                    item = (degree, str(name), str(source_id), str(entity_type or ""))
                    heap = community_tops[community_id]
                    if len(heap) < max_representatives:
                        heapq.heappush(heap, item)
                    elif item > heap[0]:
                        heapq.heapreplace(heap, item)
                    community_type_counts[community_id][str(entity_type or "Unspecified")] += 1
                expected_index += 1
                if len(rows) >= 20_000:
                    writer.write_table(pa.Table.from_pylist(rows, schema=NODE_ANALYTICS_SCHEMA))
                    rows.clear()
            if rows:
                writer.write_table(pa.Table.from_pylist(rows, schema=NODE_ANALYTICS_SCHEMA))
            if expected_index != len(node_ids):
                raise ValueError("node attribute export did not cover the graph")
        finally:
            ledger.close()
    finally:
        writer.close()

    top_communities = sorted(
        (
            (community_id, size)
            for community_id, size in community_size_counts.items()
        ),
        key=lambda item: (-item[1], item[0]),
    )[:max_overview_communities]
    community_edges = _community_edges(graph, community_membership)
    communities = _community_records(
        top_communities,
        community_tops,
        community_type_counts,
        community_size_counts,
    )
    overview_nodes, overview_edges = _overview_graph(
        communities,
        community_edges,
        max_nodes=max_overview_communities,
    )

    write_json_atomic(
        staging / "communities.json",
        {
            "graph_version": graph_version,
            "analysis_version": version,
            "items": communities,
        },
    )
    write_json_atomic(
        staging / "overview.json",
        {
            "graph_version": graph_version,
            "analysis_version": version,
            "nodes": overview_nodes,
            "edges": overview_edges,
            "communities": communities,
        },
    )
    write_json_atomic(
        staging / "components.json",
        {
            "graph_version": graph_version,
            "analysis_version": version,
            "total": len(component_sizes),
            "largest": largest_component_nodes,
            "top": sorted(component_sizes, reverse=True)[:20],
        },
    )

    completed = datetime.now(UTC)
    report = AnalysisReport(
        dataset_id=dataset_id,
        graph_version=graph_version,
        analysis_version=version,
        started_at=started,
        completed_at=completed,
        nodes=graph.vcount(),
        edges=graph.ecount(),
        isolated_nodes=sum(1 for degree in degrees if degree == 0),
        component_count=len(component_sizes),
        largest_component_nodes=largest_component_nodes,
        max_core_number=max(core_numbers, default=0),
        community_count=community_count,
        output_directory=output,
    )
    write_json_atomic(staging / "analysis-report.json", report.model_dump(mode="json"))
    ledger = Ledger(ledger_path, read_only=True)
    try:
        current_version = ledger.published_version(dataset_id)
        current_counts = ledger.published_counts(dataset_id)
    finally:
        ledger.close()
    if current_version != graph_version or current_counts != counts:
        shutil.rmtree(staging, ignore_errors=True)
        raise RuntimeError(
            "published graph changed while analysis was running; retry the analysis"
        )
    install_lock = output_root / f".{version}.install.lock"
    try:
        descriptor = os.open(
            install_lock,
            os.O_CREAT | os.O_EXCL | os.O_WRONLY,
            0o600,
        )
    except FileExistsError as error:
        shutil.rmtree(staging, ignore_errors=True)
        raise RuntimeError(
            f"another analysis process is installing version {version}"
        ) from error
    else:
        os.close(descriptor)
    try:
        if output.exists():
            raise RuntimeError(f"analysis version appeared concurrently: {version}")
        staging.rename(output)
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    finally:
        install_lock.unlink(missing_ok=True)
    write_json_atomic(
        output_root / "current.json",
        {
            "graph_version": graph_version,
            "analysis_version": version,
        },
    )
    return report


def iter_node_analysis(
    path: Path, *, limit: int | None = None
) -> Iterator[dict[str, Any]]:
    parquet = pq.ParquetFile(path)
    emitted = 0
    for batch in parquet.iter_batches(batch_size=5_000):
        for row in batch.to_pylist():
            if limit is not None and emitted >= limit:
                return
            emitted += 1
            yield cast(dict[str, Any], row)


def load_communities(path: Path) -> list[dict[str, Any]]:
    from lightrag_graph_platform.io import read_json

    payload = read_json(path)
    if not isinstance(payload, dict):
        raise ValueError(f"invalid community file: {path}")
    items = payload.get("items")
    if not isinstance(items, list):
        raise ValueError(f"invalid community items: {path}")
    return [cast(dict[str, Any], item) for item in items]


def _load_graph(ledger: Ledger, dataset_id: str) -> tuple[list[str], list[tuple[str, str]]]:
    node_rows = ledger.connection.execute(
        """
        SELECT DISTINCT e.entity_key
        FROM entity_occurrences e
        JOIN published_snapshots c USING (dataset_id, shard_id, snapshot_id)
        WHERE e.dataset_id = ?
        ORDER BY e.entity_key
        """,
        [dataset_id],
    ).fetchall()
    node_ids = [str(row[0]) for row in node_rows]
    edge_rows = ledger.connection.execute(
        """
        SELECT edge_key,
               least(min(source_key), min(target_key)) AS source_key,
               greatest(max(source_key), max(target_key)) AS target_key
        FROM edge_occurrences e
        JOIN published_snapshots c USING (dataset_id, shard_id, snapshot_id)
        WHERE e.dataset_id = ?
        GROUP BY edge_key
        ORDER BY edge_key
        """,
        [dataset_id],
    ).fetchall()
    edges = [(str(row[1]), str(row[2])) for row in edge_rows]
    return node_ids, edges


def _community_edges(
    graph: igraph.Graph, community_membership: list[int]
) -> Counter[tuple[int, int]]:
    counts: Counter[tuple[int, int]] = Counter()
    for edge in graph.es:
        first = community_membership[edge.source]
        second = community_membership[edge.target]
        if first < 0 or second < 0:
            continue
        first, second = sorted((first, second))
        counts[(first, second)] += 1
    return counts


def _community_records(
    top_communities: list[tuple[int, int]],
    community_tops: dict[int, list[tuple[int, str, str, str]]],
    type_counts: dict[int, Counter[str]],
    community_size_counts: Counter[int],
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for rank, (community_id, _) in enumerate(top_communities):
        members = community_tops[community_id]
        representatives = [
            {
                "name": name,
                "source_id": source_id,
                "entity_type": entity_type,
                "degree": degree,
            }
            for degree, name, source_id, entity_type in sorted(members, reverse=True)
        ]
        type_counts_row = type_counts[community_id]
        size = community_size_counts[community_id]
        label = " · ".join(str(item["name"]) for item in representatives[:3])
        if not label:
            label = f"Community {community_id}"
        records.append(
            {
                "id": community_id,
                "rank": rank,
                "label": label,
                "nodes": size,
                "degree_sum": sum(item[0] for item in members),
                "top_types": [
                    {"name": name, "count": count}
                    for name, count in type_counts_row.most_common(5)
                ],
                "representative_ids": [
                    item["source_id"] for item in representatives
                ],
                "representatives": representatives,
            }
        )
    return records


def _overview_graph(
    communities: list[dict[str, Any]],
    community_edges: Counter[tuple[int, int]],
    *,
    max_nodes: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    selected = communities[:max_nodes]
    width = max(len(selected), 1)
    nodes = []
    for index, community in enumerate(selected):
        angle = 2 * math.pi * index / width
        radius = 0.25 + 0.7 * math.sqrt(community["nodes"] / max(1, selected[0]["nodes"]))
        nodes.append(
            {
                "id": f"community-{community['id']}",
                "community_id": community["id"],
                "label": community["label"],
                "nodes": community["nodes"],
                "top_types": community["top_types"],
                "representatives": community["representatives"],
                "x": round(math.cos(angle) * radius, 6),
                "y": round(math.sin(angle) * radius, 6),
            }
        )
    selected_ids = {community["id"] for community in selected}
    edges = []
    for (first, second), weight in sorted(community_edges.items()):
        if first not in selected_ids or second not in selected_ids or first == second:
            continue
        edges.append(
            {
                "id": f"community-{first}-community-{second}",
                "source": f"community-{first}",
                "target": f"community-{second}",
                "weight": weight,
            }
        )
        if len(edges) >= 1_500:
            break
    return nodes, edges


def _analysis_version(
    graph_version: str,
    *,
    leiden: bool,
    resolution: float,
    leiden_iterations: int,
    max_overview_communities: int,
    max_representatives: int,
) -> str:
    payload = (
        f"igraph-analysis-v1/{graph_version}/leiden={int(leiden)}/"
        f"resolution={resolution}/iterations={leiden_iterations}/"
        f"overview={max_overview_communities}/representatives={max_representatives}"
    ).encode()
    return hashlib.sha256(payload).hexdigest()[:20]
