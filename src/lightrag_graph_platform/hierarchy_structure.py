"""Offline hierarchy from recursive Leiden on induced parent subgraphs."""

from __future__ import annotations

import math
import random
from collections import Counter, defaultdict
from dataclasses import dataclass
from statistics import median
from threading import Lock
from typing import Any, cast

import igraph

# igraph exposes a process-wide RNG setter. Serialize seeded hierarchy builds.
_LEIDEN_LOCK = Lock()


@dataclass
class Structure:
    membership: list[dict[str, Any]]
    nodes: list[dict[str, Any]]
    edges: list[dict[str, Any]]
    metrics: dict[str, Any]

    def partition_membership(self, level: int | None = None) -> list[int]:
        """Return dense labels in entity order for igraph.compare_communities.

        At a given depth, terminal groups above that depth retain their members.
        With no depth specified, use the terminal partition.
        """
        labels: dict[str, int] = {}
        if level is None:
            return [labels.setdefault(row["leaf_id"], len(labels)) for row in self.membership]
        if type(level) is not int or level < 0:
            raise ValueError("level must be a nonnegative integer")

        frontier: dict[str, str] = {}
        for node in self.nodes:  # Parents precede children.
            group_id = node["id"]
            frontier[group_id] = group_id if node["level"] <= level else frontier[node["parent_id"]]
        return [labels.setdefault(frontier[row["leaf_id"]], len(labels)) for row in self.membership]


def build_structure(
    node_ids: list[str],
    edges: list[tuple[str, str]],
    *,
    resolution: float,
    seed: int,
    max_depth: int = 3,
    min_split_size: int = 30,
    allow_self_loops: bool = False,
) -> Structure:
    """Build deterministic row data for an unweighted graph in canonical order.

    Depth starts at zero for connected components. An eligible parent is split
    using the modularity objective at the supplied resolution. The size cutoff
    applies to parents. A partition with one group leaves the parent terminal.
    Calls temporarily install a seeded RNG for igraph and restore its default
    Python RNG afterward. Schedule separately from other igraph RNG users.
    """
    if (
        isinstance(resolution, bool)
        or not isinstance(resolution, (int, float))
        or not math.isfinite(resolution)
        or resolution <= 0
    ):
        raise ValueError("resolution must be finite and positive")
    if type(seed) is not int:
        raise ValueError("seed must be an integer")
    if type(max_depth) is not int or max_depth < 0:
        raise ValueError("max_depth must be a nonnegative integer")
    if type(min_split_size) is not int or min_split_size < 1:
        raise ValueError("min_split_size must be a positive integer")

    pairs = _index_graph(node_ids, edges, allow_self_loops=allow_self_loops)
    graph = igraph.Graph(n=len(node_ids), edges=pairs, directed=False)
    degrees: list[int] = graph.degree()
    core_numbers: list[int] = graph.coreness()

    nodes: list[dict[str, Any]] = []
    parents: list[int] = []
    component_of = [-1] * len(node_ids)
    leaf_of = [-1] * len(node_ids)

    def add_group(vertices: list[int], parent: int, level: int) -> int:
        group = len(nodes)
        root = parent < 0
        first = vertices[0]
        nodes.append(
            {
                "id": f"component:{first}" if root else f"community:{level}:{first}",
                "parent_id": None if root else nodes[parent]["id"],
                "level": level,
                "kind": "component" if root else "community",
                "member_count": len(vertices),
            }
        )
        parents.append(parent)
        for vertex in vertices:
            leaf_of[vertex] = group
            if root:
                component_of[vertex] = group
        return group

    pending = []
    for vertices in sorted(graph.connected_components(mode="weak"), key=lambda group: group[0]):
        group = add_group(vertices, -1, 0)
        if max_depth and len(vertices) >= max(2, min_split_size):
            pending.append((group, graph, vertices))
    component_count = len(nodes)
    pending.reverse()

    if pending:
        graph.vs["original_index"] = list(range(len(node_ids)))
        with _LEIDEN_LOCK:
            igraph.set_random_number_generator(random.Random(seed))
            try:
                while pending:
                    parent, parent_graph, vertices = pending.pop()
                    induced = (
                        parent_graph
                        if len(vertices) == parent_graph.vcount()
                        else parent_graph.induced_subgraph(vertices)
                    )
                    partition = induced.community_leiden(
                        objective_function="modularity", resolution=resolution, n_iterations=2
                    )
                    if len(partition) <= 1:
                        continue
                    original: list[int] = induced.vs["original_index"]
                    level = nodes[parent]["level"] + 1
                    children = []
                    for child_vertices in sorted(partition, key=lambda group: group[0]):
                        group = add_group(
                            [original[index] for index in child_vertices], parent, level
                        )
                        if level < max_depth and len(child_vertices) >= max(2, min_split_size):
                            children.append((group, induced, child_vertices))
                    pending.extend(reversed(children))
            finally:
                igraph.set_random_number_generator(random)

    membership = [
        {
            "entity_id": entity_id,
            "component_id": nodes[component_of[index]]["id"],
            "leaf_id": nodes[leaf_of[index]]["id"],
            "degree": degrees[index],
            "core_number": core_numbers[index],
        }
        for index, entity_id in enumerate(node_ids)
    ]
    aggregate_edges, levels = _measure_levels(graph, pairs, nodes, parents, leaf_of)
    unclustered = {group for group in leaf_of if parents[group] < 0}
    result = Structure(
        membership=membership,
        nodes=sorted(nodes, key=lambda row: (row["level"], row["id"])),
        edges=aggregate_edges,
        metrics={
            "algorithm": "igraph_recursive_leiden",
            "node_count": len(node_ids),
            "edge_count": len(edges),
            "component_count": component_count,
            "community_count": len(nodes) - component_count,
            "max_level": levels[-1]["level"] if levels else 0,
            "unclustered_component_count": len(unclustered),
            "unclustered_node_count": sum(nodes[group]["member_count"] for group in unclustered),
            "levels": levels,
        },
    )
    validate_structure(result, node_ids)
    return result


def _index_graph(
    node_ids: list[str], edges: list[tuple[str, str]], *, allow_self_loops: bool
) -> list[tuple[int, int]]:
    indices = {}
    previous = ""
    for index, entity_id in enumerate(node_ids):
        if not isinstance(entity_id, str) or entity_id <= previous:
            raise ValueError("node IDs must be nonempty strings in sorted, unique order")
        indices[entity_id] = index
        previous = entity_id

    pairs = []
    previous_pair = (-1, -1)
    for edge in edges:
        if not isinstance(edge, tuple) or len(edge) != 2:
            raise ValueError("edges must be pairs of node IDs")
        source, target = edge
        if not isinstance(source, str) or not isinstance(target, str):
            raise ValueError("edge endpoints must be node IDs")
        if source not in indices or target not in indices:
            raise ValueError("edge endpoint is absent from node IDs")
        pair = (indices[source], indices[target])
        if (
            pair[0] > pair[1]
            or (pair[0] == pair[1] and not allow_self_loops)
            or pair <= previous_pair
        ):
            raise ValueError("edges must be unique canonical undirected pairs in sorted order")
        pairs.append(pair)
        previous_pair = pair
    return pairs


def _measure_levels(
    graph: igraph.Graph,
    pairs: list[tuple[int, int]],
    nodes: list[dict[str, Any]],
    parents: list[int],
    leaf_of: list[int],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Account for edges between actual groups and score each full partition.

    Outside edges have at least one endpoint missing at the exact level.
    Boundary edges are the subset with exactly one endpoint present.
    Modularity uses resolution one and carries shallower terminal groups
    forward. Conductance uses full-graph cuts and volumes at actual groups.
    """
    level_of = [node["level"] for node in nodes]
    by_level: dict[int, list[int]] = defaultdict(list)
    for group, level in enumerate(level_of):
        by_level[level].append(group)

    aggregate_edges: list[dict[str, Any]] = []
    summaries: list[dict[str, Any]] = []
    frontier = leaf_of
    total_volume = 2 * len(pairs)
    for level in sorted(by_level, reverse=True):
        groups = by_level[level]
        internal: Counter[int] = Counter()
        cuts: Counter[int] = Counter()
        between: Counter[tuple[str, str]] = Counter()
        outside = boundary = 0
        for source, target in pairs:
            left, right = frontier[source], frontier[target]
            left_present = level_of[left] == level
            right_present = level_of[right] == level
            if left_present and right_present:
                if left == right:
                    internal[left] += 1
                    continue
                first, second = sorted((nodes[left]["id"], nodes[right]["id"]))
                between[first, second] += 1
            else:
                outside += 1
                boundary += left_present != right_present
            if left_present:
                cuts[left] += 1
            if right_present:
                cuts[right] += 1

        aggregate_edges.extend(
            {
                "level": level,
                "source_id": source,
                "target_id": target,
                "edge_count": count,
            }
            for (source, target), count in between.items()
        )

        conductance = []
        for group in groups:
            volume = 2 * internal[group] + cuts[group]
            denominator = min(volume, total_volume - volume)
            if denominator:
                conductance.append(cuts[group] / denominator)
        sizes = [nodes[group]["member_count"] for group in groups]
        summaries.append(
            {
                "level": level,
                "group_count": len(groups),
                "covered_nodes": sum(sizes),
                "member_count": {"min": min(sizes), "median": median(sizes), "max": max(sizes)},
                "internal_edge_count": internal.total(),
                "intercommunity_edge_count": between.total(),
                "outside_edge_count": outside,
                "boundary_edge_count": boundary,
                "modularity": cast(float, graph.modularity(frontier)) if pairs else None,
                "conductance": {
                    "min": min(conductance),
                    "mean": math.fsum(conductance) / len(conductance),
                    "max": max(conductance),
                }
                if conductance
                else None,
                "conductance_group_count": len(conductance),
            }
        )
        if level:
            frontier = [parents[group] if level_of[group] == level else group for group in frontier]

    aggregate_edges.sort(key=lambda row: (row["level"], row["source_id"], row["target_id"]))
    return aggregate_edges, list(reversed(summaries))


def validate_structure(structure: Structure, node_ids: list[str]) -> None:
    """Raise ValueError for incorrect entity coverage or inconsistent hierarchy."""
    if [row["entity_id"] for row in structure.membership] != node_ids:
        raise ValueError("entity coverage does not match the canonical node IDs")

    by_id: dict[str, dict[str, Any]] = {}
    root_of: dict[str, str] = {}
    child_counts: Counter[str] = Counter()
    child_members: Counter[str] = Counter()
    for row in sorted(structure.nodes, key=lambda item: item["level"]):
        group = row["id"]
        parent = row["parent_id"]
        level = row["level"]
        count = row["member_count"]
        if group in by_id or count <= 0:
            raise ValueError("hierarchy groups must be unique and nonempty")
        if level == 0:
            if parent is not None or row["kind"] != "component":
                raise ValueError(f"invalid component parent or kind: {group}")
            root_of[group] = group
        else:
            if (
                parent not in by_id
                or by_id[parent]["level"] != level - 1
                or row["kind"] != "community"
            ):
                raise ValueError(f"invalid community parent or kind: {group}")
            root_of[group] = root_of[parent]
            child_counts[parent] += 1
            child_members[parent] += count
        by_id[group] = row

    leaf_members: Counter[str] = Counter()
    for row in structure.membership:
        leaf = row["leaf_id"]
        if leaf not in by_id or child_counts[leaf]:
            raise ValueError(f"membership references a missing or nonterminal leaf: {leaf}")
        if root_of[leaf] != row["component_id"]:
            raise ValueError(f"membership component does not match leaf ancestry: {leaf}")
        leaf_members[leaf] += 1

    for group, row in by_id.items():
        if child_counts[group] == 1:
            raise ValueError(f"hierarchy group has a single child: {group}")
        if child_members[group] + leaf_members[group] != row["member_count"]:
            raise ValueError(f"hierarchy member count does not match coverage: {group}")
