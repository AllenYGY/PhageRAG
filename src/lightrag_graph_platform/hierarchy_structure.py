"""Offline hierarchy from recursive Leiden on induced parent subgraphs."""

from __future__ import annotations

import heapq
import math
import random
from collections import Counter, defaultdict
from collections.abc import Sequence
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
    bounded_fanout: bool = False,
    min_children: int = 10,
    max_children: int = 25,
    max_leaf_size: int = 50,
    entity_names: Sequence[str | None] | None = None,
) -> Structure:
    """Build deterministic row data for an unweighted graph in canonical order.

    When ``bounded_fanout`` is False (legacy mode), depth starts at zero for
    connected components and splits parents with size >= ``min_split_size`` up
    to ``max_depth``.

    When ``bounded_fanout`` is True, every non-leaf level (including the root)
    is partitioned into a bounded number of children (targeting
    ``min_children``..``max_children``) and recurses until every leaf cluster
    contains at most ``max_leaf_size`` entities (or ``max_depth`` is reached).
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
    if bounded_fanout:
        if type(min_children) is not int or min_children < 2:
            raise ValueError("min_children must be an integer >= 2")
        if type(max_children) is not int or max_children < min_children:
            raise ValueError("max_children must be an integer >= min_children")
        if type(max_leaf_size) is not int or max_leaf_size < 2:
            raise ValueError("max_leaf_size must be an integer >= 2")
    if entity_names is not None and len(entity_names) != len(node_ids):
        raise ValueError("entity_names length must match node_ids")

    pairs = _index_graph(node_ids, edges, allow_self_loops=allow_self_loops)
    graph = igraph.Graph(n=len(node_ids), edges=pairs, directed=False)
    degrees: list[int] = graph.degree()
    core_numbers: list[int] = graph.coreness()

    nodes: list[dict[str, Any]] = []
    parents: list[int] = []
    group_vertices: list[list[int]] = []
    component_of = [-1] * len(node_ids)
    leaf_of = [-1] * len(node_ids)

    def add_group(vertices: list[int], parent: int, level: int) -> int:
        ordered = sorted(vertices)
        group = len(nodes)
        root = parent < 0
        first = ordered[0]
        nodes.append(
            {
                "id": f"component:{first}" if root else f"community:{level}:{first}",
                "parent_id": None if root else nodes[parent]["id"],
                "level": level,
                "kind": "component" if root else "community",
                "member_count": len(ordered),
            }
        )
        parents.append(parent)
        group_vertices.append(ordered)
        for vertex in ordered:
            leaf_of[vertex] = group
            if root:
                component_of[vertex] = group
        return group

    if bounded_fanout:
        pending: list[tuple[int, igraph.Graph, list[int]]] = []
        graph.vs["original_index"] = list(range(len(node_ids)))
        with _LEIDEN_LOCK:
            igraph.set_random_number_generator(random.Random(seed))
            try:
                raw_components = sorted(
                    graph.connected_components(mode="weak"), key=lambda group: group[0]
                )
                if len(raw_components) <= max_children and all(
                    len(comp) <= max_leaf_size for comp in raw_components
                ):
                    root_groups = [sorted(comp) for comp in raw_components]
                elif len(node_ids) > 0:
                    root_groups = _partition_bounded(
                        graph,
                        degrees,
                        resolution=resolution,
                        min_children=min_children,
                        max_children=max_children,
                        max_leaf_size=max_leaf_size,
                    )
                else:
                    root_groups = []
                for vertices in sorted(root_groups, key=lambda group: group[0]):
                    group = add_group(vertices, -1, 0)
                    if max_depth and len(vertices) > max_leaf_size:
                        pending.append((group, graph, vertices))
                component_count = len(nodes)
                pending.reverse()

                while pending:
                    parent, parent_graph, vertices = pending.pop()
                    induced = (
                        parent_graph
                        if len(vertices) == parent_graph.vcount()
                        else parent_graph.induced_subgraph(vertices)
                    )
                    parts = _partition_bounded(
                        induced,
                        degrees,
                        resolution=resolution,
                        min_children=min_children,
                        max_children=max_children,
                        max_leaf_size=max_leaf_size,
                    )
                    if len(parts) <= 1:
                        continue
                    original: list[int] = induced.vs["original_index"]
                    level = nodes[parent]["level"] + 1
                    children = []
                    for child_local in sorted(parts, key=lambda g: original[g[0]]):
                        child_global = [original[idx] for idx in child_local]
                        group = add_group(child_global, parent, level)
                        if level < max_depth and len(child_local) > max_leaf_size:
                            children.append((group, induced, child_local))
                    pending.extend(reversed(children))
            finally:
                igraph.set_random_number_generator(random)
        _assign_deterministic_names(nodes, group_vertices, degrees, entity_names)
    else:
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
                        original = induced.vs["original_index"]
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
            "algorithm": (
                "igraph_bounded_recursive_leiden"
                if bounded_fanout
                else "igraph_recursive_leiden"
            ),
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


def _partition_bounded(
    induced: igraph.Graph,
    global_degrees: list[int],
    *,
    resolution: float,
    min_children: int,
    max_children: int,
    max_leaf_size: int,
) -> list[list[int]]:
    """Partition an induced subgraph into bounded children (ideally min..max_children)."""
    n = induced.vcount()
    if n <= 1:
        return [list(range(n))] if n == 1 else []

    needed_for_leaves = max(2, math.ceil(n / max_leaf_size))
    desired_min = min(min_children, needed_for_leaves)
    target_max = min(max_children, max(desired_min, needed_for_leaves))

    best_groups: list[list[int]] = []
    resolutions = (resolution, resolution * 2.5, resolution * 6.0, resolution * 15.0)
    for attempt_res in resolutions:
        partition = induced.community_leiden(
            objective_function="modularity",
            resolution=attempt_res,
            n_iterations=2,
        )
        groups = [sorted(group) for group in partition if group]
        if len(groups) > len(best_groups):
            best_groups = groups
        if len(groups) >= desired_min:
            best_groups = groups
            break

    if len(best_groups) <= 1:
        if n > max_leaf_size:
            return _balanced_degree_split(
                induced, global_degrees, min(max_children, needed_for_leaves)
            )
        return best_groups

    if len(best_groups) > max_children:
        best_groups = _coarsen_groups(induced, best_groups, target_k=target_max)

    if len(best_groups) <= 1 and n > max_leaf_size:
        return _balanced_degree_split(
            induced, global_degrees, min(max_children, needed_for_leaves)
        )

    return [sorted(group) for group in best_groups]


def _coarsen_groups(
    induced: igraph.Graph,
    groups: list[list[int]],
    *,
    target_k: int,
) -> list[list[int]]:
    """Coarsen >target_k communities via weighted quotient Leiden + LPT packing."""
    if len(groups) <= target_k:
        return [sorted(g) for g in groups]

    # Map local vertex -> community index
    comm_of = [-1] * induced.vcount()
    for cid, members in enumerate(groups):
        for v in members:
            comm_of[v] = cid

    edge_weights: Counter[tuple[int, int]] = Counter()
    has_inter_edge = [False] * len(groups)
    for edge in induced.es:
        c1 = comm_of[edge.source]
        c2 = comm_of[edge.target]
        if c1 != c2:
            if c1 > c2:
                c1, c2 = c2, c1
            edge_weights[(c1, c2)] += 1
            has_inter_edge[c1] = True
            has_inter_edge[c2] = True

    connected_ids = [cid for cid, flag in enumerate(has_inter_edge) if flag]
    standalone_groups = [groups[cid] for cid, flag in enumerate(has_inter_edge) if not flag]

    coarsened_connected: list[list[int]] = []
    if connected_ids:
        if len(connected_ids) <= target_k:
            coarsened_connected = [groups[cid] for cid in connected_ids]
        else:
            remap = {cid: idx for idx, cid in enumerate(connected_ids)}
            q_edges = []
            q_weights = []
            for (c1, c2), weight in sorted(edge_weights.items()):
                q_edges.append((remap[c1], remap[c2]))
                q_weights.append(float(weight))
            quotient = igraph.Graph(n=len(connected_ids), edges=q_edges, directed=False)
            merged_best: list[list[int]] = [groups[cid] for cid in connected_ids]
            for q_res in (0.5, 0.2, 0.05):
                q_part = quotient.community_leiden(
                    objective_function="modularity",
                    weights=q_weights,
                    resolution=q_res,
                    n_iterations=2,
                )
                candidate = []
                for meta in q_part:
                    merged_members: list[int] = []
                    for q_idx in meta:
                        merged_members.extend(groups[connected_ids[q_idx]])
                    candidate.append(sorted(merged_members))
                if 2 <= len(candidate) < len(merged_best):
                    merged_best = candidate
                if 2 <= len(candidate) <= target_k:
                    break
            coarsened_connected = merged_best

    combined = coarsened_connected + standalone_groups
    if len(combined) <= target_k:
        return [sorted(g) for g in combined]

    # Deterministic LPT packing preserves the largest cohesive communities intact
    # while balancing small tail communities into remaining slots.
    combined.sort(key=lambda g: (-len(g), g[0]))
    buckets: list[list[int]] = [list(combined[i]) for i in range(target_k)]
    heap: list[tuple[int, int]] = [(len(buckets[i]), i) for i in range(target_k)]
    heapq.heapify(heap)
    for group in combined[target_k:]:
        size, slot = heapq.heappop(heap)
        buckets[slot].extend(group)
        heapq.heappush(heap, (size + len(group), slot))
    return [sorted(bucket) for bucket in buckets if bucket]


def _balanced_degree_split(
    induced: igraph.Graph,
    global_degrees: list[int],
    k: int,
) -> list[list[int]]:
    original: list[int] = induced.vs["original_index"]
    ordered = sorted(
        range(induced.vcount()),
        key=lambda local: (-global_degrees[original[local]], original[local]),
    )
    k = max(2, min(k, len(ordered)))
    base, extra = divmod(len(ordered), k)
    chunks: list[list[int]] = []
    cursor = 0
    for idx in range(k):
        step = base + (1 if idx < extra else 0)
        chunks.append(sorted(ordered[cursor : cursor + step]))
        cursor += step
    return [chunk for chunk in chunks if chunk]


def _assign_deterministic_names(
    nodes: list[dict[str, Any]],
    group_vertices: list[list[int]],
    degrees: list[int],
    entity_names: Sequence[str | None] | None,
) -> None:
    """Assign deterministic Component N[.M...] names + top-hub labels."""
    by_parent: dict[str | None, list[int]] = defaultdict(list)
    id_to_index = {node["id"]: idx for idx, node in enumerate(nodes)}
    for idx, node in enumerate(nodes):
        by_parent[node["parent_id"]].append(idx)

    path_code: dict[str, str] = {}

    def walk(parent_id: str | None, prefix: str) -> None:
        children = sorted(
            by_parent.get(parent_id, []),
            key=lambda idx: (-nodes[idx]["member_count"], nodes[idx]["id"]),
        )
        for rank, idx in enumerate(children, start=1):
            code = f"{prefix}.{rank}" if prefix else str(rank)
            node_id = nodes[idx]["id"]
            path_code[node_id] = code
            label = f"Component {code}"
            if entity_names is not None:
                hub_names = _top_hub_names(group_vertices[idx], degrees, entity_names)
                if hub_names:
                    label = f"{label} · {' / '.join(hub_names)}"
            nodes[idx]["name"] = label
            walk(node_id, code)

    walk(None, "")
    # Ensure every node has a name even if disconnected from walk
    for idx, node in enumerate(nodes):
        if not node.get("name") and node["id"] in id_to_index:
            node["name"] = f"Component {idx + 1}"


def _top_hub_names(
    vertices: list[int],
    degrees: list[int],
    entity_names: Sequence[str | None],
    *,
    limit: int = 3,
    max_chars: int = 28,
) -> list[str]:
    top_vertices = heapq.nlargest(
        limit * 3,
        vertices,
        key=lambda v: (degrees[v], -v),
    )
    selected: list[str] = []
    seen_lower: set[str] = set()
    for v in top_vertices:
        raw = entity_names[v]
        if not raw:
            continue
        cleaned = " ".join(raw.split())
        if not cleaned:
            continue
        key = cleaned.lower()
        if key in seen_lower:
            continue
        seen_lower.add(key)
        if len(cleaned) > max_chars:
            cleaned = cleaned[: max_chars - 1].rstrip() + "…"
        selected.append(cleaned)
        if len(selected) >= limit:
            break
    return selected
