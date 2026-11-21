from __future__ import annotations

from copy import deepcopy
from itertools import combinations

import igraph
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lightrag_graph_platform.hierarchy_structure import build_structure, validate_structure


def _nested_graph() -> tuple[list[str], list[tuple[str, str]]]:
    nodes = [f"n{index:02}" for index in range(36)]
    edges = [
        edge for start in range(0, 36, 4) for edge in combinations(nodes[start : start + 4], 2)
    ]
    # Stronger links pair eight cliques. The ninth stops at level one.
    edges.extend(
        (nodes[start + offset], nodes[start + 4 + offset])
        for start in range(0, 32, 8)
        for offset in range(3)
    )
    edges.extend((nodes[index], nodes[index + 1]) for index in (7, 15, 23, 31))
    return nodes + ["x", "y", "z"], sorted([*edges, ("x", "y")])


def test_components_and_core_cover_all_nodes_without_fabricated_levels() -> None:
    result = build_structure(
        ["a", "b", "c", "d", "e", "f"],
        [("a", "b"), ("a", "c"), ("b", "c"), ("d", "e")],
        resolution=1.0,
        seed=19,
        min_split_size=3,
    )
    assert [row["entity_id"] for row in result.membership] == list("abcdef")
    assert [(row["degree"], row["core_number"]) for row in result.membership] == [
        (2, 2),
        (2, 2),
        (2, 2),
        (1, 1),
        (1, 1),
        (0, 0),
    ]
    assert all(row["leaf_id"] == row["component_id"] for row in result.membership)
    assert len({row["component_id"] for row in result.membership}) == 3
    assert sorted(row["member_count"] for row in result.nodes) == [1, 2, 3]
    assert all(
        row["level"] == 0 and row["parent_id"] is None and row["kind"] == "component"
        for row in result.nodes
    )
    assert result.edges == []
    assert result.metrics["unclustered_component_count"] == 3


def test_recursive_leiden_keeps_nested_membership_and_counts_real_levels() -> None:
    nodes, edges = _nested_graph()
    result = build_structure(nodes, edges, resolution=1.0, seed=19, min_split_size=5)
    by_id = {row["id"]: row for row in result.nodes}
    assert result.metrics["max_level"] == 2
    assert [row["member_count"] for row in result.nodes if row["level"] == 1].count(8) == 4
    assert sorted(row["member_count"] for row in result.nodes if row["level"] == 2) == [4] * 8
    for start in range(0, 32, 8):
        first, second = result.membership[start], result.membership[start + 4]
        left, right = by_id[first["leaf_id"]], by_id[second["leaf_id"]]
        assert left["id"] != right["id"]
        assert left["level"] == right["level"] == 2
        assert left["parent_id"] == right["parent_id"]
        assert by_id[left["parent_id"]]["parent_id"] == first["component_id"]
        assert all(row["leaf_id"] == left["id"] for row in result.membership[start : start + 4])
    assert by_id[result.membership[32]["leaf_id"]]["level"] == 1
    assert all(row["leaf_id"] == row["component_id"] for row in result.membership[-3:])

    assert all(
        row["source_id"] < row["target_id"]
        and by_id[row["source_id"]]["level"] == by_id[row["target_id"]]["level"] == row["level"]
        for row in result.edges
    )
    assert sorted(row["edge_count"] for row in result.edges if row["level"] == 1) == [1] * 4
    assert (
        sorted(row["edge_count"] for row in result.edges if row["level"] == 2) == [1] * 3 + [3] * 4
    )
    assert [
        (
            row["covered_nodes"],
            row["internal_edge_count"],
            row["intercommunity_edge_count"],
            row["outside_edge_count"],
            row["boundary_edge_count"],
        )
        for row in result.metrics["levels"]
    ] == [(39, 71, 0, 0, 0), (36, 66, 4, 1, 0), (32, 48, 15, 8, 1)]
    assert result.metrics["levels"][2]["conductance"] == pytest.approx(
        {"min": 3 / 15, "mean": (3 / 15 + 7 * 4 / 16) / 8, "max": 4 / 16}
    )
    indices = {node: index for index, node in enumerate(nodes)}
    graph = igraph.Graph(n=len(nodes), edges=[(indices[src], indices[dst]) for src, dst in edges])
    assert result.metrics["levels"][2]["modularity"] == pytest.approx(
        graph.modularity([*([index for index in range(9) for _ in range(4)]), 9, 9, 10])
    )
    assert len({row["leaf_id"] for row in result.membership}) == 11


def test_depth_cap_and_parquet_rows() -> None:
    nodes, edges = _nested_graph()
    first = build_structure(nodes, edges, resolution=1.0, seed=19, min_split_size=5, max_depth=1)
    repeated = build_structure(nodes, edges, resolution=1.0, seed=19, min_split_size=5, max_depth=1)
    assert first == repeated
    assert first.metrics["max_level"] == 1
    assert sorted(set(first.partition_membership())) == list(range(7))
    deeper = build_structure(nodes, edges, resolution=1.0, seed=19, min_split_size=5)
    assert deeper.partition_membership(level=1) == first.partition_membership()
    for rows in (first.membership, first.nodes, first.edges):
        sink = pa.BufferOutputStream()
        pq.write_table(pa.Table.from_pylist(rows), sink)
        assert pq.read_table(pa.BufferReader(sink.getvalue())).to_pylist() == rows


def test_seeded_partitions_repeat_and_can_be_compared() -> None:
    nodes = list("abcdefghijkl")
    edges = sorted([*zip(nodes[:-1], nodes[1:], strict=True), ("a", "l")])
    first = build_structure(nodes, edges, resolution=1.0, seed=19, min_split_size=2)
    other = build_structure(nodes, edges, resolution=1.0, seed=23, min_split_size=2)
    repeated = build_structure(nodes, edges, resolution=1.0, seed=19, min_split_size=2)
    assert first == repeated
    for method in ("adjusted_rand", "nmi"):
        assert (
            igraph.compare_communities(
                first.partition_membership(level=1),
                other.partition_membership(level=1),
                method=method,
            )
            < 1.0
        )


def test_no_depth_and_empty_graph_have_defined_results() -> None:
    result = build_structure(["a", "b"], [("a", "b")], resolution=10.0, seed=1, max_depth=0)
    assert result.partition_membership() == [0, 0]
    assert result.metrics["max_level"] == 0
    empty = build_structure([], [], resolution=1.0, seed=1)
    assert empty.nodes == empty.membership == empty.edges == []
    assert empty.partition_membership() == []
    assert empty.metrics["levels"] == []


@pytest.mark.parametrize(
    ("nodes", "edges"),
    [
        (["b", "a"], []),
        (["a", "a"], []),
        ([""], []),
        (["a", "b"], [("a", "c")]),
        (["a", "b"], [("a", "a")]),
        (["a", "b"], [("b", "a")]),
        (["a", "b"], [("a", "b"), ("a", "b")]),
        (["a", "b", "c"], [("b", "c"), ("a", "b")]),
    ],
)
def test_rejects_noncanonical_simple_graph(nodes: list[str], edges: list[tuple[str, str]]) -> None:
    with pytest.raises(ValueError):
        build_structure(nodes, edges, resolution=1.0, seed=1)


@pytest.mark.parametrize(
    ("resolution", "max_depth", "min_split_size"),
    [(float("nan"), 1, 5), (float("inf"), 1, 5), (0.0, 1, 5), (1.0, -1, 5), (1.0, 1, 0)],
)
def test_rejects_invalid_parameters(resolution: float, max_depth: int, min_split_size: int) -> None:
    with pytest.raises(ValueError):
        build_structure(
            [],
            [],
            resolution=resolution,
            seed=1,
            max_depth=max_depth,
            min_split_size=min_split_size,
        )


def test_validation_rejects_missing_membership_and_incorrect_parentage() -> None:
    nodes, edges = _nested_graph()
    result = build_structure(nodes, edges, resolution=1.0, seed=19, min_split_size=5)
    incomplete = deepcopy(result)
    incomplete.membership.pop()
    with pytest.raises(ValueError, match="coverage"):
        validate_structure(incomplete, nodes)
    invalid = deepcopy(result)
    leaf_id = invalid.membership[0]["leaf_id"]
    leaf = next(row for row in invalid.nodes if row["id"] == leaf_id)
    leaf["parent_id"] = leaf_id
    with pytest.raises(ValueError, match="parent"):
        validate_structure(invalid, nodes)
    wrong_component = deepcopy(result)
    wrong_component.membership[0]["component_id"] = wrong_component.membership[-1]["component_id"]
    with pytest.raises(ValueError, match="component"):
        validate_structure(wrong_component, nodes)
