from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from conftest import write_store

from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.hierarchy_browser import HierarchyBrowser
from lightrag_graph_platform.hierarchy_published import build_published_hierarchy
from lightrag_graph_platform.hierarchy_structure import build_structure
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.snapshot import create_snapshot


def test_bounded_fanout_keeps_nonleaf_10_to_25_and_leaves_under_50() -> None:
    node_ids: list[str] = []
    entity_names: list[str] = []
    edges: set[tuple[str, str]] = set()

    # Giant component: 40 communities of 20 nodes linked in a ring (800 nodes).
    for c in range(40):
        members = [f"g{c:02d}_n{i:02d}" for i in range(20)]
        for idx, m in enumerate(members):
            node_ids.append(m)
            entity_names.append(f"PhageGene-{c:02d}-{idx:02d}")
        for i in range(len(members)):
            for j in range(i + 1, min(len(members), i + 5)):
                a, b = sorted((members[i], members[j]))
                edges.add((a, b))
        next_c = (c + 1) % 40
        a, b = sorted((f"g{c:02d}_n00", f"g{next_c:02d}_n00"))
        edges.add((a, b))

    # 60 disconnected 3-node tail components (180 nodes).
    for t in range(60):
        tri = [f"t{t:02d}_n{i}" for i in range(3)]
        for i, m in enumerate(tri):
            node_ids.append(m)
            entity_names.append(f"TailFactor-{t:02d}-{i}")
        edges.add(tuple(sorted((tri[0], tri[1]))))
        edges.add(tuple(sorted((tri[1], tri[2]))))

    pairs = sorted(zip(node_ids, entity_names, strict=True), key=lambda item: item[0])
    sorted_ids = [item[0] for item in pairs]
    sorted_names = [item[1] for item in pairs]
    sorted_edges = sorted(edges)

    structure = build_structure(
        sorted_ids,
        sorted_edges,
        resolution=1.0,
        seed=23,
        max_depth=8,
        bounded_fanout=True,
        min_children=10,
        max_children=25,
        max_leaf_size=50,
        entity_names=sorted_names,
    )

    by_parent: Counter[str | None] = Counter()
    for node in structure.nodes:
        by_parent[node["parent_id"]] += 1
        assert isinstance(node.get("name"), str) and node["name"].startswith("Component ")

    # Root must have 10..25 top-level clusters (never 61 raw components).
    root_count = by_parent[None]
    assert 10 <= root_count <= 25

    # Every non-leaf parent has <= 25 children.
    for parent_id, count in by_parent.items():
        if parent_id is not None:
            assert 2 <= count <= 25

    # Every leaf cluster has <= 50 entities.
    leaf_counts = Counter(row["leaf_id"] for row in structure.membership)
    assert sum(leaf_counts.values()) == len(sorted_ids)
    assert max(leaf_counts.values()) <= 50


def test_bounded_fanout_allows_depth_beyond_three_when_needed() -> None:
    node_ids = [f"n{i:04d}" for i in range(200)]
    edges = [(node_ids[i], node_ids[i + 1]) for i in range(len(node_ids) - 1)]
    structure = build_structure(
        node_ids,
        edges,
        resolution=1.0,
        seed=23,
        max_depth=8,
        bounded_fanout=True,
        min_children=2,
        max_children=4,
        max_leaf_size=5,
    )
    assert structure.metrics["max_level"] >= 3
    leaf_counts = Counter(row["leaf_id"] for row in structure.membership)
    assert max(leaf_counts.values()) <= 5


def test_published_hierarchy_exposes_deterministic_component_names(tmp_path: Path) -> None:
    source = tmp_path / "source"
    lake = tmp_path / "lake"
    ledger_path = tmp_path / "ledger.duckdb"
    nodes = [
        {"source_id": f"E{i:03d}", "chunk": "c1", "document": "d1", "file": "a.md"}
        for i in range(120)
    ]
    edges = [(f"E{i:03d}", f"E{i + 1:03d}", "rel") for i in range(119)]
    write_store(
        source,
        "00",
        nodes=nodes,
        edges=edges,
        chunks={"c1": {"full_doc_id": "d1", "content": "chain"}},
    )
    snap = create_snapshot(source, lake, "dataset", ("00",))
    manifest_path = lake / "manifests" / "dataset" / f"{snap.snapshot_id}.json"
    build_snapshot(
        snap,
        tmp_path / "build",
        ledger_path,
        graph_version="v-bounded",
        manifest_path=manifest_path,
        min_degree=1,
    )
    with Ledger(ledger_path) as ledger:
        ledger.finalize_staged_version(
            "dataset",
            "v-bounded",
            verified_batch_ids=ledger.pending_batches("dataset"),
            published_at=datetime(2026, 1, 1, tzinfo=UTC),
        )

    out = tmp_path / "hierarchy"
    manifest = build_published_hierarchy(ledger_path, "dataset", "v-bounded", out)
    assert manifest["structure"]["algorithm"] == "igraph_bounded_recursive_leiden"

    browser = HierarchyBrowser(out, "dataset", edge_limit=50)
    root = browser.page("v-bounded", None, None, 50)
    assert 2 <= len(root.items) <= 25
    assert all(item.name and item.name.startswith("Component ") for item in root.items)
