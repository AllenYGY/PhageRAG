from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from lightrag_graph_platform.api import create_app
from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.graph_store import GraphReadiness, GraphStore
from lightrag_graph_platform.hierarchy_browser import HierarchyBrowser
from lightrag_graph_platform.hierarchy_experiment import EDGES_SCHEMA, HIERARCHY_SCHEMA
from lightrag_graph_platform.io import read_json, sha256_file, write_json_atomic


class PublishedGraph:
    graph_version = "graph-1"
    busy = False
    ready = True

    async def initialize(self) -> list[str]:
        return []

    async def readiness(self) -> GraphReadiness:
        return GraphReadiness(
            status="busy" if self.busy else "ok" if self.ready else "unavailable",
            ready=self.ready and not self.busy,
            graph_version=self.graph_version,
            sync_in_progress=self.busy,
            schema_initialized=True,
            schema_status="ok",
            schema_warnings=(),
            schema_error="",
            detail="",
        )


def _bundle(path: Path, version: str) -> Path:
    path.mkdir()
    tables = {
        "hierarchy_nodes.parquet": pa.Table.from_pylist(
            [
                {
                    "id": "c:2",
                    "parent_id": None,
                    "level": 0,
                    "kind": "component",
                    "member_count": 1,
                },
                {
                    "id": "c:1",
                    "parent_id": None,
                    "level": 0,
                    "kind": "component",
                    "member_count": 3,
                },
                {
                    "id": "g:1",
                    "parent_id": "c:1",
                    "level": 1,
                    "kind": "community",
                    "member_count": 2,
                },
                {
                    "id": "g:2",
                    "parent_id": "c:1",
                    "level": 1,
                    "kind": "community",
                    "member_count": 1,
                },
            ],
            schema=HIERARCHY_SCHEMA,
        ),
        "community_membership.parquet": pa.table(
            {
                "entity_id": ["entity:a", "entity:b", "entity:c", "entity:d"],
                "component_id": ["c:1", "c:1", "c:1", "c:2"],
                "leaf_id": ["g:1", "g:1", "g:2", "c:2"],
                "degree": [2, 1, 1, 0],
                "core_number": [1, 1, 1, 0],
            },
        ),
        "community_edges.parquet": pa.Table.from_pylist(
            [{"level": 1, "source_id": "g:1", "target_id": "g:2", "edge_count": 2}],
            schema=EDGES_SCHEMA,
        ),
        "entities.parquet": pa.table(
            {
                "entity_id": ["entity:a", "entity:b", "entity:c", "entity:d"],
                "source_id": ["alpha-source", "beta-source", "gamma-source", "delta-source"],
                "name": ["Canonical α", "Canonical β", "Canonical γ", "Canonical δ"],
                "entity_type": ["Phage", "Protein", "Phage", "Phage"],
            }
        ),
    }
    for name, table in tables.items():
        pq.write_table(table, path / name)
    versions = {"schema_version": 1, "dataset_id": "dataset", "graph_version": "graph-1"}
    frozen = path / "frozen-manifest.json"
    write_json_atomic(
        frozen,
        {
            **versions,
            "files": {
                "entities.parquet": {"sha256": sha256_file(path / "entities.parquet"), "rows": 4}
            },
        },
    )
    write_json_atomic(
        path / "manifest.json",
        {
            **versions,
            "status": "validated_offline",
            "hierarchy_version": version,
            "frozen_manifest_sha256": sha256_file(frozen),
            "artifacts": {
                name: sha256_file(path / name) for name in tables if name != "entities.parquet"
            },
        },
    )
    return path


def _wait_for_preload(client: TestClient, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while cast(Any, client).app.state.hierarchy_state == "pending":
        if time.monotonic() >= deadline:
            raise AssertionError("hierarchy preload did not finish")
        time.sleep(0.005)


@contextmanager
def _client(
    path: Path | None, graph: PublishedGraph, **settings: Any
) -> Iterator[TestClient]:
    app = create_app(
        Settings(dataset_id="dataset", hierarchy_bundle=path, **settings),
        graph_store=cast(GraphStore, graph),
    )
    with TestClient(app) as client:
        _wait_for_preload(client)
        yield client


def test_hierarchy_browses_pages_and_canonical_entities(tmp_path: Path) -> None:
    path = _bundle(tmp_path / "bundle", "h-one")
    graph = PublishedGraph()
    ledger_path = tmp_path / "ledger.duckdb"
    with _client(path, graph, ledger_path=ledger_path) as client:
        assert client.get("/openapi.json").json()["info"]["title"] == "PhageRAG"
        root = client.get("/api/hierarchy", params={"limit": 1})
        assert root.status_code == 200
        data = root.json()
        assert data == {
            "graph_version": "graph-1",
            "hierarchy_version": "h-one",
            "summary_version": None,
            "stale_analysis": False,
            "breadcrumb": [],
            "items": [
                {"id": "c:1", "parent_id": None, "level": 0, "kind": "component", "member_count": 3}
            ],
            "edges": [],
            "next_cursor": data["next_cursor"],
            "total": 2,
        }
        second = client.get("/api/hierarchy", params={"cursor": data["next_cursor"]}).json()
        assert second["items"][0]["id"] == "c:2"
        assert second["next_cursor"] is None

        groups = client.get("/api/hierarchy/c:1/children").json()
        assert [row["id"] for row in groups["items"]] == ["g:1", "g:2"]
        assert groups["breadcrumb"] == data["items"]
        assert groups["edges"] == [{"source_id": "g:1", "target_id": "g:2", "edge_count": 2}]
        assert client.get("/api/hierarchy/c:1/children?limit=1").json()["edges"] == []

        leaf = client.get("/api/hierarchy/g:1/children?limit=1").json()
        assert [row["id"] for row in leaf["breadcrumb"]] == ["c:1", "g:1"]
        assert leaf["items"] == [
            {
                "id": "entity:a",
                "parent_id": "g:1",
                "level": 2,
                "kind": "entity",
                "member_count": 1,
                "name": "Canonical α",
                "entity_type": "Phage",
            }
        ]
        assert leaf["total"] == 2
        assert client.get("/api/hierarchy/c:2/children").json()["items"][0]["id"] == "entity:d"
        assert client.get("/api/hierarchy/missing/children").status_code == 404
        assert client.get("/api/hierarchy?limit=101").status_code == 422
    assert not ledger_path.exists()


def test_feature_gate_auth_and_live_graph_readiness(tmp_path: Path) -> None:
    graph = PublishedGraph()
    for path in (None, tmp_path / "missing"):
        with _client(path, graph) as client:
            assert client.get("/api/hierarchy").status_code == 404
            assert client.get("/api/hierarchy/c:1/children").status_code == 404
            assert client.get("/live").status_code == 200

    path = _bundle(tmp_path / "bundle", "h-one")
    with _client(path, graph, read_token=SecretStr("reader")) as client:
        assert client.get("/api/hierarchy").status_code == 401
        headers = {"X-Read-Token": "reader"}
        assert client.get("/api/hierarchy", headers=headers).status_code == 200
        graph.busy = True
        busy = client.get("/api/hierarchy", headers=headers)
        assert busy.status_code == 503
        assert busy.json()["status"] == "busy"
        graph.busy = False
        graph.graph_version = "graph-2"
        assert client.get("/api/hierarchy/c:1/children", headers=headers).status_code == 503
        graph.graph_version = "graph-1"
        graph.ready = False
        assert client.get("/api/hierarchy", headers=headers).status_code == 503


def test_cursor_is_bound_to_parent_and_symlink_bundle_version(tmp_path: Path) -> None:
    first = _bundle(tmp_path / "first", "h-one")
    second = _bundle(tmp_path / "second", "h-two")
    current = tmp_path / "current"
    current.symlink_to(first.name, target_is_directory=True)
    with _client(current, PublishedGraph()) as client:
        for invalid in ("", "!!", "e30", "a" * 1100):
            assert client.get("/api/hierarchy", params={"cursor": invalid}).status_code == 400
        root = client.get("/api/hierarchy?limit=1").json()
        cursor = root["next_cursor"]
        assert (
            client.get("/api/hierarchy/c:1/children", params={"cursor": cursor}).status_code == 400
        )
        child = client.get("/api/hierarchy/c:1/children?limit=1").json()
        assert (
            client.get(
                "/api/hierarchy/g:1/children", params={"cursor": child["next_cursor"]}
            ).status_code
            == 400
        )

        replacement = tmp_path / "next"
        replacement.symlink_to(second.name, target_is_directory=True)
        replacement.replace(current)
        assert client.get("/api/hierarchy").json()["hierarchy_version"] == "h-two"
        assert client.get("/api/hierarchy", params={"cursor": cursor}).status_code == 400


@pytest.mark.parametrize(
    "name",
    [
        "hierarchy_nodes.parquet",
        "community_membership.parquet",
        "community_edges.parquet",
        "entities.parquet",
        "frozen-manifest.json",
    ],
)
def test_active_bundle_rejects_modified_files(tmp_path: Path, name: str) -> None:
    path = _bundle(tmp_path / "bundle", "h-one")
    with _client(path, PublishedGraph()) as client:
        assert client.get("/api/hierarchy").status_code == 200
        with (path / name).open("ab") as stream:
            stream.write(b"\n")
        assert client.get("/api/hierarchy").status_code == 503


@pytest.mark.parametrize(
    ("manifest_name", "field", "value"),
    [
        ("manifest.json", "dataset_id", "another-dataset"),
        ("manifest.json", "hierarchy_version", ""),
        ("frozen-manifest.json", "dataset_id", "another-dataset"),
        ("frozen-manifest.json", "graph_version", "graph-2"),
    ],
)
def test_rejects_version_mismatch_even_with_correct_hash(
    tmp_path: Path, manifest_name: str, field: str, value: str
) -> None:
    path = _bundle(tmp_path / "bundle", "h-one")
    payload = read_json(path / manifest_name)
    payload[field] = value
    write_json_atomic(path / manifest_name, payload)
    if manifest_name == "frozen-manifest.json":
        manifest = read_json(path / "manifest.json")
        manifest["frozen_manifest_sha256"] = sha256_file(path / manifest_name)
        write_json_atomic(path / "manifest.json", manifest)
    with _client(path, PublishedGraph()) as client:
        assert client.get("/api/hierarchy").status_code == 503


def test_environment_bundle_path_does_not_follow_nested_artifact_symlinks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _bundle(tmp_path / "bundle", "h-one")
    entity_file = path / "entities.parquet"
    outside_file = entity_file.replace(tmp_path / "outside.parquet")
    entity_file.symlink_to(outside_file)
    current = tmp_path / "current"
    current.symlink_to(path.name, target_is_directory=True)
    monkeypatch.setenv("LGP_HIERARCHY_BUNDLE", str(current))
    runtime = Settings(dataset_id="dataset")
    assert runtime.hierarchy_bundle == current
    with TestClient(create_app(runtime, graph_store=cast(GraphStore, PublishedGraph()))) as client:
        _wait_for_preload(client)
        assert client.get("/api/hierarchy").status_code == 503
        current.unlink()
        current.symlink_to("missing", target_is_directory=True)
        assert client.get("/api/hierarchy").status_code == 404


def test_drops_page_when_sync_starts_during_the_request(tmp_path: Path) -> None:
    class SyncStartingGraph(PublishedGraph):
        async def readiness(self) -> GraphReadiness:
            readiness = await super().readiness()
            self.busy = True
            return readiness

    path = _bundle(tmp_path / "bundle", "h-one")
    with _client(path, SyncStartingGraph()) as client:
        assert client.get("/api/hierarchy").status_code == 503


def test_ready_and_hierarchy_are_retryable_until_background_preload_finishes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _bundle(tmp_path / "bundle", "h-one")
    started = threading.Event()
    release = threading.Event()

    def slow_preload(
        self: HierarchyBrowser,
        graph_version: str,
        expected_published_snapshots: list[dict[str, str]] | None = None,
    ) -> str:
        _ = self, graph_version, expected_published_snapshots
        started.set()
        assert release.wait(5.0)
        return "h-one"

    monkeypatch.setattr(HierarchyBrowser, "preload", slow_preload)
    app = create_app(
        Settings(dataset_id="dataset", hierarchy_bundle=path),
        graph_store=cast(GraphStore, PublishedGraph()),
    )
    try:
        with TestClient(app) as client:
            assert started.wait(5.0)
            ready = client.get("/ready")
            hierarchy = client.get("/api/hierarchy")
            assert ready.status_code == 503
            assert ready.headers["Retry-After"] == "5"
            assert ready.json()["status"] == "busy"
            assert hierarchy.status_code == 503
            assert hierarchy.headers["Retry-After"] == "5"
            release.set()
            _wait_for_preload(client)
            assert client.get("/ready").status_code == 200
            assert client.get("/api/hierarchy").status_code == 200
    finally:
        release.set()
