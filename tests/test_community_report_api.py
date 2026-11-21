from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any, cast

from community_report_api_fixture import (
    GRAPH_VERSION,
    HIERARCHY_VERSION,
    SUMMARY_VERSION,
    build_community_report_inputs,
)
from fastapi.testclient import TestClient

from lightrag_graph_platform.api import create_app
from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.graph_store import GraphReadiness


class PublishedGraph:
    graph_version = GRAPH_VERSION

    async def initialize(self) -> list[str]:
        return []

    async def readiness(self) -> GraphReadiness:
        return GraphReadiness(
            status="ok",
            ready=True,
            graph_version=self.graph_version,
            sync_in_progress=False,
            schema_initialized=True,
            schema_status="ok",
            schema_warnings=(),
            schema_error="",
            detail="",
        )


def _settings(
    reports: Path,
    frozen: Path,
    hierarchy: Path,
    active_hierarchy: Path | None = None,
) -> Settings:
    return Settings(
        dataset_id="dataset",
        hierarchy_bundle=active_hierarchy or hierarchy,
        community_reports_path=reports,
        community_reports_frozen_dir=frozen,
        community_reports_hierarchy_dir=hierarchy,
    )


def test_community_report_api_returns_grounded_and_missing_states(
    tmp_path: Path,
) -> None:
    reports, frozen, hierarchy = build_community_report_inputs(tmp_path)
    app = create_app(
        _settings(reports, frozen, hierarchy),
        graph_store=cast(Any, PublishedGraph()),
    )

    with TestClient(app) as client:
        grounded = client.get("/api/community-reports/community-1")
        missing = client.get("/api/community-reports/component-1")
        absent = client.get("/api/community-reports/not-in-hierarchy")

    assert grounded.status_code == 200
    assert grounded.json() == {
        "schema_version": 1,
        "target_id": "community-1",
        "status": "grounded",
        "graph_version": GRAPH_VERSION,
        "hierarchy_version": HIERARCHY_VERSION,
        "summary_version": SUMMARY_VERSION,
        "stale_analysis": False,
        "detail": "",
        "report": {
            "summary_version": SUMMARY_VERSION,
            "graph_version": GRAPH_VERSION,
            "hierarchy_version": HIERARCHY_VERSION,
            "target_id": "community-1",
            "title": "Grounded community",
            "status": "grounded",
            "abstain": False,
            "abstain_reason": None,
            "claims": [
                {
                    "text": "Phage alpha binds the host receptor.",
                    "evidence_refs": [
                        {
                            "chunk_id": "chunk-a",
                            "document_id": "doc-a",
                            "object_kind": "entity",
                            "object_key": "entity-alpha",
                            "mapping_source": "authoritative",
                            "text_sha256": (
                                "77069407695a832cccde859406fc88d3d96a46a995c1b117c45b3343f859ff41"
                            ),
                        }
                    ],
                    "quoted_span": "binds the host receptor",
                }
            ],
            "rejected_claim_count": 0,
        },
    }
    assert missing.status_code == 200
    assert missing.json()["status"] == "missing"
    assert missing.json()["report"] is None
    assert missing.json()["summary_version"] == SUMMARY_VERSION
    assert absent.status_code == 404


def test_community_report_api_marks_revision_stale_without_hiding_it(
    tmp_path: Path,
) -> None:
    reports, frozen, hierarchy = build_community_report_inputs(tmp_path)
    graph = PublishedGraph()
    graph.graph_version = "graph-v2"
    app = create_app(
        _settings(reports, frozen, hierarchy),
        graph_store=cast(Any, graph),
    )

    with TestClient(app) as client:
        response = client.get("/api/community-reports/community-1")

    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "stale"
    assert payload["stale_analysis"] is True
    assert payload["graph_version"] == "graph-v2"
    assert payload["report"]["graph_version"] == GRAPH_VERSION
    assert payload["detail"] == (
        "report was built for a different graph revision and is read-only"
    )


def test_community_report_api_is_feature_gated(tmp_path: Path) -> None:
    app = create_app(
        Settings(dataset_id="dataset"),
        graph_store=cast(Any, PublishedGraph()),
    )

    with TestClient(app) as client:
        response = client.get("/api/community-reports/community-1")

    assert response.status_code == 404
    assert response.json() == {"detail": "community reports are not configured"}


def test_same_graph_report_with_a_different_active_hierarchy_is_stale(
    tmp_path: Path,
) -> None:
    reports, frozen, hierarchy = build_community_report_inputs(tmp_path)
    active_hierarchy = tmp_path / "active-hierarchy"
    shutil.copytree(hierarchy, active_hierarchy)
    manifest_path = active_hierarchy / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["hierarchy_version"] = "hierarchy-v2"
    manifest_path.write_text(json.dumps(manifest) + "\n", encoding="utf-8")
    app = create_app(
        _settings(reports, frozen, hierarchy, active_hierarchy),
        graph_store=cast(Any, PublishedGraph()),
    )

    with TestClient(app) as client:
        response = client.get("/api/community-reports/community-1")

    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "stale"
    assert payload["stale_analysis"] is True
    assert payload["hierarchy_version"] == "hierarchy-v2"
    assert payload["report"]["hierarchy_version"] == HIERARCHY_VERSION
    assert payload["detail"] == (
        "report was built for a different hierarchy revision and is read-only"
    )

