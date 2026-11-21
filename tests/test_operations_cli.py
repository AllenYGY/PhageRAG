from __future__ import annotations

import json
from pathlib import Path

import pytest
from community_report_api_fixture import (
    HIERARCHY_VERSION,
    SUMMARY_VERSION,
    build_community_report_inputs,
)

from lightrag_graph_platform.cli import main


def test_cli_validates_and_records_a_grounded_community_report_bundle(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    reports, frozen, hierarchy = build_community_report_inputs(tmp_path)
    output = tmp_path / "community-validation.json"

    exit_code = main(
        [
            "community-reports",
            "validate",
            "--reports",
            str(reports),
            "--frozen",
            str(frozen),
            "--hierarchy",
            str(hierarchy),
            "--output",
            str(output),
        ]
    )

    assert exit_code == 0
    printed = json.loads(capsys.readouterr().out)
    written = json.loads(output.read_text(encoding="utf-8"))
    assert printed == written
    assert written["status"] == "validated"
    assert written["summary_version"] == SUMMARY_VERSION
    assert written["hierarchy_version"] == HIERARCHY_VERSION
    assert written["reports"] == 1
    assert written["grounded"] == 1
    assert written["abstained"] == 0
    assert written["targets"] == 3


def test_cli_release_gate_fails_closed_and_writes_the_decision(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    manifest = tmp_path / "release.json"
    manifest.write_text("{}\n", encoding="utf-8")
    output = tmp_path / "release-gate.json"

    exit_code = main(
        [
            "release-gate",
            "--manifest",
            str(manifest),
            "--output",
            str(output),
        ]
    )

    assert exit_code == 1
    printed = json.loads(capsys.readouterr().out)
    written = json.loads(output.read_text(encoding="utf-8"))
    assert printed == written
    assert written["status"] == "BLOCKED"
    assert written["release_ready"] is False
    assert written["blocking_reasons"]

