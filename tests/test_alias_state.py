from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from lightrag_graph_platform.alias_state import AliasProjectionState
from lightrag_graph_platform.config import Settings


def test_alias_projection_state_fails_closed_and_is_dataset_scoped(
    tmp_path: Path,
) -> None:
    ledger = tmp_path / "ledger.duckdb"
    state = AliasProjectionState(ledger, "dataset-a")

    assert not state.blocked()
    state.mark_uncertain(
        reason="projection downgrade failed",
        entity_key="entity:1",
        alias="E. coli",
    )
    assert state.blocked()
    payload = state.read()
    assert payload is not None
    assert payload["dataset_id"] == "dataset-a"

    state.clear()
    assert not state.blocked()


def test_alias_reconcile_removes_stale_projection_and_clears_marker(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    script_path = (
        Path(__file__).resolve().parents[1]
        / "scripts"
        / "deployment"
        / "alias_recovery.py"
    )
    spec = importlib.util.spec_from_file_location("alias_recovery_test", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)

    ledger_path = tmp_path / "ledger.duckdb"
    state = AliasProjectionState(ledger_path, "dataset-a")
    state.mark_uncertain(
        reason="simulated projection interruption",
        entity_key="entity:stale",
        alias="stale alias",
    )
    removed: list[tuple[str, str]] = []

    class FakeGraphStore:
        def __init__(self, _settings: Settings) -> None:
            pass

        async def remove_alias_projection(
            self,
            *,
            entity_key: str,
            alias: str,
        ) -> bool:
            removed.append((entity_key, alias))
            return True

        async def close(self) -> None:
            return

    monkeypatch.setattr(module, "GraphStore", FakeGraphStore)
    exit_code = module._reconcile(
        SimpleNamespace(
            ledger=ledger_path,
            dataset="dataset-a",
        )
    )

    assert exit_code == 0
    assert removed == [("entity:stale", "stale alias")]
    assert not state.blocked()
    assert state.read() is None
