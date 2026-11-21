"""Fail-closed projection state for administrator-approved aliases."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from lightrag_graph_platform.io import read_json, write_json_atomic


class AliasProjectionState:
    def __init__(self, ledger_path: Path, dataset_id: str) -> None:
        self.path = ledger_path.with_name(f"{ledger_path.name}.alias-projection.json")
        self.dataset_id = dataset_id

    def blocked(self) -> bool:
        payload = self.read()
        return bool(payload and payload.get("dataset_id") == self.dataset_id)

    def read(self) -> dict[str, object] | None:
        if not self.path.is_file():
            return None
        payload = read_json(self.path)
        return payload if isinstance(payload, dict) else None

    def mark_uncertain(self, *, reason: str, entity_key: str, alias: str) -> None:
        write_json_atomic(
            self.path,
            {
                "dataset_id": self.dataset_id,
                "status": "projection_uncertain",
                "reason": reason[:500],
                "entity_key": entity_key,
                "alias": alias[:300],
                "updated_at": datetime.now(UTC).isoformat(),
            },
        )

    def clear(self) -> None:
        self.path.unlink(missing_ok=True)
