"""Deterministic, length-bounded global keys."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable


def _digest(parts: Iterable[str]) -> str:
    payload = json.dumps(
        list(parts), ensure_ascii=False, separators=(",", ":"), sort_keys=True
    ).encode()
    return hashlib.sha256(payload).hexdigest()


def entity_key(dataset_id: str, source_id: str) -> str:
    return f"e:{_digest((dataset_id, source_id))}"


def edge_sort_values(left: str, right: str) -> tuple[str, str]:
    return tuple(sorted((left, right)))  # type: ignore[return-value]


def edge_key(dataset_id: str, left_entity_key: str, right_entity_key: str) -> str:
    first, second = edge_sort_values(left_entity_key, right_entity_key)
    return f"r:{_digest((dataset_id, first, second))}"


def relation_evidence_key(source_id: str, target_id: str) -> str:
    first, second = edge_sort_values(source_id, target_id)
    return f"{first}<SEP>{second}"

