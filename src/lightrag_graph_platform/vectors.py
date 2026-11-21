"""Inspect the existing NanoVectorDB stores before reusing any embeddings."""

from __future__ import annotations

import base64
import math
import struct
import zlib
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import ijson


@dataclass(frozen=True)
class EntityVector:
    shard_id: str
    record_id: str
    entity_name: str
    content: str
    source_chunk_id: str
    file_path: str
    created_at: int | None
    embedding: tuple[float, ...]


def iter_entity_vectors(
    path: Path,
    shard_id: str,
    *,
    expected_dimension: int | None = None,
) -> Iterator[EntityVector]:
    """Stream NanoVectorDB entity records without loading the full JSON store."""
    header_dimension = _embedding_dimension(path)
    dimension = expected_dimension or header_dimension
    if dimension is None or dimension <= 0:
        raise ValueError(f"{path} does not declare a valid embedding dimension")
    if header_dimension is not None and header_dimension != dimension:
        raise ValueError(
            f"{path} declares dimension {header_dimension}, expected {dimension}"
        )
    with path.open("rb") as stream:
        for record in ijson.items(stream, "data.item"):
            if not isinstance(record, dict):
                raise ValueError(f"{path} contains a non-object vector record")
            entity_name = str(record.get("entity_name") or "").strip()
            if not entity_name:
                raise ValueError(f"{path} contains an entity vector without entity_name")
            embedding = _vector_values(
                record.get("vector", record.get("__vector__")),
                expected_dimension=dimension,
            )
            yield EntityVector(
                shard_id=shard_id,
                record_id=str(record.get("__id__") or ""),
                entity_name=entity_name,
                content=str(record.get("content") or ""),
                source_chunk_id=str(record.get("source_id") or ""),
                file_path=str(record.get("file_path") or ""),
                created_at=_optional_int(record.get("__created_at__")),
                embedding=embedding,
            )


def inspect_vector_store(
    path: Path,
    *,
    scan_count: bool = False,
    expected_dimension: int | None = None,
) -> dict[str, Any]:
    dimension = _embedding_dimension(path)
    if (
        dimension is not None
        and expected_dimension is not None
        and dimension != expected_dimension
    ):
        raise ValueError(
            f"embedding dimension mismatch: store={dimension}, expected={expected_dimension}"
        )
    with path.open("rb") as stream:
        records = ijson.items(stream, "data.item")
        samples: list[dict[str, Any]] = []
        count = 0
        norm_min = math.inf
        norm_max = -math.inf
        dimension_mismatches = 0
        for record in records:
            count += 1
            sample: dict[str, Any] | None = None
            if len(samples) < 3:
                sample = dict(record)
            embedding = record.get("vector", record.get("__vector__"))
            decoded_dimension = _vector_dimension(
                embedding,
                expected_dimension=dimension,
            )
            if dimension is not None and decoded_dimension != dimension:
                dimension_mismatches += 1
            if sample is not None:
                sample.pop("vector", None)
                sample.pop("__vector__", None)
                sample["vector_dimension"] = decoded_dimension
                if decoded_dimension:
                    values = _vector_values(
                        embedding,
                        expected_dimension=decoded_dimension,
                    )
                    norm = math.sqrt(sum(value * value for value in values))
                    sample["vector_norm"] = round(norm, 6)
                    norm_min = min(norm_min, norm)
                    norm_max = max(norm_max, norm)
                samples.append(sample)
            if not scan_count and len(samples) >= 3:
                break
    return {
        "path": str(path),
        "byte_size": path.stat().st_size,
        "embedding_dim": dimension,
        "expected_dimension": expected_dimension,
        "dimension_compatible": (
            expected_dimension is None or dimension == expected_dimension
        ),
        "records": count if scan_count else None,
        "dimension_mismatches": dimension_mismatches if scan_count else None,
        "sample_norm_range": (
            [round(norm_min, 6), round(norm_max, 6)]
            if samples and math.isfinite(norm_min)
            else None
        ),
        "samples": samples,
    }


def _embedding_dimension(path: Path) -> int | None:
    with path.open("rb") as stream:
        value = next(ijson.items(stream, "embedding_dim", use_float=False), None)
    return int(value) if value is not None else None


def _vector_dimension(value: Any, *, expected_dimension: int | None = None) -> int | None:
    if isinstance(value, list):
        return len(value)
    if not isinstance(value, str):
        return None
    try:
        decoded = zlib.decompress(base64.b64decode(value, validate=True))
    except (ValueError, zlib.error):
        return None
    if expected_dimension:
        if len(decoded) == expected_dimension * 2:
            return expected_dimension
        if len(decoded) == expected_dimension * 4:
            return expected_dimension
        return None
    if len(decoded) % 2:
        return None
    return len(decoded) // 2


def _vector_values(value: Any, *, expected_dimension: int) -> tuple[float, ...]:
    if isinstance(value, list):
        values = tuple(float(item) for item in value)
    elif isinstance(value, str):
        try:
            decoded = zlib.decompress(base64.b64decode(value, validate=True))
        except (ValueError, zlib.error) as error:
            raise ValueError("vector record has invalid compressed encoding") from error
        if len(decoded) == expected_dimension * 2:
            values = tuple(float(item) for item in struct.unpack(f"{expected_dimension}e", decoded))
        elif len(decoded) == expected_dimension * 4:
            values = tuple(float(item) for item in struct.unpack(f"{expected_dimension}f", decoded))
        else:
            raise ValueError(
                "vector byte length does not match the declared embedding dimension"
            )
    else:
        raise ValueError("vector record is missing an embedding")
    if len(values) != expected_dimension:
        raise ValueError(
            f"vector dimension mismatch: actual={len(values)}, expected={expected_dimension}"
        )
    if not all(math.isfinite(item) for item in values):
        raise ValueError("vector record contains a non-finite value")
    return values


def _optional_int(value: Any) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None
