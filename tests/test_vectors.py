from __future__ import annotations

import base64
import json
import struct
import zlib
from pathlib import Path

from lightrag_graph_platform.vectors import inspect_vector_store, iter_entity_vectors


def test_vector_inspection_supports_compressed_store_records(tmp_path: Path) -> None:
    path = tmp_path / "vdb_entities.json"
    vector = base64.b64encode(
        zlib.compress(struct.pack("<4e", 1.0, 2.0, 3.0, 4.0))
    ).decode()
    payload = {
        "data": [
            {
                "__id__": "entity-a",
                "entity_name": "Entity A",
                "vector": vector,
            }
        ],
        "embedding_dim": 4,
    }
    path.write_text(json.dumps(payload), encoding="utf-8")

    result = inspect_vector_store(path)

    assert result["embedding_dim"] == 4
    assert result["samples"][0]["vector_dimension"] == 4
    assert "vector" not in result["samples"][0]


def test_vector_inspection_also_accepts_plain_lists(tmp_path: Path) -> None:
    path = tmp_path / "vdb_entities.json"
    payload = {
        "data": [
            {
                "__id__": "entity-a",
                "__vector__": [0.1, 0.2, 0.3],
            }
        ],
        "embedding_dim": 3,
    }
    path.write_text(json.dumps(payload), encoding="utf-8")

    result = inspect_vector_store(path)

    assert result["samples"][0]["vector_dimension"] == 3


def test_entity_vector_stream_decodes_float16_and_validates_dimension(
    tmp_path: Path,
) -> None:
    path = tmp_path / "vdb_entities.json"
    vector = base64.b64encode(
        zlib.compress(struct.pack("<4e", 0.5, -0.5, 0.25, -0.25))
    ).decode()
    path.write_text(
        json.dumps(
            {
                "embedding_dim": 4,
                "data": [
                    {
                        "__id__": "ent-1",
                        "entity_name": "E. coli",
                        "content": "entity description",
                        "source_id": "chunk-1",
                        "file_path": "paper.md",
                        "__created_at__": 1,
                        "vector": vector,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    records = list(iter_entity_vectors(path, "06", expected_dimension=4))

    assert len(records) == 1
    assert records[0].entity_name == "E. coli"
    assert records[0].embedding == (0.5, -0.5, 0.25, -0.25)

    report = inspect_vector_store(path, expected_dimension=4)
    assert report["dimension_compatible"] is True
    assert report["samples"][0]["vector_dimension"] == 4
