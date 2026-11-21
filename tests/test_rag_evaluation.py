from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lightrag_graph_platform.rag_evaluation import (
    RagCase,
    RagEvaluationError,
    _abstention_regressions,
    _category_regressions,
    _gate,
    run_rag_evaluation,
)


def _write_parquet(path: Path, rows: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _bind_r0_questions(payload: dict[str, object]) -> None:
    payload["r0_results_question_set_sha256"] = _sha256(
        Path(str(payload["questions"]))
    )


def _evaluation_inputs(tmp_path: Path) -> tuple[Path, Path, Path]:
    frozen = tmp_path / "frozen"
    hierarchy = tmp_path / "hierarchy"
    frozen.mkdir()
    hierarchy.mkdir()
    chunks = [
        ("chunk-a", "doc-a", "alpha common baseline", 4),
        ("chunk-b", "doc-b", "phage mechanism", 3),
        ("chunk-c", "doc-c", "toxin resistance mechanism", 4),
        ("chunk-d", "doc-d", "unrelated beach study", 3),
        ("chunk-e", "doc-e", "community profile", 3),
    ]
    _write_parquet(
        frozen / "chunks.parquet",
        [
            {
                "chunk_id": chunk_id,
                "document_id": document_id,
                "content": content,
                "tokens": tokens,
                "status": "processed",
                "text_sha256": hashlib.sha256(content.encode()).hexdigest(),
            }
            for chunk_id, document_id, content, tokens in chunks
        ],
    )
    _write_parquet(
        frozen / "entities.parquet",
        [
            {
                "entity_id": "entity-a",
                "source_id": "Entity A",
                "name": "Phage Attachment",
                "entity_type": "mechanism",
            },
            {
                "entity_id": "entity-b",
                "source_id": "Entity B",
                "name": "Toxin Gene",
                "entity_type": "gene",
            },
            {
                "entity_id": "entity-c",
                "source_id": "Entity C",
                "name": "Beach Survey",
                "entity_type": "study",
            },
            {
                "entity_id": "entity-d",
                "source_id": "Entity D",
                "name": "Community Profile",
                "entity_type": "concept",
            },
        ],
    )
    _write_parquet(
        frozen / "relationships.parquet",
        [
            {
                "edge_id": "relation-1",
                "source_id": "entity-a",
                "target_id": "entity-b",
            },
            {
                "edge_id": "relation-2",
                "source_id": "entity-a",
                "target_id": "entity-d",
            },
        ],
    )
    _write_parquet(
        frozen / "evidence_refs.parquet",
        [
            {
                "object_kind": "entity",
                "object_key": "entity-a",
                "chunk_id": "chunk-b",
                "document_id": "doc-b",
                "status": "resolved",
                "mapping_source": "authoritative",
            },
            {
                "object_kind": "entity",
                "object_key": "entity-b",
                "chunk_id": "chunk-c",
                "document_id": "doc-c",
                "status": "resolved",
                "mapping_source": "authoritative",
            },
            {
                "object_kind": "relation",
                "object_key": "relation-1",
                "chunk_id": "chunk-c",
                "document_id": "doc-c",
                "status": "resolved",
                "mapping_source": "authoritative",
            },
            {
                "object_kind": "entity",
                "object_key": "entity-d",
                "chunk_id": "chunk-e",
                "document_id": "doc-e",
                "status": "resolved",
                "mapping_source": "authoritative",
            },
        ],
    )
    _write_parquet(
        frozen / "aliases.parquet",
        [
            {
                "entity_key": "entity-a",
                "alias": "PA",
                "source": "fixture",
                "relationship": "abbreviation",
                "confidence": 0.9,
                "review_status": "approved",
            },
            {
                "entity_key": "entity-a",
                "alias": "PA candidate",
                "source": "fixture",
                "relationship": "related",
                "confidence": 0.5,
                "review_status": "candidate",
            },
        ],
    )
    _write_parquet(
        hierarchy / "community_membership.parquet",
        [
            {
                "entity_id": "entity-a",
                "component_id": "component:1",
                "leaf_id": "community:1:1",
                "degree": 1,
                "core_number": 1,
            },
            {
                "entity_id": "entity-b",
                "component_id": "component:1",
                "leaf_id": "community:1:1",
                "degree": 1,
                "core_number": 1,
            },
            {
                "entity_id": "entity-c",
                "component_id": "component:2",
                "leaf_id": "community:1:2",
                "degree": 0,
                "core_number": 0,
            },
            {
                "entity_id": "entity-d",
                "component_id": "component:1",
                "leaf_id": "community:1:1",
                "degree": 1,
                "core_number": 1,
            },
        ],
    )
    _write_parquet(
        hierarchy / "hierarchy_nodes.parquet",
        [
            {
                "id": "community:1:1",
                "parent_id": "component:1",
                "level": 1,
                "kind": "community",
                "member_count": 3,
            },
            {
                "id": "community:1:2",
                "parent_id": "component:2",
                "level": 1,
                "kind": "community",
                "member_count": 1,
            },
        ],
    )
    frozen_files = {
        name: {"rows": pq.read_table(frozen / name).num_rows, "sha256": _sha256(frozen / name)}
        for name in (
            "chunks.parquet",
            "entities.parquet",
            "relationships.parquet",
            "evidence_refs.parquet",
            "aliases.parquet",
        )
    }
    frozen_manifest = {
        "schema_version": 1,
        "dataset_id": "test-dataset",
        "graph_version": "graph-v1",
        "shard_id": "06",
        "snapshot_id": "snapshot-v1",
        "files": frozen_files,
    }
    frozen_manifest_path = hierarchy / "frozen-manifest.json"
    frozen_manifest_path.write_text(
        json.dumps(frozen_manifest, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    hierarchy_files = {
        name: _sha256(hierarchy / name)
        for name in ("community_membership.parquet", "hierarchy_nodes.parquet")
    }
    hierarchy_manifest = {
        "schema_version": 1,
        "status": "validated_offline",
        "dataset_id": "test-dataset",
        "graph_version": "graph-v1",
        "hierarchy_version": "hierarchy-v1",
        "shard_id": "06",
        "snapshot_id": "snapshot-v1",
        "frozen_manifest_sha256": _sha256(frozen_manifest_path),
        "artifacts": hierarchy_files,
    }
    (hierarchy / "manifest.json").write_text(
        json.dumps(hierarchy_manifest, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    questions = tmp_path / "questions.jsonl"
    questions.write_text(
        json.dumps(
            {
                "query_id": "q-1",
                "query": "toxin resistance",
                "category": "global",
                "split": "test",
                "answerable": True,
                "expected_evidence_refs": ["06:chunk-b", "06:chunk-c", "06:chunk-e"],
                "expected_entity_ids": ["entity-a", "entity-b"],
            },
            ensure_ascii=False,
        )
        + "\n",
        encoding="utf-8",
    )
    config = tmp_path / "run.json"
    config.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "frozen_dir": str(frozen),
                "hierarchy_dir": str(hierarchy),
                "questions": str(questions),
                "groups": ["R1", "R2", "R3"],
                "budgets": {
                    "context_candidates": 100,
                    "text_candidates": 50,
                    "graph_candidates": 50,
                    "context_tokens": 8000,
                    "timeout_ms": 5000,
                },
            },
            ensure_ascii=False,
        )
        + "\n",
        encoding="utf-8",
    )
    return config, frozen, hierarchy


def test_run_rag_evaluation_applies_fixed_source_budgets(tmp_path: Path) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    output = tmp_path / "results"

    run_rag_evaluation(config, output)

    metrics = json.loads((output / "metrics.json").read_text(encoding="utf-8"))
    assert metrics["status"] == "complete"
    assert metrics["groups"]["R1"]["source_budgets"] == {
        "community": 0,
        "graph": 0,
        "text": 50,
    }
    assert metrics["groups"]["R3"]["source_budgets"] == {
        "community": 25,
        "graph": 25,
        "text": 50,
    }
    r1 = metrics["groups"]["R1"]["queries"][0]
    r3 = metrics["groups"]["R3"]["queries"][0]
    assert r1["retrieved_evidence_refs"][:2] == ["06:chunk-c"]
    assert metrics["ranking_method"] == "weighted_rrf"
    assert "community" in metrics["groups"]["R3"]["metrics"]
    assert metrics["groups"]["R3"]["metrics"]["community"]["evidence_recall_at_10"] >= 0.0
    assert "06:chunk-b" in r3["retrieved_evidence_refs"][:10]
    assert "community" in r3["retrieved_sources"][:10]
    assert metrics["comparisons"]["R3_minus_R2"]["evidence_recall_at_10"] > 0


def test_run_rag_evaluation_rejects_changed_frozen_artifact(tmp_path: Path) -> None:
    config, frozen, _ = _evaluation_inputs(tmp_path)
    chunks = pq.read_table(frozen / "chunks.parquet").to_pylist()
    chunks[1]["content"] = "tampered content"
    _write_parquet(frozen / "chunks.parquet", chunks)

    with pytest.raises(RagEvaluationError, match="frozen artifact hash mismatch"):
        run_rag_evaluation(config, tmp_path / "results")


def test_run_rag_evaluation_validates_manifest_row_counts(tmp_path: Path) -> None:
    config, _, hierarchy = _evaluation_inputs(tmp_path)
    frozen_manifest_path = hierarchy / "frozen-manifest.json"
    frozen_manifest = json.loads(frozen_manifest_path.read_text(encoding="utf-8"))
    frozen_manifest["files"]["chunks.parquet"]["rows"] += 1
    frozen_manifest_path.write_text(
        json.dumps(frozen_manifest) + "\n",
        encoding="utf-8",
    )
    hierarchy_manifest_path = hierarchy / "manifest.json"
    hierarchy_manifest = json.loads(
        hierarchy_manifest_path.read_text(encoding="utf-8")
    )
    hierarchy_manifest["frozen_manifest_sha256"] = _sha256(frozen_manifest_path)
    hierarchy_manifest_path.write_text(
        json.dumps(hierarchy_manifest) + "\n",
        encoding="utf-8",
    )

    with pytest.raises(RagEvaluationError, match="row count"):
        run_rag_evaluation(config, tmp_path / "row-count-mismatch")


def test_run_rag_evaluation_rejects_negative_frozen_token_counts(
    tmp_path: Path,
) -> None:
    config, frozen, hierarchy = _evaluation_inputs(tmp_path)
    chunks = pq.read_table(frozen / "chunks.parquet").to_pylist()
    chunks[0]["tokens"] = -1
    _write_parquet(frozen / "chunks.parquet", chunks)
    frozen_manifest_path = hierarchy / "frozen-manifest.json"
    frozen_manifest = json.loads(frozen_manifest_path.read_text(encoding="utf-8"))
    frozen_manifest["files"]["chunks.parquet"]["sha256"] = _sha256(
        frozen / "chunks.parquet"
    )
    frozen_manifest_path.write_text(
        json.dumps(frozen_manifest) + "\n",
        encoding="utf-8",
    )
    hierarchy_manifest_path = hierarchy / "manifest.json"
    hierarchy_manifest = json.loads(
        hierarchy_manifest_path.read_text(encoding="utf-8")
    )
    hierarchy_manifest["frozen_manifest_sha256"] = _sha256(frozen_manifest_path)
    hierarchy_manifest_path.write_text(
        json.dumps(hierarchy_manifest) + "\n",
        encoding="utf-8",
    )

    with pytest.raises(RagEvaluationError, match="token count"):
        run_rag_evaluation(config, tmp_path / "negative-token")


def test_run_rag_evaluation_does_not_overwrite_existing_run(tmp_path: Path) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    output = tmp_path / "results"
    output.mkdir()

    with pytest.raises(RagEvaluationError, match="output already exists"):
        run_rag_evaluation(config, output)


def test_cli_runs_offline_rag_evaluation(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from lightrag_graph_platform.cli import main

    config, _, _ = _evaluation_inputs(tmp_path)
    output = tmp_path / "cli-results"

    assert main(["evaluate-rag", "--config", str(config), "--output", str(output)]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "complete"
    assert payload["metrics_path"] == str(output / "metrics.json")


def test_r0_uses_version_bound_external_results_in_the_same_metric_contract(
    tmp_path: Path,
) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    payload = json.loads(config.read_text(encoding="utf-8"))
    r0_results = tmp_path / "r0-results.jsonl"
    r0_results.write_text(
        json.dumps(
            {
                "query_id": "q-1",
                "evidence_refs": [],
                "entity_ids": [],
                "context_tokens": 0,
                "latency_ms": 12.5,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    payload["groups"] = ["R0", "R1", "R2", "R3"]
    payload["r0_results"] = str(r0_results)
    _bind_r0_questions(payload)
    config.write_text(json.dumps(payload) + "\n", encoding="utf-8")
    output = tmp_path / "r0-results"

    run_rag_evaluation(config, output)

    metrics = json.loads((output / "metrics.json").read_text(encoding="utf-8"))
    assert metrics["groups"]["R0"]["source_budgets"] == {
        "community": 0,
        "external": 1,
        "graph": 0,
        "text": 0,
    }
    assert metrics["groups"]["R0"]["metrics"]["evidence_recall_at_10"] == 0
    assert metrics["comparisons"]["R1_minus_R0"]["evidence_recall_at_10"] > 0


def test_r0_requires_complete_external_results(tmp_path: Path) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["groups"] = ["R0", "R1"]
    payload["r0_results"] = str(tmp_path / "missing-r0.jsonl")
    _bind_r0_questions(payload)
    config.write_text(json.dumps(payload) + "\n", encoding="utf-8")

    with pytest.raises(RagEvaluationError, match="r0_results is unavailable"):
        run_rag_evaluation(config, tmp_path / "r0-results")


def test_r0_results_must_bind_the_same_frozen_question_set(tmp_path: Path) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["groups"] = ["R0"]
    r0_results = tmp_path / "r0-results.jsonl"
    r0_results.write_text(
        json.dumps(
            {
                "query_id": "q-1",
                "evidence_refs": [],
                "entity_ids": [],
                "context_tokens": 0,
                "latency_ms": 1.0,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    payload["r0_results"] = str(r0_results)
    payload["r0_results_question_set_sha256"] = "0" * 64
    config.write_text(json.dumps(payload) + "\n", encoding="utf-8")

    with pytest.raises(RagEvaluationError, match="question set"):
        run_rag_evaluation(config, tmp_path / "wrong-question-set")


def test_r0_evidence_and_entities_must_resolve_in_frozen_tables(
    tmp_path: Path,
) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["groups"] = ["R0"]
    r0_results = tmp_path / "r0-results.jsonl"
    payload["r0_results"] = str(r0_results)
    _bind_r0_questions(payload)
    config.write_text(json.dumps(payload) + "\n", encoding="utf-8")

    for field, value, message in (
        ("evidence_refs", ["06:missing-chunk"], "evidence reference"),
        ("entity_ids", ["missing-entity"], "entity ID"),
    ):
        row = {
            "query_id": "q-1",
            "evidence_refs": [],
            "entity_ids": [],
            "context_tokens": 0,
            "latency_ms": 1.0,
        }
        row[field] = value
        r0_results.write_text(json.dumps(row) + "\n", encoding="utf-8")
        with pytest.raises(RagEvaluationError, match=message):
            run_rag_evaluation(config, tmp_path / f"invalid-{field}")


def test_r0_timeout_is_preserved_in_the_shared_metric_contract(
    tmp_path: Path,
) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["groups"] = ["R0"]
    Path(payload["questions"]).write_text(
        json.dumps(
            {
                "query_id": "q-1",
                "query": "unanswerable timeout",
                "category": "unanswerable",
                "split": "test",
                "answerable": False,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    r0_results = tmp_path / "r0-results.jsonl"
    r0_results.write_text(
        json.dumps(
            {
                "query_id": "q-1",
                "evidence_refs": [],
                "entity_ids": [],
                "context_tokens": 0,
                "latency_ms": 1.0,
                "timed_out": True,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    payload["r0_results"] = str(r0_results)
    _bind_r0_questions(payload)
    config.write_text(json.dumps(payload) + "\n", encoding="utf-8")

    run_rag_evaluation(config, tmp_path / "r0-timeout")

    metrics = json.loads(
        (tmp_path / "r0-timeout" / "metrics.json").read_text(encoding="utf-8")
    )
    row = metrics["groups"]["R0"]["queries"][0]
    assert row["timed_out"] is True
    assert row["correct_abstention"] is False


def test_r1_does_not_call_graph_retrieval(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from lightrag_graph_platform.rag_evaluation import _RetrievalIndex

    def unexpected_graph_call(*args: object, **kwargs: object) -> None:
        raise AssertionError("R1 must remain text-only")

    config, _, _ = _evaluation_inputs(tmp_path)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["groups"] = ["R1"]
    config.write_text(json.dumps(payload) + "\n", encoding="utf-8")
    monkeypatch.setattr(_RetrievalIndex, "_graph_candidates", unexpected_graph_call)

    run_rag_evaluation(config, tmp_path / "r1-results")


def test_approved_alias_requires_exact_normalized_match(tmp_path: Path) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    payload = json.loads(config.read_text(encoding="utf-8"))
    questions = Path(payload["questions"])
    questions.write_text(
        json.dumps(
            {
                "query_id": "q-alias",
                "query": " pa ",
                "category": "exact_alias",
                "split": "test",
                "answerable": True,
                "expected_evidence_refs": ["06:chunk-b"],
                "expected_entity_ids": ["entity-a"],
            }
        )
        + "\n",
        encoding="utf-8",
    )

    run_rag_evaluation(config, tmp_path / "alias-results")

    metrics = json.loads(
        (tmp_path / "alias-results" / "metrics.json").read_text(encoding="utf-8")
    )
    row = metrics["groups"]["R2"]["queries"][0]
    assert "entity-a" in row["retrieved_entity_ids"][:10]


def test_approved_alias_normalization_collapses_internal_whitespace(
    tmp_path: Path,
) -> None:
    config, frozen, hierarchy = _evaluation_inputs(tmp_path)
    aliases = pq.read_table(frozen / "aliases.parquet").to_pylist()
    aliases.append(
        {
            "entity_key": "entity-b",
            "alias": "TG   Mechanism",
            "source": "fixture",
            "relationship": "abbreviation",
            "confidence": 0.9,
            "review_status": "approved",
        }
    )
    _write_parquet(frozen / "aliases.parquet", aliases)
    frozen_manifest_path = hierarchy / "frozen-manifest.json"
    frozen_manifest = json.loads(frozen_manifest_path.read_text(encoding="utf-8"))
    frozen_manifest["files"]["aliases.parquet"] = {
        "rows": len(aliases),
        "sha256": _sha256(frozen / "aliases.parquet"),
    }
    frozen_manifest_path.write_text(
        json.dumps(frozen_manifest) + "\n",
        encoding="utf-8",
    )
    hierarchy_manifest_path = hierarchy / "manifest.json"
    hierarchy_manifest = json.loads(
        hierarchy_manifest_path.read_text(encoding="utf-8")
    )
    hierarchy_manifest["frozen_manifest_sha256"] = _sha256(frozen_manifest_path)
    hierarchy_manifest_path.write_text(
        json.dumps(hierarchy_manifest) + "\n",
        encoding="utf-8",
    )
    payload = json.loads(config.read_text(encoding="utf-8"))
    Path(payload["questions"]).write_text(
        json.dumps(
            {
                "query_id": "q-whitespace-alias",
                "query": "tg   mechanism",
                "category": "exact_alias",
                "split": "test",
                "answerable": True,
                "expected_evidence_refs": ["06:chunk-c"],
                "expected_entity_ids": ["entity-b"],
            }
        )
        + "\n",
        encoding="utf-8",
    )

    run_rag_evaluation(config, tmp_path / "whitespace-alias-results")

    row = json.loads(
        (
            tmp_path
            / "whitespace-alias-results"
            / "metrics.json"
        ).read_text(encoding="utf-8")
    )["groups"]["R2"]["queries"][0]
    assert "entity-b" in row["retrieved_entity_ids"][:10]


def test_candidate_alias_does_not_create_graph_evidence(tmp_path: Path) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    payload = json.loads(config.read_text(encoding="utf-8"))
    Path(payload["questions"]).write_text(
        json.dumps(
            {
                "query_id": "q-candidate-alias",
                "query": "PA candidate",
                "category": "unanswerable",
                "split": "test",
                "answerable": False,
            }
        )
        + "\n",
        encoding="utf-8",
    )

    run_rag_evaluation(config, tmp_path / "candidate-alias-results")

    metrics = json.loads(
        (tmp_path / "candidate-alias-results" / "metrics.json").read_text(
            encoding="utf-8"
        )
    )
    row = metrics["groups"]["R2"]["queries"][0]
    assert row["retrieved_evidence_refs"] == []
    assert row["correct_abstention"] is True


def test_gold_evidence_must_resolve_in_the_frozen_chunk_table(tmp_path: Path) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    payload = json.loads(config.read_text(encoding="utf-8"))
    question = json.loads(Path(payload["questions"]).read_text(encoding="utf-8"))
    question["expected_evidence_refs"] = ["06:missing-chunk"]
    Path(payload["questions"]).write_text(json.dumps(question) + "\n", encoding="utf-8")

    with pytest.raises(RagEvaluationError, match="gold evidence"):
        run_rag_evaluation(config, tmp_path / "invalid-gold")


def test_frozen_question_set_and_input_manifests_are_hashed(
    tmp_path: Path,
) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    payload = json.loads(config.read_text(encoding="utf-8"))
    questions = Path(payload["questions"])

    run_rag_evaluation(config, tmp_path / "hashed-inputs")

    run_config = json.loads(
        (tmp_path / "hashed-inputs" / "run_config.json").read_text(encoding="utf-8")
    )
    source_hashes = run_config["source_hashes"]
    assert source_hashes["questions.jsonl"] == _sha256(questions)
    assert source_hashes["frozen/manifest.json"] == _sha256(
        tmp_path / "hierarchy" / "frozen-manifest.json"
    )
    assert source_hashes["hierarchy/manifest.json"] == _sha256(
        tmp_path / "hierarchy" / "manifest.json"
    )
    assert (
        tmp_path / "hashed-inputs" / "queries.jsonl"
    ).read_bytes() == questions.read_bytes()


def test_frozen_hierarchy_shard_must_match_the_frozen_tables(tmp_path: Path) -> None:
    config, _, hierarchy = _evaluation_inputs(tmp_path)
    manifest_path = hierarchy / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["shard_id"] = "07"
    manifest_path.write_text(json.dumps(manifest) + "\n", encoding="utf-8")

    with pytest.raises(RagEvaluationError, match="shard identities"):
        run_rag_evaluation(config, tmp_path / "mismatched-shard")


def test_rag_evaluation_inputs_reject_duplicate_json_keys(tmp_path: Path) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    encoded = config.read_text(encoding="utf-8").strip()
    config.write_text(
        '{"schema_version":2,' + encoded.removeprefix("{") + "\n",
        encoding="utf-8",
    )
    with pytest.raises(
        RagEvaluationError,
        match="evaluation config is unavailable or invalid",
    ):
        run_rag_evaluation(config, tmp_path / "duplicate-config")

    question_root = tmp_path / "questions"
    question_root.mkdir()
    config, _, _ = _evaluation_inputs(question_root)
    payload = json.loads(config.read_text(encoding="utf-8"))
    Path(payload["questions"]).write_text(
        '{"query_id":"q-1","query_id":"q-1","query":"x","category":"global",'
        '"split":"test","answerable":true}\n',
        encoding="utf-8",
    )
    with pytest.raises(RagEvaluationError, match="invalid JSON in questions"):
        run_rag_evaluation(config, question_root / "duplicate-question")

    r0_root = tmp_path / "r0"
    r0_root.mkdir()
    config, _, _ = _evaluation_inputs(r0_root)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["groups"] = ["R0"]
    r0_results = r0_root / "r0-results.jsonl"
    r0_results.write_text(
        '{"query_id":"q-1","query_id":"q-1","evidence_refs":[],"entity_ids":[],'
        '"context_tokens":0,"latency_ms":1.0}\n',
        encoding="utf-8",
    )
    payload["r0_results"] = str(r0_results)
    _bind_r0_questions(payload)
    config.write_text(json.dumps(payload) + "\n", encoding="utf-8")
    with pytest.raises(RagEvaluationError, match="invalid r0_results row"):
        run_rag_evaluation(config, r0_root / "duplicate-r0")


def test_exact_alias_regression_check_uses_frozen_test_split_only() -> None:
    cases = [
        RagCase(
            query_id="test-exact",
            query="approved alias",
            category="exact_alias",
            split="test",
        ),
        RagCase(
            query_id="dev-exact",
            query="dev alias",
            category="exact_alias",
            split="dev",
        ),
    ]
    rows = [
        {"group": "R2", "query_id": "test-exact", "entity_recall_at_10": 1.0},
        {"group": "R3", "query_id": "test-exact", "entity_recall_at_10": 0.0},
        {"group": "R2", "query_id": "dev-exact", "entity_recall_at_10": 1.0},
        {"group": "R3", "query_id": "dev-exact", "entity_recall_at_10": 0.0},
    ]

    assert _category_regressions(
        rows,
        cases,
        category="exact_alias",
        metric="entity_recall_at_10",
    ) == ["test-exact"]


def test_abstention_regression_check_uses_frozen_test_split_only() -> None:
    cases = [
        RagCase(
            query_id="test-no-answer",
            query="unknown test question",
            category="unanswerable",
            split="test",
            answerable=False,
        ),
        RagCase(
            query_id="dev-no-answer",
            query="unknown dev question",
            category="unanswerable",
            split="dev",
            answerable=False,
        ),
    ]
    rows = [
        {"group": "R2", "query_id": "test-no-answer", "correct_abstention": True},
        {"group": "R3", "query_id": "test-no-answer", "correct_abstention": False},
        {"group": "R2", "query_id": "dev-no-answer", "correct_abstention": True},
        {"group": "R3", "query_id": "dev-no-answer", "correct_abstention": False},
    ]

    assert _abstention_regressions(rows, cases) == ["test-no-answer"]


def test_question_clusters_cannot_cross_dev_and_test_splits(tmp_path: Path) -> None:
    config, _, _ = _evaluation_inputs(tmp_path)
    payload = json.loads(config.read_text(encoding="utf-8"))
    questions = Path(payload["questions"])
    base = {
        "category": "local_relation",
        "answerable": True,
        "expected_evidence_refs": ["06:chunk-b"],
        "expected_entity_ids": ["entity-a"],
        "cluster_id": "paper-a",
    }
    questions.write_text(
        "\n".join(
            json.dumps(
                {
                    "query_id": query_id,
                    "query": f"question {query_id}",
                    **base,
                    "split": split,
                }
            )
            for query_id, split in (("q-dev", "dev"), ("q-test", "test"))
        )
        + "\n",
        encoding="utf-8",
    )

    with pytest.raises(RagEvaluationError, match="cluster crosses"):
        run_rag_evaluation(config, tmp_path / "mixed-split")


def test_gate_requires_sixteen_independent_test_clusters() -> None:
    cases = [
        RagCase(
            query_id=f"global-{index}",
            query=f"global synthesis {index}",
            category="global",
            split="test",
            cluster_id="paper-a",
        )
        for index in range(16)
    ]
    rows = [
        {
            "group": group,
            "query_id": case.query_id,
            "evidence_recall_at_10": 0.0,
        }
        for case in cases
        for group in ("R2", "R3")
    ]

    gate = _gate(cases, rows, {"R2": {}, "R3": {}})

    assert gate["status"] == "insufficient_evidence"
    assert gate["reasons"] == ["fewer than 16 independent eligible test clusters"]


def test_gate_does_not_treat_missing_cluster_ids_as_independent() -> None:
    cases = [
        RagCase(
            query_id=f"global-{index}",
            query=f"global synthesis {index}",
            category="global",
            split="test",
        )
        for index in range(16)
    ]
    rows = [
        {
            "group": group,
            "query_id": case.query_id,
            "evidence_recall_at_10": 0.05 if group == "R3" else 0.0,
        }
        for case in cases
        for group in ("R2", "R3")
    ]

    gate = _gate(cases, rows, {"R2": {}, "R3": {}})

    assert gate["status"] == "insufficient_evidence"
    assert gate["reasons"] == [
        "eligible test questions require an explicit cluster_id"
    ]


def test_gate_requires_exact_alias_and_abstention_test_coverage() -> None:
    cases = [
        RagCase(
            query_id=f"global-{index}",
            query=f"global synthesis {index}",
            category="global",
            split="test",
            cluster_id=f"paper-{index}",
        )
        for index in range(16)
    ]
    rows = [
        {
            "group": group,
            "query_id": case.query_id,
            "evidence_recall_at_10": 0.05 if group == "R3" else 0.0,
        }
        for case in cases
        for group in ("R2", "R3")
    ]

    gate = _gate(cases, rows, {"R2": {}, "R3": {}})

    assert gate["status"] == "insufficient_evidence"
    assert gate["reasons"] == [
        "no frozen exact ID or approved Alias test cases",
        "no frozen unanswerable test cases",
    ]
