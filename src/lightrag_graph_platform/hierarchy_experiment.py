"""Run and verify a versioned offline hierarchy experiment."""

from __future__ import annotations

import hashlib
import itertools
import json
import math
import resource
import sys
import time
from importlib import metadata
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, cast

import igraph
import pyarrow as pa
import pyarrow.parquet as pq

from lightrag_graph_platform import hierarchy_evidence, hierarchy_snapshot, hierarchy_structure
from lightrag_graph_platform.hierarchy_structure import Structure
from lightrag_graph_platform.io import sha256_file, write_json_atomic

SWEEP_RESOLUTIONS = (0.5, 1.0, 2.0)
SWEEP_SEEDS = (19, 23, 41)
DEFAULT_QUOTAS = (8, 8, 8, 6)
ALGORITHM = "igraph-recursive-leiden-v1"
MEMBERSHIP_SCHEMA = pa.schema([
    ("entity_id", pa.string()),
    ("component_id", pa.string()),
    ("leaf_id", pa.string()),
    ("degree", pa.int64()),
    ("core_number", pa.int64()),
])
HIERARCHY_SCHEMA = pa.schema([
    ("id", pa.string()),
    ("parent_id", pa.string()),
    ("level", pa.int32()),
    ("kind", pa.string()),
    ("member_count", pa.int64()),
])
EDGES_SCHEMA = pa.schema([
    ("level", pa.int32()),
    ("source_id", pa.string()),
    ("target_id", pa.string()),
    ("edge_count", pa.int64()),
])


def build_experiment(
    frozen: Path,
    output: Path,
    *,
    resolution: float = 1.0,
    seed: int = 23,
    max_depth: int = 3,
    min_split_size: int = 30,
    quotas: tuple[int, int, int, int] = DEFAULT_QUOTAS,
    sweep: bool = False,
) -> dict[str, Any]:
    started = time.perf_counter()
    if not math.isfinite(resolution) or resolution <= 0:
        raise ValueError("resolution must be finite and positive")
    if not 1 <= max_depth <= 16 or min_split_size < 2:
        raise ValueError("depth must be 1–16 and minimum split size must be at least 2")
    if len(quotas) != 4 or min(quotas) < 0 or not 1 <= sum(quotas) <= 50:
        raise ValueError("expected four nonnegative quotas with a total between 1 and 50")

    output.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".hierarchy-input-", dir=output) as temporary:
        private_input = Path(temporary)
        hierarchy_snapshot.copy_frozen_snapshot(frozen, private_input)
        return _build(
            private_input, output, resolution=resolution, seed=seed, max_depth=max_depth,
            min_split_size=min_split_size, quotas=quotas, sweep=sweep, started=started,
        )


def _build(
    frozen: Path,
    output: Path,
    *,
    resolution: float,
    seed: int,
    max_depth: int,
    min_split_size: int,
    quotas: tuple[int, int, int, int],
    sweep: bool,
    started: float,
) -> dict[str, Any]:
    source = hierarchy_snapshot.load_frozen_snapshot(frozen)
    source_digest = sha256_file(frozen / "manifest.json")
    settings = {
        "algorithm": ALGORITHM,
        "concurrency": 1,
        "max_depth": max_depth,
        "min_split_size": min_split_size,
        "projection": "undirected canonical edges, occurrence-independent unit weights",
        "resolution": resolution,
        "sample_quotas": list(quotas),
        "seed": seed,
        "sweep": sweep,
        "igraph_version": metadata.version("igraph"),
        "pyarrow_version": metadata.version("pyarrow"),
        "duckdb_version": metadata.version("duckdb"),
    }
    code = {
        Path(file).name: sha256_file(Path(file))
        for file in (
            __file__,
            hierarchy_snapshot.__file__,
            hierarchy_structure.__file__,
            hierarchy_evidence.__file__,
        )
    }
    version = f"h-{_digest([source_digest, settings, code])[:24]}"
    destination = output / version
    if destination.exists():
        raise ValueError(f"immutable hierarchy version already exists: {version}")

    node_ids = cast(
        list[str],
        pq.read_table(frozen / "entities.parquet", columns=["entity_id"])["entity_id"].to_pylist(),
    )
    relationships = pq.read_table(
        frozen / "relationships.parquet", columns=["source_id", "target_id"]
    )
    edges = list(zip(
        cast(list[str], relationships["source_id"].to_pylist()),
        cast(list[str], relationships["target_id"].to_pylist()),
        strict=True,
    ))
    del relationships
    if (len(node_ids), len(edges)) != (source["counts"]["nodes"], source["counts"]["edges"]):
        raise ValueError("frozen projection counts do not match the frozen manifest")

    def build(candidate_resolution: float, candidate_seed: int) -> Structure:
        return hierarchy_structure.build_structure(
            node_ids,
            edges,
            resolution=candidate_resolution,
            seed=candidate_seed,
            max_depth=max_depth,
            min_split_size=min_split_size,
        )

    structure = build(resolution, seed)
    visited = _check_coverage(structure, node_ids, source["counts"])
    sample_args = {
        "dataset_id": str(source["dataset_id"]),
        "shard_id": str(source["shard_id"]),
        "snapshot_id": str(source["snapshot_id"]),
    }
    samples, evidence = hierarchy_evidence.build_evidence(
        frozen, structure, seed=seed, quotas=quotas, **sample_args
    )
    if any(evidence["shortfalls"].values()) or evidence["stratified_without_usable_evidence"]:
        raise ValueError(
            f"evidence sample could not fill usable quotas: {evidence['shortfalls']}; "
            f"without usable evidence={evidence['stratified_without_usable_evidence']}"
        )
    replay = build(resolution, seed)
    if (
        structure.membership != replay.membership
        or structure.nodes != replay.nodes
        or structure.edges != replay.edges
    ):
        raise RuntimeError("replaying the same seed changed the normalized hierarchy")
    replay_samples, _ = hierarchy_evidence.build_evidence(
        frozen, replay, seed=seed, quotas=quotas, **sample_args
    )
    if samples != replay_samples:
        raise RuntimeError("replaying the same seed changed the evidence samples")
    del replay, replay_samples

    comparisons = []
    runs = []
    if sweep:
        main_component = max(
            (item for item in structure.nodes if item["kind"] == "component"),
            key=lambda item: item["member_count"],
        )
        selected = [
            index for index, row in enumerate(structure.membership)
            if row["component_id"] == main_component["id"]
        ]
        for gamma in SWEEP_RESOLUTIONS:
            partitions: dict[int, list[int]] = {}
            for run_seed in SWEEP_SEEDS:
                candidate = (
                    structure if (gamma, run_seed) == (resolution, seed) else build(gamma, run_seed)
                )
                labels = candidate.partition_membership()
                partitions[run_seed] = [labels[index] for index in selected]
                counts: dict[int, int] = {}
                for item in candidate.nodes:
                    level = item["level"]
                    counts[level] = counts.get(level, 0) + 1
                runs.append({
                    "resolution": gamma,
                    "seed": run_seed,
                    "nodes_per_level": counts,
                    "metrics": candidate.metrics,
                })
                del candidate
            for left, right in itertools.combinations(SWEEP_SEEDS, 2):
                ari = _compare_partitions(partitions[left], partitions[right], "adjusted_rand")
                nmi = _compare_partitions(partitions[left], partitions[right], "nmi")
                comparisons.append({
                    "resolution": gamma,
                    "seeds": [left, right],
                    "members_compared": len(selected),
                    "partition": "leaf assignment in largest connected component",
                    "adjusted_rand": ari,
                    "nmi": nmi,
                    "undefined_metrics": [
                        key for key, value in (("adjusted_rand", ari), ("nmi", nmi))
                        if value is None
                    ],
                })

    with TemporaryDirectory(prefix=".hierarchy-build-", dir=output) as temporary:
        staging = Path(temporary) / version
        staging.mkdir(mode=0o700)
        for name, rows, schema in (
            ("community_membership.parquet", structure.membership, MEMBERSHIP_SCHEMA),
            ("hierarchy_nodes.parquet", structure.nodes, HIERARCHY_SCHEMA),
            ("community_edges.parquet", structure.edges, EDGES_SCHEMA),
        ):
            table = pa.Table.from_pylist(rows, schema=schema)
            pq.write_table(table, staging / name, compression="zstd")
        with (staging / "evidence_samples.jsonl").open("w", encoding="utf-8") as stream:
            for sample in samples:
                stream.write(json.dumps(sample, ensure_ascii=False, sort_keys=True) + "\n")
        max_level = max(item["level"] for item in structure.nodes)
        validation = {
            "status": "passed",
            "hierarchy_version": version,
            "graph_version": source["graph_version"],
            "coverage": visited,
            "structure": structure.metrics,
            "max_community_level": max_level,
            "has_multiple_community_levels": max_level >= 2,
            "evidence": evidence,
            "same_seed_replay_matches": True,
            "sweep_runs": runs,
            "seed_comparisons": comparisons,
        }
        json.dumps(validation, allow_nan=False)
        write_json_atomic(staging / "validation.json", validation)
        manifest = {
            "schema_version": 1,
            "status": "validated_offline",
            "hierarchy_version": version,
            "graph_version": source["graph_version"],
            **sample_args,
            "frozen_manifest_sha256": source_digest,
            "source_manifest_sha256": source["source_manifest_sha256"],
            "source_file_hashes": source["source_files"],
            "canonical_source_counts": source["counts"],
            "code_sha256": code,
            "settings": settings,
            "artifacts": {
                item.name: sha256_file(item) for item in sorted(staging.iterdir())
            },
        }
        runtime = {
            "elapsed_seconds": round(time.perf_counter() - started, 3),
            "process_peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            * (1 if sys.platform == "darwin" else 1024),
        }
        write_json_atomic(staging / "runtime.json", runtime)
        write_json_atomic(staging / "manifest.json", manifest)
        if destination.exists():
            raise ValueError(f"immutable hierarchy version already exists: {version}")
        staging.rename(destination)
    return {
        "manifest": manifest,
        "validation": validation,
        "runtime": runtime,
        "directory": str(destination),
    }


def _compare_partitions(left: list[int], right: list[int], method: str) -> float | None:
    if len(left) < 2:
        return None
    score = float(igraph.compare_communities(left, right, method=method))
    return score if math.isfinite(score) else None


def _check_coverage(
    structure: Structure, node_ids: list[str], counts: dict[str, int]
) -> dict[str, int]:
    observed = [row["entity_id"] for row in structure.membership]
    islands = sum(row["degree"] == 0 for row in structure.membership)
    leaves = sum(row["degree"] == 1 for row in structure.membership)
    if observed != node_ids:
        raise ValueError("hierarchy membership differs from the canonical entity order or coverage")
    if (islands, leaves) != (counts["isolated_nodes"], counts["degree_one_nodes"]):
        raise ValueError("isolated or degree-one counts differ from the frozen manifest")
    return {"entities": len(observed), "isolated_entities": islands, "degree_one_entities": leaves}


def _digest(data: Any) -> str:
    return hashlib.sha256(
        json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
