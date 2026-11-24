"""Command-line entry points for snapshot, build, sync, analysis and serving."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import sys
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import uvicorn

from lightrag_graph_platform.analytics import (
    iter_node_analysis,
    load_communities,
    run_analysis,
)
from lightrag_graph_platform.api import create_app
from lightrag_graph_platform.build import build_snapshot
from lightrag_graph_platform.community_reports import (
    CommunityReportReader,
)
from lightrag_graph_platform.config import Settings
from lightrag_graph_platform.evaluation import evaluate, generate_evaluation_queries
from lightrag_graph_platform.graph_store import GraphStore
from lightrag_graph_platform.io import loads_json_strict, read_json, write_json_atomic
from lightrag_graph_platform.ledger import Ledger
from lightrag_graph_platform.models import AliasRecord, GraphCounts, SnapshotManifest
from lightrag_graph_platform.rag_evaluation import run_rag_evaluation
from lightrag_graph_platform.release_gate import evaluate_release_manifest
from lightrag_graph_platform.scale_validation import validate_scale_reports
from lightrag_graph_platform.snapshot import (
    create_snapshot,
    manifest_lake_root,
    validate_snapshot,
)
from lightrag_graph_platform.sync import (
    _stable_job_id,
    apply_pending,
    batch_diagnostics,
)
from lightrag_graph_platform.vectors import inspect_vector_store
from lightrag_graph_platform.verification import verify_graph

DEFAULT_SHARDS = ("00", "01", "02", "03", "04", "05", "06", "07")


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    try:
        return int(args.handler(args))
    except (FileNotFoundError, KeyError, RuntimeError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="kgctl")
    subcommands = parser.add_subparsers(required=True)

    snapshot = subcommands.add_parser("snapshot", help="copy immutable shard snapshots")
    snapshot.add_argument("--source-root", type=Path, required=True)
    snapshot.add_argument("--lake", type=Path, required=True)
    snapshot.add_argument("--dataset", required=True)
    snapshot.add_argument("--shards", default=",".join(DEFAULT_SHARDS))
    snapshot.add_argument("--snapshot-id")
    snapshot.add_argument("--upstream-version")
    snapshot.add_argument("--upstream-config", type=Path)
    snapshot.add_argument(
        "--vector-store",
        action="append",
        default=[],
        metavar="NAME=PATH",
        help="fingerprint an existing LightRAG vector store in the manifest",
    )
    snapshot.add_argument("--vector-model")
    snapshot.add_argument("--vector-model-version")
    snapshot.set_defaults(handler=_snapshot)

    build = subcommands.add_parser("build", help="build Parquet, ledger and Neo4j CSV")
    build.add_argument("manifest", type=Path)
    build.add_argument("--output", type=Path, required=True)
    build.add_argument("--ledger", type=Path, required=True)
    build.add_argument("--graph-version")
    build.add_argument(
        "--min-degree",
        type=int,
        choices=(0, 1),
        default=None,
        help="filter isolated nodes (1) or keep all entities (0) in the Neo4j projection",
    )
    build.set_defaults(handler=_build)

    verify = subcommands.add_parser("verify", help="verify ledger counts or exact Neo4j contents")
    verify.add_argument("--manifest", type=Path)
    verify.add_argument("--ledger", type=Path)
    verify.add_argument("--dataset")
    verify.add_argument("--expect-nodes", type=int)
    verify.add_argument("--expect-edges", type=int)
    verify.add_argument("--neo4j", action="store_true")
    verify.add_argument("--build-report", type=Path)
    verify.set_defaults(handler=_verify)

    serve = subcommands.add_parser("serve", help="serve API and built frontend")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=9680)
    serve.add_argument("--reload", action="store_true")
    serve.set_defaults(handler=_serve)

    schema = subcommands.add_parser("schema", help="create Neo4j constraints and indexes")
    schema.set_defaults(handler=_schema)

    state = subcommands.add_parser("state", help="verify and publish the graph")
    state.add_argument("--ledger", type=Path)
    state.add_argument("--dataset")
    state.add_argument("--mark-prepared-verified", action="store_true")
    state.add_argument("--build-report", type=Path)
    state.set_defaults(handler=_state)

    sync = subcommands.add_parser("sync", help="replay prepared snapshot differences")
    sync.add_argument("--ledger", type=Path)
    sync.add_argument("--dataset")
    sync.add_argument("--batch-size", type=int, default=10_000)
    sync.set_defaults(handler=_sync)

    batches = subcommands.add_parser("batches", help="list change batch diagnostics")
    batches.add_argument("--ledger", type=Path)
    batches.add_argument("--dataset")
    batches.set_defaults(handler=_batches)

    analyze = subcommands.add_parser("analyze", help="compute WCC, K-core and Leiden")
    analyze.add_argument("--ledger", type=Path)
    analyze.add_argument("--dataset")
    analyze.add_argument("--output", type=Path)
    analyze.add_argument("--analysis-version")
    analyze.add_argument("--skip-leiden", action="store_true")
    analyze.add_argument("--resolution", type=float, default=1.0)
    analyze.add_argument("--leiden-iterations", type=int, default=2)
    analyze.add_argument("--apply-neo4j", action="store_true")
    analyze.set_defaults(handler=_analyze)

    hierarchy = subcommands.add_parser("hierarchy", help="run an offline hierarchy experiment")
    hierarchy_commands = hierarchy.add_subparsers(required=True)
    freeze = hierarchy_commands.add_parser("freeze", help="freeze verified single-shard inputs")
    freeze.add_argument("--ledger", type=Path, required=True)
    freeze.add_argument("--snapshot-manifest", type=Path, required=True)
    freeze.add_argument("--graph-version", required=True)
    freeze.add_argument("--shard", default="06")
    freeze.add_argument("--output", type=Path, required=True)
    freeze.add_argument("--expected-nodes", type=int)
    freeze.add_argument("--expected-edges", type=int)
    freeze.set_defaults(handler=_hierarchy_freeze)
    hierarchy_build = hierarchy_commands.add_parser("build", help="build and validate a hierarchy")
    hierarchy_build.add_argument("--frozen", type=Path, required=True)
    hierarchy_build.add_argument("--output", type=Path, required=True)
    hierarchy_build.add_argument("--resolution", type=float, default=1.0)
    hierarchy_build.add_argument("--seed", type=int, default=23)
    hierarchy_build.add_argument("--max-depth", type=int, default=3)
    hierarchy_build.add_argument("--min-split-size", type=int, default=30)
    hierarchy_build.add_argument("--sample-quotas", default="8,8,8,6")
    hierarchy_build.add_argument("--sweep", action="store_true")
    hierarchy_build.set_defaults(handler=_hierarchy_build)
    hierarchy_published = hierarchy_commands.add_parser(
        "build-published", help="build a browser bundle from the published graph"
    )
    hierarchy_published.add_argument("--ledger", type=Path)
    hierarchy_published.add_argument("--dataset")
    hierarchy_published.add_argument("--graph-version", required=True)
    hierarchy_published.add_argument("--output", type=Path, required=True)
    hierarchy_published.add_argument("--max-depth", type=int, default=8)
    hierarchy_published.add_argument("--min-children", type=int, default=10)
    hierarchy_published.add_argument("--max-children", type=int, default=25)
    hierarchy_published.add_argument("--max-leaf-size", type=int, default=50)
    hierarchy_published.add_argument("--legacy-wcc", action="store_true")
    hierarchy_published.set_defaults(handler=_hierarchy_build_published)

    alias = subcommands.add_parser("alias", help="record and sync an alias candidate")
    alias.add_argument("--ledger", type=Path)
    alias.add_argument("--dataset")
    alias.add_argument("--entity-key", required=True)
    alias.add_argument("--alias", required=True)
    alias.add_argument("--source", required=True)
    alias.add_argument(
        "--relationship",
        choices=("exact", "abbreviation", "broader", "narrower", "related"),
        default="related",
    )
    alias.add_argument("--confidence", type=float, default=0.5)
    alias.add_argument(
        "--review-status",
        choices=("candidate", "approved", "rejected"),
        default="candidate",
    )
    alias.set_defaults(handler=_alias)

    evaluation = subcommands.add_parser(
        "generate-eval",
        help="generate a deterministic 200-query labeled benchmark",
    )
    evaluation.add_argument("--ledger", type=Path)
    evaluation.add_argument("--dataset")
    evaluation.add_argument("--output", type=Path, required=True)
    evaluation.add_argument("--count", type=int, default=200)
    evaluation.add_argument("--seed", type=int, default=42)
    evaluation.set_defaults(handler=_generate_eval)

    evaluate_parser = subcommands.add_parser("evaluate", help="call search API and score")
    evaluate_parser.add_argument("--api-url", default="http://127.0.0.1:9680")
    evaluate_parser.add_argument("--questions", type=Path, required=True)
    evaluate_parser.set_defaults(handler=_evaluate)

    rag_evaluation = subcommands.add_parser(
        "evaluate-rag",
        help="run deterministic offline R1-R3 retrieval evaluation",
    )
    rag_evaluation.add_argument("--config", type=Path, required=True)
    rag_evaluation.add_argument("--output", type=Path, required=True)
    rag_evaluation.set_defaults(handler=_evaluate_rag)

    community_reports = subcommands.add_parser(
        "community-reports",
        help="validate a version-bound, evidence-grounded report bundle",
    )
    community_commands = community_reports.add_subparsers(required=True)
    community_validate = community_commands.add_parser(
        "validate",
        help="validate report versions, hierarchy targets and exact evidence spans",
    )
    community_validate.add_argument("--reports", type=Path, required=True)
    community_validate.add_argument("--frozen", type=Path, required=True)
    community_validate.add_argument("--hierarchy", type=Path, required=True)
    community_validate.add_argument("--frozen-manifest", type=Path)
    community_validate.add_argument("--output", type=Path)
    community_validate.set_defaults(handler=_community_reports_validate)

    scale = subcommands.add_parser(
        "scale",
        help="validate full-scale, replay and rollback evidence",
    )
    scale_commands = scale.add_subparsers(required=True)
    scale_validate = scale_commands.add_parser(
        "validate",
        help="validate 00-07, synthetic shard-08 and rollback reports",
    )
    scale_validate.add_argument("--full-report", type=Path, required=True)
    scale_validate.add_argument("--replay-report", type=Path, required=True)
    scale_validate.add_argument("--rollback-report", type=Path, required=True)
    scale_validate.add_argument("--expected-entities", type=int)
    scale_validate.add_argument("--expected-edges", type=int)
    scale_validate.add_argument("--output", type=Path)
    scale_validate.set_defaults(handler=_scale_validate)

    release_gate = subcommands.add_parser(
        "release-gate",
        help="validate release bindings and required verification evidence",
    )
    release_gate.add_argument("--manifest", type=Path, required=True)
    release_gate.add_argument("--as-of", type=datetime.fromisoformat)
    release_gate.add_argument(
        "--max-evidence-age-hours",
        type=int,
        default=24,
        help="reject verification evidence older than this many hours",
    )
    release_gate.add_argument(
        "--scale-validation",
        type=Path,
        help="legacy evidence file, rejected by the formal release gate",
    )
    release_gate.add_argument(
        "--full-report",
        type=Path,
        help="revalidate the live 00-07 report inside the release gate",
    )
    release_gate.add_argument(
        "--replay-report",
        type=Path,
        help="revalidate the synthetic shard-08 report inside the release gate",
    )
    release_gate.add_argument(
        "--rollback-report",
        type=Path,
        help="revalidate the rollback report inside the release gate",
    )
    release_gate.add_argument("--expected-entities", type=int)
    release_gate.add_argument("--expected-edges", type=int)
    release_gate.add_argument("--output", type=Path)
    release_gate.set_defaults(handler=_release_gate)

    vectors = subcommands.add_parser(
        "inspect-vectors",
        help="inspect a LightRAG NanoVectorDB entity vector store",
    )
    vectors.add_argument("path", type=Path)
    vectors.add_argument("--scan-count", action="store_true")
    vectors.add_argument("--expected-dimension", type=int)
    vectors.set_defaults(handler=_inspect_vectors)

    capacity = subcommands.add_parser(
        "shard-capacity",
        help="audit per-shard sizes and advise when to seal/create a new shard",
    )
    capacity.add_argument("--source-root", type=Path)
    capacity.add_argument("--ledger", type=Path)
    capacity.add_argument("--dataset")
    capacity.add_argument("--soft-entities", type=int, default=250_000)
    capacity.add_argument("--hard-entities", type=int, default=350_000)
    capacity.add_argument("--soft-graphml-mb", type=float, default=500.0)
    capacity.add_argument("--hard-graphml-mb", type=float, default=800.0)
    capacity.add_argument("--soft-docs", type=int, default=8_000)
    capacity.add_argument("--hard-docs", type=int, default=12_000)
    capacity.set_defaults(handler=_shard_capacity)

    prune = subcommands.add_parser(
        "prune-noise",
        help="prune non-domain document-artifact and pipeline-leakage entities from a ledger copy",
    )
    prune.add_argument("--ledger", type=Path, required=True)
    prune.add_argument("--dataset", required=True)
    prune.add_argument("--dry-run", action="store_true")
    prune.set_defaults(handler=_prune_noise)
    return parser


def _settings(args: argparse.Namespace, *, use_ledger: bool = True) -> Settings:
    settings = Settings()
    ledger = getattr(args, "ledger", None)
    dataset = getattr(args, "dataset", None)
    if use_ledger and ledger is not None:
        settings = settings.model_copy(update={"ledger_path": ledger})
    if dataset is not None:
        settings = settings.model_copy(update={"dataset_id": dataset})
    return settings


def _snapshot(args: argparse.Namespace) -> int:
    manifest = create_snapshot(
        args.source_root,
        args.lake,
        args.dataset,
        _shards(args.shards),
        snapshot_id=args.snapshot_id,
        upstream_version=args.upstream_version,
        upstream_config_path=args.upstream_config,
        vector_store_paths=_vector_stores(args.vector_store),
        vector_model=args.vector_model,
        vector_model_version=args.vector_model_version,
    )
    path = args.lake / "manifests" / args.dataset / f"{manifest.snapshot_id}.json"
    print(
        json.dumps(
            {
                "manifest": str(path),
                "snapshot_id": manifest.snapshot_id,
                "shards": [shard.shard_id for shard in manifest.shards],
            },
            ensure_ascii=False,
        )
    )
    return 0


def _build(args: argparse.Namespace) -> int:
    manifest = SnapshotManifest.model_validate(read_json(args.manifest))
    report = build_snapshot(
        manifest,
        args.output,
        args.ledger,
        graph_version=args.graph_version,
        manifest_path=args.manifest,
        min_degree=args.min_degree,
    )
    print(report.model_dump_json(indent=2))
    return 0


def _verify(args: argparse.Namespace) -> int:
    if args.manifest:
        if args.neo4j:
            raise ValueError("use --manifest and --neo4j in separate verification commands")
        manifest = SnapshotManifest.model_validate(read_json(args.manifest))
        validate_snapshot(manifest, lake_root=manifest_lake_root(args.manifest))
        print("snapshot verified")
        return 0
    settings = _settings(args)
    if not settings.ledger_path.is_file():
        raise FileNotFoundError(settings.ledger_path)
    report = None
    with Ledger(settings.ledger_path, read_only=True) as ledger:
        staged = ledger.staged_version(settings.dataset_id)
        published = ledger.published_version(settings.dataset_id)
        version = staged or published
        if args.neo4j:
            if version == "unpublished":
                raise RuntimeError("no staged or published graph version exists")
            store = GraphStore(settings)

            async def run() -> tuple[GraphCounts, dict[str, Any]]:
                try:
                    return await verify_graph(
                        ledger, settings.dataset_id, version, store,
                        workspace=settings.ledger_path.parent / "verification",
                        import_version=published == "unpublished",
                        build_path=args.build_report,
                        expected_nodes=args.expect_nodes,
                        expected_edges=args.expect_edges,
                    )
                finally:
                    await store.close()

            counts, report = asyncio.run(run())
        else:
            counts = ledger.current_counts(settings.dataset_id)
    result: dict[str, object] = {
        "nodes": counts.nodes,
        "edges": counts.edges,
        "isolated_nodes": counts.isolated_nodes,
        "degree_one_nodes": counts.degree_one_nodes,
        "duplicate_edges_removed": counts.duplicate_edges_removed,
        "evidence_refs": counts.evidence_refs,
        "unresolved_refs": counts.unresolved_refs,
        "graph_version": version,
    }
    if args.expect_nodes is not None:
        result["nodes_match"] = counts.nodes == args.expect_nodes
    if args.expect_edges is not None:
        result["edges_match"] = counts.edges == args.expect_edges
    if report is not None:
        result["neo4j"] = report
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if _verification_passed(result) else 1


def _serve(args: argparse.Namespace) -> int:
    if args.reload:
        print(
            "--reload is unsupported because settings are constructed at startup",
            file=sys.stderr,
        )
        return 2
    uvicorn.run(
        create_app(Settings()),
        host=args.host,
        port=args.port,
        log_level="info",
    )
    return 0


def _schema(_: argparse.Namespace) -> int:
    settings = Settings()
    warnings = asyncio.run(_initialize_schema(settings))
    print(json.dumps({"warnings": warnings}, ensure_ascii=False, indent=2))
    return 0


def _state(args: argparse.Namespace) -> int:
    settings = _settings(args)
    result = asyncio.run(
        _publish_state(settings, args.mark_prepared_verified, build_path=args.build_report)
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def _sync(args: argparse.Namespace) -> int:
    settings = _settings(args)

    async def run() -> int:
        store = GraphStore(settings)
        try:
            await store.initialize()
            result = await apply_pending(
                settings.ledger_path,
                settings.dataset_id,
                store,
                batch_size=args.batch_size,
                require_published=True,
            )
            print(
                json.dumps(
                    {
                        "batches": list(result.batches),
                        "nodes": result.nodes,
                        "edges": result.edges,
                        "graph_version": result.graph_version,
                        "verified": result.verified,
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0 if result.verified else 1
        finally:
            await store.close()

    return asyncio.run(run())


def _batches(args: argparse.Namespace) -> int:
    settings = _settings(args)
    print(
        json.dumps(
            batch_diagnostics(settings.ledger_path, settings.dataset_id),
            ensure_ascii=False,
            indent=2,
            default=str,
        )
    )
    return 0


def _analyze(args: argparse.Namespace) -> int:
    settings = _settings(args)
    output = args.output or settings.analytics_root
    report = run_analysis(
        settings.ledger_path,
        output,
        settings.dataset_id,
        analysis_version=args.analysis_version,
        leiden=not args.skip_leiden,
        resolution=args.resolution,
        leiden_iterations=args.leiden_iterations,
    )
    if args.apply_neo4j:
        asyncio.run(_apply_analysis(settings, report.analysis_version, output))
    print(report.model_dump_json(indent=2))
    return 0


def _hierarchy_build_published(args: argparse.Namespace) -> int:
    from lightrag_graph_platform.hierarchy_published import build_published_hierarchy

    settings = _settings(args)
    manifest = build_published_hierarchy(
        settings.ledger_path,
        settings.dataset_id,
        args.graph_version,
        args.output,
        bounded_fanout=not args.legacy_wcc,
        max_depth=args.max_depth,
        min_children=args.min_children,
        max_children=args.max_children,
        max_leaf_size=args.max_leaf_size,
    )
    print(json.dumps(manifest, ensure_ascii=False, indent=2))
    return 0


def _hierarchy_freeze(args: argparse.Namespace) -> int:
    from lightrag_graph_platform.hierarchy_snapshot import freeze_snapshot

    report = freeze_snapshot(
        args.ledger,
        args.snapshot_manifest,
        args.output,
        args.graph_version,
        args.shard,
        expected_nodes=args.expected_nodes,
        expected_edges=args.expected_edges,
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


def _hierarchy_build(args: argparse.Namespace) -> int:
    from lightrag_graph_platform.hierarchy_experiment import build_experiment

    quotas = [int(value) for value in args.sample_quotas.split(",")]
    if len(quotas) != 4:
        raise ValueError("sample quotas must specify hub, moderate, leaf-rich and component")
    hub, moderate, leaf_rich, component = quotas
    result = build_experiment(
        args.frozen,
        args.output,
        resolution=args.resolution,
        seed=args.seed,
        max_depth=args.max_depth,
        min_split_size=args.min_split_size,
        quotas=(hub, moderate, leaf_rich, component),
        sweep=args.sweep,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def _alias(args: argparse.Namespace) -> int:
    settings = _settings(args)
    record = AliasRecord(
        dataset_id=settings.dataset_id,
        entity_key=args.entity_key,
        alias=args.alias,
        source=args.source,
        relationship=args.relationship,
        confidence=args.confidence,
        review_status=args.review_status,
    )
    prepared = (
        record.model_copy(update={"review_status": "candidate"})
        if record.review_status == "approved"
        else record
    )
    ledger = Ledger(settings.ledger_path)
    try:
        ledger.upsert_alias(prepared)
    finally:
        ledger.close()
    synced: bool
    try:
        synced = asyncio.run(_sync_alias(settings, prepared))
        if synced and record.review_status == "approved":
            synced = asyncio.run(_sync_alias(settings, record))
            if synced:
                ledger = Ledger(settings.ledger_path)
                try:
                    ledger.upsert_alias(record)
                finally:
                    ledger.close()
    except Exception:
        synced = False
    if not synced and record.review_status == "approved":
        ledger = Ledger(settings.ledger_path)
        try:
            ledger.upsert_alias(prepared)
        finally:
            ledger.close()
        try:
            asyncio.run(_sync_alias(settings, prepared))
        except Exception:
            pass
    print(
        json.dumps(
            {
                "alias": (record if synced else prepared).model_dump(),
                "neo4j_synced": synced,
            },
            ensure_ascii=False,
        )
    )
    return 0 if synced else 1


def _generate_eval(args: argparse.Namespace) -> int:
    settings = _settings(args)
    rows = generate_evaluation_queries(
        settings.ledger_path,
        settings.dataset_id,
        args.output,
        count=args.count,
        seed=args.seed,
    )
    print(
        json.dumps(
            {
                "output": str(args.output),
                "queries": len(rows),
                "case_types": sorted({row.case_type for row in rows}),
            },
            ensure_ascii=False,
        )
    )
    return 0


def _evaluate(args: argparse.Namespace) -> int:
    report = asyncio.run(evaluate(args.api_url, args.questions))
    print(json.dumps(report.__dict__, ensure_ascii=False, indent=2))
    return 0


def _evaluate_rag(args: argparse.Namespace) -> int:
    metrics = run_rag_evaluation(args.config, args.output)
    print(
        json.dumps(
            {
                "status": metrics["status"],
                "gate": metrics["gate"],
                "metrics_path": str(args.output / "metrics.json"),
            },
            ensure_ascii=False,
        )
    )
    return 0


def _community_reports_validate(args: argparse.Namespace) -> int:
    bundle = CommunityReportReader(
        args.reports,
        args.frozen,
        args.hierarchy,
        frozen_manifest_path=args.frozen_manifest,
    ).load()
    payload = {
        "status": "validated",
        "summary_version": bundle.summary_version,
        "graph_version": bundle.graph_version,
        "hierarchy_version": bundle.hierarchy_version,
        "frozen_manifest_sha256": bundle.frozen_manifest_sha256,
        "hierarchy_manifest_sha256": bundle.hierarchy_manifest_sha256,
        "targets": len(bundle.available_target_ids),
        "reports": len(bundle.reports),
        "grounded": sum(not report.abstain for report in bundle.reports),
        "abstained": len(bundle.abstained_reports),
    }
    if args.output is not None:
        write_json_atomic(args.output, payload)
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


def _scale_validate(args: argparse.Namespace) -> int:
    result = validate_scale_reports(
        args.full_report,
        args.replay_report,
        args.rollback_report,
        expected_entities=args.expected_entities,
        expected_edges=args.expected_edges,
    )
    payload = result.model_dump(mode="json")
    if args.output is not None:
        write_json_atomic(args.output, payload)
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0 if result.status == "PASSED" else 1


def _release_gate(args: argparse.Namespace) -> int:
    manifest = args.manifest.read_bytes()
    report_paths = (
        args.full_report,
        args.replay_report,
        args.rollback_report,
    )
    reports_supplied = tuple(path is not None for path in report_paths)
    if any(reports_supplied) != all(reports_supplied):
        raise ValueError(
            "--full-report, --replay-report and --rollback-report "
            "must be provided together"
        )
    if args.scale_validation is not None and all(reports_supplied):
        raise ValueError(
            "provide either --scale-validation or all three raw scale reports"
        )
    if args.scale_validation is None and not all(reports_supplied):
        if args.expected_entities is not None or args.expected_edges is not None:
            raise ValueError(
                "--expected-entities and --expected-edges require raw scale reports"
            )

    scale_validation: bytes | None = None
    scale_validation_source: str | None = None
    require_raw_scale_evidence = True
    if all(reports_supplied):
        full_report, replay_report, rollback_report = report_paths
        assert full_report is not None
        assert replay_report is not None
        assert rollback_report is not None
        scale_result = validate_scale_reports(
            full_report,
            replay_report,
            rollback_report,
            expected_entities=args.expected_entities,
            expected_edges=args.expected_edges,
        )
        scale_validation = json.dumps(
            scale_result.model_dump(mode="json"),
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        scale_validation_source = "raw_reports"
        require_raw_scale_evidence = False

    result = evaluate_release_manifest(
        manifest,
        as_of=args.as_of,
        max_evidence_age=timedelta(hours=args.max_evidence_age_hours),
        scale_validation=scale_validation,
        require_raw_scale_evidence=require_raw_scale_evidence,
        reject_prevalidated_scale=args.scale_validation is not None,
    )
    payload = {
        **result.model_dump(mode="json"),
        "release_ready": result.release_ready,
    }
    if scale_validation is not None:
        summary: dict[str, object] = {
            "status": None,
            "evidence_mode": None,
            "full_verification_live": None,
            "synthetic_reports": [],
            "release_evidence": {},
        }
        try:
            decoded = loads_json_strict(scale_validation.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            decoded = None
        if isinstance(decoded, dict):
            summary = {
                "status": decoded.get("status"),
                "evidence_mode": decoded.get("evidence_mode"),
                "full_verification_live": decoded.get("full_verification_live"),
                "synthetic_reports": decoded.get("synthetic_reports", []),
                "release_evidence": decoded.get("release_evidence", {}),
            }
        payload["scale_validation"] = summary
        payload["scale_validation_sha256"] = hashlib.sha256(
            scale_validation
        ).hexdigest()
        payload["scale_validation_source"] = scale_validation_source
    if args.output is not None:
        write_json_atomic(args.output, payload)
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0 if result.release_ready else 1


def _inspect_vectors(args: argparse.Namespace) -> int:
    print(
        json.dumps(
            inspect_vector_store(
                args.path,
                scan_count=args.scan_count,
                expected_dimension=args.expected_dimension,
            ),
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


async def _initialize_schema(settings: Settings) -> list[str]:
    store = GraphStore(settings)
    try:
        return await store.initialize()
    finally:
        await store.close()


async def _publish_state(
    settings: Settings, mark_prepared_verified: bool, *, build_path: Path | None = None
) -> dict[str, object]:
    if not settings.ledger_path.is_file():
        raise FileNotFoundError(settings.ledger_path)
    dataset = settings.dataset_id
    # The exclusive lock covers graph verification, ledger publication, and GraphState.
    # A killed process releases it, so a subsequent invocation can verify again safely.
    with Ledger(settings.ledger_path, nonblocking=True) as ledger:
        staged = ledger.staged_version(dataset)
        published = ledger.published_version(dataset)
        version = staged or published
        if version == "unpublished":
            raise RuntimeError("no staged or published graph version exists")
        if staged and not mark_prepared_verified:
            raise RuntimeError("prepared graph requires --mark-prepared-verified")
        pending = ledger.pending_batches(dataset)
        if pending and staged is None:
            raise RuntimeError("pending batches have no prepared graph version")
        job_id = _stable_job_id(dataset, version)
        prior_job = ledger.sync_job(job_id)
        checkpoint = ledger.applied_batch_count(dataset)
        store = GraphStore(settings)
        try:
            await store.set_sync_status(in_progress=True, job_id=job_id)
            ledger.start_sync_job(
                job_id=job_id, dataset_id=dataset, graph_version=version,
                updated_at=datetime.now(UTC), checkpoint=checkpoint,
            )
            warnings = await store.initialize()
            counts, verification = await verify_graph(
                ledger, dataset, version, store,
                workspace=settings.ledger_path.parent / "verification",
                import_version=published == "unpublished",
                build_path=build_path,
            )
            if not (verification["nodes_match"] and verification["edges_match"]):
                raise RuntimeError(
                    f"Neo4j count verification failed; see {verification['report_path']}"
                )
            if not verification["verified"]:
                raise RuntimeError(
                    f"Neo4j exact graph verification failed; see {verification['report_path']}"
                )
            if staged:
                ledger.finalize_staged_version(
                    dataset, version,
                    verified_batch_ids=pending,
                    published_at=datetime.now(UTC),
                )
            shards = list(ledger.published_shards(dataset))
            await store.set_state(
                graph_version=version,
                nodes=counts.nodes,
                edges=counts.edges,
                isolated_nodes=counts.isolated_nodes,
                degree_one_nodes=counts.degree_one_nodes,
                shards=shards,
            )
            ledger.update_sync_job(
                job_id, status="completed", checkpoint=max(checkpoint, len(pending)),
                updated_at=datetime.now(UTC),
            )
            await store.set_sync_status(in_progress=False, job_id="")
        except BaseException:
            ledger.update_sync_job(
                job_id, status="failed", checkpoint=checkpoint, updated_at=datetime.now(UTC)
            )
            raise
        finally:
            await store.close()
    return {
        "graph_version": version,
        "shards": shards,
        "counts": counts.model_dump(),
        "verification": verification,
        "schema_warnings": warnings,
        "previous_job_status": prior_job["status"] if prior_job else None,
    }


async def _apply_analysis(
    settings: Settings, analysis_version: str, root: Path
) -> None:
    node_path = root / analysis_version / "nodes.parquet"
    community_path = root / analysis_version / "communities.json"
    store = GraphStore(settings)
    try:
        await store.apply_node_analysis(
            iter_node_analysis(node_path), analysis_version=analysis_version
        )
        await store.apply_communities(load_communities(community_path))
        ledger = Ledger(settings.ledger_path, read_only=True)
        try:
            counts = ledger.published_counts(settings.dataset_id)
            version = ledger.published_version(settings.dataset_id)
            shards = list(ledger.published_shards(settings.dataset_id))
        finally:
            ledger.close()
        await store.set_state(
            graph_version=version,
            nodes=counts.nodes,
            edges=counts.edges,
            isolated_nodes=counts.isolated_nodes,
            degree_one_nodes=counts.degree_one_nodes,
            shards=shards,
            analysis_version=analysis_version,
        )
    finally:
        await store.close()


async def _sync_alias(settings: Settings, record: AliasRecord) -> bool:
    store = GraphStore(settings)
    try:
        return await store.upsert_alias(
            entity_key=record.entity_key,
            alias=record.alias,
            source=record.source,
            relationship=record.relationship,
            confidence=record.confidence,
            review_status=record.review_status,
        )
    finally:
        await store.close()


def _shards(value: str) -> tuple[str, ...]:
    items = [item.strip() for item in value.split(",") if item.strip()]
    result = tuple(item.zfill(2) for item in items)
    if not result:
        raise ValueError("at least one shard is required")
    return result


def _vector_stores(values: Sequence[str]) -> dict[str, Path]:
    result: dict[str, Path] = {}
    for value in values:
        name, separator, raw_path = value.partition("=")
        if not separator or not name.strip() or not raw_path.strip():
            raise ValueError("vector stores must use NAME=PATH")
        if name in result:
            raise ValueError(f"duplicate vector store name: {name}")
        result[name] = Path(raw_path)
    return result


def _verification_passed(result: dict[str, object]) -> bool:
    if result.get("nodes_match") is False or result.get("edges_match") is False:
        return False
    neo4j = result.get("neo4j")
    if isinstance(neo4j, dict):
        return bool(neo4j.get("verified"))
    return True


def _shard_capacity(args: argparse.Namespace) -> int:
    from lightrag_graph_platform.shard_capacity import (
        CapacityThresholds,
        inspect_shard_capacity,
    )

    settings = _settings(args, use_ledger=args.ledger is not None)
    report = inspect_shard_capacity(
        source_root=args.source_root,
        ledger_path=args.ledger,
        dataset_id=settings.dataset_id if args.ledger is not None else args.dataset,
        thresholds=CapacityThresholds(
            soft_entities=args.soft_entities,
            hard_entities=args.hard_entities,
            soft_graphml_mb=args.soft_graphml_mb,
            hard_graphml_mb=args.hard_graphml_mb,
            soft_docs=args.soft_docs,
            hard_docs=args.hard_docs,
        ),
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


def _prune_noise(args: argparse.Namespace) -> int:
    with Ledger(args.ledger, read_only=args.dry_run) as ledger:
        report = ledger.prune_artifact_noise(args.dataset, dry_run=args.dry_run)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
