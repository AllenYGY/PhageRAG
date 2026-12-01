#!/usr/bin/env python3
"""Build a global content-hash manifest from sharded LightRAG stores."""

from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


DEFAULT_STATUSES = {"processed"}


def load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise ValueError(f"expected object JSON: {path}")
    return data


def iter_status_files(work_prefix: str, shard_ids: list[str]) -> list[tuple[str, Path]]:
    return [
        (shard_id, Path(f"{work_prefix}_{shard_id}") / "kv_store_doc_status.json")
        for shard_id in shard_ids
    ]


def parse_statuses(raw: str) -> set[str]:
    statuses = {item.strip() for item in raw.split(",") if item.strip()}
    return statuses or set(DEFAULT_STATUSES)


def build_manifest(args: argparse.Namespace) -> tuple[list[dict[str, Any]], Counter]:
    statuses = parse_statuses(args.statuses)
    rows_by_hash: dict[str, dict[str, Any]] = {}
    stats: Counter = Counter()

    for shard_id, status_file in iter_status_files(args.work_prefix, args.shard_ids):
        if not status_file.exists():
            stats["missing_status_file"] += 1
            print(f"missing_status_file shard_{shard_id}: {status_file}")
            continue

        status_rows = load_json(status_file)
        stats["status_rows"] += len(status_rows)

        for doc_id, row in status_rows.items():
            if not isinstance(row, dict):
                stats["invalid_row"] += 1
                continue
            status = str(row.get("status") or "unknown")
            if status not in statuses:
                stats[f"skipped_status_{status}"] += 1
                continue
            metadata = row.get("metadata") if isinstance(row.get("metadata"), dict) else {}
            if metadata.get("is_duplicate"):
                stats["skipped_duplicate_record"] += 1
                continue
            content_hash = str(row.get("content_hash") or "").strip()
            if not content_hash:
                stats["missing_content_hash"] += 1
                continue

            entry = {
                "content_hash": content_hash,
                "doc_id": str(doc_id),
                "shard_id": shard_id,
                "status": status,
                "file_path": row.get("file_path") or "",
                "content_length": row.get("content_length") or 0,
                "chunks_count": row.get("chunks_count") or 0,
                "track_id": row.get("track_id") or "",
                "updated_at": row.get("updated_at") or "",
            }

            existing = rows_by_hash.get(content_hash)
            if existing is None:
                rows_by_hash[content_hash] = entry
                stats["added"] += 1
                continue

            stats["duplicate_content_hash_in_existing_store"] += 1
            existing.setdefault("duplicates", []).append(entry)

    manifest_rows = sorted(
        rows_by_hash.values(),
        key=lambda row: (row["content_hash"], row["shard_id"], row["doc_id"]),
    )
    return manifest_rows, stats


def write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False, sort_keys=True))
            f.write("\n")
    tmp.replace(path)


def write_summary(path: Path, rows: list[dict[str, Any]], stats: Counter) -> None:
    summary = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "manifest": str(path),
        "unique_content_hashes": len(rows),
        "stats": dict(stats),
    }
    summary_path = path.with_suffix(path.suffix + ".summary.json")
    tmp = summary_path.with_suffix(summary_path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2, sort_keys=True)
        f.write("\n")
    tmp.replace(summary_path)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build global content-hash manifest from LightRAG shard doc_status files."
    )
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--work-prefix", default="shards/rag_storage_shard")
    parser.add_argument("--out", default="shards/global_dedup_manifest.jsonl")
    parser.add_argument(
        "--statuses",
        default="processed",
        help="Comma-separated doc statuses to include. Default: processed",
    )
    parser.add_argument(
        "--only-shard",
        action="append",
        dest="only_shard",
        help="Only include this two-digit shard id. Can be passed multiple times.",
    )
    args = parser.parse_args()
    args.shard_ids = args.only_shard or [f"{index:02d}" for index in range(args.shards)]

    rows, stats = build_manifest(args)
    out = Path(args.out)
    write_jsonl(out, rows)
    write_summary(out, rows, stats)

    print(f"manifest={out}")
    print(f"unique_content_hashes={len(rows)}")
    for key, value in stats.most_common():
        print(f"{key}={value}")


if __name__ == "__main__":
    main()
