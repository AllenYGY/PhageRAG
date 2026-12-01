#!/usr/bin/env python3
"""Deduplicate new Markdown files against a global LightRAG manifest and shard them."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
from collections import Counter
from pathlib import Path
from typing import Any


SIDECAR_ID_PATTERN = re.compile(r"\b(tb|im|eq)-[0-9a-f]{32}-(\d{4})\b")
ASSET_PATH_PATTERN = re.compile(r'(?<=path=")[^"]*\.blocks\.assets/')


def normalize_merged_text_for_hash(content: str) -> str:
    if not content:
        return content
    content = SIDECAR_ID_PATTERN.sub(r"\1-<DOC>-\2", content)
    content = ASSET_PATH_PATTERN.sub("<ASSETS>/", content)
    return content


def compute_text_content_hash(content: str) -> str:
    normalized = normalize_merged_text_for_hash(content)
    return hashlib.md5(normalized.encode("utf-8")).hexdigest()


def load_manifest(path: Path) -> dict[str, dict[str, Any]]:
    manifest: dict[str, dict[str, Any]] = {}
    if not path.exists():
        raise SystemExit(f"manifest does not exist: {path}")
    with path.open("r", encoding="utf-8") as f:
        for line_no, line in enumerate(f, start=1):
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            content_hash = str(row.get("content_hash") or "").strip()
            if not content_hash:
                raise SystemExit(f"missing content_hash in {path}:{line_no}")
            manifest[content_hash] = row
    return manifest


def discover_markdown_files(source: Path) -> list[Path]:
    if source.is_file():
        return [source] if source.suffix.lower() == ".md" else []
    files = []
    for path in source.rglob("*.md"):
        if not path.is_file():
            continue
        if "__parsed__" in path.parts:
            continue
        files.append(path)
    return sorted(files)


def choose_shard(content_hash: str, shard_ids: list[str]) -> str:
    if not shard_ids:
        raise ValueError("shard_ids must not be empty")
    scored = []
    for shard_id in shard_ids:
        score = hashlib.md5(f"{content_hash}:{shard_id}".encode("utf-8")).hexdigest()
        scored.append((score, shard_id))
    return max(scored)[1]


def unique_destination(out_dir: Path, filename: str) -> Path:
    dst = out_dir / filename
    if not dst.exists() and not dst.is_symlink():
        return dst
    source = Path(filename)
    stem = source.stem
    suffix = source.suffix
    for index in range(1, 10000):
        candidate = out_dir / f"{stem}__dedup_{index:04d}{suffix}"
        if not candidate.exists() and not candidate.is_symlink():
            return candidate
    raise RuntimeError(f"could not find unique destination under {out_dir} for {filename}")


def link_or_copy(src: Path, dst: Path, mode: str) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    if mode == "symlink":
        dst.symlink_to(src.resolve())
    elif mode == "hardlink":
        os.link(src, dst)
    elif mode == "copy":
        shutil.copy2(src, dst)
    else:
        raise ValueError(f"unsupported mode: {mode}")


def write_plan(path: Path, rows: list[dict[str, Any]], stats: Counter) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {"stats": dict(stats), "rows": rows}
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2, sort_keys=True)
        f.write("\n")
    tmp.replace(path)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Deduplicate new .md files against global_dedup_manifest.jsonl and "
            "distribute only new files to shard input directories."
        )
    )
    parser.add_argument("--source", required=True, help="New .md file or directory")
    parser.add_argument("--manifest", default="shards/global_dedup_manifest.jsonl")
    parser.add_argument("--out-prefix", default="shards/input_shard")
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument(
        "--only-shard",
        action="append",
        dest="only_shard",
        help="Allowed target shard id, e.g. 08. Can be passed multiple times.",
    )
    parser.add_argument(
        "--mode",
        choices=["symlink", "hardlink", "copy"],
        default="symlink",
        help="How to place new files into shard input directories.",
    )
    parser.add_argument(
        "--plan-out",
        default="shards/latest_dedup_shard_plan.json",
        help="Write a JSON plan/report here.",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Actually create links/copies. Without this flag, only prints and writes the plan.",
    )
    args = parser.parse_args()

    source = Path(args.source).resolve()
    if not source.exists():
        raise SystemExit(f"source does not exist: {source}")

    shard_ids = args.only_shard or [f"{index:02d}" for index in range(args.shards)]
    manifest = load_manifest(Path(args.manifest))
    files = discover_markdown_files(source)
    stats: Counter = Counter()
    seen_batch_hashes: dict[str, Path] = {}
    rows: list[dict[str, Any]] = []

    for src in files:
        content = src.read_text(encoding="utf-8", errors="replace")
        content_hash = compute_text_content_hash(content)
        stats["scanned"] += 1

        existing = manifest.get(content_hash)
        if existing:
            stats["skipped_existing_manifest"] += 1
            rows.append(
                {
                    "action": "skip_existing",
                    "source": str(src),
                    "content_hash": content_hash,
                    "existing_shard_id": existing.get("shard_id"),
                    "existing_doc_id": existing.get("doc_id"),
                    "existing_file_path": existing.get("file_path"),
                }
            )
            continue

        batch_existing = seen_batch_hashes.get(content_hash)
        if batch_existing:
            stats["skipped_duplicate_in_batch"] += 1
            rows.append(
                {
                    "action": "skip_batch_duplicate",
                    "source": str(src),
                    "content_hash": content_hash,
                    "batch_original": str(batch_existing),
                }
            )
            continue

        seen_batch_hashes[content_hash] = src
        shard_id = choose_shard(content_hash, shard_ids)
        out_dir = Path(f"{args.out_prefix}_{shard_id}")
        dst = unique_destination(out_dir, src.name)
        stats["new"] += 1
        rows.append(
            {
                "action": "place",
                "source": str(src),
                "destination": str(dst),
                "content_hash": content_hash,
                "target_shard_id": shard_id,
                "mode": args.mode,
            }
        )
        if args.apply:
            link_or_copy(src, dst, args.mode)
            stats["placed"] += 1

    write_plan(Path(args.plan_out), rows, stats)

    print(f"source={source}")
    print(f"manifest_hashes={len(manifest)}")
    print(f"plan={args.plan_out}")
    print(f"apply={args.apply}")
    for key, value in stats.most_common():
        print(f"{key}={value}")
    for shard_id in shard_ids:
        count = sum(1 for row in rows if row.get("target_shard_id") == shard_id)
        if count:
            print(f"target_shard_{shard_id}={count}")


if __name__ == "__main__":
    main()
