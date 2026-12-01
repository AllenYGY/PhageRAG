#!/usr/bin/env python3
import argparse
import json
import shutil
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path


def load_json(path: Path) -> dict:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def dump_json(path: Path, data: dict) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
    tmp.replace(path)


def reset_status(row: dict, *, now: str, track_id: str) -> dict:
    new_row = deepcopy(row)
    new_row["status"] = "pending"
    new_row["updated_at"] = now
    new_row["track_id"] = track_id
    new_row["chunks_count"] = 0
    new_row["chunks_list"] = []
    for key in (
        "error",
        "error_msg",
        "error_message",
        "failed_reason",
        "processing_start_at",
        "processing_end_at",
    ):
        new_row.pop(key, None)
    return new_row


def normalize_chunk_options(doc: dict, *, chunk_size: int, overlap: int) -> dict:
    new_doc = deepcopy(doc)
    opts = new_doc.setdefault("chunk_options", {})
    opts["chunk_token_size"] = chunk_size
    opts["chunk_overlap_token_size"] = overlap
    opts["chunk_overlap_size"] = overlap
    return new_doc


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Split an already queued LightRAG full_docs/doc_status store into shard working dirs."
    )
    parser.add_argument("--source-work-dir", default="rag_storage_mineru_cleaned")
    parser.add_argument("--out-prefix", default="shards/rag_storage_shard")
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--chunk-size", type=int, default=2400)
    parser.add_argument("--chunk-overlap", type=int, default=100)
    parser.add_argument("--clean", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    source = Path(args.source_work_dir)
    full_docs_path = source / "kv_store_full_docs.json"
    doc_status_path = source / "kv_store_doc_status.json"

    full_docs = load_json(full_docs_path)
    doc_status = load_json(doc_status_path)

    docs = []
    missing_status = 0
    for doc_id, doc in full_docs.items():
        row = doc_status.get(doc_id)
        if row is None:
            missing_status += 1
            continue
        file_path = doc.get("file_path") or row.get("file_path") or doc_id
        docs.append((str(file_path), doc_id, doc, row))
    docs.sort(key=lambda item: (item[0], item[1]))

    now = datetime.now(timezone.utc).isoformat()
    track_id = f"split_from_single_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"
    buckets = [[] for _ in range(args.shards)]
    for idx, item in enumerate(docs):
        buckets[idx % args.shards].append(item)

    print(
        f"source_full_docs={len(full_docs)} source_doc_status={len(doc_status)} "
        f"split_docs={len(docs)} missing_status={missing_status}"
    )

    for shard_index, bucket in enumerate(buckets):
        shard_id = f"{shard_index:02d}"
        out_dir = Path(f"{args.out_prefix}_{shard_id}")
        print(f"shard {shard_id}: {len(bucket)} docs -> {out_dir}")
        if args.dry_run:
            continue

        if out_dir.exists() and args.clean:
            shutil.rmtree(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)

        shard_full_docs = {}
        shard_doc_status = {}
        for _, doc_id, doc, row in bucket:
            shard_full_docs[doc_id] = normalize_chunk_options(
                doc, chunk_size=args.chunk_size, overlap=args.chunk_overlap
            )
            shard_doc_status[doc_id] = reset_status(row, now=now, track_id=track_id)

        dump_json(out_dir / "kv_store_full_docs.json", shard_full_docs)
        dump_json(out_dir / "kv_store_doc_status.json", shard_doc_status)


if __name__ == "__main__":
    main()
