#!/usr/bin/env python3
import argparse
import json
import shutil
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from summarize_lightrag_failures import classify, failure_message


RETRYABLE = {
    "embedding_timeout",
    "embedding_backend_400",
    "llm_timeout",
    "cancelled_by_internal_error",
    "other_timeout",
    "arrearage_400",
}


def reset_row(row: dict, now: str) -> None:
    row["status"] = "pending"
    row["updated_at"] = now
    row["chunks_count"] = 0
    row["chunks_list"] = []
    metadata = row.setdefault("metadata", {})
    metadata["retry_reset_at"] = now
    for key in (
        "error",
        "error_msg",
        "error_message",
        "failed_reason",
        "processing_start_at",
        "processing_end_at",
    ):
        row.pop(key, None)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Reset retryable failed LightRAG shard documents back to pending."
    )
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--work-prefix", default="shards/rag_storage_shard")
    parser.add_argument(
        "--only-shard",
        action="append",
        default=[],
        help="Only reset these two-digit shard ids, e.g. --only-shard 03",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--no-backup", action="store_true")
    args = parser.parse_args()

    now = datetime.now(timezone.utc).isoformat()
    total = Counter()
    shard_ids = args.only_shard or [f"{index:02d}" for index in range(args.shards)]

    for shard_id in shard_ids:
        status_file = Path(f"{args.work_prefix}_{shard_id}") / "kv_store_doc_status.json"
        if not status_file.exists():
            continue

        with status_file.open(encoding="utf-8") as f:
            data = json.load(f)

        shard_counts = Counter()
        for row in data.values():
            if row.get("status") != "failed":
                continue
            category = classify(failure_message(row))
            if category not in RETRYABLE:
                shard_counts[f"kept_{category}"] += 1
                total[f"kept_{category}"] += 1
                continue
            shard_counts[f"reset_{category}"] += 1
            total[f"reset_{category}"] += 1
            if not args.dry_run:
                reset_row(row, now)

        if not args.dry_run and any(key.startswith("reset_") for key in shard_counts):
            if not args.no_backup:
                backup = status_file.with_suffix(
                    status_file.suffix + f".bak_retry_reset_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"
                )
                shutil.copy2(status_file, backup)
            tmp = status_file.with_suffix(status_file.suffix + ".tmp_retry_reset")
            with tmp.open("w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False)
            tmp.replace(status_file)

        if shard_counts:
            counts = " ".join(f"{key}={value}" for key, value in shard_counts.most_common())
            print(f"shard_{shard_id} {counts}")

    print("\nTOTAL")
    for key, value in total.most_common():
        print(f"{key} {value}")

    if args.dry_run:
        print("\ndry-run only; no files changed")


if __name__ == "__main__":
    main()
