#!/usr/bin/env python3
import argparse
import json
from collections import Counter
from pathlib import Path


def classify(message: str) -> str:
    text = message.lower()
    if "data_inspection_failed" in text or "inappropriate content" in text:
        return "content_filter_400"
    if (
        "arrearage" in text
        or "overdue-payment" in text
        or "account is in good standing" in text
    ):
        return "arrearage_400"
    if "receive batching backend response failed" in text:
        return "embedding_backend_400"
    if "embedding func" in text and "timeout" in text:
        return "embedding_timeout"
    if "extract llm func" in text and "timeout" in text:
        return "llm_timeout"
    if "cancelled by internal error" in text:
        return "cancelled_by_internal_error"
    if "badrequesterror" in text or "error code: 400" in text:
        return "other_400"
    if "timeout" in text:
        return "other_timeout"
    return "other"


def failure_message(row: dict) -> str:
    for key in ("error_msg", "error", "error_message", "failed_reason"):
        value = row.get(key)
        if value:
            return str(value)
    metadata = row.get("metadata") or {}
    return str(metadata.get("error") or "")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Summarize failed LightRAG shard documents by failure type."
    )
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--work-prefix", default="shards/rag_storage_shard")
    parser.add_argument("--examples", type=int, default=3)
    args = parser.parse_args()

    total = Counter()
    examples: dict[str, list[tuple[str, str, str]]] = {}

    for index in range(args.shards):
        shard_id = f"{index:02d}"
        status_file = Path(f"{args.work_prefix}_{shard_id}") / "kv_store_doc_status.json"
        if not status_file.exists():
            continue

        with status_file.open(encoding="utf-8") as f:
            data = json.load(f)

        shard_counts = Counter()
        for doc_id, row in data.items():
            if row.get("status") != "failed":
                continue
            message = failure_message(row)
            category = classify(message)
            shard_counts[category] += 1
            total[category] += 1
            bucket = examples.setdefault(category, [])
            if len(bucket) < args.examples:
                bucket.append((shard_id, row.get("file_path") or doc_id, message[:240]))

        if shard_counts:
            counts = " ".join(f"{key}={value}" for key, value in shard_counts.most_common())
            print(f"shard_{shard_id} {counts}")

    print("\nTOTAL")
    for key, value in total.most_common():
        print(f"{key} {value}")

    if not total:
        return

    print("\nEXAMPLES")
    for category, rows in examples.items():
        print(f"[{category}]")
        for shard_id, file_path, message in rows:
            print(f"  shard_{shard_id} {file_path}: {message}")


if __name__ == "__main__":
    main()
