#!/usr/bin/env python3
import argparse
import json
from collections import Counter
from pathlib import Path


def read_counts(status_file: Path) -> Counter:
    if not status_file.exists():
        return Counter()
    with status_file.open() as f:
        data = json.load(f)
    return Counter(row.get("status", "unknown") for row in data.values())


def main() -> None:
    parser = argparse.ArgumentParser(description="Summarize LightRAG shard status files.")
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--work-prefix", default="shards/rag_storage_shard")
    args = parser.parse_args()

    totals = Counter()
    print("shard processed failed pending parsing analyzing processing all")
    for i in range(args.shards):
        shard_id = f"{i:02d}"
        status_file = (
            Path(f"{args.work_prefix}_{shard_id}") / "kv_store_doc_status.json"
        )
        counts = read_counts(status_file)
        all_count = sum(counts.values())
        totals.update(counts)
        print(
            shard_id,
            counts.get("processed", 0),
            counts.get("failed", 0),
            counts.get("pending", 0),
            counts.get("parsing", 0),
            counts.get("analyzing", 0),
            counts.get("processing", 0),
            all_count,
        )

    print(
        "TOTAL",
        totals.get("processed", 0),
        totals.get("failed", 0),
        totals.get("pending", 0),
        totals.get("parsing", 0),
        totals.get("analyzing", 0),
        totals.get("processing", 0),
        sum(totals.values()),
    )


if __name__ == "__main__":
    main()
