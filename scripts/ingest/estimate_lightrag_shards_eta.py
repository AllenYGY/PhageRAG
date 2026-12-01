#!/usr/bin/env python3
import argparse
import json
import time
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path


TERMINAL = {"processed", "failed"}


def read_counts(status_file: Path) -> Counter:
    if not status_file.exists():
        return Counter()
    with status_file.open() as f:
        data = json.load(f)
    return Counter(row.get("status", "unknown") for row in data.values())


def read_all_counts(shards: int, work_prefix: str) -> tuple[Counter, dict[str, Counter]]:
    total = Counter()
    per_shard: dict[str, Counter] = {}
    for i in range(shards):
        shard_id = f"{i:02d}"
        status_file = Path(f"{work_prefix}_{shard_id}") / "kv_store_doc_status.json"
        counts = read_counts(status_file)
        per_shard[shard_id] = counts
        total.update(counts)
    return total, per_shard


def terminal_count(counts: Counter) -> int:
    return sum(counts.get(k, 0) for k in TERMINAL)


def fmt_duration(hours: float | None) -> str:
    if hours is None:
        return "unknown"
    if hours < 1:
        return f"{hours * 60:.1f}m"
    if hours < 48:
        return f"{hours:.1f}h"
    return f"{hours / 24:.1f}d"


def print_snapshot(
    label: str,
    counts: Counter,
    per_shard: dict[str, Counter],
    rate_per_hour: float | None = None,
) -> None:
    total_docs = sum(counts.values())
    done = terminal_count(counts)
    remaining = max(total_docs - done, 0)
    eta_hours = None
    finish = "unknown"
    if rate_per_hour and rate_per_hour > 0:
        eta_hours = remaining / rate_per_hour
        finish = (datetime.now() + timedelta(hours=eta_hours)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )

    print(
        f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {label} "
        f"total={total_docs} processed={counts.get('processed', 0)} "
        f"failed={counts.get('failed', 0)} active={remaining} "
        f"rate={rate_per_hour:.2f}/h" if rate_per_hour is not None else
        f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {label} "
        f"total={total_docs} processed={counts.get('processed', 0)} "
        f"failed={counts.get('failed', 0)} active={remaining} rate=unknown",
        end="",
    )
    print(f" eta={fmt_duration(eta_hours)} finish~={finish}")
    for shard_id, shard_counts in per_shard.items():
        shard_total = sum(shard_counts.values())
        if shard_total == 0:
            continue
        print(
            f"  shard {shard_id}: processed={shard_counts.get('processed', 0)} "
            f"failed={shard_counts.get('failed', 0)} "
            f"pending={shard_counts.get('pending', 0)} "
            f"parsing={shard_counts.get('parsing', 0)} "
            f"analyzing={shard_counts.get('analyzing', 0)} "
            f"processing={shard_counts.get('processing', 0)} "
            f"all={shard_total}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Estimate ETA across LightRAG shards.")
    parser.add_argument("--shards", type=int, default=4)
    parser.add_argument("--work-prefix", default="shards/rag_storage_shard")
    parser.add_argument("--interval", type=int, default=300)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()

    start_counts, start_per = read_all_counts(args.shards, args.work_prefix)
    if args.once:
        print_snapshot("once", start_counts, start_per)
        return

    start_terminal = terminal_count(start_counts)
    start_time = time.time()
    print_snapshot("baseline", start_counts, start_per)
    while True:
        time.sleep(args.interval)
        counts, per_shard = read_all_counts(args.shards, args.work_prefix)
        elapsed_hours = (time.time() - start_time) / 3600
        delta = terminal_count(counts) - start_terminal
        rate = delta / elapsed_hours if elapsed_hours > 0 else None
        print_snapshot("current", counts, per_shard, rate)


if __name__ == "__main__":
    main()
