#!/usr/bin/env python3
import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from reset_retryable_lightrag_failures import RETRYABLE
from summarize_lightrag_failures import classify, failure_message


ACTIVE_STATUSES = ("pending", "parsing", "analyzing", "processing")


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def read_status(path: Path) -> Counter:
    if not path.exists():
        return Counter()
    with path.open(encoding="utf-8") as f:
        data = json.load(f)
    return Counter(row.get("status", "unknown") for row in data.values())


def count_retryable_failed(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open(encoding="utf-8") as f:
        data = json.load(f)

    count = 0
    for row in data.values():
        if row.get("status") != "failed":
            continue
        if classify(failure_message(row)) in RETRYABLE:
            count += 1
    return count


def snapshot(shards: int, work_prefix: str) -> tuple[list[dict], Counter, int]:
    rows = []
    totals = Counter()
    retryable_failed = 0

    for index in range(shards):
        shard_id = f"{index:02d}"
        status_file = Path(f"{work_prefix}_{shard_id}") / "kv_store_doc_status.json"
        counts = read_status(status_file)
        totals.update(counts)
        retryable = count_retryable_failed(status_file)
        retryable_failed += retryable
        rows.append(
            {
                "shard": shard_id,
                "processed": counts.get("processed", 0),
                "failed": counts.get("failed", 0),
                "pending": counts.get("pending", 0),
                "parsing": counts.get("parsing", 0),
                "analyzing": counts.get("analyzing", 0),
                "processing": counts.get("processing", 0),
                "retryable_failed": retryable,
                "all": sum(counts.values()),
            }
        )

    return rows, totals, retryable_failed


def print_snapshot(rows: list[dict], totals: Counter, retryable_failed: int) -> None:
    active = sum(totals.get(name, 0) for name in ACTIVE_STATUSES)
    print(
        f"[{utc_now()}] processed={totals.get('processed', 0)} "
        f"failed={totals.get('failed', 0)} retryable_failed={retryable_failed} "
        f"active={active} pending={totals.get('pending', 0)} "
        f"parsing={totals.get('parsing', 0)} analyzing={totals.get('analyzing', 0)} "
        f"processing={totals.get('processing', 0)} all={sum(totals.values())}",
        flush=True,
    )
    for row in rows:
        if (
            row["failed"]
            or row["pending"]
            or row["parsing"]
            or row["analyzing"]
            or row["processing"]
        ):
            print(
                "  shard_{shard}: processed={processed} failed={failed} "
                "retryable_failed={retryable_failed} pending={pending} parsing={parsing} "
                "analyzing={analyzing} processing={processing}".format(**row),
                flush=True,
            )


def run_reset(args: argparse.Namespace) -> None:
    cmd = [
        sys.executable,
        "scripts/reset_retryable_lightrag_failures.py",
        "--shards",
        str(args.shards),
        "--work-prefix",
        args.work_prefix,
    ]
    if args.no_backup:
        cmd.append("--no-backup")
    if args.dry_run:
        cmd.append("--dry-run")

    print(f"[{utc_now()}] resetting retryable failed documents", flush=True)
    subprocess.run(cmd, check=True)


def reprocess_shard(port: int, api_key: str, timeout: int) -> None:
    request = urllib.request.Request(
        f"http://localhost:{port}/documents/reprocess_failed",
        method="POST",
        headers={"X-API-Key": api_key},
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        body = response.read().decode("utf-8", errors="replace")
    print(f"  port {port}: {body}", flush=True)


def trigger_reprocess(args: argparse.Namespace) -> None:
    if args.dry_run:
        print(f"[{utc_now()}] dry-run: skipping reprocess API calls", flush=True)
        return

    print(f"[{utc_now()}] triggering reprocess_failed on {args.shards} shard(s)", flush=True)
    for index in range(args.shards):
        port = args.port_base + index
        shard_id = f"{index:02d}"
        try:
            print(f"  shard_{shard_id} ", end="", flush=True)
            reprocess_shard(port, args.api_key, args.request_timeout)
        except (urllib.error.URLError, TimeoutError) as exc:
            print(f"  shard_{shard_id} port {port}: ERROR {exc}", flush=True)


def check_once(args: argparse.Namespace, idle_seen: int) -> int:
    rows, totals, retryable_failed = snapshot(args.shards, args.work_prefix)
    print_snapshot(rows, totals, retryable_failed)

    active = sum(totals.get(name, 0) for name in ACTIVE_STATUSES)
    if active != 0 or retryable_failed == 0:
        return 0

    idle_seen += 1
    print(
        f"[{utc_now()}] idle with retryable failures "
        f"({idle_seen}/{args.idle_checks})",
        flush=True,
    )
    if idle_seen < args.idle_checks:
        return idle_seen

    run_reset(args)
    trigger_reprocess(args)
    if args.once:
        return idle_seen

    print(f"[{utc_now()}] cooldown {args.cooldown_seconds}s", flush=True)
    time.sleep(args.cooldown_seconds)
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Watch LightRAG shards and automatically reset/reprocess retryable "
            "failed documents when all shards become idle."
        )
    )
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--work-prefix", default="shards/rag_storage_shard")
    parser.add_argument("--port-base", type=int, default=9650)
    parser.add_argument("--api-key", default="040301YJY")
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument(
        "--idle-checks",
        type=int,
        default=2,
        help="Require this many consecutive idle checks before reprocessing.",
    )
    parser.add_argument("--cooldown-seconds", type=int, default=300)
    parser.add_argument("--request-timeout", type=int, default=30)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--no-backup", action="store_true")
    args = parser.parse_args()

    idle_seen = 0
    while True:
        idle_seen = check_once(args, idle_seen)
        if args.once:
            break
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
