#!/usr/bin/env python3
import argparse
import shutil
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Split Markdown files into LightRAG shard input directories."
    )
    parser.add_argument("--source", required=True, help="Directory containing .md files")
    parser.add_argument("--out-prefix", default="shards/input_shard")
    parser.add_argument("--shards", type=int, required=True)
    parser.add_argument(
        "--mode",
        choices=["copy", "symlink"],
        default="symlink",
        help="Use symlinks to avoid duplicating the corpus, or copy files.",
    )
    parser.add_argument("--clean", action="store_true", help="Remove existing shard dirs")
    args = parser.parse_args()

    source = Path(args.source).resolve()
    if not source.is_dir():
        raise SystemExit(f"source is not a directory: {source}")
    if args.shards < 1:
        raise SystemExit("--shards must be >= 1")

    files = sorted(p for p in source.rglob("*.md") if p.is_file())
    if not files:
        raise SystemExit(f"no .md files found under {source}")

    out_prefix = Path(args.out_prefix)
    shard_dirs = [Path(f"{out_prefix}_{i:02d}") for i in range(args.shards)]
    for d in shard_dirs:
        if args.clean and d.exists():
            shutil.rmtree(d)
        d.mkdir(parents=True, exist_ok=True)

    counts = [0] * args.shards
    for idx, src in enumerate(files):
        shard_idx = idx % args.shards
        dst = shard_dirs[shard_idx] / src.name
        if dst.exists() or dst.is_symlink():
            dst.unlink()
        if args.mode == "symlink":
            dst.symlink_to(src)
        else:
            shutil.copy2(src, dst)
        counts[shard_idx] += 1

    print(f"source={source}")
    print(f"files={len(files)}")
    for i, (d, count) in enumerate(zip(shard_dirs, counts)):
        print(f"shard={i:02d} dir={d} files={count}")


if __name__ == "__main__":
    main()
