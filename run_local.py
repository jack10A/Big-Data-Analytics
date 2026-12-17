#!/usr/bin/env python3
"""Run the same mapper and reducer without Hadoop.

Hadoop does four things between map and reduce: it splits the input, runs a
mapper per split, sorts each mapper's output by key, and merges those sorted
runs so each reducer sees its keys in order. This script does exactly that in
Python, using the very same hadoop/mapper.py and hadoop/reducer.py as separate
processes, so a local run exercises the code that runs on the cluster.

Usage:
    python run_local.py [input_dir] [output_dir]
"""
from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
MAPPER = ROOT / "hadoop" / "mapper.py"
REDUCER = ROOT / "hadoop" / "reducer.py"


def run_stage(stage: str, cmd: list[str], data: bytes) -> tuple[bytes, float]:
    started = time.perf_counter()
    proc = subprocess.run(cmd, input=data, stdout=subprocess.PIPE, check=True)
    elapsed = time.perf_counter() - started
    print(f"  {stage:<16}{elapsed:7.3f} s")
    return proc.stdout, elapsed


def main() -> None:
    in_dir = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "data" / "books"
    out_dir = Path(sys.argv[2]) if len(sys.argv) > 2 else ROOT / "results"
    out_dir.mkdir(parents=True, exist_ok=True)

    splits = sorted(p for p in in_dir.glob("*.txt") if p.is_file())
    if not splits:
        sys.exit(f"no .txt files in {in_dir}")

    total_bytes = sum(p.stat().st_size for p in splits)
    print(f"{len(splits)} splits, {total_bytes/1e6:.2f} MB from {in_dir}")

    timings: dict[str, float] = {}
    started_all = time.perf_counter()

    # Map: one mapper process per split, exactly as Hadoop starts one task per split.
    mapped: list[bytes] = []
    map_time = 0.0
    for split in splits:
        t0 = time.perf_counter()
        out = subprocess.run([sys.executable, str(MAPPER)], input=split.read_bytes(),
                             stdout=subprocess.PIPE, check=True).stdout
        map_time += time.perf_counter() - t0
        mapped.append(out)
        print(f"  map {split.name:<14}{len(out.splitlines()):>9} pairs")
    timings["map"] = map_time

    # Shuffle and sort: merge every mapper's output and sort by key.
    t0 = time.perf_counter()
    pairs = b"".join(mapped).decode().splitlines()
    pairs.sort()
    timings["shuffle_sort"] = time.perf_counter() - t0
    print(f"  shuffle+sort    {len(pairs)} pairs, {timings['shuffle_sort']:.3f} s")

    # Reduce: one reducer over the sorted stream.
    reduced, reduce_time = run_stage(
        "reduce", [sys.executable, str(REDUCER)], ("\n".join(pairs) + "\n").encode()
    )
    timings["reduce"] = reduce_time
    timings["total"] = time.perf_counter() - started_all

    lines = reduced.decode().splitlines()
    (out_dir / "wordcount.tsv").write_text("\n".join(lines) + "\n")
    top = sorted((line.split("\t") for line in lines), key=lambda kv: -int(kv[1]))[:15]
    timings["distinct_words"] = len(lines)  # type: ignore[assignment]
    timings["total_pairs"] = len(pairs)  # type: ignore[assignment]
    timings["input_bytes"] = total_bytes  # type: ignore[assignment]
    timings["splits"] = len(splits)  # type: ignore[assignment]
    (out_dir / "timings.json").write_text(json.dumps(timings, indent=2) + "\n")

    print(f"\n{len(lines)} distinct words -> {out_dir/'wordcount.tsv'}")
    print("top 15:")
    for word, count in top:
        print(f"  {word:<12}{count:>8}")
    print(f"\ntotal {timings['total']:.3f} s")


if __name__ == "__main__":
    main()
