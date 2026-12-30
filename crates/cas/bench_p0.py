"""Paired scans, online compaction, delete and GC in an isolated scratch tree."""

import argparse
import csv
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def benchmark(args, tmp):
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["operation", "round", "seconds", "hashed_files", "reused_files",
                     "hashed_bytes", "added_pack_bytes", "allocated_bytes", "reclaimable_pack_bytes", "retries"])

    def run(store, *command):
        result = subprocess.run([args.bin, "--store", store, "--jobs", str(args.jobs), *command],
                                capture_output=True, text=True)
        if result.returncode:
            raise RuntimeError(result.stderr)
        return {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", result.stdout)}

    def measure(store, op, *command, iteration=1):
        started = time.monotonic()
        metrics = run(store, *command)
        elapsed = time.monotonic() - started
        if op not in ("launch", "overlap_launch", "overlap_snapshot"):
            stats = run(store, "stats")
            allocated = int(subprocess.check_output(["du", "-s", "-B1", store]).split()[0])
            if stats["allocated_bytes"] != allocated:
                raise RuntimeError("allocated size mismatch")
            metrics.update(stats)
        writer.writerow([op, iteration, round(elapsed, 4), *[metrics.get(k, "") for k in
                         ("hashed_files", "reused_files", "hashed_bytes", "added_pack_bytes",
                          "allocated_bytes", "reclaimable_pack_bytes", "retries")]])
        sys.stdout.flush()
        return metrics

    src = tmp / "input"
    subprocess.run(["cp", "-a", "--reflink=auto", args.source, src], check=True)
    store = tmp / "store"
    run(store, "init")
    base = measure(store, "initial", "snapshot", "base", src)
    # Each trial starts with exactly the same immutable data and one manifest.
    # Hard links are confined to the benchmark's private store copies.
    for edited in [False, True]:
        if edited:
            with (src / ".benchmark-new-file").open("xb") as out:
                out.write(os.urandom(4096))
        for iteration in range(1, 4):
            for full in ([True, False] if iteration % 2 else [False, True]):
                tag = ("new4k_" if edited else "same_") + ("full" if full else "incremental")
                with tempfile.TemporaryDirectory(dir=tmp) as t:
                    trial = Path(t) / "trial"
                    shutil.copytree(store, trial, copy_function=os.link)
                    row = measure(trial, tag, "snapshot", "next", src, *(["--full"] if full else []),
                                  iteration=iteration)
                    expected = (base["logical_bytes"] if full else 0) + (4096 if edited else 0)
                    if row["hashed_bytes"] != expected or row["added_pack_bytes"] != 4096 * edited:
                        raise RuntimeError(f"unexpected incremental result for {tag}")

    measure(store, "update", "snapshot", "latest", src)
    measure(store, "launch", "compact", "--background")
    measure(store, "wait", "wait")
    measure(store, "retire_owner", "delete", "base")
    garbage = tmp / "garbage"
    garbage.mkdir()
    with (garbage / "throwaway").open("xb") as out:
        for _ in range(64):
            out.write(os.urandom(1 << 20))
    measure(store, "disposable", "snapshot", "extra", garbage)
    retired = measure(store, "delete", "delete", "extra")
    if retired["reclaimable_pack_bytes"] != 64 << 20:
        raise RuntimeError("incorrect live set")
    gc = measure(store, "gc", "gc")
    if gc["reclaimable_pack_bytes"] or gc["deleted_snapshots"]:
        raise RuntimeError("uncollected garbage")
    measure(store, "verify", "verify")
    restored = tmp / "out"
    measure(store, "restore", "restore", "latest", restored)
    subprocess.run(["diff", "--no-dereference", "-qr", src, restored],
                   check=True, stdout=sys.stderr)

    if args.overlap:
        # On a long-running rebuild, observe the private generation after
        # the marker lock has been dropped, then add a foreground snapshot.
        measure(store, "overlap_launch", "compact", "--background")
        try:
            deadline = time.monotonic() + 5
            while not any(store.glob(".stage-*/.open-cas")):
                if time.monotonic() >= deadline:
                    raise RuntimeError("no overlap, try a larger dataset")
                time.sleep(0.01)
            measure(store, "overlap_snapshot", "snapshot", "during", src)
        finally:
            result = measure(store, "overlap_wait", "wait")
        if result.get("retries") != 1:
            raise RuntimeError("no concurrent publication, try a larger dataset")
        measure(store, "overlap_verify", "verify", "during")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--work-dir", type=Path, default=Path("target"))
    parser.add_argument("--bin", type=Path, default=Path("target/release/open-cas"))
    parser.add_argument("--jobs", type=int, default=8)
    parser.add_argument("--overlap", action="store_true", help="also race compact with a new snapshot")
    args = parser.parse_args()
    args.source = args.source.resolve(strict=True)
    if not args.source.is_dir() or args.work_dir.resolve().is_relative_to(args.source):
        parser.error("use a directory with a separate scratch location")
    with tempfile.TemporaryDirectory(dir=args.work_dir) as work:
        benchmark(args, Path(work))
