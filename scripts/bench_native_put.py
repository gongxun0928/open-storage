"""Measure independent PUT instances with one wall clock, including admission.

The workload partitions keys and UUIDs before issuing requests. Each process
owns its own Raft group, DataNode and volume under the same scratch directory.
This is an aggregate capacity experiment, not a transparent sharding service.
"""

import argparse
import csv
import os
import subprocess
import sys
import time
from pathlib import Path


def expect(processes, state):
    for process in processes:
        if process.stdout.readline().strip() != state:
            raise RuntimeError(f"benchmark child failed before {state}")


def release(processes, command):
    for process in processes:
        print(command, file=process.stdin, flush=True)


def sample(args, index):
    processes = []
    try:
        for shard, cpus in enumerate(args.cpus):
            options = [args.clients, args.count, 64, 32, args.writers, 12, 128, args.depth, shard]
            command = [
                "taskset", "-c", cpus, args.binary, args.root, str(index), "put-scale",
                *map(str, options),
            ]
            child = subprocess.Popen(
                command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
            )
            processes.append(child)
        headers = [process.stdout.readline().strip() for process in processes]
        if len(set(headers)) != 1 or "elapsed_ns" not in headers[0]:
            raise RuntimeError("invalid benchmark header")
        expect(processes, "ready")
        start = time.perf_counter_ns()
        release(processes, "start")
        expect(processes, "published")
        elapsed = time.perf_counter_ns() - start
        release(processes, "verify")
        rows = []
        for process in processes:
            line = process.stdout.readline()
            if process.wait() or not line:
                raise RuntimeError("readback failed")
            row = next(csv.DictReader([headers[0], line]))
            if int(row["count"]) != args.count or int(row["elapsed_ns"]) > elapsed:
                raise RuntimeError("inconsistent timed window")
            rows.append(row)
        count = len(rows) * args.count
        return (
            len(rows), args.clients, index, "|".join(args.cpus), args.writers,
            args.depth, count, elapsed, count * 1e9 / elapsed,
            max(int(r["p99_ns"]) for r in rows),
            sum(int(r["proposals"]) for r in rows),
            sum(int(r["batches"]) for r in rows),
        )
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.wait()
            process.stdin.close()
            process.stdout.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    default = Path(os.environ.get("CARGO_TARGET_DIR", "target")) / "release/examples/native_p0"
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=default)
    parser.add_argument("--cpus", nargs="+", required=True, help="one CPU set per shard")
    parser.add_argument("--count", type=int, default=32768, help="objects per group")
    parser.add_argument("--clients", type=int, choices=[64, 128, 256], default=256,
                        help="independent clients per group")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--depth", type=int, default=2)
    args = parser.parse_args()
    if not 1 <= len(args.cpus) <= 16 or not 1 <= args.rounds:
        parser.error("expected 1–16 groups and a positive number of rounds")
    if not 32768 <= args.count <= 1048576 or args.count % 32768:
        parser.error("count must be a multiple of 32768 up to 1048576")
    args.root.mkdir(parents=True, exist_ok=True)
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow((
        "groups", "clients_per_group", "round", "cpu_sets", "writers", "depth", "count",
        "elapsed_ns", "ops_s", "max_group_p99_ns", "proposals", "batches",
    ))
    for index in range(1, args.rounds + 1):
        out.writerow(sample(args, index))
        sys.stdout.flush()


if __name__ == "__main__":
    main()
