"""Compare open-cas policies on one idle tree, using a fresh store each time."""

import argparse
import csv
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

POLICIES = {
    "plain": [],
    "cdc": ["--cdc"],
    "zstd": ["--zstd"],
    "both": ["--cdc", "--zstd"],
}


def measure(args, scratch, mode, iteration):
    store = scratch / "store"

    def run(*command):
        start = time.monotonic()
        result = subprocess.run(
            [args.bin, "--store", store, "--jobs", str(args.jobs), *command],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        if result.returncode:
            raise RuntimeError(result.stderr)
        elapsed = round(time.monotonic() - start, 3)
        return elapsed, dict(re.findall(r"(\w+)=(\d+)", result.stdout))

    def allocated():
        return int(subprocess.check_output(["du", "-s", "-B1", store]).split()[0])

    run("init")
    elapsed, first = run("snapshot", "v1", args.source, *POLICIES[mode])
    _, stats = run("stats")
    if int(stats["allocated_bytes"]) != allocated():
        raise RuntimeError("committed store size disagrees with du")
    # Preserve the original benchmark: always rehash on the second pass.
    repeat, second = run("snapshot", "v2", args.source, "--full", *POLICIES[mode])
    if second["added_pack_bytes"] != "0" or first["logical_bytes"] != second["logical_bytes"]:
        raise RuntimeError("repeated import changed, check source and deduplication")
    extra = allocated() - int(stats["allocated_bytes"])
    verify, _ = run("verify")
    restored, check = "", ""
    if iteration == 1:
        dest = scratch / "restore"
        restored, _ = run("restore", "v2", dest)
        subprocess.run(
            ["diff", "--no-dereference", "-qr", args.source, dest],
            check=True, stdout=sys.stderr,
        )
        check = "yes"
    return [
        mode, iteration, first["files"], stats["logical_bytes"], stats["allocated_bytes"],
        stats["unique_files"], stats["unique_blocks"], stats["unique_bytes"],
        stats["pack_bytes"], elapsed, repeat, second["added_pack_bytes"], extra,
        verify, restored, check,
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--bin", type=Path, default=Path("target/release/open-cas"))
    parser.add_argument("--work-dir", type=Path, default=Path("target"))
    parser.add_argument("--jobs", type=int, default=8)
    args = parser.parse_args()
    args.source = args.source.resolve(strict=True)
    args.work_dir = args.work_dir.resolve(strict=True)
    if args.work_dir.is_relative_to(args.source):
        parser.error("scratch directory must be outside the source tree")
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow([
        "mode", "round", "files", "logical", "allocated", "unique_files",
        "unique_blocks", "unique_bytes", "pack_bytes", "import_s", "repeat_s",
        "repeat_data", "repeat_allocated", "verify_s", "restore_s", "diff_ok",
    ])
    for iteration, order in enumerate((POLICIES, reversed(POLICIES)), start=1):
        for mode in order:
            with tempfile.TemporaryDirectory(dir=args.work_dir) as scratch:
                writer.writerow(measure(args, Path(scratch), mode, iteration))
                sys.stdout.flush()


if __name__ == "__main__":
    main()
