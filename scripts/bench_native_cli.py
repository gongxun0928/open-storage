"""Measure whole build-put / build-restore invocations against fresh local services."""

import argparse
import csv
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

from native_process import NativeProcesses, raft_address


def sample(lane, server, client, limit, count):
    processes = NativeProcesses()
    local = "127.0.0.1:0"
    tool = client / "examples/native_ctl"
    if not tool.exists():
        tool = client / "native_ctl"

    def ctl(role, *args):
        return subprocess.run(
            [tool, meta, *args],
            env=processes.env(role),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            check=True,
            timeout=30,
        ).stdout

    with tempfile.TemporaryDirectory(dir=lane) as tmp:
        root = Path(tmp)
        src, dst = root / "src", root / "out"
        (src / "deps").mkdir(parents=True)
        for i in range(count):
            (src / f"deps/file-{i:06}").write_bytes(
                i.to_bytes(8, "little") + bytes([i % 251]) * (4096 - 8)
            )
        name = "cargo/debug"
        request = str(uuid.uuid4())
        metadata = [server / "native-meta", root / "meta", local, raft_address(), "8"]
        with processes.service(metadata, processes.roles) as (_, meta):
            mount = ctl("ADMIN", "format")
            volume = [server / "native-data", root / "volume", local, meta, str(limit)]
            with processes.service(volume, ("NODE", "SIGNING"), mount) as (_, data):
                t0 = time.perf_counter_ns()
                result = ctl("CLIENT", "build-put", data, name, "0", request, src)
                t1 = time.perf_counter_ns()
                ctl("CLIENT", "build-restore", data, name, dst)
                t2 = time.perf_counter_ns()
        if result.strip() != b"Published":
            raise ValueError("build was not published")

        def files(directory):
            return {p.relative_to(directory) for p in directory.rglob("*") if p.is_file()}

        paths = files(src)
        if len(paths) != count or files(dst) != paths:
            raise ValueError("wrong file set")
        for path in paths:
            if (src / path).read_bytes() != (dst / path).read_bytes():
                raise ValueError(f"readback mismatch in {path}")
        segments = sum(p.stat().st_size for p in (root / "volume/segments").glob("*/*"))
        return t1 - t0, t2 - t1, segments


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lane", type=Path, help="scratch directory on the target disk")
    parser.add_argument("before", type=Path, help="baseline release directory")
    parser.add_argument("after", type=Path, help="candidate release directory")
    parser.add_argument("--rounds", type=int, default=6)
    args = parser.parse_args()
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["round", "variant", "limit", "count", "put_ns", "restore_ns", "segment_bytes"])
    for r in range(1, args.rounds + 1):
        variants = [("before", args.before), ("after", args.after)]
        if r % 2 == 0:
            variants.reverse()
        limits = [1, 8, 32]
        idx = (r - 1) % len(limits)
        for limit in limits[idx:] + limits[:idx]:
            for label, release in variants:
                times = sample(args.lane, release, release, limit, 1024)
                writer.writerow([r, label, limit, 1024, *times])
                sys.stdout.flush()


if __name__ == "__main__":
    main()
