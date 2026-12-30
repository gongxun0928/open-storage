"""Measure recovery of a private, single-snapshot cargo-cas store on Linux."""
import argparse
import csv
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tempfile
import time

from bench_cargo import ROOT, isolated_cache
from bench_curvine import Benchmark, du, edit


def files(root):
    for parent, dirs, names in os.walk(root):
        for name in names:
            p = Path(parent) / name
            if stat.S_ISREG(p.lstat().st_mode):
                yield p


def prepare_cache(store, cold):
    for path in files(store):
        with path.open("rb") as f:
            if cold:
                os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            else:
                while f.read(1 << 20):
                    pass


def measure(store, dest, jobs, cold, snapshot="stable"):
    prepare_cache(store, cold)
    cmd = ["cargo-cas", "--store", store, "--jobs", str(jobs), "restore",
           snapshot, "--target-dir", dest]
    before = shutil.disk_usage(dest.parent).free
    peak = 0
    start = time.monotonic()
    with subprocess.Popen(cmd) as p:
        while not os.waitid(os.P_PID, p.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT):
            peak = max(peak, before - shutil.disk_usage(dest.parent).free)
            time.sleep(0.01)
        elapsed = time.monotonic() - start
        _, status, usage = os.wait4(p.pid, 0)
        p.returncode = os.waitstatus_to_exitcode(status)
        if p.returncode:
            raise RuntimeError(f"restore exited {p.returncode}")
    peak = max(peak, before - shutil.disk_usage(dest.parent).free)
    # Time the remaining per-file flush separately. The CLI returns earlier.
    start = time.monotonic()
    for path in files(dest):
        with path.open("rb") as f:
            os.fsync(f.fileno())
    flush = time.monotonic() - start
    cpu = usage.ru_utime + usage.ru_stime
    if snapshot == "stable":
        subprocess.run(["cmp", dest / "debug/curvine-server",
                        store.parent / "held/original/debug/curvine-server"], check=True)
    return dict(cache="cold" if cold else "warm", jobs=jobs, wall_s=round(elapsed, 4),
                cpu_s=round(cpu, 4), avg_cores=round(cpu / elapsed, 3), rss_kib=usage.ru_maxrss,
                read_bytes=usage.ru_inblock * 512, write_bytes=usage.ru_oublock * 512,
                file_sync_s=round(flush, 4),
                store_bytes=du(store), target_bytes=du(dest),
                volume_peak_delta_bytes=peak)


def run_benchmark(root, source, results):
    bench = Benchmark(root, results)
    bench.prepare(source)
    with isolated_cache(bench.env, root / "cache"):
        for stage in ["seed", "server", "worker", "shared", "burst2"]:
            if stage != "seed":
                edit(root / "A", "server" if stage == "burst2" else stage, stage)
            bench.trial("A", stage, "cargo")
        target = root / "A" / "target"
        (bench.held / "A-cargo").rename(target)
        bench.maintenance("compress", "--cdc", "--zstd", "--name", "stable",
                          "archive", "--target-dir", target)
        bench.maintenance("verify", "verify")
        target.rename(bench.held / "original")

    with (results / "restore.csv").open("x") as output:
        writer = None
        for cold, jobs in [(True, 4), (False, 12), (True, 2), (False, 2), (True, 12), (False, 4)]:
            with tempfile.TemporaryDirectory(dir=root) as name:
                row = measure(bench.store, Path(name) / "target", jobs, cold)
                if writer is None:
                    writer = csv.DictWriter(output, row, lineterminator="\n")
                    writer.writeheader()
                writer.writerow(row)
                print(row, flush=True)
                output.flush()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="local curvine-max repository on main")
    parser.add_argument("results", type=Path, help="new directory for CSV files")
    args = parser.parse_args()
    args.results.mkdir(parents=True)
    (ROOT / "target").mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="cas-restore.", dir=ROOT / "target") as name:
        run_benchmark(Path(name), args.source.resolve(strict=True), args.results)


if __name__ == "__main__":
    main()
