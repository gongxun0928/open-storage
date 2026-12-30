"""Test a shared read-only target in a throwaway Linux mount namespace."""

import argparse
import csv
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

from bench_cargo import ROOT, edit, fixture, isolated_cache


def size(path):
    return int(subprocess.check_output(["du", "-s", "-B1", path]).split()[0])


def run(args, root):
    env = dict(os.environ, CARGO_NET_OFFLINE="true", SCCACHE_CLIENT_SIDE="1",
               OPEN_CAS_STORE=str(root / "cas"), SCCACHE_DIR=str(root / "cache"),
               PATH=f"{args.bin_dir}:{os.environ['PATH']}")
    env.pop("CARGO_TARGET_DIR", None)
    env.pop("CARGO_BUILD_BUILD_DIR", None)
    project = root / "source"
    fixture(project)
    lower = root / "lower"
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["layout", "checkout", "stage", "setup_s", "build_s", "artifacts",
                     "fresh", "private_bytes", "base_bytes"])

    def call(cmd, cwd=project):
        proc = subprocess.run(cmd, env=env, cwd=cwd, capture_output=True, text=True)
        if proc.returncode:
            raise RuntimeError(f"{cmd}\n{proc.stderr[-2000:]}")
        return proc.stdout

    def build(src, target, save=False):
        cmd = ["cargo", "cas", "--name", "seed"] if save else ["cargo"]
        start = time.monotonic()
        out = call([*cmd, "build", "--locked", "--release", "--target-dir", target, "-j",
                    str(args.jobs), "--message-format=json"], src)
        elapsed = time.monotonic() - start
        artifacts = [msg for msg in map(json.loads, out.splitlines())
                     if msg["reason"] == "compiler-artifact"]
        return round(elapsed, 5), len(artifacts), sum(a["fresh"] for a in artifacts)

    with isolated_cache(env, root / "cache"), ExitStack() as mounts:
        call(["cargo", "metadata", "--offline", "--format-version", "1"])
        build(project, root / "original", save=True)
        call(["cargo", "cas", "restore", "seed", "--target-dir", lower])
        baseline = size(lower)
        targets = {}
        for idx in range(1, 4):
            for layout in (["xfs", "overlay"] if idx % 2 else ["overlay", "xfs"]):
                trial = root / f"{layout}-{idx}"
                trial.mkdir()
                src = trial / "src"
                shutil.copytree(project, src)
                target = trial / "target"
                upper, work = trial / "upper", trial / "work"
                start = time.monotonic()
                if layout == "overlay":
                    for path in [target, upper, work]:
                        path.mkdir()
                    opts = f"userxattr,lowerdir={lower},upperdir={upper},workdir={work}"
                    call(["mount", "-t", "overlay", "overlay", "-o", opts, target])
                    mounts.callback(subprocess.run, ["umount", target], check=True)
                else:
                    call(["cp", "-a", "--reflink=never", lower, target])
                setup = round(time.monotonic() - start, 5)
                for stage in ["warm", "edited"]:
                    if stage == "edited":
                        edit(src, f"edit{idx}")
                    result = build(src, target)
                    expected = "initial" if stage == "warm" else f"edit{idx}"
                    assert call([target / "release/cas-workload"]).strip() == expected
                    private = size(target) if layout == "xfs" else size(upper) + size(work)
                    writer.writerow([layout, idx, stage, setup if stage == "warm" else "",
                                     *result, private, baseline if layout == "overlay" else 0])
                    sys.stdout.flush()
                targets[target] = expected
        for target, expected in targets.items():
            assert call([target / "release/cas-workload"]).strip() == expected
        call(["diff", "--no-dereference", "-qr", lower, root / "original"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--work-dir", type=Path, default=ROOT / "target")
    parser.add_argument("--jobs", type=int, default=8)
    args = parser.parse_args()
    args.bin_dir = args.bin_dir.resolve()
    if os.geteuid() != 0:
        sys.exit("run with unshare --user --map-root-user --mount --propagation private")
    with tempfile.TemporaryDirectory(dir=args.work_dir.resolve()) as tmp:
        run(args, Path(tmp))
