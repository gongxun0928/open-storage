"""Paired Cargo workloads in private workspaces. Does not change user sources."""

import argparse
import csv
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
MODES = ["cargo", "python", "native"]


def fixture(path):
    path.mkdir()
    (path / "src").mkdir()
    (path / "Cargo.toml").write_text(
        '[workspace]\n[package]\nname="cas-workload"\nversion="0.1.0"\nedition="2021"\n'
        f'[dependencies]\nopen-cas={{path={json.dumps(str(HERE))}}}\n'
    )
    shutil.copyfile(ROOT / "Cargo.lock", path / "Cargo.lock")
    edit(path, "initial")


def edit(project, label):
    (project / "src/main.rs").write_text(
        'fn main() {\n'
        '    if let Some(path) = std::env::args_os().nth(1) {\n'
        '        open_cas::Store::open(std::path::Path::new(&path), false)'
        '.unwrap().stats().unwrap();\n'
        '    }\n'
        f'    println!("{label}");\n'
        '}\n'
    )


@contextmanager
def isolated_cache(env, cache):
    # Each trial needs a fresh server. SCCACHE_DIR alone has no effect on
    # the storage of a daemon already running in the developer's session.
    with tempfile.TemporaryDirectory(dir="/tmp") as temp:
        socket = Path(temp) / "cache.sock"
        config = Path(temp) / "config"
        config.write_text(f'[cache.disk]\ndir = {json.dumps(str(cache))}\n')
        env.update(SCCACHE_SERVER_UDS=str(socket), SCCACHE_CONF=str(config),
                   RUSTC_WRAPPER=shutil.which("sccache") or "sccache")
        env.pop("SCCACHE_SERVER_PORT", None)
        subprocess.run(["sccache", "--start-server"], env=env, check=True,
                       stdout=subprocess.DEVNULL)
        try:
            assert socket.is_socket()
            yield
        finally:
            if socket.is_socket():
                subprocess.run(["sccache", "--stop-server"], env=env, check=True,
                               stdout=subprocess.DEVNULL)


def measure(args, base, mode, iteration, writer):
    project = base / "project"
    target = base / "target"
    store = base / "cas"
    cache = base / "sccache"
    fixture(project)
    env = dict(os.environ, CARGO_NET_OFFLINE="true", SCCACHE_DIR=str(cache),
               SCCACHE_CLIENT_SIDE="1", OPEN_CAS_STORE=str(store),
               PATH=f"{args.bin_dir}:{os.environ['PATH']}")
    # Do not let a user-level target override accidentally point into real builds.
    env.pop("CARGO_TARGET_DIR", None)
    env.pop("CARGO_BUILD_BUILD_DIR", None)

    def call(command):
        proc = subprocess.run(command, cwd=project, env=env, text=True, capture_output=True)
        if proc.returncode:
            raise RuntimeError(f"{command}\n{proc.stderr[-3000:]}")
        return proc

    call(["cargo", "metadata", "--offline", "--format-version", "1"])
    if mode != "cargo":
        call([args.bin_dir / "open-cas", "--store", store, "init"])
    flags = ["--release", "--locked", "--jobs", str(args.jobs), "--message-format=json"]

    def build(label, restore=False):
        if mode == "cargo":
            cmd = ["cargo", "build", "--target-dir", target, *flags]
        elif mode == "python":
            cmd = [sys.executable, HERE / "integrate.py", "--bin", args.bin_dir / "open-cas",
                   "--store", store, "--jobs", str(args.jobs), "cargo", label, "--target-dir", target]
            if restore:
                cmd += ["--restore", "edited"]
            cmd += ["--", "build", *flags]
        else:
            cmd = ["cargo", "cas", "--jobs", str(args.jobs), "--name", label]
            if restore:
                cmd += ["--restore", "edited"]
            cmd += ["build", "--target-dir", target, *flags]
        start = time.monotonic()
        result = call(cmd)
        seconds = time.monotonic() - start
        messages = [json.loads(line) for line in result.stdout.splitlines()]
        assert messages[-1]["reason"] == "build-finished" and messages[-1]["success"]
        artifacts = [x for x in messages if x["reason"] == "compiler-artifact"]
        fresh = sum(x["fresh"] for x in artifacts)
        assert artifacts and (not label.startswith("warm") or fresh == len(artifacts))
        metrics = dict(re.findall(r"(\w+)=([\d.]+)", result.stderr))
        if mode != "cargo":
            assert "added_pack_bytes" in metrics, result.stderr
        expected = "edited" if label in ("edited", "reopen") else "initial"
        assert call([target / "release/cas-workload"]).stdout.strip() == expected
        allocated = int(subprocess.check_output(["du", "-s", "-B1", target]).split()[0])
        cache_bytes = sum(p.stat().st_size for p in cache.rglob("*") if p.is_file())
        assert cache_bytes > 0, "sccache was not isolated"
        writer.writerow([iteration, mode, label, round(seconds, 5), len(artifacts), fresh,
                         metrics.get("hashed_bytes", ""), metrics.get("added_pack_bytes", ""),
                         allocated, cache_bytes])
        sys.stdout.flush()

    with isolated_cache(env, cache):
        build("cold")
        for i in range(1, 4):
            build(f"warm{i}")
        edit(project, "edited")
        build("edited")
        target.rename(base / "previous")
        build("reopen", restore=True)
        if mode != "cargo":
            call([args.bin_dir / "open-cas", "--store", store, "verify"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path, default=ROOT / "target")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--jobs", type=int, default=8)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    args.bin_dir = args.bin_dir.resolve()
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["round", "mode", "stage", "seconds", "artifacts", "fresh",
                     "hashed_bytes", "added_pack_bytes", "target_allocated", "cache_bytes"])
    for i in range(args.rounds):
        start = i % len(MODES)
        for mode in MODES[start:] + MODES[:start]:
            with tempfile.TemporaryDirectory(dir=args.work_dir.resolve()) as work:
                measure(args, Path(work), mode, i + 1, writer)
