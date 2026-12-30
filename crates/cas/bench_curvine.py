"""Measure native Cargo and cargo-cas on three disposable curvine-max main worktrees."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
import json
import mmap
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import threading
import time

from bench_cargo import ROOT, isolated_cache


BUILD = ["build", "--offline", "--locked", "-j", "40", "-p", "curvine-server",
         "--bin", "curvine-server", "--message-format=json"]
CAS = ["cargo", "cas", "--jobs", "12"]
LINKER = "CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER"
SCRIPT = "build/static-link-wrapper.sh"
CHANGES = {
    "server": ("curvine-server/src/bin/curvine-server.rs",
               "Print the component version in JSON format and exit"),
    "worker": ("curvine-worker/src/worker/worker_server.rs", "allocator: {}"),
    "shared": ("crates/common/curvine-config/src/worker_conf.rs",
               "hashbg.scrub.max_items_per_sec must be between 1 and 1000000"),
}
MODES = ("cargo", "cas")


def du(path):
    return int(subprocess.check_output(["du", "-s", "-B1", path]).split()[0])


def metrics(text):
    return dict(re.findall(r"(\w+)=([0-9.]+)", text))


def edit(project, kind, variant):
    name, marker = CHANGES[kind]
    original = subprocess.check_output(["git", "show", f"HEAD:{name}"], cwd=project, text=True)
    if original.count(marker) != 1:
        raise ValueError(f"Update benchmark marker in {name}")
    message = f"{marker} [casbench-{project.name}-{variant}]"
    (project / name).write_text(original.replace(marker, message))


class Benchmark:
    def __init__(self, root, results):
        self.root = root
        self.results = results
        self.held = root / "held"
        self.held.mkdir()
        self.store = root / "store"
        self.lock = threading.Lock()
        self.env = dict(os.environ, CARGO_NET_OFFLINE="true", SCCACHE_CLIENT_SIDE="1",
                        SCCACHE_DIR=str(root / "cache"))
        for key in ["CARGO_TARGET_DIR", "CARGO_BUILD_BUILD_DIR", LINKER]:
            self.env.pop(key, None)

    def save(self, name, **row):
        path = self.results / f"{name}.csv"
        with self.lock:
            new = not path.exists()
            with path.open("a", newline="") as stream:
                writer = csv.DictWriter(stream, row, lineterminator="\n")
                if new:
                    writer.writeheader()
                writer.writerow(row)
            print(name, *row.values(), flush=True)

    def run(self, project, cmd):
        env = dict(self.env, OPEN_CAS_STORE=str(self.store))
        start = time.monotonic()
        proc = subprocess.run(cmd, cwd=project, env=env, capture_output=True, text=True)
        end = time.monotonic()
        if proc.returncode:
            raise RuntimeError(f"{cmd}\n{proc.stderr[-3000:]}")
        return proc, start, end

    def prepare(self, source):
        repo = self.root / "repo"
        subprocess.run(["git", "clone", "--no-hardlinks", "--no-checkout",
                        "--branch", "main", source, repo],
                       check=True)
        self.rev = subprocess.check_output(["git", "rev-parse", "refs/heads/main"],
                                           cwd=repo, text=True).strip()
        (self.results / "revision.txt").write_text(self.rev + "\n")
        for tree in "ABC":
            project = self.root / tree
            subprocess.run(["git", "worktree", "add", "--detach", project, self.rev],
                           cwd=repo, check=True)
            proc, _, _ = self.run(project, ["cargo", "metadata", "--no-deps", "--locked",
                                            "--offline", "--format-version", "1"])
            meta = json.loads(proc.stdout)
            for field in ("target_directory", "build_directory"):
                if field in meta and Path(meta[field]) != project / "target":
                    raise ValueError(f"Unexpected {field} in {tree}")

    def verify(self, project, target):
        binary = target / "debug/curvine-server"
        version = json.loads(subprocess.check_output([binary, "--version-json"], cwd=project))
        commit = version["git_commit"]
        if len(commit) < 7 or not self.rev.startswith(commit):
            raise ValueError(f"Unexpected version {version}")
        help_text = subprocess.check_output([binary, "--help"], cwd=project, text=True)
        with binary.open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as buf:
            for kind, (name, _) in CHANGES.items():
                tags = re.findall(r"\[casbench-[ABC]-\w+\]", (project / name).read_text())
                for tag in tags:
                    if buf.find(tag.encode()) < 0 or (kind == "server" and tag not in help_text):
                        raise ValueError(f"Missing edit {tag} in {binary}")

    def trial(self, tree, stage, mode, restore=None):
        project = self.root / tree
        dest = project / "target"
        # Both modes build in the same canonical directory, with independent histories.
        suffix = f"{stage}-{mode}" if stage.startswith(("linker", "reopen")) else mode
        stash = self.held / f"{tree}-{suffix}"
        if dest.exists():
            raise FileExistsError(dest)
        if stash.exists():
            stash.rename(dest)
        cmd = ["cargo"]
        restored = None
        if mode == "cas":
            cmd = [*CAS, "--name", f"{tree}-{stage}"]
            if restore:
                cmd += ["--restore", restore]
        elif mode == "restore_cargo":
            restored = self.run(project, [*CAS, "restore", restore, "--target-dir", dest])
        proc, start, end = self.run(project, [*cmd, *BUILD])
        if restored:
            start = restored[1]
        messages = [json.loads(line) for line in proc.stdout.splitlines() if line.startswith("{")]
        artifacts = [m for m in messages if m["reason"] == "compiler-artifact"]
        if not artifacts or messages[-1]["reason"] != "build-finished" or not messages[-1]["success"]:
            raise RuntimeError("Incomplete Cargo output")
        m = metrics(restored[0].stderr if restored else proc.stderr)
        self.verify(project, dest)
        self.save("runs", worktree=tree, stage=stage, mode=mode, wall_s=round(end - start, 4),
                  artifacts=len(artifacts), rebuilt=sum(not a["fresh"] for a in artifacts),
                  restore_s=m.get("restore_s", ""), snapshot_s=m.get("snapshot_s", ""),
                  hashed=m.get("hashed_bytes", ""), added=m.get("added_pack_bytes", ""),
                  target_allocated=du(dest), store_allocated=du(self.store)
                  if mode != "cargo" and not stage.startswith("burst") else "", verified="yes")
        dest.rename(stash)
        return start, end

    def maintenance(self, action, *cmd, target=None):
        proc, start, end = self.run(self.root / "A", [*CAS, *cmd])
        stats, _, _ = self.run(self.root / "A", [*CAS, "stats"])
        m = metrics(stats.stdout)
        self.save("maintenance", action=action, wall_s=round(end - start, 4),
                  snapshots=m["snapshots"], snapshot_s=metrics(proc.stderr).get("snapshot_s", ""),
                  pack_bytes=m["pack_bytes"], store_allocated=du(self.store),
                  target_removed=target is not None and not target.exists())

    def open_trees(self):
        self.trial("A", "seed", "cargo")
        seed = self.root / "A" / "target"
        (self.held / "A-cargo").rename(seed)
        self.maintenance("seed", "--name", "seed", "archive", "--target-dir", seed)
        seed.rename(self.held / "A-cas")
        self.run(self.root / "A", [*CAS, "restore", "seed", "--target-dir", seed])
        seed.rename(self.held / "A-cargo")
        for tree, order in [("B", MODES), ("C", MODES[::-1])]:
            edit(self.root / tree, "server", "open")
            for mode in order:
                self.trial(tree, "open", mode, "seed")

        # Duplicate the initial, immutable seed in a separate store for the linker control.
        original = self.store
        self.store = self.root / "alt-store"
        self.run(self.root / "A", [*CAS, "init"])
        shutil.copytree(original / "seed", self.store / "seed")
        script = self.root / "A" / SCRIPT
        self.env[LINKER] = str(script)
        for tree, order in [("B", MODES[::-1]), ("C", MODES)]:
            if script.read_bytes() != (self.root / tree / SCRIPT).read_bytes():
                raise ValueError("Linker wrappers differ")
            for mode in order:
                self.trial(tree, "linker", mode, "seed")
        del self.env[LINKER]
        self.store = original

    def sizes(self, stage):
        sizes = {f"{m}_{t}": du(self.held / f"{t}-{m}") for m in MODES for t in "ABC"}
        self.save("sizes", stage=stage, **sizes, store=du(self.store), sccache=du(self.root / "cache"))

    def active(self):
        self.sizes("opened")
        for i, stage in enumerate(["idle", "server", "worker", "shared", "steady"]):
            for j, tree in enumerate("ABC"):
                if stage in CHANGES:
                    edit(self.root / tree, stage, stage)
                for mode in (MODES if (i + j) % 2 == 0 else MODES[::-1]):
                    self.trial(tree, stage, mode)
            self.sizes(stage)

        for stage, order in [("burst1", MODES), ("burst2", MODES[::-1])]:
            for tree in "ABC":
                edit(self.root / tree, "server", stage)
            for mode in order:
                with ThreadPoolExecutor(3) as pool:
                    jobs = [pool.submit(self.trial, tree, stage, mode) for tree in "ABC"]
                    spans = [job.result() for job in jobs]
                elapsed = max(end for _, end in spans) - min(start for start, _ in spans)
                self.save("parallel", stage=stage, mode=mode, build_wall_s=round(elapsed, 4))
            self.sizes(stage)

    def archive(self):
        self.maintenance("history", "stats")
        self.maintenance("history_compact", "compact")
        # Evaluate archive-on-idle separately, starting from plain Cargo's exact outputs.
        for policy, flags in [("raw", []), ("zstd", ["--zstd"])]:
            self.store = self.root / policy
            for tree in "BC":
                self.maintenance(f"{policy}_{tree}", *flags, "--name", tree,
                                 "archive", "--target-dir", self.held / f"{tree}-cargo")
        self.store = self.root / "latest"
        for tree in "BCA":
            target = self.held / f"{tree}-cargo"
            self.verify(self.root / tree, target)
            remove = ["--remove-target"] if tree != "A" else []
            self.maintenance(f"archive_{tree}", "--cdc", "--zstd", "--name", tree,
                             "archive", "--target-dir", target, *remove, target=target)
            if target.exists() == bool(remove):
                raise RuntimeError(f"Unexpected archive result for {tree}")
        self.maintenance("latest_verify", "verify")
        for tree, order in [("B", MODES[::-1]), ("C", MODES)]:
            if tree == "C":
                edit(self.root / tree, "server", "back")
            for mode in order:
                self.trial(tree, "reopen", mode, tree)
        # Restore once, then let plain Cargo handle active development.
        for tree in "BC":
            self.trial(tree, "reopen", "restore_cargo", tree)
        self.compare_codecs()

    def compare_codecs(self):
        # Use the same paths and edits to check whether compression affects reuse.
        for tree, order in [("B", ("zstd", "raw")), ("C", ("raw", "zstd"))]:
            for policy in order:
                self.store = self.root / policy
                self.trial(tree, f"reopen-{policy}", "restore_cargo", tree)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="local curvine-max repository")
    parser.add_argument("results", type=Path, help="new directory for CSV files")
    args = parser.parse_args()
    args.results.mkdir(parents=True)
    (ROOT / "target").mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="curvine-bench.", dir=ROOT / "target") as temp:
        bench = Benchmark(Path(temp), args.results)
        bench.prepare(args.source.resolve(strict=True))
        with isolated_cache(bench.env, bench.root / "cache"):
            bench.open_trees()
            bench.active()
            bench.archive()


if __name__ == "__main__":
    main()
