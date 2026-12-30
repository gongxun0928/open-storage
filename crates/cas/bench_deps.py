"""Compare native Cargo, private targets, and registry dependency seeding on local main."""

import argparse
import json
import os
from pathlib import Path
import tempfile

from bench_cargo import ROOT, isolated_cache
from bench_curvine import Benchmark, BUILD, SCRIPT, du, edit, metrics
from bench_restore import measure


class DependencyBench(Benchmark):
    def configure(self, mode):
        self.mode = mode
        self.env["PATH"] = f"{ROOT / 'target/release'}:{os.environ['PATH']}"

    def target(self, tree):
        project = self.root / tree
        if self.mode == "cargo":
            return project / "target"
        result, _, _ = self.run(project, ["cargo", "cas", "status", "--json"])
        return next(Path(row["target"]) for row in json.loads(result.stdout)
                    if Path(row["workspace"]) == project)

    def record(self, tree, stage, elapsed, stdout, stderr):
        messages = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        assert messages[-1]["reason"] == "build-finished" and messages[-1]["success"]
        artifacts = [m for m in messages if m["reason"] == "compiler-artifact"]
        registry = [m for m in artifacts if m["package_id"].startswith("registry+")]
        assert registry
        target = self.target(tree)
        counters = metrics(stderr)
        if stage == "first" and self.mode == "share":
            assert ("deps_save_s" if tree == "A" else "deps_restore_s") in counters
            assert not any(m["fresh"] for m in artifacts if not m["package_id"].startswith("registry+"))
            if tree != "A":
                rocks = next(m for m in messages if m["reason"] == "build-script-executed"
                             and "#librocksdb-sys@" in m["package_id"])
                assert Path(rocks["out_dir"]).is_relative_to(target)
                assert f'native={rocks["out_dir"]}' in rocks["linked_paths"]
                head = self.root / "repo" / ".git" / "worktrees" / tree / "HEAD"
                assert any(str(head) in f.read_text() for f in
                           (target / "debug/build").glob("curvine-build-info-*/output"))
        elif stage != "reopen":
            assert not ({"deps_save_s", "deps_restore_s", "restore_s"} & counters.keys())
        else:
            assert "restore_s" in counters and "deps_restore_s" not in counters
        self.verify(self.root / tree, target)
        self.save("runs", mode=self.mode, tree=tree, stage=stage, wall_s=round(elapsed, 4),
                  artifacts=len(artifacts), rebuilt=sum(not m["fresh"] for m in artifacts),
                  registry=len(registry), registry_fresh=sum(m["fresh"] for m in registry),
                  deps_save_s=counters.get("deps_save_s", ""),
                  deps_restore_s=counters.get("deps_restore_s", ""),
                  own_restore_s=counters.get("restore_s", ""), target_bytes=du(target))

    def build(self, tree, stage):
        command = ["cargo"] if self.mode == "cargo" else ["cargo", "cas", "auto"]
        proc, start, end = self.run(self.root / tree, [*command, *BUILD])
        self.record(tree, stage, end - start, proc.stdout, proc.stderr)

    def space(self, stage):
        targets = [self.target(tree) for tree in "ABC"]
        active = sum(du(t) for t in targets if t.exists())
        control = du(targets[0].parents[2]) - active if self.mode != "cargo" else 0
        self.save("space", mode=self.mode, stage=stage, target_bytes=active, control_bytes=control,
                  store_bytes=du(self.store) if self.mode != "cargo" else 0,
                  sccache_bytes=du(self.root / "cache"))

    def first(self):
        if self.mode != "cargo":
            extra = ["--share-deps"] if self.mode == "share" else []
            self.run(self.root / "A", ["cargo", "cas", "enable", *extra, "--linker", SCRIPT])
        for tree in "BC":
            edit(self.root / tree, "server", "open")
        self.build("A", "first")
        source, target = self.root / "A", self.target("A")
        if self.mode == "share":
            # Make absolute donor paths unusable during both independent builds.
            target.rename(self.held / "A-target")
            source.rename(self.held / "A-src")
            assert not source.exists() and not target.exists()
        for tree in "BC":
            self.build(tree, "first")
        if self.mode == "share":
            (self.held / "A-src").rename(source)
            (self.held / "A-target").rename(target)
        self.space("first")

    def edits(self):
        for stage in ["idle", "server", "worker", "shared"]:
            for tree in "BC":
                if stage != "idle":
                    edit(self.root / tree, stage, stage)
                self.build(tree, stage)
        self.space("edited")

    def retire(self):
        def cas(*args):
            return self.run(self.root / "A", ["cargo", "cas", *args])
        cas("pin")
        cas("enable", "--share-deps", "--linker", SCRIPT, "--evict", "--idle", "0s")
        assert cas("sweep", "--dry-run")[0].stdout.count("candidate=") == 2
        proc, start, end = cas("sweep")
        assert proc.stdout.count("archived=") == 2
        self.save("sweep", wall_s=round(end - start, 4), store_bytes=du(self.store))
        cas("verify")
        self.space("archived")
        cas("enable", "--share-deps", "--linker", SCRIPT)
        self.build("B", "reopen")
        edit(self.root / "C", "server", "back")
        self.build("C", "reopen")
        self.space("reopened")

    def dependency_io(self):
        listing = self.run(self.root / "A", ["cargo", "cas", "list"])[0].stdout
        name, = [line.split()[0].split("=")[1] for line in listing.splitlines()
                 if line.startswith("snapshot=deps-")]
        for cold in [True, False]:
            with tempfile.TemporaryDirectory(dir=self.root) as temp:
                dest = Path(temp) / "target"
                row = measure(self.store, dest, 4, cold, snapshot=name)
                assert not (dest / "debug/curvine-server").exists()
                assert not (dest / "debug/incremental").exists()
                assert not list((dest / "debug/.fingerprint").glob("curvine-*"))
                assert list((dest / "debug/build").glob("librocksdb-sys-*/out/librocksdb.a"))
                self.save("dependency-io", **row)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    args.results.mkdir(parents=True)
    revision = None
    for mode in ["auto", "share", "cargo"]:
        with tempfile.TemporaryDirectory(dir=ROOT / "target", prefix="cas-deps.") as tmp:
            bench = DependencyBench(Path(tmp), args.results)
            bench.configure(mode)
            bench.prepare(args.source.resolve(strict=True))
            if revision and revision != bench.rev:
                raise ValueError("local main changed during the run")
            revision = bench.rev
            with isolated_cache(bench.env, bench.root / "cache"):
                bench.first()
                if mode == "cargo":
                    bench.edits()
            if mode == "cargo":
                continue
            # Repeat the measured restart, retaining the same on-disk cache.
            with isolated_cache(bench.env, bench.root / "cache"):
                bench.edits()
                if mode == "share":
                    bench.retire()
                    bench.dependency_io()


if __name__ == "__main__":
    main()
