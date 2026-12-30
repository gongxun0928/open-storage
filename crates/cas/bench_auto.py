"""Compare ordinary Cargo and managed targets using isolated local main worktrees."""
import argparse
import copy
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import tempfile

from bench_cargo import ROOT, isolated_cache
from bench_curvine import Benchmark, BUILD, SCRIPT, du, edit, metrics


class Managed(Benchmark):
    def configure(self):
        self.store = self.root / "managed"
        self.env["PATH"] = f"{ROOT / 'target/release'}:{os.environ['PATH']}"

    def cas(self, *args):
        return self.run(self.root / "A", ["cargo", "cas", *args])

    def states(self):
        result, _, _ = self.cas("status", "--json")
        return {Path(row["workspace"]).name: row for row in json.loads(result.stdout)}

    def enable(self, idle="24h"):
        self.cas("enable", "--evict", "--idle", idle, "--linker", SCRIPT)

    def managed_suite(self):
        self.configure()
        native = copy.copy(self)
        native.env = self.env.copy()
        self.native = native
        self.env["SCCACHE_DIR"] = str(self.root / "auto-cache")
        with isolated_cache(self.env, self.root / "auto-cache"), isolated_cache(native.env, self.root / "cache"):
            self.first_managed()
            self.paired()
            self.evict()
            self.reopen()

    def build(self, tree, stage, mode):
        if mode == "cargo":
            return self.native.trial(tree, stage, mode)
        project = self.root / tree
        run, start, end = self.run(project, ["cargo", "cas", "auto", *BUILD])
        dest = Path(self.states()[tree]["target"])
        self.verify(project, dest)
        data = [json.loads(line) for line in run.stdout.splitlines() if line.startswith("{")]
        assert data[-1]["reason"] == "build-finished" and data[-1]["success"]
        arts = [a for a in data if a["reason"] == "compiler-artifact"]
        m = metrics(run.stderr)
        assert arts and "snapshot_s" not in m
        assert ("restore_s" in m) == (stage == "reopen")
        self.save("runs", worktree=tree, stage=stage, mode=mode, wall_s=round(end - start, 4),
                  artifacts=len(arts), rebuilt=sum(not a["fresh"] for a in arts),
                  restore_s=m.get("restore_s", ""), snapshot_s="", hashed="", added="",
                  target_allocated=du(dest), store_allocated=du(self.store), verified="yes")
        return start, end

    def capacity(self, stage):
        states = self.states()
        targets = [Path(states[t]["target"]) for t in "ABC"]
        control = targets[0].parents[2]
        active = sum(du(t) for t in targets if t.exists())
        self.save("space", stage=stage, cargo=sum(du(self.held / f"{t}-cargo") for t in "ABC"),
                  active=active, management=du(control) - active, store=du(self.store),
                  cargo_sccache=du(self.root / "cache"), auto_sccache=du(self.root / "auto-cache"))

    def first_managed(self):
        self.enable()
        self.cas("pin")
        for tree in "ABC":
            self.build(tree, "first", "auto")
        self.capacity("opened")

    def paired(self):
        for i, stage in enumerate(["idle", "server", "worker", "shared", "steady"]):
            for j, tree in enumerate("ABC"):
                if stage in ("server", "worker", "shared"):
                    edit(self.root / tree, stage, stage)
                for mode in (["cargo", "auto"] if (i + j) % 2 == 0 else ["auto", "cargo"]):
                    self.build(tree, stage, mode)
        for stage, order in [("burst1", ["cargo", "auto"]), ("burst2", ["auto", "cargo"])]:
            for tree in "ABC":
                edit(self.root / tree, "server", stage)
            for mode in order:
                with ThreadPoolExecutor(3) as pool:
                    tasks = [pool.submit(self.build, t, stage, mode) for t in "ABC"]
                    spans = [task.result() for task in tasks]
                wall = max(b for a, b in spans) - min(a for a, b in spans)
                self.save("parallel", stage=stage, mode=mode, build_wall_s=round(wall, 4))
        self.capacity("active")

    def evict(self):
        assert not self.cas("list")[0].stdout.strip()
        self.enable("0s")
        assert self.cas("sweep", "--dry-run")[0].stdout.count("candidate=") == 2
        proc, start, end = self.cas("sweep")
        assert proc.stdout.count("archived=") == 2
        self.save("sweep", wall_s=round(end - start, 4), store_bytes=du(self.store))
        assert {k: v["state"] for k, v in self.states().items()} == {
            "A": "active", "B": "archived", "C": "archived"}
        self.capacity("archived")
        self.enable()
        self.cas("verify")

    def reopen(self):
        for tree, order in [("B", ("auto", "cargo")), ("C", ("cargo", "auto"))]:
            if tree == "C":
                edit(self.root / tree, "server", "back")
            for mode in order:
                self.build(tree, "reopen", mode)
        self.capacity("returned")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    args.results.mkdir(parents=True)
    with tempfile.TemporaryDirectory(dir=ROOT / "target", prefix="cas-p0.") as tmp:
        bench = Managed(Path(tmp), args.results)
        bench.prepare(args.source.resolve(strict=True))
        with isolated_cache(bench.env, bench.root / "cache"):
            for tree in "ABC":
                bench.trial(tree, "first", "cargo")
        bench.managed_suite()


if __name__ == "__main__":
    main()
