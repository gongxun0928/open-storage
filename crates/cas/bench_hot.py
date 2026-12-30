"""Compare Cargo, --share-deps and --share-active in disposable main worktrees."""
import argparse
from pathlib import Path
import tempfile

from bench_active import Active, digest, registry_outputs
from bench_cargo import ROOT, isolated_cache
from bench_curvine import SCRIPT, du, edit, metrics


class HotBench(Active):
    def physical(self, stage):
        if self.mode != "cargo":
            return super().physical(stage)
        targets = sum(du(self.target(t)) for t in "ABC")
        self.save("physical", stage=stage, managed_bytes=targets, store_bytes=0,
                  total_bytes=targets, cache_bytes=du(self.root / "cache"))

    def record(self, tree, stage, elapsed, stdout, stderr):
        super().record(tree, stage, elapsed, stdout, stderr)
        if stage == "first":
            (self.root / f"{tree}.jsonl").write_text(stdout)
        if stage in ("first", "reopen") and self.mode != "cargo":
            values = metrics(stderr)
            self.save("pool", tree=tree, stage=stage, published=values.get("active_published", 0),
                      publish_s=values.get("active_publish_s", ""), linked=values.get("active_linked", 0),
                      linked_bytes=values.get("active_linked_bytes", 0),
                      promoted=values.get("active_promoted", 0))

    def run_case(self, active):
        with isolated_cache(self.env, self.root / "cache"):
            if self.mode != "cargo":
                self.run(self.root / "A", ["cargo", "cas", "enable", "--linker", SCRIPT,
                                          "--share-active" if active else "--share-deps"])
            for t in "ABC":
                if t != "A":
                    edit(self.root / t, "server", "open")
                self.build(t, "first")
            self.physical("first")
            for t in "ABC":
                self.build(t, "idle")
            self.parallel("local")
            edit(self.root / "B", "worker", "worker")
            self.build("B", "worker")
            self.physical("edited")
            if active:
                self.validate_pool()

    def validate_pool(self):
        self.targets = {t: self.target(t) for t in "ABC"}
        a, b, c = self.targets.values()
        selected = registry_outputs(a, (self.root / "A.jsonl").read_text())
        assert selected and all((a / r).samefile(b / r) and (a / r).samefile(c / r)
                                and (a / r).stat().st_nlink == 4 for r in selected)
        self.protected = {r: (digest(a / r), (a / r).stat().st_ino, (a / r).stat().st_mtime_ns)
                          for r in selected}
        self.check_peers("local")
        cfg = [r for r in selected if r.name.startswith("libcfg_if-")]
        assert len(cfg) == 2 and b.is_relative_to(self.root / ".store.managed/targets")
        for r in cfg:
            if r.suffix == ".rlib":
                suffix = r.stem.rsplit("-", 1)[1]
                (b / "debug/.fingerprint" / f"cfg-if-{suffix}" / "lib-cfg_if").unlink()
        self.build("B", "forced")
        assert all(not (a / r).samefile(b / r) for r in cfg)
        self.check_peers("forced")
        self.physical("forced")
        self.build("B", "after_forced")
        for t in "AB":
            self.run(self.root / t, ["cargo", "cas", "pin"])
        self.run(self.root / "A", ["cargo", "cas", "enable", "--share-active", "--linker",
                                  SCRIPT, "--evict", "--idle", "0s"])
        p, start, end = self.run(self.root / "A", ["cargo", "cas", "sweep"])
        assert p.stdout.count("archived=") == 1 and not c.exists()
        self.save("retire", tree="C", seconds=round(end-start, 4))
        self.physical("archived")
        self.run(self.root / "A", ["cargo", "cas", "enable", "--share-active", "--linker", SCRIPT])
        self.build("C", "reopen")
        self.check_peers("reopened")
        self.physical("reopened")
        self.sharing_after_rebuild()

    def sharing_after_rebuild(self):
        a, b, c = (self.target(t) for t in "ABC")
        selected = registry_outputs(a, (self.root / "A.jsonl").read_text())
        assert all((a / r).samefile(c / r) for r in selected)
        shared = {r for r in selected if (a / r).samefile(b / r)}
        for state, files in [("shared", shared), ("detached", selected - shared)]:
            self.save("links", tree="B", state=state, files=len(files),
                      original_bytes=sum((a / r).stat().st_size for r in files))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    args.results.mkdir(parents=True)
    revision = None
    for mode in ["cargo", "baseline", "active"]:
        out = args.results / mode
        out.mkdir()
        with tempfile.TemporaryDirectory(dir=ROOT / "target", prefix="cas-hot.") as tmp:
            bench = HotBench(Path(tmp), out)
            bench.configure("cargo" if mode == "cargo" else "share")
            bench.prepare(args.source.resolve(strict=True))
            if revision and bench.rev != revision:
                raise ValueError("local main changed during measurement")
            revision = bench.rev
            bench.run_case(mode == "active")


if __name__ == "__main__":
    main()
