"""Compare active targets with opt-in compiler reuse and background publication."""

import argparse
import json
import mmap
import subprocess
import tempfile
from pathlib import Path

from bench_active import Active, digest, registry_outputs
from bench_cargo import ROOT, isolated_cache
from bench_curvine import BUILD, SCRIPT, edit, metrics


class Units(Active):
    def record(self, tree, stage, elapsed, stdout, stderr):
        if not self.optimized:
            return super().record(tree, stage, elapsed, stdout, stderr)
        messages = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        assert messages[-1]["reason"] == "build-finished" and messages[-1]["success"]
        artifacts = [m for m in messages if m["reason"] == "compiler-artifact"]
        registry = [m for m in artifacts if m["package_id"].startswith("registry+")]
        target = self.target(tree)
        self.verify(self.root / tree, target)
        if stage == "first":
            (self.root / f"{tree}.jsonl").write_text(stdout)
            rocks = next(
                m
                for m in messages
                if m["reason"] == "build-script-executed" and "#librocksdb-sys@" in m["package_id"]
            )
            out = Path(rocks["out_dir"])
            assert out.is_relative_to(target) and f"native={out}" in rocks["linked_paths"]
            assert (out / "librocksdb.a").is_file()
            head = self.root / "repo" / ".git" / "worktrees" / tree / "HEAD"
            assert any(
                str(head) in f.read_text()
                for f in (target / "debug/build").glob("curvine-build-info-*/output")
            )
            assert not list(out.glob("*.o"))
        fields = metrics(stderr)
        self.save(
            "runs",
            tree=tree,
            stage=stage,
            wall_s=round(elapsed, 4),
            artifacts=len(artifacts),
            rebuilt=sum(not m["fresh"] for m in artifacts),
            registry_fresh=sum(m["fresh"] for m in registry),
            local_hits=fields.get("local_hits", 0),
            local_misses=fields.get("local_misses", 0),
            restore_s=fields.get("deps_restore_s", ""),
            linked=fields.get("active_linked", 0),
            relinked=fields.get("active_relinked", 0),
            relinked_bytes=fields.get("relinked_bytes", 0),
        )
        for line in stderr.splitlines():
            if "reused=" in line:
                for crate in line.split("reused=")[1].split(","):
                    if crate:
                        self.save("hits", tree=tree, stage=stage, crate=crate)

    def run_case(self, optimized):
        self.optimized = optimized
        flags = ["--share-active", "--linker", SCRIPT]
        if optimized:
            flags += ["--share-local", "--trim-rocksdb", "--background-deps", "--rededup"]
        with isolated_cache(self.env, self.root / "cache"):
            self.run(self.root / "A", ["cargo", "cas", "enable", *flags])
            for tree in "ABC":
                if tree != "A":
                    edit(self.root / tree, "server", "open")
                proc, start, end = self.run(self.root / tree, ["cargo", "cas", "auto", *BUILD])
                if optimized and tree == "A":
                    print("foreground", end - start, proc.stderr[-400:], flush=True)
                    _, _, ready = self.run(self.root / tree, ["cargo", "cas", "wait-deps"])
                    log = (self.target(tree).parent / "publish.log").read_text()
                    print(log, flush=True)
                    m = metrics(log)
                    self.save(
                        "publish",
                        foreground_s=round(end - start, 4),
                        ready_s=round(ready - start, 4),
                        trim_count=m.get("rocks_trimmed", 0),
                        trim_bytes=m.get("rocks_bytes", 0),
                        trim_s=m.get("rocks_s", ""),
                        save_s=m.get("deps_save_s", ""),
                        publish_s=m.get("active_publish_s", ""),
                    )
                self.record(tree, "first", end - start, proc.stdout, proc.stderr)
            self.physical("first")
            for t in "ABC":
                self.build(t, "idle")
            self.parallel("local")
            edit(self.root / "B", "worker", "worker")
            self.build("B", "worker")
            self.physical("edited")
            if optimized:
                self.isolation()
                edit(self.root / "B", "worker", "again")
                self.build("B", "worker_again")
                self.cross_check()

    def cross_check(self):
        # An extra worktree is created only after recording all three-tree sizes.
        d = self.root / "D"
        subprocess.run(
            ["git", "worktree", "add", "--detach", d, self.rev], cwd=self.root / "repo", check=True
        )
        edit(d, "worker", "changed")
        edit(d, "server", "separate")
        proc, start, end = self.run(d, ["cargo", "cas", "auto", *BUILD])
        self.record("D", "changed_library", end - start, proc.stdout, proc.stderr)
        assert "curvine_worker-" not in next(
            line for line in proc.stderr.splitlines() if "reused=" in line
        )
        for t in "ABCD":
            with (
                (self.target(t) / "debug/curvine-server").open("rb") as f,
                mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as data,
            ):
                for tag in [b"casbench-D-changed", b"casbench-D-separate"]:
                    assert (data.find(tag) >= 0) == (t == "D")
        self.build("D", "changed_idle")
        (cfg,) = (self.target("D") / "debug/deps").glob("libcfg_if-*.rlib")
        suffix = cfg.stem.rsplit("-", 1)[1]
        (self.target("D") / "debug/.fingerprint" / f"cfg-if-{suffix}" / "lib-cfg_if").unlink()
        self.build("D", "relink")
        assert cfg.samefile(self.target("A") / "debug/deps" / cfg.name)
        self.build("D", "relink_idle")
        for t in "ABC":
            self.build(t, "final")
        print(self.run(d, ["cargo", "cas", "verify"])[0].stdout)

    def isolation(self):
        self.targets = {t: self.target(t) for t in "ABC"}
        a, b, c = self.targets.values()
        selected = registry_outputs(a, (self.root / "A.jsonl").read_text())
        assert selected and all((a / r).samefile(b / r) and (a / r).samefile(c / r) for r in selected)
        self.protected = {
            r: (digest(a / r), (a / r).stat().st_ino, (a / r).stat().st_mtime_ns) for r in selected
        }
        self.check_peers("edited")
        (cfg,) = [r for r in selected if r.name.startswith("libcfg_if-") and r.suffix == ".rlib"]
        suffix = cfg.stem.rsplit("-", 1)[1]
        assert b.is_relative_to(self.root / ".store.managed/targets")
        (b / "debug/.fingerprint" / f"cfg-if-{suffix}" / "lib-cfg_if").unlink()
        for stage in ["forced", "followup", "settled"]:
            self.build("B", stage)
            self.save("links", stage=stage, shared=sum((a / r).samefile(b / r) for r in selected))
        self.check_peers("forced")
        self.physical("forced")
        self.run(self.root / "A", ["cargo", "cas", "verify"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    args.results.mkdir(parents=True)
    revision = None
    for mode in ["base", "full"]:
        out = args.results / mode
        out.mkdir()
        with tempfile.TemporaryDirectory(dir=ROOT / "target", prefix="cas-units.") as tmp:
            b = Units(Path(tmp), out)
            b.configure("share")
            b.prepare(args.source.resolve(strict=True))
            if revision and revision != b.rev:
                raise ValueError("local main changed")
            revision = b.rev
            b.run_case(mode == "full")


if __name__ == "__main__":
    main()
