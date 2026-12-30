"""Compare an isolated huacnlee/cargo binary and cargo-cas on local main."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import mmap
import os
import re
from pathlib import Path
import shutil
import subprocess
import tempfile

from bench_active import digest
from bench_cargo import ROOT, isolated_cache
from bench_curvine import BUILD, CHANGES, LINKER, SCRIPT, du, edit, metrics
from bench_deps import DependencyBench

FLAGS = ["--share-incremental", "--coalesce", "--trim-rocksdb", "--background-deps",
         "--rededup", "--linker", SCRIPT, "--max-size", "50GiB"]


class Compare(DependencyBench):
    def setup(self, fork, transparent=False):
        self.transparent = transparent and not fork
        self.flags = FLAGS
        if transparent:
            # Force different timestamp seconds even on fast worktree creation.
            for i, t in enumerate("ABC"):
                for f in (self.root / t / "curvine-pd/console/public").rglob("*"):
                    if f.is_file():
                        os.utime(f, (1700000000 + i, 1700000000 + i))
        if self.transparent:
            self.flags = ["--transparent", "--share-native", "--deterministic-assets",
                          "curvine_pd=curvine-pd/console/public", *FLAGS]
        home = self.root / "home"
        cargo = home / ".cargo"
        cargo.mkdir(parents=True)
        cache = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo"))
        for f in ("registry", "git", "config.toml", "config"):
            if (cache / f).exists():
                subprocess.run(["cp", "-a", (cache / f).resolve(), cargo / f], check=True)
        tools = Path(subprocess.check_output(["rustup", "which", "--toolchain", "1.98", "rustc"],
                                             text=True).strip()).parent
        self.configure("cargo" if fork else "cas")
        self.env.update(HOME=str(home), CARGO_HOME=str(cargo), RUSTC=str(tools / "rustc"),
                        RUSTDOC=str(tools / "rustdoc"), CARGO_FORK_AUTO_UPDATE="0",
                        RUSTUP_HOME=os.environ.get("RUSTUP_HOME", str(Path.home() / ".rustup")),
                        PATH=f"{tools}:{self.env['PATH']}")
        self.env.pop("CARGO", None)
        self.env.pop("CARGO_CACHE_HOME", None)
        self.command = [str(fork)] if fork else ["cargo", "cas", "auto"]
        if self.transparent:
            shim = self.root / "shim"
            self.run(self.root / "A", ["cargo", "cas", "setup", "--bin-dir", shim])
            self.env.update(PATH=f"{shim}:{self.env['PATH']}", OPEN_CAS_EXPLAIN="1")
            self.command = ["cargo"]
        if fork:
            # The project sets a workspace-relative linker. Supply one immutable
            # path with the same bytes for all three trees, as --linker does.
            linker = self.root / "linker"
            shutil.copy2(self.root / "A" / SCRIPT, linker)
            assert all((self.root / t / SCRIPT).read_bytes() == linker.read_bytes() for t in "BC")
            self.env[LINKER] = str(linker)
        versions = [self.run(self.root / "A", [program, "-V"])[0].stdout.strip()
                    for program in (self.command[0], "rustc")]
        if fork and "huacnlee/cargo" not in versions[0]:
            raise ValueError("expected the huacnlee/cargo release binary")
        if not fork:
            executable = Path(shutil.which("cargo-cas", path=self.env["PATH"]))
            if executable != ROOT / "target/release/cargo-cas":
                raise ValueError("build the release cargo-cas executable first")
        print(*versions, sep="\n", flush=True)
        (self.results / "versions.txt").write_text("\n".join(versions) + "\n")

    def verify(self, project, target):
        if self.transparent:
            target = project / "target"
        super().verify(project, target)
        # Check both missing and unexpected markers, including the shared
        # Worker change with B's marker intentionally present in C.
        pattern = rb"\[casbench-[ABC]-\w+\]"
        expected = set()
        for name, _ in CHANGES.values():
            expected.update(re.findall(pattern, (project / name).read_bytes()))
        with (target / "debug/curvine-server").open("rb") as f, mmap.mmap(
                f.fileno(), 0, access=mmap.ACCESS_READ) as buf:
            assert set(re.findall(pattern, buf)) == expected, (project, expected)

    def size(self, stage):
        if self.mode == "cargo":
            paths = [self.root / "home/.cargo/targets", *(self.target(t) for t in "ABC")]
        else:
            paths = [self.root / ".store.managed", self.store]
        if self.transparent:
            paths.extend(self.root / t / "target" for t in "ABC")
        output = subprocess.check_output(["du", "-sc", "-B1", *paths], text=True)
        self.save("space", stage=stage, total_bytes=int(output.splitlines()[-1].split()[0]),
                  cache_bytes=du(self.root / "cache"),
                  store_bytes=du(self.store) if self.mode == "cas" else 0)

    def trial(self, trees, stage):
        with ThreadPoolExecutor(len(trees)) as pool:
            jobs = {t: pool.submit(self.run, self.root / t, [*self.command, *BUILD]) for t in trees}
            runs = {t: f.result() for t, f in jobs.items()}
        if len(trees) > 1:
            span = max(r[2] for r in runs.values()) - min(r[1] for r in runs.values())
            self.save("parallel", stage=stage, seconds=round(span, 4))
        for t, (p, start, end) in runs.items():
            (self.root / f"{stage}-{t}.log").write_text(p.stderr)
            (self.root / f"{stage}-{t}.jsonl").write_text(p.stdout)
            rows = [json.loads(s) for s in p.stdout.splitlines() if s.startswith("{")]
            assert rows[-1]["reason"] == "build-finished" and rows[-1]["success"]
            arts = [a for a in rows if a["reason"] == "compiler-artifact"]
            reg = [a for a in arts if a["package_id"].startswith("registry+")]
            m = metrics(p.stderr)
            if self.transparent:
                hits = next((line.split("reused=")[-1] for line in p.stderr.splitlines()
                             if "reused=" in line), "")
                self.save("reuse", tree=t, stage=stage, active_linked=m.get("active_linked", 0),
                          active_linked_bytes=m.get("active_linked_bytes", 0),
                          incremental_private=m.get("incremental_private", 0),
                          **{f"reused_{s}": int(f"curvine_{s}-" in hits)
                             for s in ("pd", "worker", "server")})
            ready = end
            if stage == "first" and t == "A" and self.mode == "cas":
                _, _, ready = self.run(self.root / t, ["cargo", "cas", "wait-deps"])
            self.verify(self.root / t, self.target(t))
            self.save("runs", tree=t, stage=stage, wall_s=round(end-start, 4),
                      ready_s=round(ready-start, 4), rebuilt=sum(not a["fresh"] for a in arts),
                      registry_rebuilt=sum(not a["fresh"] for a in reg),
                      **{k: m.get(k, 0) for k in ("local_hits", "local_misses",
                         "unit_waits", "incremental_warm", "deps_restore_s")})

    def archives(self):
        base = self.root / (".store.managed" if self.mode == "cas" else "home/.cargo/targets")
        seen = set()
        for file in sorted(base.rglob("librocksdb.a")):
            m = file.lstat()
            if (m.st_dev, m.st_ino) not in seen:
                seen.add((m.st_dev, m.st_ino))
                self.save("archives", copy=len(seen), allocated_bytes=m.st_blocks * 512,
                          sha256=digest(file).hex())

        if not seen:
            (self.results / "archives.csv").write_text("copy,allocated_bytes,sha256\n")

    def inputs(self):
        for t in "BC":
            profile = self.target(t) / "debug"
            generated, = (profile / "build").glob("curvine-pd-*/out/protos/curvine.pd.journal.rs")
            hashes = {}
            for crate in ("pd", "worker", "server"):
                meta, = (profile / "deps").glob(f"libcurvine_{crate}-*.rmeta")
                hashes[crate] = digest(meta).hex()
            stderr = (self.root / f"both-{t}.log").read_text()
            reused = next(line.split("reused=")[1] for line in stderr.splitlines()
                          if "reused=" in line)
            self.save("inputs", tree=t, generated_pd=digest(generated).hex(), **hashes,
                      reused=reused)

    def pressure(self):
        # Apply pressure only after all timed runs, inside this disposable store.
        root = self.root / "A"
        sweep = ["cargo", "cas", "sweep"]
        before = self.run(root, [*sweep, "--dry-run"])[0].stdout
        limit = int(metrics(before)["before_bytes"]) - 256 * 1024**2
        self.run(root, ["cargo", "cas", "enable", *self.flags[:-1], str(limit)])
        plan = self.run(root, [*sweep, "--dry-run"])[0].stdout
        out, start, end = self.run(root, sweep)
        m = metrics(out.stdout)
        assert int(m["after_bytes"]) <= limit and "incremental=" in plan
        self.save("budget", before_bytes=m["before_bytes"], limit_bytes=limit,
                  after_bytes=m["after_bytes"], seconds=round(end-start, 4),
                  removed=out.stdout.count("incremental="))
        for t in "ABC":
            self.verify(self.root / t, self.target(t))
        self.run(root, ["cargo", "cas", "verify"])
        self.size("pressure")

    def measure(self, pressure=True):
        if self.mode == "cas":
            self.run(self.root / "A", ["cargo", "cas", "enable", *self.flags])
        for t in "ABC":
            if t != "A":
                edit(self.root / t, "server", "open")
            self.trial(t, "first")
        self.size("first")
        for t in "ABC":
            self.trial(t, "idle")
        for t in "BC":
            edit(self.root / t, "server", "local")
        self.trial("BC", "local")
        for stage in ("worker", "again", "third"):
            edit(self.root / "B", "worker", stage)
            self.trial("B", stage)
        self.size("edited")
        # Both worktrees now request exactly the same new Worker source.
        edit(self.root / "B", "worker", "both")
        file = CHANGES["worker"][0]
        shutil.copyfile(self.root / "B" / file, self.root / "C" / file)
        self.trial("BC", "both")
        for t in "ABC":
            self.trial(t, "settled")
        self.size("both")
        self.archives()
        if self.mode == "cas":
            self.inputs()
            if pressure:
                self.pressure()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path)
    p.add_argument("results", type=Path)
    p.add_argument("--fork", type=Path, help="Use this fork binary instead of cargo cas auto")
    p.add_argument("--keep", type=Path, help="Use a new directory and retain the targets for inspection")
    p.add_argument("--transparent", action="store_true",
                   help="Force distinct asset mtimes in both arms and use the PATH proxy in the CAS arm")
    args = p.parse_args()
    args.results.mkdir(parents=True)
    with tempfile.TemporaryDirectory(dir=ROOT / "target", prefix="cas-compare.") as tmp:
        if args.keep:
            args.keep.mkdir()
        b = Compare((args.keep or Path(tmp)).resolve(), args.results)
        b.prepare(args.source.resolve(strict=True))
        b.setup(args.fork.resolve(strict=True) if args.fork else None, args.transparent)
        with isolated_cache(b.env, b.root / "cache"):
            b.measure()


if __name__ == "__main__":
    main()
