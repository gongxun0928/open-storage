"""Study manual physical sharing on three disposable curvine-max main worktrees.

Never run the experiment on existing targets. Use bench_hot.py to exercise
the integrated, opt-in cargo-cas implementation.
"""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import stat
import subprocess
import tempfile
import time

from bench_cargo import ROOT, isolated_cache
from bench_curvine import BUILD, SCRIPT, du, edit
from bench_deps import DependencyBench


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.digest()


def registry_outputs(target, messages):
    """Only Cargo-reported library outputs. No traversal into build or incremental."""
    paths = set()
    for line in messages.splitlines():
        m = json.loads(line)
        if m["reason"] != "compiler-artifact" or not m["package_id"].startswith("registry+"):
            continue
        for filename in m["filenames"]:
            path = Path(filename)
            if (path.parent == target / "debug/deps" and path.suffix in {".rlib", ".rmeta", ".so"}
                    and path.resolve(strict=True) == path and stat.S_ISREG(path.lstat().st_mode)):
                paths.add(path.relative_to(target))
    return paths


def validate_members(archive):
    """Confirm every regular object file is present byte-for-byte in the local archive."""
    names = subprocess.check_output(["ar", "t", archive], text=True).splitlines()
    objects = {p.name: p for p in archive.parent.glob("*.o")}
    if len(set(names)) != len(names) or not names or set(names) != objects.keys():
        raise ValueError("Unexpected librocksdb.a layout")
    with subprocess.Popen(["ar", "p", archive], stdout=subprocess.PIPE) as proc:
        for name in names:
            obj = objects[name]
            if obj.resolve(strict=True) != obj or obj.stat().st_nlink != 1:
                raise ValueError(obj)
            with obj.open("rb") as f:
                for block in iter(lambda: f.read(1024 * 1024), b""):
                    if proc.stdout.read(len(block)) != block:
                        raise ValueError(f"Archive member mismatch: {name}")
        if proc.stdout.read(1) or proc.wait():
            raise ValueError("Unexpected archive contents")
    return list(objects.values())


def native_probe(bench):
    # Use independent disposable bytes, never real native libraries.
    folder = bench.root / "ar-probe"
    folder.mkdir()
    a, b = folder / "A.a", folder / "B.a"
    src, obj = folder / "probe.c", folder / "probe.o"
    for i, mode in enumerate(["init", "writable", "read_only", "private_copy"]):
        src.write_text(f"int value(void) {{ return {i}; }}\n")
        subprocess.run(["cc", "-c", src, "-o", obj], check=True)
        if mode == "init":
            subprocess.run(["ar", "crs", a, obj], check=True)
            os.link(a, b)
            continue
        if mode == "read_only":
            a.chmod(0o400)
        if mode == "private_copy":
            tmp = folder / "private"
            shutil.copyfile(b, tmp)
            tmp.replace(b)
        before = digest(a)
        result = subprocess.run(["ar", "crs", b, obj], capture_output=True)
        bench.save("ar", case=mode, returncode=result.returncode, changed_peer=digest(a) != before,
                   same_inode=a.samefile(b))
    if a.samefile(b) or digest(a) != before or result.returncode:
        raise ValueError("Private copy isolation failed")


def placement(bench, source, selected):
    """Cost of materializing an already-verified, warm file set, outside Cargo."""
    managed = bench.root / ".store.managed"
    for mode in ["copy", "link", "link", "copy"]:
        baseline = du(managed)
        with tempfile.TemporaryDirectory(dir=managed) as tmp:
            paths = [(source / r, Path(tmp) / r.name) for r in sorted(selected)]
            place = os.link if mode == "link" else shutil.copy2
            writes = resource.getrusage(resource.RUSAGE_SELF).ru_oublock
            start = time.monotonic()
            for src, dest in paths:
                place(src, dest)
            seconds = time.monotonic() - start
            writes = resource.getrusage(resource.RUSAGE_SELF).ru_oublock - writes
            for src, dest in paths:
                if src.samefile(dest) != (mode == "link") or src.stat().st_size != dest.stat().st_size:
                    raise ValueError(dest)
            bench.save("placement", mode=mode, files=len(paths), seconds=round(seconds, 4),
                       extra_bytes=du(managed) - baseline, write_bytes=writes * 512)


class Active(DependencyBench):
    def initial(self):
        self.run(self.root / "A", ["cargo", "cas", "enable", "--share-deps", "--linker", SCRIPT])
        for t in "ABC":
            if t != "A":
                edit(self.root / t, "server", "open")
            proc, start, end = self.run(self.root / t, ["cargo", "cas", "auto", *BUILD])
            (self.root / f"{t}.jsonl").write_text(proc.stdout)
            self.record(t, "first", end - start, proc.stdout, proc.stderr)
        self.space("first")

    def physical(self, stage):
        # One traversal counts each (device, inode) once across all targets.
        managed = du(self.root / ".store.managed")
        store = du(self.store)
        self.save("physical", stage=stage, managed_bytes=managed, store_bytes=store,
                  total_bytes=managed + store, cache_bytes=du(self.root / "cache"))

    def link_rust(self):
        start = time.monotonic()
        sets = [registry_outputs(target, (self.root / f"{t}.jsonl").read_text())
                for t, target in self.targets.items()]
        candidates = set.intersection(*sets)
        stats = defaultdict(lambda: [0, 0, 0])
        self.protected = {}
        for relative in sorted(candidates):
            files = [p / relative for p in self.targets.values()]
            metas = [f.stat() for f in files]
            row = stats[relative.suffix]
            row[0] += 1
            if (any(m.st_nlink != 1 for m in metas) or
                    len({(m.st_dev, m.st_mode, m.st_size, m.st_mtime_ns) for m in metas}) != 1):
                continue
            hashes = {digest(f) for f in files}
            if len(hashes) != 1:
                continue
            first = files[0]
            # No build is live. Reject direct writes from ordinary tools.
            # The same owner can chmod, so this is not an isolation boundary.
            first.chmod(stat.S_IMODE(metas[0].st_mode) & ~0o222)
            for path in files[1:]:
                tmp = path.with_name(".link-" + path.name)
                os.link(first, tmp)
                tmp.replace(path)
            if first.stat().st_nlink != 3 or not all(f.samefile(first) for f in files):
                raise ValueError("Link verification failed")
            self.protected[relative] = (hashes.pop(), metas[0].st_ino, metas[0].st_mtime_ns)
            row[1] += 1
            row[2] += sum(m.st_blocks * 512 for m in metas[1:])
        for ext, row in sorted(stats.items()):
            self.save("linked", suffix=ext, candidates=row[0], shared=row[1], freed_bytes=row[2])
        self.save("cost", operation="hash_and_link", seconds=round(time.monotonic() - start, 4))
        if not self.protected:
            raise ValueError("No matching dependencies")

    def check_peers(self, stage):
        a, c = self.targets["A"], self.targets["C"]
        for rel, (expected, inode, mtime) in self.protected.items():
            meta = (a / rel).stat()
            if (not (a / rel).samefile(c / rel) or meta.st_ino != inode
                    or meta.st_mtime_ns != mtime or meta.st_mode & 0o222 or digest(a / rel) != expected):
                raise ValueError(f"Peer changed: {rel}")
        for tree in "AC":
            self.verify(self.root / tree, self.targets[tree])
        self.save("integrity", stage=stage, checked_files=len(self.protected), changed=0)

    def drop_objects(self):
        start = time.monotonic()
        for t, target in self.targets.items():
            archive, = (target / "debug/build").glob("librocksdb-sys-*/out/librocksdb.a")
            if archive.resolve(strict=True) != archive or not archive.is_relative_to(target):
                raise ValueError(archive)
            objects = validate_members(archive)
            size = sum(p.stat().st_blocks * 512 for p in objects)
            for obj in objects:
                obj.unlink()
            self.save("objects", tree=t, files=len(objects), removed_bytes=size)
        self.save("cost", operation="verify_and_prune", seconds=round(time.monotonic() - start, 4))

    def parallel(self, label):
        for t in "BC":
            edit(self.root / t, "server", label)
        command = ["cargo"] if self.mode == "cargo" else ["cargo", "cas", "auto"]
        with ThreadPoolExecutor(2) as pool:
            jobs = {t: pool.submit(self.run, self.root / t, [*command, *BUILD])
                    for t in "BC"}
            results = {t: job.result() for t, job in jobs.items()}
        for t, (proc, start, end) in results.items():
            self.record(t, label, end - start, proc.stdout, proc.stderr)
        span = max(r[2] for r in results.values()) - min(r[1] for r in results.values())
        self.save("parallel", stage=label, seconds=round(span, 4))

    def retry(self):
        # This toolchain checks .rmeta for writability before replacing it.
        # Capture Cargo's diagnostic from the JSON stream, including failures.
        env = dict(self.env, OPEN_CAS_STORE=str(self.store))
        proc = subprocess.run(["cargo", "cas", "auto", *BUILD], cwd=self.root / "B",
                              env=env, text=True, capture_output=True)
        if proc.returncode == 0 or ".rmeta is not writeable" not in proc.stdout:
            raise RuntimeError("Unexpected behavior on this toolchain, inspect before retrying")
        self.check_peers("read_only_rejection")
        source = Path(__file__).parent / "experiments/active_wrapper.rs"
        wrapper = self.root / "wrapper"
        subprocess.run(["rustc", "--edition", "2024", "-O", "-D", "warnings",
                        source, "-o", wrapper], check=True)
        a = self.targets["A"]
        (self.root / "shared.txt").write_text("".join(
            f"{(a / r).stat().st_dev} {inode} {r.name}\n"
            for r, (_, inode, _) in self.protected.items()))
        previous = self.env
        self.env = dict(previous, CAS_PROBE_NEXT=previous["RUSTC_WRAPPER"],
                        CAS_PROBE_ROOT=str(self.root), RUSTC_WRAPPER=str(wrapper),
                        CAS_PROBE_DEPS=str(self.targets["B"] / "debug/deps"))
        try:
            self.build("B", "wrapper_retry")
        finally:
            self.env = previous

    def reopened_files(self):
        detached = []
        for r, (expected, inode, mtime) in self.protected.items():
            file = self.targets["B"] / r
            if file.stat().st_ino != inode:
                detached.append((file.stat().st_blocks * 512, digest(file) == expected,
                                 file.stat().st_mtime_ns == mtime))
        logs = (self.root / "unlinked.txt").read_text().splitlines()
        self.save("detach", wrapper_unlinks=len(logs), private_files=len(detached),
                  private_bytes=sum(n for n, _, _ in detached),
                  identical=sum(same for _, same, _ in detached),
                  identical_mtime=sum(old for _, _, old in detached))

    def finish(self):
        self.reopened_files()
        self.build("B", "post_retry")
        self.build("A", "peer_idle")
        b = self.targets["B"]
        if b.resolve(strict=True) != b or not b.is_relative_to(self.root / ".store.managed/targets"):
            raise ValueError(b)
        shutil.rmtree(b)
        self.build("C", "after_remove_B")
        self.check_peers("removed_B")
        placement(self, self.targets["A"], self.protected)

    def exercise(self):
        self.targets = {t: self.target(t) for t in "ABC"}
        for target in self.targets.values():
            if (target.resolve(strict=True) != target or target.name != "target"
                    or not target.is_relative_to(self.root / ".store.managed/targets")):
                raise ValueError(target)
        native_probe(self)
        self.physical("initial")
        self.parallel("private")
        self.physical("private")
        self.link_rust()
        self.physical("linked")
        for t in "ABC":
            self.build(t, "linked_idle")
        self.parallel("linked")
        self.check_peers("parallel")
        self.physical("before_prune")
        self.drop_objects()
        self.physical("pruned")
        self.parallel("pruned")
        edit(self.root / "B", "worker", "pruned")
        self.build("B", "worker")
        self.check_peers("worker")
        # Deliberately invalidate one leaf dependency using Cargo's fingerprint.
        b = self.targets["B"]
        cfg = [r for r in self.protected if r.name.startswith("libcfg_if-")]
        if not cfg or not all((b / r).samefile(self.targets["A"] / r) for r in cfg):
            raise ValueError("Missing shared cfg-if instance")
        for rel in cfg:
            if rel.suffix == ".rlib":
                key = rel.stem.rsplit("-", 1)[1]
                (b / "debug/.fingerprint" / f"cfg-if-{key}" / "lib-cfg_if").unlink()
        self.retry()
        if any((b / r).samefile(self.targets["A"] / r) for r in cfg):
            raise ValueError("Rebuilt cfg-if was not replaced")
        self.check_peers("forced_rebuild")
        self.physical("after_rebuild")
        self.finish()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    args.results.mkdir(parents=True)
    with tempfile.TemporaryDirectory(dir=ROOT / "target", prefix="cas-active.") as tmp:
        bench = Active(Path(tmp), args.results)
        bench.configure("share")
        bench.prepare(args.source.resolve(strict=True))
        with isolated_cache(bench.env, bench.root / "cache"):
            bench.initial()
        with isolated_cache(bench.env, bench.root / "cache"):
            bench.exercise()


if __name__ == "__main__":
    main()
