"""Paired curvine-max main comparison. Run with taskset -c 0-39 on Linux."""
import argparse
import csv
import re
from contextlib import ExitStack
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

from bench_active import digest
from bench_cargo import ROOT, isolated_cache
from bench_curvine import BUILD, CHANGES, du, edit, metrics
from bench_fork import Compare


def change(b, kind, iteration):
    trees = "B" if kind == "single" else "BC"
    for t in trees:
        if kind == "idle":
            continue
        if kind == "same" and t == "C":
            f = CHANGES["worker"][0]
            shutil.copyfile(b.root / "B" / f, b.root / "C" / f)
        else:
            edit(b.root / t, "server" if kind == "cli" else "worker", f"{kind}{iteration}")
    b.trial(trees, f"{kind}{iteration}")


def check_first(b):
    project = b.root / "D"
    subprocess.run(["git", "worktree", "add", "--detach", project, b.rev],
                   cwd=b.root / "repo", check=True)
    cmd = [*b.command, "check", *BUILD[1:-1], "--message-format=json-diagnostic-rendered-ansi"]
    proc, start, end = b.run(project, cmd)
    rows = [json.loads(s) for s in proc.stdout.splitlines() if s.startswith("{")]
    assert rows[-1]["reason"] == "build-finished" and rows[-1]["success"]
    reg = [r for r in rows if r["reason"] == "compiler-artifact"
           and r["package_id"].startswith("registry+")]
    b.save("check", wall_s=round(end-start, 4), registry_rebuilt=sum(not r["fresh"] for r in reg),
           deps_restore_s=metrics(proc.stderr).get("deps_restore_s", 0))
    b.trial("D", "aftercheck")


def native(b):
    # Invalidate the sys crate only, in a disposable build directory.
    target = b.target("B")
    ticket = target.parent / "native.json"
    record = json.loads(ticket.read_text())
    archive = target / record["archive"]
    assert not archive.exists()
    for t in "AC":
        assert not (b.target(t) / record["archive"]).exists()
    donor = b.target("A").parent / "publish.log"
    m = metrics(donor.read_text())
    fingerprint, = (target / "debug/.fingerprint").glob("librocksdb-sys-*/lib-librocksdb_sys")
    fingerprint.unlink()
    b.trial("B", "recovery")
    restored = metrics((b.root / "recovery-B.log").read_text())["native_restored"]
    assert restored == "1" and not ticket.exists() and archive.stat().st_nlink == 1
    for t in "AC":
        assert not (b.target(t) / record["archive"]).exists()
    b.save("native", objects=m["native_bundled"], saved_per_tree=m["native_bytes"],
           restored=restored, nlink=archive.stat().st_nlink, sha256=digest(archive).hex())
    b.run(b.root / "A", ["cargo", "cas", "verify"])


def summarize_p0(b):
    # Use only fresh wrapper telemetry. Cargo can replay compiler diagnostics.
    with (b.results / "runs.csv").open() as f:
        for row in csv.DictReader(f):
            stage, tree = row["stage"], row["tree"]
            log = (b.root / f"{stage}-{tree}.log").read_text()
            if stage == "first" and tree in "BC":
                stats = metrics(log)
                b.save("outputs", tree=tree, **{k: int(stats[k]) for k in
                       ("linked_local", "linked_scripts", "output_bytes")})
            for line in log.splitlines():
                if not line.startswith("cargo-cas: unit="):
                    continue
                fields = dict(re.findall(r"(\w+)=([\w-]+)", line))
                if fields["unit"].startswith(("curvine_worker-", "curvine_server-")):
                    b.save("units", stage=stage, tree=tree, **fields)


def drop_disposable_tree(b):
    # D belongs to the private test clone. Never remove a source worktree.
    project = b.root / "D"
    target = b.target("D")
    git = ["git", "-C", project, "rev-parse", "--path-format=absolute", "--git-common-dir"]
    common = Path(subprocess.check_output(git, text=True).strip()).resolve()
    if common != (b.root / "repo/.git").resolve() or not target.is_relative_to(b.root):
        raise ValueError("expected the disposable benchmark clone")
    root = b.root / "A"
    b.run(root, ["cargo", "cas", "enable", *b.flags])
    before = b.root / ".store.managed"
    live = du(before)
    subprocess.run(["git", "worktree", "remove", project], cwd=b.root / "repo", check=True)
    sweep = ["cargo", "cas", "sweep"]
    b.run(root, sweep)
    assert target.is_dir() and (target.parent / "missing-since.json").is_file()
    immediate = b.flags.copy()
    immediate[immediate.index("--prune-missing") + 1] = "0s"
    b.run(root, ["cargo", "cas", "enable", *immediate])
    assert "prune_candidate=" in b.run(root, [*sweep, "--dry-run"])[0].stdout
    assert target.is_dir()
    out, start, end = b.run(root, sweep)
    assert "pruned_missing=" in out.stdout and not target.exists()
    b.run(root, ["cargo", "cas", "enable", *b.flags])
    for t in "ABC":
        b.verify(b.root / t, b.target(t))
    b.save("cleanup", before_bytes=live, after_bytes=du(before), seconds=round(end-start, 4))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path)
    p.add_argument("fork", type=Path)
    p.add_argument("results", type=Path)
    p.add_argument("--keep", type=Path)
    p.add_argument("--p0", action="store_true", help="Measure fixed incremental sessions and live output sharing")
    args = p.parse_args()
    with ExitStack() as stack:
        tmp = stack.enter_context(tempfile.TemporaryDirectory(dir=ROOT / "target", prefix="pairs."))
        root = (args.keep or Path(tmp)).resolve()
        cases = []
        for mode in ("fork", "cas"):
            case = root / mode
            case.mkdir(parents=True)
            results = args.results / mode
            results.mkdir(parents=True)
            b = Compare(case, results)
            b.prepare(args.source.resolve(strict=True))
            if cases:
                assert cases[0].rev == b.rev
            b.setup(args.fork.resolve(strict=True) if mode == "fork" else None, True)
            if args.p0 and mode == "cas":
                b.flags = ["--sticky-incremental", "--share-outputs", "--prune-missing", "24h", *b.flags]
                b.env["OPEN_CAS_TIMINGS"] = "1"
            stack.enter_context(isolated_cache(b.env, case / "cache"))
            cases.append(b)
            b.measure(pressure=False)
        for i in range(1, 4):
            for j, kind in enumerate(("idle", "cli", "single", "same", "different")):
                for b in cases[::1 if (i+j) % 2 == 0 else -1]:
                    print(b.mode, kind, i, flush=True)
                    change(b, kind, i)
        for b in cases:
            b.size("divergent")
        for b in cases:
            check_first(b)
        native(cases[1])
        if args.p0:
            summarize_p0(cases[1])
            drop_disposable_tree(cases[1])


if __name__ == "__main__":
    main()
