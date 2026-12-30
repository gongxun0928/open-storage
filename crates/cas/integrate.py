"""Explicit Cargo and T3 Code adapters for the local open-cas experiment."""

import argparse
import json
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path


def cas(args, *command):
    subprocess.run([args.bin, "--store", args.store, "--jobs", str(args.jobs), *command],
                   check=True, stdout=sys.stderr)


def cargo(args, command):
    if not command or command[0] not in ("build", "check", "test", "clippy", "bench"):
        raise ValueError("pass a Cargo build, check, test, clippy or bench after --")
    if any(s.split("=", 1)[0] == "--target-dir" for s in command):
        raise ValueError("specify --target-dir only on the adapter")
    target = args.target_dir.resolve()
    if args.store.is_relative_to(target) or target.is_relative_to(args.store):
        raise ValueError("use disjoint store and Cargo target directories")
    if args.restore:
        # Only restore trusted artifacts, and only to a new target directory.
        cas(args, "restore", args.restore, target)
    subprocess.run(["cargo", command[0], "--target-dir", target, *command[1:]], check=True)
    cas(args, "snapshot", args.name, target)


def attachment_state(path):
    """Reject links and special files. Detect changes spanning both copies."""
    if path.is_symlink():
        raise ValueError("attachment directory must not be a symlink")
    if not path.exists():
        return None
    if not path.is_dir():
        raise ValueError("expected an attachment directory")
    stamps = {}
    for p in [path, *path.rglob("*")]:
        meta = p.lstat()
        if not (stat.S_ISREG(meta.st_mode) or stat.S_ISDIR(meta.st_mode)):
            raise ValueError("attachment tree contains links or special files")
        stamps[p] = (meta.st_dev, meta.st_ino, meta.st_size, meta.st_mtime_ns, meta.st_ctime_ns)
    return stamps


def export_t3(home, dest):
    """Online backup of this T3 version's state DB plus stable attachments."""
    userdata = home / "userdata"
    db = userdata / "statev2.sqlite"
    if not db.is_file() or db.is_symlink():
        raise ValueError("expected userdata/statev2.sqlite under --home")
    attachments = userdata / "attachments"
    before = attachment_state(attachments)
    deadline = time.monotonic() + 120

    def progress(status, left, total):
        if time.monotonic() > deadline:
            raise TimeoutError("T3 backup timed out, retry when idle")

    # A short-lived read transaction pins a consistent database version,
    # including committed WAL pages. Never copy the live WAL or SHM files.
    uri = db.absolute().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as src, \
            closing(sqlite3.connect(dest / db.name)) as out:
        src.execute("BEGIN")
        src.execute("SELECT count(*) FROM sqlite_schema").fetchone()
        src.backup(out, pages=512, progress=progress, sleep=0.05)
        src.rollback()
        out.execute("PRAGMA journal_mode=DELETE")
        if out.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise RuntimeError("SQLite quick_check failed")
    if before is not None:
        shutil.copytree(attachments, dest / "attachments", symlinks=True)
        attachment_state(dest / "attachments")
    if before != attachment_state(attachments):
        raise RuntimeError("attachments changed during backup, retry when idle")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, default=Path(__file__).resolve().parents[2]
                        / "target/release/open-cas")
    parser.add_argument("--store", type=Path, required=True)
    parser.add_argument("--jobs", type=int, default=4, choices=range(1, 33), metavar="N")
    parser.add_argument("--compact", action="store_true",
                        help="launch whole-store background compaction after success")
    modes = parser.add_subparsers(dest="mode", required=True)
    build = modes.add_parser("cargo", help="pass a Cargo command after --")
    build.add_argument("name")
    build.add_argument("--target-dir", type=Path, required=True)
    build.add_argument("--restore", metavar="SNAPSHOT")
    state = modes.add_parser("t3", help="local state database and attachments")
    state.add_argument("name")
    state.add_argument("--home", type=Path, required=True)
    thread = modes.add_parser("thread", help="export a bounded T3 thread view as JSON")
    thread.add_argument("name")
    thread.add_argument("thread_id")
    thread.add_argument("--messages", type=int, default=100)
    argv = sys.argv[1:]
    split = argv.index("--") if "--" in argv else len(argv)
    args = parser.parse_args(argv[:split])
    args.store = args.store.resolve(strict=True)
    if (args.store / ".open-cas").read_bytes() != b"open-cas-v1\n":
        parser.error("initialize the store first")
    if args.mode == "cargo":
        cargo(args, argv[split + 1:])
    else:
        if split < len(argv):
            parser.error("only cargo accepts trailing arguments")
        if args.mode == "t3":
            home = args.home.expanduser().resolve(strict=True)
            if args.store.is_relative_to(home):
                parser.error("place the store outside the T3 home")
        with tempfile.TemporaryDirectory(dir=args.store.parent) as tmp:
            dest = Path(tmp)
            if args.mode == "t3":
                export_t3(home, dest)
            else:
                if args.messages <= 0:
                    parser.error("use a positive --messages count")
                with (dest / "thread.json").open("xb") as out:
                    subprocess.run(["t3", "thread", "show", args.thread_id, "--messages",
                                    str(args.messages), "--json"], stdout=out, check=True)
                with (dest / "thread.json").open("rb") as view:
                    json.load(view)
            cas(args, "snapshot", args.name, dest, "--cdc", "--zstd")
    if args.compact:
        cas(args, "compact", "--background")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, sqlite3.Error, subprocess.CalledProcessError) as exc:
        sys.exit(str(exc))
