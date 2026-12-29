"""Real localhost Native P0 processes. Only uses fresh, rebuildable test data."""

import os
import signal
import subprocess
import tempfile
import uuid
from pathlib import Path

from native_process import NativeProcesses, raft_address

BIN = Path(os.environ.get("CARGO_TARGET_DIR", "target")) / "release"


def test_restart():
    restart([])


def test_restart_multiple_writers():
    restart(["64", "4"], ["32", "2"])


def restart(options, meta_options=()):
    processes = NativeProcesses()
    env, service = processes.env, processes.service

    def ctl(role, *args, data=None):
        return subprocess.run(
            [BIN / "examples/native_ctl", meta, *args],
            env=env(role),
            input=data,
            stdout=subprocess.PIPE,
            timeout=10,
            check=True,
        ).stdout

    with tempfile.TemporaryDirectory(dir=BIN.parent) as root:
        raft = raft_address()
        local = "127.0.0.1:0"
        server = [BIN / "native-meta", Path(root) / "meta", local, raft, *meta_options]
        volume = [BIN / "native-data", Path(root) / "volume", local]
        payload = os.urandom(2 << 20)
        request = str(uuid.uuid4())
        direct, split, pending, unused = [str(uuid.uuid4()) for _ in range(4)]
        grants = Path(root) / "grants.pb"
        build, abandoned, update, aborted = [str(uuid.uuid4()) for _ in range(4)]
        artifacts = Path(root) / "artifacts"
        deps = artifacts / "deps"
        deps.mkdir(parents=True)
        source = Path(root) / "example.rs"
        source.write_text("pub fn add(a: i32, b: i32) -> i32 { a+b }")
        subprocess.run(
            ["rustc", "--crate-type=lib", "--emit=metadata,dep-info", "--out-dir", deps, source],
            check=True,
            timeout=20,
        )
        metadata = (deps / "libexample.rmeta").read_bytes()
        (artifacts / "version").write_bytes(b"first")
        # Exercise both count and byte boundaries with concurrent batches.
        (deps / "a-large").write_bytes(payload)
        (deps / "b-large").write_bytes(payload[:-1])
        for i in range(260):
            (deps / f"file-{i}").write_bytes(os.urandom(4096))

        def write_slot(command, key, slot, data):
            return subprocess.run(
                [BIN / "examples/native_ctl", addr, command, key, "0", slot, grants],
                env=env(),
                input=data,
                stdout=subprocess.PIPE,
                timeout=10,
                check=True,
            ).stdout

        with service(server, processes.roles) as (_, meta):
            mount = ctl("ADMIN", "format")
            with service(volume + [meta, *options], ("NODE", "SIGNING"), mount) as (node, addr):
                ctl("CLIENT", "put", addr, "object", "0", request, data=payload)
                grants.write_bytes(ctl("CLIENT", "reserve", direct, split, pending, unused))
                write_slot("put-reserved", "direct", direct, payload)
                proof = write_slot("seal-reserved", "split", split, b"split")
                ctl("CLIENT", "complete", data=proof)
                write_slot("seal-reserved", "pending", pending, b"not published")
                ctl("CLIENT", "build-put", addr, "build", "0", build, artifacts)
                assert ctl("CLIENT", "build-status", build).strip() == b"Published"
                assert b"deps/libexample.rmeta" in ctl("CLIENT", "build-list", "build")
                (artifacts / "version").write_bytes(b"second")
                ctl("CLIENT", "build-stage", addr, "build", "1", abandoned, artifacts)
                assert ctl("CLIENT", "build-get", addr, "build", "version") == b"first"
                node.kill()
                assert node.wait(timeout=5) == -signal.SIGKILL

        with service(server, processes.roles) as (_, meta):
            assert ctl("CLIENT", "status", request).strip() == b"Published"
            assert ctl("CLIENT", "status", pending).strip() == b"Reserved"
            mount = ctl("ADMIN", "advance", "1")
            with service(volume + [meta, *options], ("NODE", "SIGNING"), mount) as (_, addr):
                assert ctl("CLIENT", "build-status", abandoned).strip() == b"Cancelled"
                assert ctl("CLIENT", "build-get", addr, "build", "version") == b"first"
                assert ctl("CLIENT", "build-get", addr, "build", "deps/libexample.rmeta") == metadata
                restored = Path(root) / "restored"
                ctl("CLIENT", "build-restore", addr, "build", restored)
                assert (restored / "version").read_bytes() == b"first"
                original = {p.name: p.read_bytes() for p in deps.iterdir()}
                assert {p.name: p.read_bytes() for p in (restored / "deps").iterdir()} == original
                ctl("CLIENT", "build-stage", addr, "build", "1", aborted, artifacts)
                assert ctl("CLIENT", "build-abort", aborted).strip() == b"Cancelled"
                proof = ctl("CLIENT", "build-stage", addr, "build", "1", update, artifacts)
                ctl("CLIENT", "build-commit", data=proof)
                assert ctl("CLIENT", "build-get", addr, "build", "version") == b"second"
                assert ctl("CLIENT", "get", addr, "object") == payload
                assert ctl("CLIENT", "get", addr, "direct") == payload
                assert ctl("CLIENT", "get", addr, "split") == b"split"
                for slot in (pending, unused):
                    assert ctl("CLIENT", "status", slot).strip() == b"Cancelled"
                ctl("CLIENT", "put", addr, "object", "1", str(uuid.uuid4()), data=b"v2")
                assert ctl("CLIENT", "get", addr, "object") == b"v2"


if __name__ == "__main__":
    test_restart()
    test_restart_multiple_writers()
    print("native process restart, readback and conditional overwrite OK")
