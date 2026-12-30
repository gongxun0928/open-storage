"""Local adapters with a live synthetic SQLite WAL and an offline Cargo crate."""

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

HERE = Path(__file__).resolve().parent
BIN = Path(os.environ.get("OPEN_CAS_BIN", HERE.parents[1] / "target/release/open-cas")).resolve()


class Integration(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = self.root / "cas"
        self.cas("init")

    def cas(self, *args):
        return subprocess.check_output([BIN, "--store", self.store, *args], text=True,
                                       stderr=subprocess.PIPE)

    def adapter(self, *args, ok=True, env=None):
        result = subprocess.run([sys.executable, HERE / "integrate.py", "--bin", BIN,
                                 "--store", self.store, *args],
                                cwd=self.root, capture_output=True, text=True, env=env)
        self.assertEqual(result.returncode == 0, ok, result.stderr)
        return result.stdout

    def test_t3_online_backup(self):
        home = self.root / "demo home"
        user = home / "userdata"
        attachments = user / "attachments"
        attachments.mkdir(parents=True)
        (attachments / "image").write_bytes(b"test attachment")
        (user / "unrelated").write_bytes(b"not in archive")
        db = user / "statev2.sqlite"
        with closing(sqlite3.connect(db)) as live:
            live.execute("PRAGMA journal_mode=WAL")
            live.execute("PRAGMA wal_autocheckpoint=0")
            live.execute("CREATE TABLE messages(text)")
            live.execute("INSERT INTO messages VALUES ('committed')")
            live.commit()
            live.execute("INSERT INTO messages VALUES ('uncommitted')")
            self.assertGreater(Path(str(db) + "-wal").stat().st_size, 0)
            self.adapter("t3", "session", "--home", home)
            live.rollback()
            (attachments / "link").symlink_to("../unrelated")
            self.adapter("t3", "bad", "--home", home, ok=False)
        out = self.root / "restored"
        self.cas("restore", "session", out)
        self.assertEqual({p.name for p in out.iterdir()}, {"attachments", db.name})
        self.assertEqual((out / "attachments/image").read_bytes(), b"test attachment")
        with closing(sqlite3.connect(out / db.name)) as copy:
            self.assertEqual(copy.execute("SELECT * FROM messages").fetchall(), [("committed",)])
            self.assertEqual(copy.execute("PRAGMA quick_check").fetchone(), ("ok",))
        self.assertNotIn("bad", self.cas("list"))

    def test_thread_view_with_mock_cli(self):
        tool = self.root / "t3"
        tool.write_text("""#!/bin/sh
test "$*" = 'thread show test --messages 7 --json' || exit 3
echo '{"messages":[]}'
""")
        tool.chmod(0o700)
        env = dict(os.environ, PATH=f"{self.root}:{os.environ['PATH']}")
        self.adapter("thread", "view", "test", "--messages", "7", env=env)
        self.cas("restore", "view", self.root / "view")
        self.assertEqual(json.loads((self.root / "view/thread.json").read_text()), {"messages": []})

    def test_cargo_restores_and_skips_failed_build(self):
        (self.root / "Cargo.toml").write_text(
            '[package]\nname="demo"\nversion="0.1.0"\nedition="2021"\n[workspace]\n')
        (self.root / "src").mkdir()
        main = self.root / "src/main.rs"
        main.write_text('fn main() { println!("ok"); }')
        target = self.root / "build"
        flags = ["--", "build", "--offline", "--message-format=json"]
        self.adapter("cargo", "build1", "--target-dir", target, *flags)
        target.rename(self.root / "prior")
        output = self.adapter("cargo", "build2", "--restore", "build1", "--target-dir", target, *flags)
        artifacts = [json.loads(line) for line in output.splitlines()]
        self.assertTrue(any(d.get("fresh") for d in artifacts))
        main.write_text("compile_error!(\"fail\");")
        self.adapter("cargo", "bad", "--target-dir", target, *flags, ok=False)
        self.assertNotIn("bad", self.cas("list"))


if __name__ == "__main__":
    unittest.main()
