"""Isolated loopback processes and per-role credentials for Native tests."""

import secrets
import selectors
import signal
import socket
import subprocess
from contextlib import contextmanager


def raft_address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


class NativeProcesses:
    roles = ("ADMIN", "CLIENT", "NODE", "SIGNING")

    def __init__(self):
        self.credentials = {role: secrets.token_hex(32) for role in self.roles}

    def env(self, *roles):
        return {
            "TOKIO_WORKER_THREADS": "4",
            **{f"OS_NATIVE_{key}": self.credentials[key] for key in roles},
        }

    @contextmanager
    def service(self, command, roles, mount=None):
        with subprocess.Popen(
            command, env=self.env(*roles), stdin=subprocess.PIPE, stderr=subprocess.PIPE
        ) as proc:
            try:
                if mount:
                    proc.stdin.write(mount)
                proc.stdin.close()
                with selectors.DefaultSelector() as selector:
                    selector.register(proc.stderr, selectors.EVENT_READ)
                    if not selector.select(10):
                        raise TimeoutError("no ready address")
                    line = proc.stderr.readline().decode()
                    if "listening on " not in line:
                        raise RuntimeError(line)
                yield proc, line.split()[-1]
                if proc.poll() is None:
                    proc.send_signal(signal.SIGINT)
                    assert proc.wait(timeout=10) == 0
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)
