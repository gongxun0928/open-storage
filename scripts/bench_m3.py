#!/usr/bin/env python3
"""M3 benchmark: reading through open-store, cold and hot, against reading S3 directly.

The default run does everything on one machine and leaves nothing behind:

    scripts/bench_m3.py

It starts an S3 stub, a cluster (`open-store all-in-one`) with its metrics
endpoint and an S3 gateway, uploads a dataset, then reads it target by target,
with one reader and with concurrent readers, and prints a Markdown report.
Throughput is bytes over the wall time of a pass; latency is per object.
Through open-store everything is read twice: cold, after a `free` job dropped
the blocks, and hot. The report also shows what the worker's metrics and the
stub's counters say about each pass, so a cold pass that was not cold, or a
hot pass that went to S3, is seen rather than believed.

The objects go into directories of `--objects-per-dir`. One recursive
`job import` prepares the dataset's metadata before the first pass.

The stub takes faults to inject, and runs on its own for a cluster deployed
elsewhere (docs/operations.md). Its faults come on once the dataset is in.

    scripts/bench_m3.py --stub-latency-ms 20 --stub-error-rate 0.01
    scripts/bench_m3.py --serve-stub --stub-listen 0.0.0.0:9500 --stub-dir /data/s3
    scripts/bench_m3.py --no-launch --master-addr 10.0.0.1:9000 \\
        --gateway-addr 10.0.0.4:9300 --stub-listen 0.0.0.0:9500

Python 3.8 or later, the standard library only. Exit status: 0 when every read
brought its object and the checks passed, 1 when a read failed or the run
stopped early, 2 when a check failed.
"""

import argparse
import concurrent.futures
import hashlib
import hmac
import http.client
import json
import math
import os
import platform
import random
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, unquote, urlsplit
from xml.sax.saxutils import escape

MB = 1_000_000
MIB = 1024 * 1024
CHUNK = MIB
CONTROL = "__bench__"
S3_XMLNS = "http://s3.amazonaws.com/doc/2006-03-01/"
TARGETS = {"s3": "S3 direct", "gateway": "open-store, S3 gateway", "fuse": "open-store, FUSE"}
# The worker's samples, by what they say.
SAMPLES = {
    "hits": "open_store_cache_hits_total",
    "misses": "open_store_cache_misses_total",
    "ufs_bytes": 'open_store_fetch_bytes_total{source="ufs"}',
    "peer_bytes": 'open_store_fetch_bytes_total{source="peer"}',
    "write_failed": "open_store_cache_write_failed_total",
    "stale": "open_store_stale_version_total",
}


class BenchError(Exception):
    """What stops the benchmark, said in one line."""


def parse_size(text):
    """A size as written, in bytes: `64GiB` and `64G` are binary, `500MB` is decimal, `4096` is bytes."""
    match = re.fullmatch(r"(\d+)([KMGT](?:i?B)?)?", text.strip(), re.IGNORECASE)
    if not match:
        raise argparse.ArgumentTypeError("%r is no size: 64GiB, 500MB or 4096" % text)
    number, unit = match.groups()
    scale = 1
    if unit:
        unit = unit.lower()
        binary = not unit.endswith("b") or unit.endswith("ib")
        scale = (1024 if binary else 1000) ** (1 + "kmgt".index(unit[0]))
    return int(number) * scale


def positive(text):
    try:
        value = int(text)
    except ValueError:
        value = 0
    if value <= 0:
        raise argparse.ArgumentTypeError("%r is no positive number" % text)
    return value


def host_port(address):
    """`host`, `port` of `address`, a `host:port` or an `http://host:port`."""
    if "://" in address:
        url = urlsplit(address)
        if url.scheme != "http" or not url.hostname or url.path not in ("", "/"):
            raise BenchError("%s is no plain http host:port" % address)
        host, port = url.hostname, url.port
    else:
        host, _, port = address.rpartition(":")
    try:
        return host, int(port or 80)
    except (ValueError, TypeError):
        raise BenchError("%s is no host:port" % address) from None


def loopback(address):
    """`address` as this machine reaches it: what listens on all interfaces is on 127.0.0.1."""
    host, port = host_port(address)
    return "%s:%d" % ("127.0.0.1" if host in ("", "0.0.0.0", "::") else host, port)


def listening(address):
    """Whether something accepts connections on `address`, a `host:port`."""
    host, port = host_port(loopback(address))
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.5)
        return sock.connect_ex((host, port)) == 0


def wait_listening(what, address, timeout, process=None, log=None):
    """Waits until `address` accepts connections."""
    deadline = time.monotonic() + timeout
    while not listening(address):
        if process is not None and process.poll() is not None:
            raise BenchError("%s exited with status %s%s" % (what, process.returncode, log_tail(log)))
        if time.monotonic() > deadline:
            raise BenchError("%s did not listen on %s within %gs%s" % (what, address, timeout, log_tail(log)))
        time.sleep(0.1)


def log_tail(path, skip=""):
    """The last lines of a log file, to say why a process gave up; those of `skip` left out."""
    if not path or not os.path.exists(path):
        return ""
    with open(path, errors="replace") as log:
        plain = lambda line: re.sub(r"\x1b\[[0-9;]*m", "", line)
        lines = [plain(line) for line in log.read().splitlines()[-200:] if skip not in line][-20:]
    return "\n".join(["", "---- last lines of %s" % path] + lines) if lines else ""


def human(count):
    """A number of bytes as it is written: `512 B`, `16.0 MiB`."""
    value = float(count)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            return "%d %s" % (value, unit) if unit == "B" else "%.1f %s" % (value, unit)
        value /= 1024


def object_path(bucket, key):
    """The URL path of an object, path style as S3 and the gateway take it."""
    return "/" + "/".join(quote(part, safe="-_.~") for part in [bucket] + key.split("/"))


def object_body(key, size):
    """`size` bytes that only `key` yields: a digest of the key, repeated."""
    chunk = hashlib.shake_256(key.encode()).digest(min(size, CHUNK))
    return chunk * (size // len(chunk)) + chunk[: size % len(chunk)]


# --- The S3 stub ----------------------------------------------------------------


class NoSuchKey(Exception):
    pass


class BadKey(Exception):
    pass


class Store:
    """The objects of the stub: their bytes below `root`, an index in memory."""

    def __init__(self, root):
        self.root = root
        self.index = {}
        self.lock = threading.Lock()

    def path(self, bucket, key):
        parts = key.split("/")
        if not bucket or not key or any(part in ("", ".", "..") for part in [bucket] + parts):
            raise BadKey("%s/%s" % (bucket, key))
        return os.path.join(self.root, bucket, *parts)

    def put(self, bucket, key, body):
        path = self.path(bucket, key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        temporary = "%s.%d.tmp" % (path, threading.get_ident())
        with open(temporary, "wb") as file:
            file.write(body)
        entry = [len(body), hashlib.md5(body).hexdigest(), time.time()]
        with self.lock:
            os.replace(temporary, path)
            self.index[(bucket, key)] = entry
        return entry[1]

    @contextmanager
    def version(self, bucket, key, with_body):
        # Pin the same inode as the ETag. Concurrent PUTs replace the path,
        # but an open descriptor keeps serving the original bytes.
        with self.lock:
            entry = self.index.get((bucket, key))
            if entry is None:
                raise NoSuchKey(key)
            body = open(self.path(bucket, key), "rb") if with_body else nullcontext()
        with body as file:
            yield entry, file

    def entry(self, bucket, key):
        with self.lock:
            return self.index.get((bucket, key))

    def list(self, bucket, prefix, after, limit):
        """Up to `limit` keys of `bucket` under `prefix` after `after`, in order, and whether more follow."""
        with self.lock:
            keys = sorted(
                key
                for (name, key) in self.index
                if name == bucket and key.startswith(prefix) and key > after
            )
            return keys[:limit], len(keys) > limit


class Faults:
    """What the stub does to a read besides answering it: wait, refuse, throttle.
    They start turned off and are set at any time, as the command line writes them."""

    def __init__(self):
        self.lock = threading.Lock()
        self.counters = dict(puts=0, heads=0, gets=0, get_bytes=0, lists=0, refused=0, precondition_failed=0)
        self.configure(0, 0, 0)

    def configure(self, latency_ms, error_rate, mbps):
        """The faults from now on. The bucket starts empty: no burst at the start of a measurement."""
        with self.lock:
            self.latency = latency_ms / 1000.0
            self.error_rate = error_rate
            self.rate = mbps * MB
            # What may be sent at once: a tenth of a second of bandwidth, but a chunk at least.
            self.burst = max(self.rate / 10, CHUNK)
            self.tokens = 0.0
            self.refilled = time.monotonic()

    def before_read(self):
        """Lets the latency go by, then says whether this read is refused with a 503."""
        if self.latency:
            time.sleep(self.latency)
        return self.error_rate > 0 and random.random() < self.error_rate

    def throttle(self, count):
        """Waits until `count` bytes fit under the bandwidth cap; there is none when the cap is 0."""
        if not self.rate:
            return
        while True:
            with self.lock:
                now = time.monotonic()
                self.tokens = min(self.tokens + (now - self.refilled) * self.rate, self.burst)
                self.refilled = now
                if self.tokens >= count:
                    self.tokens -= count
                    return
                wait = (count - self.tokens) / self.rate
            time.sleep(wait)

    def counted(self, name, count=1):
        with self.lock:
            self.counters[name] += count

    def snapshot(self):
        with self.lock:
            return dict(self.counters)


class StubServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128


class StubHandler(BaseHTTPRequestHandler):
    """The S3 calls open-store makes (HEAD, ranged and conditional GET,
    ListObjectsV2) and the PUT of the uploader. Signatures are not checked."""

    protocol_version = "HTTP/1.1"
    timeout = 600

    def log_message(self, *unused):
        pass

    def do_PUT(self):
        try:
            bucket, key, _ = self.target()
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            if len(body) != length:
                # The uploader went away: half an object is none.
                return self.close()
            etag = self.server.store.put(bucket, key, body)
            self.server.faults.counted("puts")
            self.reply(200, b"", {"ETag": '"%s"' % etag})
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        except (BadKey, OSError, ValueError) as error:
            self.error(400, "InvalidArgument", Message=str(error))

    def do_HEAD(self):
        self.do_GET()

    def do_POST(self):
        """`POST /__bench__/faults`: the faults from now on, as the command line writes them."""
        bucket, key, _ = self.target()
        if (bucket, key) != (CONTROL, "faults"):
            return self.error(404, "NoSuchKey")
        try:
            asked = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")
            faults = [float(asked.get(name, 0)) for name in ("latency_ms", "error_rate", "mbps")]
            if min(faults) < 0 or faults[1] > 1:
                raise ValueError
        except (ValueError, TypeError, AttributeError):
            return self.error(400, "InvalidArgument", Message="latency_ms, error_rate (0 to 1) and mbps, 0 or more")
        self.server.faults.configure(*faults)
        self.reply(200, b"", {})

    def do_GET(self):
        try:
            bucket, key, query = self.target()
            if bucket == CONTROL:
                return self.control(key)
            if not key:
                if query.get("list-type") == "2":
                    self.server.faults.counted("lists")
                    return self.list_objects(bucket, query)
                if "location" in query:
                    body = ('<LocationConstraint xmlns="%s">us-east-1</LocationConstraint>' % S3_XMLNS).encode()
                    return self.reply(200, body, {"Content-Type": "application/xml"})
                return self.error(400, "InvalidRequest", Message="not a ListObjectsV2 request")
            self.object(bucket, key)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        except NoSuchKey:
            self.error(404, "NoSuchKey")
        except (BadKey, KeyError, ValueError) as error:
            self.error(400, "InvalidArgument", Message=str(error))

    def target(self):
        """The bucket, the key and the query of the request."""
        url = urlsplit(self.path)
        bucket, _, key = url.path.lstrip("/").partition("/")
        query = {name: values[0] for name, values in parse_qs(url.query, keep_blank_values=True).items()}
        return unquote(bucket), unquote(key), query

    def close(self):
        """Ends the conversation where it stands, without an answer."""
        self.close_connection = True

    def control(self, path):
        """`GET /__bench__/stats`: the counters of the stub, as JSON."""
        if path != "stats":
            return self.error(404, "NoSuchKey")
        self.reply(200, json.dumps(self.server.faults.snapshot()).encode(), {"Content-Type": "application/json"})

    def object(self, bucket, key):
        with self.server.store.version(bucket, key, self.command == "GET") as (entry, file):
            self.send_version(entry, file)

    def send_version(self, entry, file):
        faults = self.server.faults
        if faults.before_read():
            faults.counted("refused")
            return self.error(503, "SlowDown", Retry_After="1")
        size, etag, mtime = entry
        faults.counted("heads" if self.command == "HEAD" else "gets")
        # As S3 does, the condition comes before the range.
        if self.headers.get("If-Match") not in (None, "*", '"%s"' % etag):
            faults.counted("precondition_failed")
            return self.error(412, "PreconditionFailed")
        start, end = 0, size
        requested = self.headers.get("Range")
        if requested:
            match = re.fullmatch(r"bytes=(\d*)-(\d*)", requested.strip())
            first, last = match.groups() if match else (None, None)
            if not (first or last):
                return self.error(416, "InvalidRange", Content_Range="bytes */%d" % size)
            if first:
                start = int(first)
                end = min(int(last) + 1, size) if last else size
            else:
                start = max(0, size - int(last))
            if start >= size or start >= end:
                return self.error(416, "InvalidRange", Content_Range="bytes */%d" % size)
        headers = {
            "ETag": '"%s"' % etag,
            "Last-Modified": formatdate(mtime, usegmt=True),
            "Accept-Ranges": "bytes",
            "Content-Type": "application/octet-stream",
        }
        if requested:
            headers["Content-Range"] = "bytes %d-%d/%d" % (start, end - 1, size)
        self.send_response(206 if requested else 200)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(end - start))
        self.end_headers()
        if self.command == "HEAD":
            return
        file.seek(start)
        remaining = end - start
        while remaining > 0:
            chunk = file.read(min(remaining, CHUNK))
            if not chunk:
                return self.close()
            faults.throttle(len(chunk))
            self.wfile.write(chunk)
            remaining -= len(chunk)
        faults.counted("get_bytes", end - start)

    def list_objects(self, bucket, query):
        prefix = query.get("prefix", "")
        after = query.get("start-after") or query.get("continuation-token") or ""
        limit = int(query.get("max-keys", "1000"))
        keys, more = self.server.store.list(bucket, prefix, after, limit)
        show = (lambda key: quote(key, safe="/")) if query.get("encoding-type") == "url" else escape
        parts = [
            '<?xml version="1.0" encoding="UTF-8"?>',
            '<ListBucketResult xmlns="%s">' % S3_XMLNS,
            "<Name>%s</Name><Prefix>%s</Prefix><MaxKeys>%d</MaxKeys>" % (escape(bucket), escape(prefix), limit),
            "<KeyCount>%d</KeyCount><IsTruncated>%s</IsTruncated>" % (len(keys), "true" if more else "false"),
        ]
        if more:
            parts.append("<NextContinuationToken>%s</NextContinuationToken>" % escape(keys[-1]))
        for key in keys:
            size, etag, mtime = self.server.store.entry(bucket, key)
            stamp = datetime.fromtimestamp(mtime, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
            parts.append(
                "<Contents><Key>%s</Key><LastModified>%s</LastModified><ETag>&quot;%s&quot;</ETag>"
                "<Size>%d</Size><StorageClass>STANDARD</StorageClass></Contents>" % (show(key), stamp, etag, size)
            )
        parts.append("</ListBucketResult>")
        self.reply(200, "".join(parts).encode(), {"Content-Type": "application/xml"})

    def reply(self, status, body, headers):
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body and self.command != "HEAD":
            self.wfile.write(body)

    def error(self, status, code, **headers):
        """An error as S3 answers it: the code in XML. Underscores in a header name are hyphens."""
        body = ('<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code></Error>' % code).encode()
        self.reply(status, body, dict({"Content-Type": "application/xml"}, **{k.replace("_", "-"): v for k, v in headers.items()}))


def run_stub(args):
    """The stub alone, until SIGINT or SIGTERM. What it holds is gone with it."""
    created = None if args.stub_dir else tempfile.mkdtemp(prefix="bench-m3-s3-")
    root = args.stub_dir or created
    os.makedirs(root, exist_ok=True)
    server = StubServer(host_port(args.stub_listen), StubHandler)
    server.store, server.faults = Store(root), Faults()
    server.faults.configure(args.stub_latency_ms, args.stub_error_rate, args.stub_mbps)
    print(
        "s3 stub on http://%s:%d, objects below %s: %g ms of latency per read, %.1f%% of the reads refused, %s; "
        "POST /__bench__/faults with JSON changes that"
        % (
            server.server_address[0],
            server.server_address[1],
            root,
            args.stub_latency_ms,
            100 * args.stub_error_rate,
            "%g MB/s" % args.stub_mbps if args.stub_mbps else "no bandwidth cap",
        ),
        file=sys.stderr,
        flush=True,
    )
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if created and not args.keep:
            shutil.rmtree(created, ignore_errors=True)


# --- Reading --------------------------------------------------------------------


class Client:
    """HTTP/1.1 to one host over a connection that is kept alive, with AWS
    Signature Version 4 when it has keys."""

    def __init__(self, endpoint, region="", access_key="", secret_key="", timeout=600):
        self.host, self.port = host_port(endpoint)
        self.region, self.access_key, self.secret_key = region, access_key, secret_key
        self.timeout, self.connection = timeout, None

    def close(self):
        if self.connection is not None:
            self.connection.close()
            self.connection = None

    def request(self, method, path, body=None):
        """`status`, `body` of the answer to `method path`.

        A GET that finds the server gone from an idle connection is sent once
        more. An answer that was cut short is not: the reader has to know.
        """
        headers = self.sign(method, path) if self.access_key else {}
        for attempt in (1, 2):
            if self.connection is None:
                self.connection = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
            where = "%s http://%s:%d%s" % (method, self.host, self.port, path)
            try:
                self.connection.request(method, path, body=body, headers=headers)
                response = self.connection.getresponse()
            except (OSError, http.client.HTTPException) as error:
                self.close()
                if body is not None or attempt == 2:
                    raise BenchError("%s: %s" % (where, error)) from error
                continue
            try:
                return response.status, response.read()
            except (OSError, http.client.HTTPException) as error:
                self.close()
                raise BenchError("%s: the answer was cut short (%s)" % (where, error)) from error

    def sign(self, method, path):
        """The headers that sign a request. The body is not signed."""
        now = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        scope = "%s/%s/s3/aws4_request" % (now[:8], self.region)
        unsigned = "UNSIGNED-PAYLOAD"
        headers = {"host": "%s:%d" % (self.host, self.port), "x-amz-content-sha256": unsigned, "x-amz-date": now}
        names = ";".join(sorted(headers))
        canonical = "\n".join(
            [method, path, "", "".join("%s:%s\n" % (name, headers[name]) for name in sorted(headers)), names, unsigned]
        )
        to_sign = "\n".join(["AWS4-HMAC-SHA256", now, scope, hashlib.sha256(canonical.encode()).hexdigest()])
        key = ("AWS4" + self.secret_key).encode()
        for part in (now[:8], self.region, "s3", "aws4_request"):
            key = hmac.new(key, part.encode(), hashlib.sha256).digest()
        signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
        return {
            "x-amz-date": now,
            "x-amz-content-sha256": unsigned,
            "Authorization": "AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s"
            % (self.access_key, scope, names, signature),
        }


def scrape(address):
    """The samples of a Prometheus scrape on `address`: `series` -> value."""
    status, body = Client(address, timeout=10).request("GET", "/metrics")
    if status != 200:
        raise BenchError("http://%s/metrics answered %d" % (address, status))
    samples = {}
    for line in body.decode().splitlines():
        if line and not line.startswith("#"):
            series, _, value = line.rpartition(" ")
            samples[series] = int(value) if value.isdigit() else float(value)
    return samples


def wrong(key, status, body, expected, verify):
    """Why an answer is not the object, or `None` when it is."""
    size, digest = expected[key]
    if status != 200:
        return "HTTP %d" % status
    if len(body) != size:
        return "%d of %d bytes" % (len(body), size)
    if verify and hashlib.sha256(body).hexdigest() != digest:
        return "sha256 mismatch"
    return None


def http_reader(endpoint, bucket, region, access_key, secret_key, expected, verify):
    """A reader of `endpoint`: `key` -> seconds, bytes, and what is wrong with the answer."""
    client = Client(endpoint, region, access_key, secret_key)

    def read(key):
        started = time.perf_counter()
        status, body = client.request("GET", object_path(bucket, key))
        return time.perf_counter() - started, len(body), wrong(key, status, body, expected, verify)

    return read


def fuse_reader(directory, mount, expected, verify):
    """A reader of the cluster mounted with FUSE at `directory`: a file read whole."""

    def read(key):
        started = time.perf_counter()
        try:
            with open(os.path.join(directory, mount, *key.split("/")), "rb") as file:
                body = file.read()
        except OSError as error:
            return time.perf_counter() - started, 0, "%s: %s" % (type(error).__name__, error)
        return time.perf_counter() - started, len(body), wrong(key, 200, body, expected, verify)

    return read


def read_all(factory, keys, readers):
    """Reads `keys` with `readers` threads, a reader of each: how long it all took, and every read."""
    local = threading.local()

    def read(key):
        if not hasattr(local, "read"):
            local.read = factory()
        try:
            return (key,) + local.read(key)
        except BenchError as error:
            return key, 0.0, 0, str(error)

    started = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(readers) as pool:
        reads = list(pool.map(read, keys))
    return time.perf_counter() - started, reads


class Outcome:
    """One pass over the dataset: what the reads took and what they brought."""

    def __init__(self, target, name, readers, seconds, reads):
        self.target, self.name, self.readers, self.seconds = target, name, readers, seconds
        self.objects = len(reads)
        self.bytes = sum(count for _, _, count, _ in reads)
        self.latencies = sorted(seconds for _, seconds, _, _ in reads)
        self.failures = ["%s: %s" % (key, why) for key, _, _, why in reads if why]

    def latency_ms(self, share):
        """What `share` of the reads stayed below, in ms (nearest rank)."""
        return 1000 * self.latencies[max(0, math.ceil(share * len(self.latencies)) - 1)]

    @property
    def mbps(self):
        return self.bytes / self.seconds / MB

    def as_dict(self):
        return {
            "target": self.target,
            "read": self.name,
            "readers": self.readers,
            "objects": self.objects,
            "bytes": self.bytes,
            "seconds": self.seconds,
            "mbps": self.mbps,
            "objects_per_second": self.objects / self.seconds,
            "p50_ms": self.latency_ms(0.5),
            "p99_ms": self.latency_ms(0.99),
            "max_ms": self.latency_ms(1),
            "failures": self.failures,
        }


def plan(target, concurrency):
    """The passes of a target as `(read, readers)`: S3 once per reader count, open-store cold and hot."""
    counts = [1] if concurrency == 1 else [1, concurrency]
    if target == "s3":
        return [("direct", readers) for readers in counts]
    return [(read, readers) for readers in counts for read in ("cold", "hot")]


# --- The benchmark --------------------------------------------------------------


def find_open_store(explicit):
    """The `open-store` binary: the one given, one on the PATH, or one built in this repository."""
    if explicit:
        if not (os.path.isfile(explicit) and os.access(explicit, os.X_OK)):
            raise BenchError("%s is no executable" % explicit)
        return explicit
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    candidates = [shutil.which("open-store")] + [os.path.join(root, "target", profile, "open-store") for profile in ("release", "debug")]
    for candidate in candidates:
        if candidate and os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    raise BenchError("no open-store binary: build it (`cargo build --release -p open-store`) or say --open-store BIN")


class Bench:
    def __init__(self, args, version):
        self.args, self.version = args, version
        self.children = []
        self.outcomes = []
        self.evidence = []
        self.workdir = None
        self.stub = None
        self.stub_used = not args.s3_endpoint
        self.mount = None
        self.expected = {}
        directory = args.prefix.strip("/")
        self.directory = directory
        self.keys = [
            "%s/shard-%04d/part-%05d.bin" % (directory, number // args.objects_per_dir, number)
            for number in range(args.files)
        ]

    def start(self):
        args = self.args
        addresses = [args.stub_listen] if self.stub_used else []
        addresses += [] if args.no_launch else [args.master_addr, args.metastore_addr, args.gateway_addr, args.metrics_addr]
        for address in addresses:
            if listening(address):
                raise BenchError("something already listens on %s: stop it, or pass other addresses" % address)
        self.workdir = os.path.abspath(args.work_dir or tempfile.mkdtemp(prefix="bench-m3-"))
        os.makedirs(self.workdir, exist_ok=True)
        if self.stub_used:
            self.stub = self.spawn(
                [
                    sys.executable, os.path.abspath(__file__), "--serve-stub", "--stub-listen", args.stub_listen,
                    "--stub-dir", args.stub_dir or os.path.join(self.workdir, "s3"),
                ],
                "s3-stub.log",
            )
            wait_listening("the S3 stub", args.stub_listen, 30, self.stub, self.log("s3-stub.log"))
        if args.no_launch:
            return
        cluster = self.spawn(
            [
                args.open_store, "all-in-one", "--data-dir", os.path.join(self.workdir, "data"),
                "--workers", str(args.workers), "--master-addr", args.master_addr, "--metastore-addr", args.metastore_addr,
                "--backend", args.backend, "--disk-bytes", str(args.disk_bytes), "--metrics-addr", args.metrics_addr,
            ],
            "all-in-one.log",
        )
        wait_listening("the cluster's Master", args.master_addr, 120, cluster, self.log("all-in-one.log"))
        # The endpoint comes up once every worker does: that is the cluster being up.
        wait_listening("the workers' metrics endpoint", args.metrics_addr, 300, cluster, self.log("all-in-one.log"))
        gateway = self.spawn(
            [args.open_store, "s3-gateway", "--master", "http://" + args.master_addr, "--listen", args.gateway_addr],
            "s3-gateway.log",
        )
        wait_listening("the S3 gateway", args.gateway_addr, 60, gateway, self.log("s3-gateway.log"))

    def stop(self):
        """Ends what the run started, nicely first: the cluster flushes what it has."""
        for child in reversed(self.children):
            if child.poll() is None:
                child.send_signal(signal.SIGINT)
                try:
                    child.wait(20)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()

    def spawn(self, command, log):
        """`command` in the background, what it says going to the run directory's `log`."""
        print("+ " + " ".join(command), file=sys.stderr, flush=True)
        # What open-store says of itself, without openraft's every step.
        quiet = dict(os.environ, RUST_LOG="info,openraft=warn") if "RUST_LOG" not in os.environ else None
        child = subprocess.Popen(
            command, stdin=subprocess.DEVNULL, stdout=open(self.log(log), "wb"), stderr=subprocess.STDOUT, env=quiet
        )
        self.children.append(child)
        return child

    def log(self, name):
        return os.path.join(self.workdir, name)

    def cli(self, *words):
        """What `open-store words` printed."""
        command = [self.args.open_store] + [str(word) for word in words]
        try:
            done = subprocess.run(command, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=600)
        except subprocess.TimeoutExpired:
            raise BenchError("`%s` did not finish" % " ".join(command)) from None
        if done.returncode != 0:
            raise BenchError("`%s` failed: %s" % (" ".join(command), done.stderr.strip()))
        return done.stdout

    def cli_table(self, *words):
        """A command's table as records, one per row, by the header's names."""
        lines = self.cli(*words).splitlines()
        header = lines[0].split("\t") if lines else []
        return [dict(zip(header, line.split("\t"))) for line in lines[1:] if line.strip()]

    def cli_record(self, *words):
        """A command's `key<TAB>value` record as a dict."""
        return dict(line.split("\t", 1) for line in self.cli(*words).splitlines() if "\t" in line)

    def ensure_mount(self):
        """The id of the mount of the dataset: one that fits, or one made for the run."""
        args = self.args
        endpoint = self.s3
        for mount in self.cli_table("mount", "list", "--master", "http://" + args.master_addr):
            if mount["name"] != args.mount:
                continue
            wanted = dict(endpoint=endpoint, bucket=args.bucket, prefix="", block_size=str(args.block_size))
            if {name: mount[name] for name in wanted} != wanted:
                raise BenchError("mount %s exists, but not as this run needs it (%s): pass --mount a name that is free" % (args.mount, mount))
            return int(mount["id"])
        keys = ["--access-key", args.s3_access_key, "--secret-key", args.s3_secret_key] if args.s3_access_key else []
        created = self.cli_table(
            "mount", "create", "--master", "http://" + args.master_addr, "--name", args.mount, "--endpoint", endpoint,
            "--region", args.s3_region, "--bucket", args.bucket, "--block-size", str(args.block_size), *keys,
        )
        return int(created[0]["id"])

    @property
    def s3(self):
        """Where the dataset is: an S3 that was there, or the stub as the workers reach it."""
        return self.args.s3_endpoint or "http://" + self.args.stub_advertise

    def upload(self):
        """Puts the dataset on S3, and keeps the size and the digest of every object."""
        args = self.args

        def put(key):
            body = object_body(key, args.file_size)
            client = Client(self.s3, args.s3_region, args.s3_access_key, args.s3_secret_key)
            status, reply = client.request("PUT", object_path(args.bucket, key), body)
            client.close()
            if status != 200:
                raise BenchError("PUT %s answered %d: %s" % (key, status, reply[:200]))
            return key, [len(body), hashlib.sha256(body).hexdigest()]

        print(
            "+ uploading %d objects of %s to %s" % (len(self.keys), human(args.file_size), self.s3), file=sys.stderr, flush=True
        )
        with concurrent.futures.ThreadPoolExecutor(args.concurrency) as pool:
            self.expected.update(dict(pool.map(put, self.keys)))

    def import_dataset(self):
        """Wait for the recursive import before enabling faults or starting reads."""
        path = "/%s/%s" % (self.args.mount, self.directory)
        job = self.cli_record("job", "import", path, "--master", "http://" + self.args.master_addr)
        files = int(self.wait_job(job)["imported_files"])
        if files < len(self.keys):
            raise BenchError("the import found %d files under %s; the dataset has %d" % (files, self.directory, len(self.keys)))

    def arm_stub(self):
        """Turns the stub's faults on. Not before the dataset is in place: a refused read would keep it from getting there."""
        faults = dict(latency_ms=self.args.stub_latency_ms, error_rate=self.args.stub_error_rate, mbps=self.args.stub_mbps)
        status, _ = Client(loopback(self.args.stub_listen)).request("POST", "/%s/faults" % CONTROL, json.dumps(faults).encode())
        if status != 200:
            raise BenchError("the stub refused the faults: POST /%s/faults answered %d" % (CONTROL, status))

    def free(self):
        """Drops the blocks of the dataset from the caches, and waits until that went through."""
        args = self.args
        master = "http://" + args.master_addr
        job = self.cli_record("free", "--master", master, self.mount, self.directory, "--recursive")
        self.wait_job(job)

    def wait_job(self, job):
        args = self.args
        master = "http://" + args.master_addr
        deadline = time.monotonic() + args.job_timeout
        while True:
            state = self.cli_record("job", "status", "--master", master, job["job_id"])
            if state["state"] == "succeeded":
                return state
            if state["state"] not in ("pending", "running"):
                raise BenchError("the %s job %s ended as %s: %s" % (job["kind"], job["job_id"], state["state"], state.get("error", "")))
            if time.monotonic() > deadline:
                raise BenchError("the %s job %s did not finish within %ds" % (job["kind"], job["job_id"], args.job_timeout))
            time.sleep(0.2)

    def counters(self):
        """The worker's samples and the stub's counters as they are now, `None` where there are none."""
        try:
            metrics = scrape(self.args.metrics_addr)
        except BenchError as error:
            if not self.args.no_launch:
                raise
            print("+ no metrics from %s: %s" % (self.args.metrics_addr, error), file=sys.stderr, flush=True)
            metrics = None
        return metrics, self.stub_counters() if self.stub is not None else None

    def stub_counters(self):
        status, body = Client(loopback(self.args.stub_listen), timeout=10).request("GET", "/%s/stats" % CONTROL)
        if status != 200:
            raise BenchError("the stub's counters answered %d" % status)
        return json.loads(body.decode())

    def delta(self, before):
        """What the counters grew by since `before`."""
        metrics, stub = before
        row = {}
        if metrics is not None:
            now = scrape(self.args.metrics_addr)
            row.update({name: now.get(series, 0) - metrics.get(series, 0) for name, series in SAMPLES.items()})
        if stub is not None:
            now = self.stub_counters()
            row.update(
                s3_head=now["heads"] - stub["heads"],
                s3_get=now["gets"] - stub["gets"],
                s3_bytes=now["get_bytes"] - stub["get_bytes"],
            )
        return row

    def factory(self, target):
        """Makes readers of `target`."""
        args = self.args
        if target == "fuse":
            return lambda: fuse_reader(args.fuse_dir, args.mount, self.expected, args.verify)
        if target == "gateway":
            return lambda: http_reader(args.gateway_addr, args.mount, "", "", "", self.expected, args.verify)
        return lambda: http_reader(loopback(self.s3), args.bucket, args.s3_region, args.s3_access_key, args.s3_secret_key, self.expected, args.verify)

    def warm_up(self, factory, target):
        """Reads the first object through `target` until it comes back whole: a mount takes a heartbeat to reach the workers."""
        read, key = factory(), self.keys[0]
        deadline = time.monotonic() + 60
        while True:
            try:
                why = read(key)[2]
            except BenchError as error:
                why = str(error)
            if why is None:
                return
            if time.monotonic() > deadline:
                raise BenchError("%s does not serve %s: %s" % (TARGETS[target], key, why))
            time.sleep(0.5)

    def measure(self, target, name, readers, factory):
        """One pass over the dataset, with what the counters were before and after it."""
        if self.args.pre_pass:
            try:
                subprocess.run(self.args.pre_pass, shell=True, check=True, timeout=600)
            except subprocess.CalledProcessError as error:
                raise BenchError("the --pre-pass command exited with %s" % error.returncode) from None
        before = self.counters()
        seconds, reads = read_all(factory, self.keys, readers)
        outcome = Outcome(target, name, readers, seconds, reads)
        self.outcomes.append(outcome)
        self.evidence.append(self.delta(before))
        print(
            "+ %-22s %-6s x%-3d %9.1f MB/s   p50 %8.1f ms   p99 %8.1f ms   %d failed"
            % (TARGETS[target], name, readers, outcome.mbps, outcome.latency_ms(0.5), outcome.latency_ms(0.99), len(outcome.failures)),
            file=sys.stderr,
            flush=True,
        )

    def run(self):
        args = self.args
        self.mount = self.ensure_mount()
        self.upload()
        self.import_dataset()
        if self.stub is not None:
            self.arm_stub()
        for target in args.targets:
            factory = self.factory(target)
            self.warm_up(factory, target)
            for name, readers in plan(target, args.concurrency):
                if name == "cold":
                    self.free()
                self.measure(target, name, readers, factory)

    def checks(self):
        """What the counters say about each pass: `(what, passed, detail)`. `passed` is `None` where nothing could check it."""
        dataset = len(self.keys) * self.args.file_size
        reads = sum(outcome.objects for outcome in self.outcomes)
        failed = sum(len(outcome.failures) for outcome in self.outcomes)
        rows = [("every read brought its object", failed == 0, "%d of %d reads failed" % (failed, reads))]
        # Blocks the cold pass of a reader count could not write to the cache.
        unwritten = {}
        for outcome, row in zip(self.outcomes, self.evidence):
            if outcome.target == "s3":
                continue
            what = "%s, %s, %d reader(s)" % (TARGETS[outcome.target], outcome.name, outcome.readers)
            fetched = row.get("ufs_bytes", 0) + row.get("peer_bytes", 0)
            if "ufs_bytes" not in row and "s3_get" not in row:
                rows.append((what, None, "nothing to tell: no metrics endpoint answered and the stub is not used"))
            elif outcome.name == "cold":
                unwritten[outcome.readers] = row.get("write_failed", 0)
                from_s3 = max(fetched, row.get("s3_bytes", 0))
                lost = "" if not unwritten[outcome.readers] else "; %d block(s) of it were not written to the cache" % unwritten[outcome.readers]
                rows.append((what, from_s3 >= 0.98 * dataset, "%s fetched for a %s dataset%s" % (human(from_s3), human(dataset), lost)))
            else:
                gets = "%d S3 GETs" % row["s3_get"] if "s3_get" in row else "S3 GETs not counted"
                hot = row.get("ufs_bytes", 0) == 0 and row.get("peer_bytes", 0) == 0 and row.get("s3_get", 0) == 0
                why = ""
                if not hot and unwritten.get(outcome.readers):
                    why = "; the cold pass before could not write %d block(s) to the cache" % unwritten[outcome.readers]
                rows.append((what, hot, "%s, %s fetched%s" % (gets, human(fetched), why)))
        return rows

    def facts(self):
        """What the run was, one line each."""
        args = self.args
        when = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        facts = [
            "Run at %s%s: %s, %s CPUs, Python %s, %s at %s%s."
            % (
                when,
                " (%s)" % args.label if args.label else "",
                platform.platform(),
                os.cpu_count(),
                platform.python_version(),
                self.version,
                args.open_store,
                ", a debug build: build --release for numbers to report" if os.sep + "debug" + os.sep in args.open_store else "",
            ),
            "Dataset: %d objects of %s, %s in all, %d MiB blocks; the SHA-256 of every read is checked: %s."
            % (len(self.keys), human(args.file_size), human(len(self.keys) * args.file_size), args.block_size // MIB, "yes" if args.verify else "no"),
        ]
        if self.stub_used:
            facts.append(
                "S3: the built-in stub on %s, from the first pass on %g ms of latency per read, %.1f%% of the reads refused with a 503, %s."
                % (args.stub_advertise, args.stub_latency_ms, 100 * args.stub_error_rate, "%g MB/s" % args.stub_mbps if args.stub_mbps else "no bandwidth cap")
            )
        else:
            facts.append("S3: %s." % args.s3_endpoint)
        through = " and ".join(TARGETS[target] for target in args.targets if target != "s3") or "nothing"
        if args.no_launch:
            facts.append("open-store: the cluster that already ran at %s, read through %s." % (args.master_addr, through))
        else:
            facts.append(
                "open-store: started by the run, all-in-one with %d worker(s) of %s cache each on a %s MetaStore, read through %s."
                % (args.workers, human(args.disk_bytes), args.backend, through)
            )
        return facts


def report(bench):
    """The run as Markdown."""
    args, outcomes, evidence = bench.args, bench.outcomes, bench.evidence
    lines = ["# M3 benchmark: open-store against direct S3", ""] + ["- " + fact for fact in bench.facts()]
    if not outcomes:
        return "\n".join(lines) + "\n"
    direct = {outcome.readers: outcome for outcome in outcomes if outcome.target == "s3"}
    found = {(outcome.target, outcome.name, outcome.readers): outcome for outcome in outcomes}

    summary = []
    for target in args.targets:
        if target == "s3":
            continue
        hot = found.get((target, "hot", args.concurrency))
        cold = found.get((target, "cold", args.concurrency))
        if not hot or not cold:
            continue
        base = direct.get(args.concurrency)
        compared = (
            "%.2fx of S3 direct with as many readers (%.1f MB/s)" % (hot.mbps / base.mbps, base.mbps)
            if base
            else "with no S3 pass of as many readers to compare"
        )
        summary.append(
            "- **%s**, %d reader(s): hot %.1f MB/s, %s; cold %.1f MB/s."
            % (TARGETS[target], args.concurrency, hot.mbps, compared, cold.mbps)
        )
    if summary:
        lines += [""] + summary

    lines += ["## Results", "", "| Target | Read | Readers | Objects | MB/s | Objects/s | P50 ms | P99 ms | Max ms | vs S3 | Failed |", "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for outcome in outcomes:
        base = direct.get(outcome.readers)
        ratio = "%.2fx" % (outcome.mbps / base.mbps) if base and outcome.target != "s3" else "-"
        lines.append(
            "| %s | %s | %d | %d | %.1f | %.1f | %.1f | %.1f | %.1f | %s | %d |"
            % (
                TARGETS[outcome.target], outcome.name, outcome.readers, outcome.objects, outcome.mbps,
                outcome.objects / outcome.seconds, outcome.latency_ms(0.5), outcome.latency_ms(0.99), outcome.latency_ms(1),
                ratio, len(outcome.failures),
            )
        )

    headings = ["Hits", "Misses", "From UFS", "From peers", "Write failures", "Stale versions", "S3 HEAD", "S3 GET", "S3 bytes"]
    names = ["hits", "misses", "ufs_bytes", "peer_bytes", "write_failed", "stale", "s3_head", "s3_get", "s3_bytes"]
    bytes_at = {2, 3, 8}
    lines += ["", "## What the counters say about each pass", "", "| Target | Read | Readers | %s |" % " | ".join(headings), "|---|---|---:|" + "---:|" * len(names)]
    for outcome, row in zip(outcomes, evidence):
        # S3 direct touches neither the workers nor, as a rule, anything of open-store.
        row = {} if outcome.target == "s3" else row
        cells = []
        for position, name in enumerate(names):
            cells.append("-" if name not in row else human(row[name]) if position in bytes_at else "%d" % row[name])
        lines.append("| %s | %s | %d | %s |" % (TARGETS[outcome.target], outcome.name, outcome.readers, " | ".join(cells)))

    lines += ["", "## Checks", "", "| Check | Result | Detail |", "|---|---|---|"]
    for what, passed, detail in bench.checks():
        lines.append("| %s | %s | %s |" % (what, {True: "passed", False: "FAILED", None: "not checked"}[passed], detail))
    lines += [
        "",
        "MB/s is 10^6 bytes over the wall time of a pass; P50 and P99 are the nearest-rank latencies of one object read whole.",
        "A cold pass follows a `free` job. Its hits are blocks a readahead had fetched moments before the reader asked for them:",
        "what makes it cold is that every block was fetched during the pass. The worker's counters are the sum over the workers,",
        "and each block fetched from S3 uses a conditional ranged GET. Metadata requests are counted separately.",
    ]
    return "\n".join(lines) + "\n"


def build_parser():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--serve-stub", action="store_true", help="run the S3 stub alone and nothing else, for a cluster deployed elsewhere"
    )
    dataset = parser.add_argument_group("dataset")
    dataset.add_argument("--files", type=positive, default=128, help="objects in the dataset (default: 128)")
    dataset.add_argument(
        "--objects-per-dir", type=positive, default=32,
        help="objects per directory of the dataset (default: 32)",
    )
    dataset.add_argument("--file-size", type=parse_size, default=16 * MIB, help="bytes per object (default: 16MiB)")
    dataset.add_argument("--bucket", default="bench", help="bucket of the dataset on S3 (default: bench)")
    dataset.add_argument(
        "--prefix", default="bench", help="key prefix of the dataset on S3, which is also its directory in the cluster (default: bench)"
    )
    dataset.add_argument("--mount", default="bench", help="name of the mount, so of the bucket the gateway serves (default: bench)")
    dataset.add_argument(
        "--block-size", type=parse_size, default=4 * MIB, help="block size of the mount when the run creates it (default: 4MiB)"
    )
    workload = parser.add_argument_group("workload")
    workload.add_argument("--targets", default="s3,gateway", help="comma separated: s3, gateway, fuse (default: s3,gateway)")
    workload.add_argument(
        "--concurrency", type=positive, default=8, help="threads reading at once in the concurrent passes (default: 8)"
    )
    workload.add_argument("--fuse-dir", help="where the cluster is mounted with FUSE, to read through it")
    workload.add_argument("--no-verify", dest="verify", action="store_false", help="do not check the SHA-256 of what was read")
    workload.add_argument(
        "--pre-pass", metavar="COMMAND", help="shell command run before every pass, for example one that drops the page cache"
    )
    s3 = parser.add_argument_group("S3")
    s3.add_argument("--s3-endpoint", help="an S3 that is already there, http://host:port, instead of the built-in stub")
    s3.add_argument("--s3-region", default="us-east-1", help="signing region of that S3 (default: us-east-1)")
    s3.add_argument("--s3-access-key", default=os.environ.get("AWS_ACCESS_KEY_ID"), help="or AWS_ACCESS_KEY_ID in the environment")
    s3.add_argument("--s3-secret-key", default=os.environ.get("AWS_SECRET_ACCESS_KEY"), help="or AWS_SECRET_ACCESS_KEY")
    s3.add_argument("--stub-listen", default="127.0.0.1:9500", help="host:port the stub listens on (default: 127.0.0.1:9500)")
    s3.add_argument("--stub-advertise", help="host:port the workers reach the stub at, when that is not where it listens")
    s3.add_argument("--stub-dir", help="where the stub keeps the objects (default: a directory of the run)")
    s3.add_argument("--stub-latency-ms", type=float, default=0, help="what every object read waits before it is answered")
    s3.add_argument("--stub-error-rate", type=float, default=0, help="share of the object reads refused with a 503, 0.01 for 1%%")
    s3.add_argument("--stub-mbps", type=float, default=0, help="bandwidth the stub serves at, in MB/s; 0 is no cap")
    cluster = parser.add_argument_group("cluster")
    cluster.add_argument("--open-store", metavar="BIN", help="the open-store binary (default: the one on the PATH, or built here)")
    cluster.add_argument("--no-launch", action="store_true", help="read through a cluster and gateway that already run, at the addresses below")
    cluster.add_argument("--master-addr", default="127.0.0.1:9000", help="of the Master (default: 127.0.0.1:9000)")
    cluster.add_argument("--metastore-addr", default="127.0.0.1:9100", help="of the MetaStore the run starts (default: 127.0.0.1:9100)")
    cluster.add_argument("--gateway-addr", default="127.0.0.1:9300", help="of the S3 gateway (default: 127.0.0.1:9300)")
    cluster.add_argument("--metrics-addr", default="127.0.0.1:9400", help="of the workers' metrics endpoint (default: 127.0.0.1:9400)")
    cluster.add_argument("--workers", type=positive, default=1, help="workers in the cluster the run starts (default: 1)")
    cluster.add_argument("--disk-bytes", type=parse_size, default=64 * 1024 * MIB, help="cache of each worker (default: 64GiB)")
    cluster.add_argument("--backend", choices=("rocksdb", "memory"), default="rocksdb", help="of the MetaStore (default: rocksdb)")
    cluster.add_argument("--work-dir", help="where the run keeps everything (default: a temporary directory)")
    cluster.add_argument("--job-timeout", type=positive, default=300, help="seconds an import or free job may take (default: 300)")
    output = parser.add_argument_group("output")
    output.add_argument("--out", metavar="FILE", help="also write the Markdown report here")
    output.add_argument("--json", metavar="FILE", help="also write the passes, the counters and the checks as JSON here")
    output.add_argument("--keep", action="store_true", help="keep what the run created, also when all went well")
    output.add_argument("--label", help="what to call the run in the report")
    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()
    if not args.stub_advertise:
        args.stub_advertise = args.stub_listen
    if args.s3_endpoint:
        args.stub_advertise = args.s3_endpoint[len("http://"):].rstrip("/")
        faults = [name for name in ("stub_dir", "stub_latency_ms", "stub_error_rate", "stub_mbps") if getattr(args, name)]
        if faults:
            parser.error("--s3-endpoint names an S3 that is already there, where %s would do nothing" % ", ".join("--" + f.replace("_", "-") for f in faults))
    if args.serve_stub:
        try:
            run_stub(args)
        except (BenchError, OSError) as error:
            return fail(error)
        return 0

    args.targets = [target.strip() for target in args.targets.split(",") if target.strip()]
    if not args.targets or any(target not in TARGETS for target in args.targets):
        parser.error("--targets is comma separated: s3, gateway, fuse")
    if "fuse" in args.targets and not args.fuse_dir:
        parser.error("--fuse-dir says where the cluster is mounted")
    if not args.prefix.strip("/"):
        parser.error("--prefix must name a directory")
    if args.s3_access_key is None:
        args.s3_access_key = args.s3_secret_key = ""
    if bool(args.s3_access_key) != bool(args.s3_secret_key):
        parser.error("--s3-access-key and --s3-secret-key go together")
    try:
        args.open_store = find_open_store(args.open_store)
        version = subprocess.run([args.open_store, "--version"], capture_output=True, text=True, timeout=30)
        if version.returncode != 0:
            raise BenchError("`%s --version` failed: %s" % (args.open_store, version.stderr.strip()))
        for address in (args.stub_listen, args.stub_advertise, args.master_addr, args.metastore_addr, args.gateway_addr, args.metrics_addr):
            host_port(address)
        if args.s3_endpoint:
            host_port(args.s3_endpoint)
    except (BenchError, OSError, subprocess.SubprocessError) as error:
        return fail(error)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))

    bench = Bench(args, version.stdout.strip())
    stopped = None
    try:
        bench.start()
        bench.run()
    except BenchError as error:
        stopped = str(error)
    except KeyboardInterrupt:
        stopped = "interrupted"
    except OSError as error:
        stopped = str(error)
    finally:
        bench.stop()

    failed = sum(len(outcome.failures) for outcome in bench.outcomes)
    checks = bench.outcomes and bench.checks()
    if bench.outcomes:
        text = report(bench)
        print(text, end="")
        if args.out:
            with open(args.out, "w") as file:
                file.write(text)
        if args.json:
            with open(args.json, "w") as file:
                json.dump({"facts": bench.facts(), "passes": [o.as_dict() for o in bench.outcomes], "counters": bench.evidence, "checks": checks}, file, indent=1)
                file.write("\n")
    created = bench.workdir and not args.work_dir
    if stopped is None and failed == 0 and all(passed is not False for _, passed, _ in checks) and created and not args.keep:
        shutil.rmtree(bench.workdir, ignore_errors=True)
    else:
        where = " kept in %s" % bench.workdir if bench.workdir else ""
        print("The run stopped: %s%s" % (stopped, where) if stopped else "The run's files are%s" % where, file=sys.stderr)
        if stopped:
            print(log_tail(bench.log("all-in-one.log"), skip="openraft"), file=sys.stderr)
    return 1 if stopped or failed else 2 if any(passed is False for _, passed, _ in checks) else 0


def fail(error):
    """Says what went wrong, in one line, as a command should."""
    print("bench_m3: %s" % error, file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
