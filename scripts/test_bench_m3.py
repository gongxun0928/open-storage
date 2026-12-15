"""Regression checks for the S3 source used by concurrent Refresh tests."""

import hashlib
import http.client
import tempfile
import threading
import unittest

from bench_m3 import Faults, Store, StubHandler, StubServer


class ConditionalGetTest(unittest.TestCase):
    def test_overwrite_between_headers_and_body(self):
        # Force the overwrite at precisely the point a GET has promised its ETag.
        class Overwrite(StubHandler):
            def end_headers(self):
                super().end_headers()
                if self.command == "GET" and self.headers.get("If-Match") == quoted:
                    self.server.store.put("bucket", "obj", b"new-data")

        with tempfile.TemporaryDirectory() as root, StubServer(("127.0.0.1", 0), Overwrite) as server:
            server.store, server.faults = Store(root), Faults()
            quoted = '"%s"' % server.store.put("bucket", "obj", b"old-data")
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            conn = http.client.HTTPConnection(*server.server_address, timeout=5)
            try:
                headers = {"If-Match": quoted, "Range": "bytes=0-2"}
                conn.request("GET", "/bucket/obj", headers=headers)
                reply = conn.getresponse()
                self.assertEqual((reply.status, reply.getheader("ETag"), reply.read()), (206, quoted, b"old"))
                conn.request("GET", "/bucket/obj", headers=headers)
                reply = conn.getresponse()
                self.assertEqual(reply.status, 412)
                reply.read()
                self.assertEqual(server.faults.snapshot()["precondition_failed"], 1)
                conn.request("GET", "/bucket/obj")
                reply = conn.getresponse()
                body = reply.read()
                self.assertEqual(body, b"new-data")
                self.assertEqual(reply.getheader("ETag"), '"%s"' % hashlib.md5(body).hexdigest())
            finally:
                conn.close()
                server.shutdown()
                thread.join()


if __name__ == "__main__":
    unittest.main()
