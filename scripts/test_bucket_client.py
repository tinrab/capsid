#!/usr/bin/env python3
"""Check the guest client's buckets against an in-memory local Capsid socket."""

import hashlib
import http.server
import json
import socketserver
import sys
import tempfile
import threading
import unittest
import urllib.parse
from pathlib import Path

from repository import REPO

sys.path.insert(0, str(REPO / "sdk/python"))

import capsid.bucket  # noqa: E402

METADATA = capsid.constants.BUCKET_METADATA_PREFIX


class FakeBuckets:
    """The guest-visible semantics of the gateway's native bucket routes."""

    def __init__(self, bound):
        self.lock = threading.Lock()
        # Each bucket's objects by key, and whether the launch binds it to write.
        self.buckets = {name: {} for name in bound}
        self.writes = bound
        self.requests = []

    @staticmethod
    def error(status, category, message, **details):
        return status, {"failure": category, "reason": message, **details}

    @staticmethod
    def etag(record):
        return '"' + record["digest"].removeprefix("sha256:") + '"'

    def handle(self, method, parts, query, headers, data):
        self.requests.append((method, "/".join(parts), query))
        if parts == ["buckets"]:
            names = [{"name": name} for name in self.buckets]
            return 200, names
        name, operation = parts[1], parts[2]
        if name not in self.buckets:
            return self.error(403, "permission_denied", f"bucket {name} is not bound")
        objects = self.buckets[name]
        key = query.get("key")
        with self.lock:
            if operation == "objects" and method == "PUT":
                if not self.writes[name]:
                    return self.error(403, "permission_denied", "read binding")
                current = objects.get(key)
                request = headers.get(capsid.constants.REQUEST_HEADER)
                if current is not None and current["request_id"] == request:
                    return 200, self.public(current)
                expected = headers.get("if-match")
                if expected and (current is None or self.etag(current) != expected):
                    return self.error(412, "precondition_failed", "If-Match")
                if headers.get("if-none-match") == "*" and current is not None:
                    return self.error(412, "precondition_failed", "exists")
                record = {
                    "key": key,
                    "digest": "sha256:" + hashlib.sha256(data).hexdigest(),
                    "bytes": len(data),
                    "content_type": headers.get(
                        "content-type", "application/octet-stream"
                    ),
                    "written_at": 1,
                    "request_id": request,
                    "metadata": {
                        header[len(METADATA) :]: value
                        for header, value in headers.items()
                        if header.startswith(METADATA)
                    },
                    "data": data,
                }
                objects[key] = record
                return 200, self.public(record)
            if operation == "objects" and method == "GET":
                record = objects.get(key)
                if record is None:
                    return self.error(404, "not_found", "no such object")
                data = record["data"]
                if "range" in headers:
                    start, end = headers["range"].removeprefix("bytes=").split("-")
                    end = int(end) + 1 if end else len(data)
                    return 206, data[int(start) : end]
                return 200, data
            if operation == "objects" and method == "DELETE":
                record = objects.get(key)
                expected = query.get("if_match")
                if expected and (record is None or self.etag(record) != expected):
                    return self.error(412, "precondition_failed", "If-Match")
                if record is None:
                    return self.error(404, "not_found", "no such object", key=key)
                del objects[key]
                return 200, self.public(record)
            if operation == "head":
                record = objects.get(key)
                if record is None:
                    return self.error(404, "not_found", "no such object")
                return 200, self.public(record)
            if operation == "copy":
                copy = json.loads(data)["copy"]
                source = self.buckets[copy["source_bucket"]].get(copy["source_key"])
                if source is None:
                    return self.error(404, "not_found", "no such object")
                if copy.get("conditions") and copy["key"] in objects:
                    return self.error(412, "precondition_failed", "exists")
                objects[copy["key"]] = dict(source, key=copy["key"])
                return 200, self.public(objects[copy["key"]])
            if operation == "list":
                prefix = query.get("prefix", "")
                after = query.get("after", "")
                limit = int(query.get("limit", 2))
                keys = sorted(k for k in objects if k.startswith(prefix) and k > after)
                page = keys[:limit]
                listing = {
                    "objects": [self.public(objects[k]) for k in page],
                    "next": page[-1] if len(keys) > limit else None,
                }
                return 200, listing
        return self.error(404, "not_found", "unknown endpoint")

    @staticmethod
    def public(record):
        return {k: v for k, v in record.items() if k != "data"}


def serve(state, path):
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def address_string(self):
            return "guest"

        def dispatch(self):
            target = urllib.parse.urlsplit(self.path)
            query = dict(urllib.parse.parse_qsl(target.query))
            parts = target.path.strip("/").split("/")
            length = int(self.headers.get("content-length", 0))
            data = self.rfile.read(length) if length else b""
            headers = {key.lower(): value for key, value in self.headers.items()}
            status, reply = state.handle(self.command, parts[1:], query, headers, data)
            if isinstance(reply, bytes):
                payload, content_type = reply, "application/octet-stream"
            else:
                payload, content_type = json.dumps(reply).encode(), "application/json"
            self.send_response(status)
            self.send_header("content-type", content_type)
            self.send_header("content-length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_POST = do_PUT = do_DELETE = dispatch

    class Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
        daemon_threads = True

    server = Server(str(path), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


class BucketClientTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.socket = Path(self.directory.name) / "capsid.sock"
        self.state = FakeBuckets({"reports": True, "logs": False})
        self.server = serve(self.state, self.socket)
        self.client = capsid.Client(str(self.socket))

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.directory.cleanup()

    def bucket(self, name):
        return capsid.Bucket(name, client=self.client)

    def test_put_get_and_head_carry_bytes_and_metadata(self):
        reports = self.bucket("reports")
        key = "a b/c?d&e"
        written = reports.put(
            key, b"hello world", content_type="text/plain", metadata={"run": "7"}
        )
        self.assertEqual(written.size, 11)
        self.assertEqual(
            written.etag, '"' + hashlib.sha256(b"hello world").hexdigest() + '"'
        )
        self.assertEqual(reports.get(key), b"hello world")
        self.assertEqual(reports.get(key, range=(6, None)), b"world")
        self.assertEqual(reports.get(key, range=(0, 4)), b"hello")
        head = reports.head(key)
        self.assertEqual(
            (head.content_type, head.metadata), ("text/plain", {"run": "7"})
        )
        method, _, query = self.state.requests[0]
        self.assertEqual((method, query["key"]), ("PUT", key))

    def test_conditions_raise_precondition_failed(self):
        reports = self.bucket("reports")
        first = reports.put("lock", b"one", if_absent=True)
        with self.assertRaises(capsid.PreconditionFailed):
            reports.put("lock", b"two", if_absent=True)
        second = reports.put("lock", b"two", if_match=first.etag)
        with self.assertRaises(capsid.PreconditionFailed):
            reports.put("lock", b"three", if_match=first.etag)
        with self.assertRaises(capsid.PreconditionFailed):
            reports.remove("lock", if_match=first.etag)
        self.assertEqual(reports.remove("lock", if_match=second.etag).etag, second.etag)
        self.assertIsNone(reports.remove("lock"))
        with self.assertRaises(capsid.PermissionDenied):
            self.bucket("gone").remove("lock")

    def test_a_put_retried_under_its_request_id_succeeds(self):
        reports = self.bucket("reports")
        first = reports.put("lock", b"one", if_absent=True, request_id="retry")
        again = reports.put("lock", b"one", if_absent=True, request_id="retry")
        self.assertEqual(again, first)

    def test_a_read_binding_refuses_writes_and_missing_keys_are_not_found(self):
        with self.assertRaises(capsid.CapsidError) as error:
            self.bucket("logs").put("x", b"x")
        self.assertEqual(error.exception.category, "permission_denied")
        with self.assertRaises(capsid.CapsidError) as error:
            self.bucket("reports").get("missing")
        self.assertEqual(error.exception.category, "not_found")

    def test_list_follows_pages_and_copy_moves_no_bytes(self):
        reports = self.bucket("reports")
        for key in ("logs/1", "logs/2", "logs/3", "other"):
            reports.put(key, key.encode())
        self.assertEqual(
            [item.key for item in reports.list("logs/")], ["logs/1", "logs/2", "logs/3"]
        )
        copied = reports.copy("logs/1", "copied")
        self.assertEqual(copied.etag, reports.head("logs/1").etag)
        with self.assertRaises(capsid.PreconditionFailed):
            reports.copy("logs/2", "copied", if_absent=True)
        self.assertEqual(capsid.buckets(self.client), ["reports", "logs"])


if __name__ == "__main__":
    unittest.main()
