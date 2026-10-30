"""Minimal client for Cell ledgers, for code running inside a Cell sandbox.

Copy this single file into an image. It uses only the standard library and
talks to the local Cell socket; Cell attaches the sandbox's identity, so no
credentials or cluster addresses are needed.

    from cell_ledger import Ledger

    tasks = Ledger("tasks")
    index = tasks.append({"url": "https://example.com"})
    for entry in tasks.follow(start=1):
        print(entry["index"], entry["data"])
"""

import http.client
import json
import os
import socket
import threading
import urllib.parse
import uuid

SOCKET = "/run/cell/cell.sock"
LOOPBACK = ("127.0.0.1", 7377)


class LedgerError(Exception):
    """A categorized rejection, such as `conflict` or `permission_denied`."""

    def __init__(self, status, code, message):
        super().__init__(f"{code}: {message}")
        self.status = status
        self.code = code
        self.message = message


class _UnixConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout):
        super().__init__("cell", timeout=timeout)
        self._path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self._path)


class Ledger:
    """One ledger bound to this sandbox, selected by its binding name."""

    def __init__(self, name, socket_path=None, timeout=45):
        self.name = name
        self.socket_path = socket_path or os.environ.get("CELL_SOCKET", SOCKET)
        self.timeout = timeout
        self.lease_token = None

    def _connection(self):
        if os.path.exists(self.socket_path):
            return _UnixConnection(self.socket_path, self.timeout)
        return http.client.HTTPConnection(*LOOPBACK, timeout=self.timeout)

    def _call(self, method, path, query=None, body=None, headers=None):
        target = f"/ledgers/{urllib.parse.quote(self.name)}{path}"
        if query:
            target += "?" + urllib.parse.urlencode(query)
        headers = dict(headers or {})
        if self.lease_token is not None:
            headers["x-cell-lease"] = self.lease_token
        payload = None
        if body is not None:
            payload = json.dumps(body).encode()
            headers["content-type"] = "application/json"
        connection = self._connection()
        try:
            connection.request(method, target, body=payload, headers=headers)
            response = connection.getresponse()
            reply = json.loads(response.read() or b"null")
        finally:
            connection.close()
        if response.status != 200:
            reply = reply if isinstance(reply, dict) else {}
            raise LedgerError(
                response.status,
                reply.get("code", "internal"),
                reply.get("error", "ledger request failed"),
            )
        return reply

    def append(self, data, expect_next=None, request_id=None):
        """Commit one JSON value and return its index.

        Retrying with the same `request_id` after a lost response never appends
        twice. With `expect_next`, the append succeeds only at that index.
        """
        query = {} if expect_next is None else {"expect_next": expect_next}
        headers = {"x-cell-request-id": str(request_id or uuid.uuid4())}
        return self._call("POST", "/entries", query, data, headers)["index"]

    def read(self, start=1, limit=None, wait_millis=0):
        """Return a page: `snapshot` (when `start` was truncated), `entries`, `next`."""
        query = {"from": start, "wait_millis": wait_millis}
        if limit is not None:
            query["limit"] = limit
        return self._call("GET", "/entries", query)

    def follow(self, start=1, wait_millis=10_000):
        """Yield the covering snapshot, if any, then every entry, forever."""
        while True:
            page = self.read(start, wait_millis=wait_millis)
            if page.get("snapshot") is not None:
                yield {"snapshot": page["snapshot"]}
            yield from page["entries"]
            start = page["next"]

    def snapshot(self, index, data, request_id=None):
        """Store state covering entries up to `index`; Cell deletes those entries."""
        headers = {"x-cell-request-id": str(request_id or uuid.uuid4())}
        return self._call("POST", "/snapshot", {"index": index}, data, headers)["index"]

    def acquire(self, ttl_millis=30_000):
        """Acquire or renew the exclusive lease; later writes present its token."""
        lease = self._call("POST", "/lease", {"ttl_millis": ttl_millis})
        self.lease_token = lease["token"]
        return lease

    def release(self):
        """Release the lease held by this sandbox."""
        self._call("POST", "/lease", {"release": "true"})
        self.lease_token = None

    def hold(self, ttl_millis=30_000):
        """Hold the lease for a `with` block, renewing it in the background.

        Renewal runs every third of `ttl_millis`. If it fails, the lease may
        lapse; later writes then fail with `conflict` rather than interleave.
        """
        return _Held(self, ttl_millis)


class _Held:
    def __init__(self, ledger, ttl_millis):
        self.ledger = ledger
        self.ttl_millis = ttl_millis
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self._renew, daemon=True)
        self.error = None

    def __enter__(self):
        lease = self.ledger.acquire(self.ttl_millis)
        self.thread.start()
        return lease

    def _renew(self):
        while not self.stopped.wait(self.ttl_millis / 3000):
            try:
                self.ledger.acquire(self.ttl_millis)
            except (LedgerError, OSError) as error:
                self.error = error
                return

    def __exit__(self, *_):
        self.stopped.set()
        self.thread.join()
        self.ledger.release()
