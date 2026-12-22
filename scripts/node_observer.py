"""Observe an acceptance node's actual controller, supervisors, and VMM identities."""

import contextlib
import json
import threading
import traceback
from pathlib import Path

from acceptance_process import (
    identity,
    process,
    remember,
    terminate_owned,
    wait_until,
)


class NodeObserver:
    def __init__(self, session):
        self.session = session
        self.identities = {}
        self.ended = set()
        # The most VMMs that ran at once, those still stopping included.
        self.peak_vmms = 0
        self.error = None
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _record(self, record):
        self.identities[(record["pid"], record["start_ticks"])] = record

    def _remember(self):
        root = self.session.root
        for path in (root / "attempts").glob("*/network.json"):
            lease = json.loads(path.read_bytes())
            for key in ("supervisor", "dns", "gateway", "proxy"):
                if (record := lease.get(key)) is not None:
                    self._record(record)
        for path in (root / "disk-leases/owners").glob("*.json"):
            value = json.loads(path.read_bytes())
            self._record(value["owner"]["supervisor"])
            if value["phase"]["kind"] in ("formatting", "running"):
                self._record(value["phase"]["process"])
        for path in (root / "preparations").glob("*/guard.json"):
            value = json.loads(path.read_bytes())
            for record in (value["owner"], value.get("worker")):
                if record is not None:
                    self._record(record)
        remember(root, self.identities, ("preparations", "attempts", "publishers"))
        daemon = self.session.daemon
        if daemon is not None and daemon.poll() is None:
            self._record(identity(daemon.pid))

    def _count(self):
        running = 0
        for key, record in self.identities.items():
            if key in self.ended:
                continue
            if not process(record):
                self.ended.add(key)
            elif Path(f"/proc/{key[0]}/comm").read_text() == "firecracker\n":
                running += 1
        self.peak_vmms = max(self.peak_vmms, running)

    def _run(self):
        while not self.stopped.wait(0.02):
            try:
                self._remember()
                self._count()
            except (FileNotFoundError, ProcessLookupError):
                pass
            except Exception:
                self.error = traceback.format_exc()
                return

    def stop(self):
        self.stopped.set()
        self.thread.join(timeout=5)
        if self.thread.is_alive() or self.error:
            raise RuntimeError(self.error or "node process observer did not stop")
        return list(self.identities.values())

    def close(self, timeout=15):
        """Fail unless every process seen ends by itself. One that doesn't is
        killed, so that a failed suite leaves nothing running."""
        self.stopped.set()
        self.thread.join(timeout=5)
        seen = list(self.identities.values())
        with contextlib.suppress(TimeoutError):
            wait_until(lambda: not any(map(process, seen)), timeout)
        forced, remaining = terminate_owned(seen)
        self.stop()
        assert not forced and not remaining, {"killed": forced, "live": remaining}
