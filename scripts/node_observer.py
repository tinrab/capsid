"""Observe an acceptance node's actual controller, supervisors, and VMM identities."""

import json
import threading
import traceback

from acceptance_process import identity, remember


class NodeObserver:
    def __init__(self, session):
        self.session = session
        self.identities = {}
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

    def _run(self):
        while not self.stopped.wait(0.02):
            try:
                self._remember()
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
