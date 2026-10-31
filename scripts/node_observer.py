"""Observe an acceptance node's actual controller, supervisors, and VMM identities."""

import json
import threading
import traceback
from pathlib import Path


class NodeObserver:
    def __init__(self, session):
        self.session = session
        self.identities = {}
        self.error = None
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _remember(self):
        for path in (self.session.root / "attempts").glob("*/network.json"):
            lease = json.loads(path.read_bytes())
            for key in ("supervisor", "dns", "gateway", "proxy"):
                if (record := lease.get(key)) is not None:
                    self.identities[(record["pid"], record["start_ticks"])] = record
        for path in (self.session.root / "disk-leases/owners").glob("*.json"):
            value = json.loads(path.read_bytes())
            owned = [value["owner"]["supervisor"]]
            if value["phase"]["kind"] in ("formatting", "running"):
                owned.append(value["phase"]["process"])
            for record in owned:
                self.identities[(record["pid"], record["start_ticks"])] = record
        for path in (self.session.root / "preparations").glob("*/guard.json"):
            value = json.loads(path.read_bytes())
            for record in (value["owner"], value.get("worker")):
                if record is not None:
                    self.identities[(record["pid"], record["start_ticks"])] = record
        for category in ("preparations", "attempts", "publishers"):
            for path in (self.session.root / category).glob("*/status.json"):
                value = json.loads(path.read_bytes())
                owned = (
                    [value["process"]] if "process" in value else [value["supervisor"]]
                )
                if value.get("runtime", {}).get("kind") == "running":
                    owned.append(value["runtime"]["process"])
                if value.get("formatter", {}).get("kind") == "running":
                    owned.append(value["formatter"]["process"])
                for record in owned:
                    self.identities[(record["pid"], record["start_ticks"])] = record
        daemon = self.session.daemon
        if daemon is not None and daemon.poll() is None:
            pid = daemon.pid
            ticks = int(
                Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()[19]
            )
            self.identities[(pid, ticks)] = {"pid": pid, "start_ticks": ticks}

    def _run(self):
        while not self.stopped.wait(0.02):
            try:
                self._remember()
            except (FileNotFoundError, ProcessLookupError):
                pass
            except Exception:  # noqa: BLE001 - propagate observer failures when joining
                self.error = traceback.format_exc()
                return

    def stop(self):
        self.stopped.set()
        self.thread.join(timeout=5)
        if self.thread.is_alive() or self.error:
            raise RuntimeError(self.error or "node process observer did not stop")
        return list(self.identities.values())
