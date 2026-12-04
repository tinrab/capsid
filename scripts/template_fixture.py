"""Shared pieces of the template suites: the pinned wheel, a host resource watch,
and the run requests and CLI arguments that start template clones."""

import json
import shutil
import threading
import time
from pathlib import Path

from guest_images import STATE_RECORD_VERSION

REPO = Path(__file__).resolve().parent.parent
WHEEL_SHA256 = "4721f391ed90541fddacab5acf947aa0d3dc7d27b2e1e8eda2be8970586c3274"


class ResourceLimits:
    """Sample all host VMMs, including guests still stopping, every 50 ms."""

    def __init__(self):
        self.peak_vmm_count = 0
        self.minimum_disk_free_bytes = shutil.disk_usage(REPO).free
        self.error = None
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self):
        try:
            while not self.stopped.is_set():
                count = 0
                for path in Path("/proc").glob("[0-9]*/comm"):
                    try:
                        if path.read_text().strip() == "firecracker":
                            fields = (
                                (path.parent / "stat")
                                .read_text()
                                .rsplit(")", 1)[1]
                                .split()
                            )
                            count += fields[0] not in ("Z", "X")
                    except (FileNotFoundError, ProcessLookupError):
                        pass
                self.peak_vmm_count = max(self.peak_vmm_count, count)
                self.minimum_disk_free_bytes = min(
                    self.minimum_disk_free_bytes, shutil.disk_usage(REPO).free
                )
                self.stopped.wait(0.05)
        except Exception as error:
            self.error = str(error)

    def valid(self):
        return (
            self.error is None
            and self.peak_vmm_count <= 3
            and self.minimum_disk_free_bytes >= 20 * 1024**3
        )

    def stop(self):
        self.stopped.set()
        self.thread.join(timeout=5)
        assert not self.thread.is_alive(), "resource observer did not stop"
        assert self.error is None, self.error


class Fixture:
    def __init__(self, session):
        self.session = session

    def request(self, method, path, body=None, expected=200):
        return self.session.request(method, path, body, expected)

    def template(self, target):
        return self.request("GET", f"/v1/templates/{target}")

    def run_status(self, request):
        return self.request("GET", f"/v1/runs/{request}")

    def accept_clone(self, name, target, request, expected=200):
        return self.request(
            "POST",
            "/v1/runs",
            {
                "request_id": request,
                "run": {
                    "name": name,
                    "template": target,
                    "environment": {"FRESH": name},
                    "egress": "none",
                    "resources": {"vcpus": 1, "memory_mib": 512, "writable_mib": 128},
                },
            },
            expected,
        )

    def created(self, request):
        def selected():
            value = self.run_status(request)
            if "instance" in value:
                return value["instance"]
            assert value["state"]["kind"] == "pending", value
            return None

        return self.session.wait(selected, timeout=60)

    def running(self, target):
        def ready():
            value = self.session.inspect(target)
            assert value["observed"]["kind"] not in ["failed", "unknown", "removed"], (
                value
            )
            return value if value["observed"]["kind"] == "running" else None

        return self.session.wait(ready, timeout=45)

    def exec(self, instance, *argv):
        return self.session.command(
            "exec",
            instance["id"],
            "--attempt",
            instance["attempt"],
            "--",
            *argv,
            timeout=60,
        )

    @staticmethod
    def clone_arguments(name, target, request):
        return [
            "run",
            "-d",
            "--name",
            name,
            "--template",
            target,
            "--request-id",
            request,
            "--memory-mib",
            "512",
            "--writable-mib",
            "128",
            "--egress",
            "none",
            "--env",
            f"FRESH={name}",
        ]

    def timing(self, instance, label, started):
        path = self.session.root / "attempts" / instance["attempt"] / "startup.json"
        timeline = json.loads(path.read_text())
        assert (
            timeline["version"] == STATE_RECORD_VERSION
            and timeline["attempt"] == instance["attempt"]
        )
        names = [
            "preparation_started",
            "files_ready",
            "runtime_started",
            "management_ready",
        ]
        assert all(timeline[name] is not None for name in names), timeline
        assert len({timeline[name]["boot_id"] for name in names}) == 1
        values = [timeline[name]["ms"] for name in names]
        assert values == sorted(values)
        return {
            "kind": label,
            "instance": instance["id"],
            "attempt": instance["attempt"],
            "request_to_first_command_seconds": time.monotonic() - started,
            "file_preparation_ms": values[1] - values[0],
            "vmm_start_ms": values[2] - values[1],
            "vmm_to_management_ready_ms": values[3] - values[2],
            "timeline": timeline,
        }


def write_definition(root, spec):
    path = root / f"{spec['name']}.toml"
    lines = [
        f"{key} = {json.dumps(value)}"
        for key, value in spec.items()
        if not isinstance(value, dict)
    ]
    for table, values in spec.items():
        if isinstance(values, dict):
            lines.extend(["", f"[{table}]"])
            lines.extend(
                f"{key} = {json.dumps(value)}" for key, value in values.items()
            )
    path.write_text("\n".join(lines) + "\n")
    return path
