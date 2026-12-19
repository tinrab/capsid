"""Shared pieces of the suites that run Python sandboxes from a committed image:
the pinned wheel, the base image import, the commit step, a host resource watch,
and the run requests and CLI arguments that start clones of a committed image."""

import json
import os
import shutil
import threading
import time
from pathlib import Path

from acceptance_process import stat
from acceptance_suite import REPO
from guest_images import STATE_RECORD_VERSION

WHEEL_SHA256 = "4721f391ed90541fddacab5acf947aa0d3dc7d27b2e1e8eda2be8970586c3274"
# The name the Python layout is imported under; commits extend it.
PYTHON_BASE = "python-base"
IDLE = ["/bin/sh", "-c", "while :; do sleep 1; done"]
# A commit pauses the sandbox, writes its layer, and prepares the image in the
# builder VM.
COMMIT_TIMEOUT = 900


def import_python(session, layout):
    """Import the Python layout as `PYTHON_BASE`, the image sources start from."""
    session.command(
        "image", "import", layout.resolve(), "--name", PYTHON_BASE, timeout=600
    )


def commit(session, sandbox, name, written=None):
    """Commit a sandbox as the image `name` once it runs, and once it has
    written the file `written` when one is given; return the preparation."""
    session.wait(lambda: session.inspect(sandbox)["observed"]["kind"] == "running", 120)
    if written is not None:
        session.wait(
            lambda: (
                session.execute(
                    "exec", sandbox, "--", "test", "-s", written, expected=None
                ).returncode
                == 0
            ),
            60,
        )
    preparation = session.json("commit", sandbox, name, timeout=COMMIT_TIMEOUT)
    assert preparation["state"]["kind"] == "ready", preparation
    return preparation


class ResourceLimits:
    """Sample the VMMs whose supervisors keep their state under `root`, guests
    still stopping included, every 50 ms."""

    def __init__(self, root):
        self.marker = os.fsencode(root) + b"/"
        self.peak_vmm_count = 0
        self.minimum_disk_free_bytes = shutil.disk_usage(REPO).free
        self.error = None
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self):
        try:
            while not self.stopped.is_set():
                self.peak_vmm_count = max(self.peak_vmm_count, self._count())
                self.minimum_disk_free_bytes = min(
                    self.minimum_disk_free_bytes, shutil.disk_usage(REPO).free
                )
                self.stopped.wait(0.05)
        except Exception as error:
            self.error = str(error)

    def _count(self):
        count = 0
        for path in Path("/proc").glob("[0-9]*/comm"):
            try:
                if path.read_text().strip() != "firecracker":
                    continue
                state, parent = stat(path.parent.name)[:2]
                supervisor = Path(f"/proc/{parent}/cmdline").read_bytes()
            except (FileNotFoundError, ProcessLookupError):
                continue
            count += state not in ("Z", "X") and self.marker in supervisor
        return count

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

    def run_status(self, request):
        return self.request("GET", f"/v1/runs/{request}")

    def accept_clone(self, name, image, request, expected=200):
        return self.request(
            "POST",
            "/v1/runs",
            {
                "request_id": request,
                "run": {
                    "name": name,
                    "image": image,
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

    def start_source(self, name="source"):
        """Start an idle sandbox from `PYTHON_BASE` with an environment value a
        commit must not keep. Returns the running instance."""
        self.session.command(
            "run",
            "-d",
            "--name",
            name,
            "--memory-mib",
            "512",
            "--writable-mib",
            "128",
            "--egress",
            "none",
            "--env",
            "SOURCE_TOKEN=not-inherited",
            PYTHON_BASE,
            "--",
            *IDLE,
            timeout=180,
        )
        return self.running(name)

    def install(self, source, project, wheel):
        """Copy `project` to /work/project and install the pinned wheel into
        /work/deps."""
        self.exec(source, "/bin/mkdir", "-p", "/work")
        self.session.command("cp", project, f"{source['id']}:/work/project", timeout=60)
        self.session.command(
            "cp", wheel.resolve(), f"{source['id']}:/tmp/{wheel.name}", timeout=60
        )
        self.exec(
            source,
            "/usr/local/bin/python3",
            "-m",
            "pip",
            "install",
            "--no-index",
            "--no-deps",
            "--no-cache-dir",
            "--target",
            "/work/deps",
            f"/tmp/{wheel.name}",
        )
        self.exec(source, "/bin/rm", f"/tmp/{wheel.name}")

    def python_source(self, project, wheel, name="source"):
        source = self.start_source(name)
        self.install(source, project, wheel)
        return source

    def remove(self, instance):
        self.session.command("stop", instance["id"], timeout=40)
        self.session.command("rm", instance["id"], timeout=60)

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
    def clone_arguments(name, image, request):
        return [
            "run",
            "-d",
            "--name",
            name,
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
            image,
        ]

    def timing(self, instance, label, started):
        path = self.session.root / "attempts" / instance["attempt"] / "startup.json"
        timeline = json.loads(path.read_text())
        assert (
            timeline["schema_version"] == STATE_RECORD_VERSION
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


def image_disk(root, image):
    """The application disk of a prepared image, which no sandbox writes to."""
    directory = root / "images" / image.removeprefix("sha256:")
    manifest = json.loads((directory / "prepared.json").read_text())
    return directory / manifest["application"]["path"]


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
