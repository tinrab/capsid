"""A host-side task queue that dispatches work to autoscaled workers through exec,
and the prepared Python service the template queue suites scale with it."""

import base64
import json
import shutil
import time
import uuid
from pathlib import Path

from acceptance_process import process

REPO = Path(__file__).resolve().parent.parent
SERVER = """import http.server, json, os, pathlib, sys
sys.path.insert(0, '/work/deps')
import six
assert six.__version__ == '1.17.0'
assert os.environ.get('SOURCE_TOKEN') is None
assert os.environ['RUNTIME_SETTING'] == 'fresh'
version = pathlib.Path('/work/project/version').read_text().strip()
identity = pathlib.Path('/etc/machine-id').read_text().strip()
boot = pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip()
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({'version': version, 'machine_id': identity, 'boot_id': boot,
                           'dependency': six.__version__}).encode()
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass
server = http.server.HTTPServer(('0.0.0.0', 8080), Handler)
if os.environ.get('FAIL_READY') != 'yes':
    pathlib.Path('/tmp/ready').touch()
server.serve_forever()
"""
TASK = """import json, os, pathlib, sys, time
sys.path.insert(0, '/work/deps')
import six
identity = sys.argv[1]
while not pathlib.Path('/tmp/release-' + identity).exists():
    time.sleep(0.1)
counter = pathlib.Path('/work/task-counter')
count = int(counter.read_text()) + 1 if counter.exists() else 1
counter.write_text(str(count))
result = {'task': identity, 'count': count, 'dependency': six.__version__,
          'machine_id': pathlib.Path('/etc/machine-id').read_text().strip(),
          'version': pathlib.Path('/work/project/version').read_text().strip()}
with pathlib.Path('/work/result-' + identity + '.json').open('w') as f:
    json.dump(result, f); f.flush(); os.fsync(f.fileno())
print(identity, flush=True)
"""


def definition(port, template="python-v1", *, fail_ready=False):
    return {
        "name": "workers",
        "kind": "service",
        "template": template,
        "replicas": 1,
        "egress": "none",
        "restart": "never",
        "argv": ["/usr/local/bin/python3", "/work/project/server.py"],
        "published_ports": [f"{port}:8080"],
        "environment": {
            "RUNTIME_SETTING": "fresh",
            "FAIL_READY": "yes" if fail_ready else "no",
        },
        "resources": {"vcpus": 1, "memory_mib": 512, "writable_mib": 128},
        "readiness": {"kind": "file", "path": "/tmp/ready"},
        "update": {
            "ready_timeout_ms": 4000 if fail_ready else 60000,
            "drain_timeout_ms": 1000,
        },
        "autoscale": {
            "min_replicas": 1,
            "max_replicas": 2,
            "scale_up_window_ms": 1000,
            "scale_down_window_ms": 4000,
            "cooldown_ms": 1000,
            "source": {
                "kind": "queue",
                "capacity_per_replica": 1,
                "report_ttl_ms": 3000,
                "idle_timeout_ms": 30000,
            },
        },
    }


class Coordinator:
    """One trusted dispatcher. Task completion comes from attempt-bound exec receipts.

    This fixture retains its in-memory queue across daemon restarts. It never retries
    a task on another attempt or claims exactly-once effects outside its guest.
    """

    def __init__(self, session, root):
        self.session, self.root = session, root
        self.authority = None
        self.sequence = 0
        self.pending, self.completed = [], []
        self.enqueued_at = {}
        self.active = {}
        self.auto_ack = False
        self.last_report = None
        self.peak_vms = 0

    def enqueue(self, count=1):
        for _ in range(count):
            identity = str(uuid.uuid4())
            self.pending.append(identity)
            self.enqueued_at[identity] = time.monotonic()

    def inspect(self):
        live = sum(
            value.get("runtime", {}).get("kind") == "running"
            and process(value["runtime"]["process"])
            for path in (self.root / "attempts").glob("*/status.json")
            for value in [json.loads(path.read_text())]
        )
        self.peak_vms = max(self.peak_vms, live)
        assert live <= 3
        assert shutil.disk_usage(REPO).free >= 20 * 1024**3
        return self.session.json("workload", "inspect", "workers")

    @staticmethod
    def ready(value):
        return [
            {
                "revision": entry["replica"]["revision"],
                "instance": entry["instance"]["id"],
                "attempt": entry["instance"]["attempt"],
            }
            for entry in value["replicas"]
            if entry["replica"]["state"]["kind"] == "bound"
            and entry["instance"]
            and entry["instance"]["desired"] == "running"
            and entry["instance"]["observed"].get("application_ready")
        ]

    @staticmethod
    def retirement(value, phase):
        operation = value["autoscale"]["queue"]["retirement"]
        return operation if operation and operation["phase"]["kind"] == phase else None

    def control(self, operation, expected=0):
        path = self.root / "queue-control.json"
        path.write_text(
            json.dumps({"request_id": str(uuid.uuid4()), "operation": operation})
        )
        argv = ("workload", "autoscale", "queue", "control", "workers", path)
        if expected == 0:
            return self.session.json(*argv)
        self.session.command("--json", *argv, expected=expected)
        return None

    def register(self):
        self.authority = self.control(
            {"kind": "register", "reporter": str(uuid.uuid4())}
        )["authority"]
        self.sequence = 0

    def replace(self):
        self.authority = self.control(
            {
                "kind": "replace",
                "expected": self.authority,
                "reporter": str(uuid.uuid4()),
            }
        )["authority"]
        self.sequence = 0

    def acknowledge(self, operation, kind, expected=0):
        return self.control(
            {
                "kind": kind,
                "authority": operation["authority"],
                "retirement": operation["id"],
                "target": operation["target"],
            },
            expected,
        )

    def submit(self, report, expected=0):
        path = self.root / "queue-report.json"
        path.write_text(json.dumps(report))
        return self.session.command(
            "workload",
            "autoscale",
            "queue",
            "report",
            "workers",
            path,
            expected=expected,
        )

    def task_state(self, task):
        value = self.session.request(
            "GET",
            f"/v1/instances/{task['target']['instance']}/exec/{task['request_id']}?attempt={task['target']['attempt']}",
        )
        assert value["kind"] == "exec", value
        return value["state"]

    def release(self, instance):
        task = self.active[instance]
        self.session.command(
            "exec",
            instance,
            "--attempt",
            task["target"]["attempt"],
            "--",
            "/bin/touch",
            f"/tmp/release-{task['id']}",
        )

    def task_argv(self, identity):
        return [
            "/bin/sh",
            "-c",
            f"while [ ! -e /tmp/release-{identity} ]; do sleep 0.2; done; echo {identity}",
        ]

    def tick(self, reports=True):
        value = self.inspect()
        for instance, task in list(self.active.items()):
            state = self.task_state(task)
            if state["kind"] == "exited":
                assert (
                    base64.b64decode(state["stdout"]).decode().strip() == task["id"]
                ), state
                self.completed.append(task["id"])
                del self.active[instance]
            else:
                assert state["kind"] == "running", state
        if not reports or self.authority is None:
            return value
        operation = value["autoscale"]["queue"]["retirement"]
        barrier = (
            operation["target"]["instance"]
            if operation
            and operation["phase"]["kind"] not in ["cancelled", "completed"]
            else None
        )
        targets = self.ready(value)
        for target in targets:
            if (
                self.pending
                and target["instance"] not in self.active
                and target["instance"] != barrier
            ):
                identity = self.pending.pop(0)
                task = {
                    "id": identity,
                    "request_id": str(uuid.uuid4()),
                    "target": target,
                }
                self.session.request(
                    "POST",
                    f"/v1/instances/{target['instance']}/exec",
                    {
                        "request_id": task["request_id"],
                        "expected_attempt": target["attempt"],
                        "argv": self.task_argv(identity),
                    },
                )
                self.active[target["instance"]] = task
        self.sequence += 1
        self.last_report = {
            "authority": self.authority,
            "sequence": self.sequence,
            "queued": len(self.pending),
            "active": len(self.active),
            "oldest_waiting_ms": int(
                (
                    time.monotonic()
                    - min(self.enqueued_at[task] for task in self.pending)
                )
                * 1000
            )
            if self.pending
            else None,
            "workers": [
                {"target": target, "active": int(target["instance"] in self.active)}
                for target in targets
            ],
        }
        try:
            self.submit(self.last_report)
        except AssertionError as error:
            # A committed retirement may invalidate an inspected target before submission.
            # Re-inspect on the next tick. Do not alter or replay application tasks.
            if not any(
                message in str(error)
                for message in [
                    "queue report includes a stale worker attempt",
                    "controller has not started observing this policy",
                ]
            ):
                raise
            return self.inspect()
        if (
            self.auto_ack
            and operation
            and operation["phase"]["kind"] == "quiescing"
            and barrier not in self.active
        ):
            self.acknowledge(operation, "acknowledge_idle")
        return self.inspect()


class PreparedQueue(Coordinator):
    def __init__(self, session, root):
        super().__init__(session, root)
        self.dispatched = []

    def task_argv(self, identity):
        self.dispatched.append(identity)
        return ["/usr/local/bin/python3", "/work/project/task.py", identity]
