"""Prepare Python once, seal its filesystem, and run independent local clones."""

import argparse
import concurrent.futures
import hashlib
import json
import shutil
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

from acceptance_process import process, terminate_owned
from cli_session import CliSession, UnixHTTP
from node_observer import NodeObserver
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
WHEEL_SHA256 = "4721f391ed90541fddacab5acf947aa0d3dc7d27b2e1e8eda2be8970586c3274"

TASK = """import json, os, pathlib, stat, sys, time
sys.path.insert(0, '/work/deps')
import six
time.sleep(1)
data = pathlib.Path('/work/project/data')
assert six.__version__ == '1.17.0'
assert not pathlib.Path('/usr/local/bin/pip3').exists()
assert pathlib.Path('/work/project/link').is_symlink()
assert data.stat().st_ino == pathlib.Path('/work/project/hard').stat().st_ino
assert stat.S_IMODE(data.stat().st_mode) == 0o640
assert (data.stat().st_uid, data.stat().st_gid) == (123, 456)
assert os.environ.get('SOURCE_TOKEN') is None
journal = pathlib.Path('/proc/1/root/run/data/.cell-copy/journal')
assert not journal.exists() or not list(journal.iterdir())
print(json.dumps({'dependency': six.__version__, 'result': sum(six.moves.range(10)),
    'content': data.read_text(), 'machine_id': pathlib.Path('/etc/machine-id').read_text().strip(),
    'boot_id': pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
    'configuration': os.environ.get('FRESH')}))
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/release/cell")
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--image", default="docker.io/library/python:3.13-alpine")
    parser.add_argument("--prepared", type=Path)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--faults", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED: " + reason, file=sys.stderr)
        return 77
    assert digest(args.wheel) == WHEEL_SHA256, "unexpected dependency wheel"
    assert shutil.disk_usage(REPO).free >= 20 * 1024**3
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(tempfile.mkdtemp(prefix="tp", dir="/var/tmp"))
    session = CliSession(
        args.cell.resolve(),
        root,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    observer = NodeObserver(session)
    limits = ResourceLimits()
    fixture = Fixture(session)
    checks = []
    timings = []
    capture_request = str(uuid.uuid4())
    capture_flag = root / "faults/template_published"
    capacity_flag = root / "faults/run_capacity"
    report = {
        "ok": False,
        "root": str(root),
        "checks": checks,
        "timings": timings,
        "faults": args.faults,
        "native_mode": "diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
        "driver_sha256": digest(Path(__file__)),
        "assets_sha256": digest(args.assets),
        "dependency_sha256": digest(args.wheel),
    }

    def check(name, condition=True):
        assert condition, name
        checks.append(name)
        print("PASS", name, flush=True)

    try:
        session.start()
        started = time.monotonic()
        if args.prepared is None:
            session.command("pull", args.image, "--json", timeout=300)
            session.wait(lambda: terminal(root, ["preparations"]), timeout=30)
            source_selection = [args.image, "--pull", "never"]
        else:
            source_selection = ["--prepared", args.prepared.resolve()]
        report["image_acquisition_seconds"] = time.monotonic() - started
        started = time.monotonic()
        session.command(
            "run",
            "-d",
            "--name",
            "source",
            "--memory-mib",
            "512",
            "--writable-mib",
            "128",
            "--egress",
            "none",
            "--env",
            "SOURCE_TOKEN=not-inherited",
            *source_selection,
            "--",
            "/bin/sh",
            "-c",
            "while :; do sleep 1; done",
            timeout=180,
        )
        source = session.inspect("source")
        source = fixture.running(source["id"])
        fixture.exec(
            source,
            "/bin/sh",
            "-c",
            "test -f /usr/local/bin/pip3 && /usr/local/bin/python3 -c 'print(1)'",
        )
        timings.append(fixture.timing(source, "ordinary cached image", started))
        image = source["spec"]["image"]
        report["prepared_image"] = image
        report["prepared_manifest"] = str(
            root / "images" / image.removeprefix("sha256:") / "prepared.json"
        )
        check("ordinary cached Python sandbox executes a first command")

        project = root / "project"
        project.mkdir()
        (project / "task.py").write_text(TASK)
        (project / "data").write_text("prepared once")
        session.command("exec", source["id"], "--", "/bin/mkdir", "-p", "/work")
        session.command("cp", project, f"{source['id']}:/work/project", timeout=60)
        session.command(
            "cp",
            args.wheel.resolve(),
            f"{source['id']}:/tmp/{args.wheel.name}",
            timeout=60,
        )
        installation_started = time.monotonic()
        fixture.exec(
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
            f"/tmp/{args.wheel.name}",
        )
        report["dependency_installation_seconds"] = (
            time.monotonic() - installation_started
        )
        fixture.exec(
            source,
            "/usr/local/bin/python3",
            "-c",
            "import os,pathlib; p=pathlib.Path('/work/project'); os.chmod(p/'data',0o640); os.chown(p/'data',123,456); os.link(p/'data',p/'hard'); os.symlink('data',p/'link'); pathlib.Path('/usr/local/bin/pip3').unlink(); pathlib.Path('/etc/machine-id').write_text('SOURCE-MACHINE-ID'); assert len(list(pathlib.Path('/proc/1/root/run/data/.cell-copy/journal').iterdir())) >= 1",
        )
        fixture.request(
            "POST",
            "/v1/templates",
            {"request_id": capture_request, "instance": source["id"], "name": "python"},
            expected=409,
        )
        check("a running source is rejected before accepting capture")
        session.command("stop", source["id"], timeout=40)
        if args.faults:
            capture_flag.parent.mkdir(mode=0o700, exist_ok=True)
            capture_flag.touch()
        capture_started = time.monotonic()

        def capture():
            value = fixture.request(
                "POST",
                "/v1/templates",
                {
                    "request_id": capture_request,
                    "instance": source["id"],
                    "name": "python",
                },
                expected=(200, 503),
            )
            if value.get("code") == "busy":
                report["capture_wait"] = value["error"]
                return None
            return value

        if args.faults:
            accepted = session.wait(capture, timeout=30)
        else:
            result = session.execute(
                "template",
                "create",
                "python",
                "--from",
                source["id"],
                "--request-id",
                capture_request,
                "--json",
                timeout=180,
            )
            accepted = json.loads(result.stdout)
            report["capture_wait"] = result.stderr
            check(
                "the synchronous CLI waits for stopped-source cleanup and ready publication",
                accepted["state"]["kind"] == "ready",
            )
        template = accepted["id"]
        if args.faults:
            session.wait(
                lambda: capture_flag.with_suffix(".reached").exists(), timeout=30
            )
            sealed = root / "templates" / template / "private.ext4"
            inode = sealed.stat().st_ino
            session.execute("start", source["id"], expected=1)
            check("accepted capture fences source restart while its disk lease is held")
        session.crash_daemon()
        session.start()
        capture_flag.unlink(missing_ok=True)
        captured = session.wait(
            lambda: (
                fixture.template(template)
                if fixture.template(template)["state"]["kind"] == "ready"
                else None
            ),
            timeout=60,
        )
        report["template"] = captured
        report["template_capture_seconds"] = time.monotonic() - capture_started
        if args.faults:
            check(
                "publication recovery adopts the same synced template disk",
                sealed.stat().st_ino == inode,
            )
        replay = json.loads(
            session.command(
                "template",
                "create",
                "python",
                "--from",
                source["id"],
                "--request-id",
                capture_request,
                "--json",
            )
        )
        check(
            "capture recovery and idempotent replay preserve the selected template",
            replay["id"] == template
            and captured["source_attempt"] == source["attempt"],
        )
        check(
            "template metadata excludes source environment overrides",
            "not-inherited" not in json.dumps(captured),
        )
        session.command("rm", source["id"], timeout=45)
        session.command("image", "prune", "--all", "--json", timeout=90)
        sealed_digest = digest(root / "templates" / template / "private.ext4")
        check(
            "template remains ready after source removal and cache pruning",
            fixture.template(template)["state"]["kind"] == "ready",
        )

        first_request = str(uuid.uuid4())
        started = time.monotonic()
        fixture.accept_clone("clone-a", "python", first_request)
        session.crash_daemon()
        session.start()
        first = fixture.created(first_request)
        first = fixture.running(first["id"])
        fixture.exec(first, "/usr/local/bin/python3", "-c", "print(1)")
        timings.append(
            fixture.timing(first, "filesystem template first clone", started)
        )
        started = time.monotonic()
        session.command(
            *fixture.clone_arguments("clone-b", "python", str(uuid.uuid4()))
        )
        second = session.inspect("clone-b")
        second = fixture.running(second["id"])
        fixture.exec(second, "/usr/local/bin/python3", "-c", "print(1)")
        timings.append(
            fixture.timing(second, "filesystem template second clone", started)
        )
        check(
            "accepted clone survives daemon restart with its frozen template",
            first["creation_input"]["run"]["template"] == "python"
            and first["spec"]["image"] == image,
        )

        barrier = threading.Barrier(2)

        def task(instance):
            barrier.wait(timeout=5)
            return json.loads(
                fixture.exec(
                    instance, "/usr/local/bin/python3", "/work/project/task.py"
                )
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(task, [first, second]))
        report["tasks"] = results
        check(
            "each clone applies its fresh environment overrides",
            [value["configuration"] for value in results] == ["clone-a", "clone-b"],
        )
        check(
            "two clones execute the installed Python dependency without installation",
            all(
                value["dependency"] == "1.17.0" and value["result"] == 45
                for value in results
            ),
        )
        check(
            "clone guest, attempt, and machine identities are fresh",
            first["id"] != second["id"]
            and first["attempt"] != second["attempt"]
            and results[0]["boot_id"] != results[1]["boot_id"]
            and results[0]["machine_id"] != results[1]["machine_id"]
            and all(value["machine_id"] != "SOURCE-MACHINE-ID" for value in results),
        )
        check(
            "filesystem metadata, source deletions, and fresh management state survive cloning",
            all(value["content"] == "prepared once" for value in results),
        )
        fixture.exec(
            first,
            "/usr/local/bin/python3",
            "-c",
            "from pathlib import Path; Path('/work/project/data').write_text('private change'); Path('/work/project/task.py').unlink()",
        )
        check(
            "clone changes leave the sibling and sealed template unchanged",
            fixture.exec(second, "/bin/cat", "/work/project/data").strip()
            == "prepared once"
            and digest(root / "templates" / template / "private.ext4") == sealed_digest,
        )
        previous_attempt = first["attempt"]
        session.command("stop", first["id"], timeout=40)
        session.wait(
            lambda: attempt_terminal(
                root / "attempts" / previous_attempt / "status.json"
            ),
            timeout=30,
        )
        session.command("start", first["id"], timeout=60)
        first = fixture.running(first["id"])
        retained = json.loads(
            fixture.exec(
                first,
                "/usr/local/bin/python3",
                "-c",
                "import json,pathlib; print(json.dumps({'data':pathlib.Path('/work/project/data').read_text(),'task':pathlib.Path('/work/project/task.py').exists(),'machine':pathlib.Path('/etc/machine-id').read_text().strip()}))",
            )
        )
        check(
            "ordinary clone restart retains its disk changes and machine identity",
            first["attempt"] != previous_attempt
            and retained
            == {
                "data": "private change",
                "task": False,
                "machine": results[0]["machine_id"],
            },
        )

        pending_request = None
        if args.faults:
            capacity_flag.touch()
            pending_request = str(uuid.uuid4())
            fixture.accept_clone("waiting", "python", pending_request)
            session.wait(
                lambda: (
                    fixture.run_status(pending_request).get("state", {}).get("stage")
                    == "capacity"
                ),
                timeout=10,
            )
            attempts = sorted(path.name for path in (root / "attempts").iterdir())
            time.sleep(1)
            check(
                "capacity pressure leaves one pinned pending request without new attempts",
                attempts == sorted(path.name for path in (root / "attempts").iterdir()),
            )
            fixture.accept_clone("conflicting", "python", pending_request, expected=409)
            check("a pending run rejects a conflicting request replay")
        deleting = json.loads(session.command("template", "rm", template, "--json"))
        check(
            "deletion blocks new consumers while retaining accepted consumers",
            deleting["state"]["kind"] == "deleting" and len(deleting["consumers"]) >= 2,
        )
        rejected = fixture.accept_clone(
            "rejected", "python", str(uuid.uuid4()), expected=409
        )
        assert "error" in json.dumps(rejected).lower() or rejected
        session.crash_daemon()
        session.start()
        check(
            "deletion intent and consumer references survive daemon restart",
            fixture.template(template)["state"]["kind"] == "deleting"
            and len(fixture.template(template)["consumers"]) >= 2,
        )
        session.command("stop", second["id"], timeout=40)
        session.command("rm", second["id"], timeout=40)
        if pending_request:
            capacity_flag.unlink()
            third = fixture.running(fixture.created(pending_request)["id"])
            fixture.exec(
                third,
                "/usr/local/bin/python3",
                "-c",
                "import sys; sys.path.insert(0,'/work/deps'); import six; assert six.__version__ == '1.17.0'",
            )
            check(
                "accepted pending clone boots after deletion intent once capacity returns"
            )
            session.command("stop", third["id"], timeout=40)
            session.command("rm", third["id"], timeout=40)
        session.command("stop", first["id"], timeout=40)
        session.command("rm", first["id"], timeout=40)
        session.wait(
            lambda: fixture.template(template)["state"]["kind"] == "deleted", timeout=30
        )
        replay = json.loads(
            session.command(
                "template",
                "create",
                "python",
                "--from",
                source["id"],
                "--request-id",
                capture_request,
                "--json",
                "--detach",
            )
        )
        session.command(*fixture.clone_arguments("clone-a", "python", first_request))
        old = fixture.run_status(first_request)
        check(
            "deleted-source and deleted-template retries do not recreate resources",
            replay["id"] == template
            and replay["state"]["kind"] == "deleted"
            and old["instance"]["id"] == first["id"]
            and not (root / "templates" / template).exists(),
        )
        session.wait(lambda: terminal(root), timeout=40)
        check("VMM count and free storage remain within local limits", limits.valid())
        report["ok"] = True
    finally:
        capture_flag.unlink(missing_ok=True)
        capacity_flag.unlink(missing_ok=True)
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                for value in json.loads(session.command("template", "ls", "--json")):
                    if value["deletion_request"] is None:
                        session.command("template", "rm", value["id"], "--json")
                session.wait(
                    lambda: (
                        not any(
                            value["state"]["kind"] == "creating"
                            for value in json.loads(
                                session.command("template", "ls", "--json")
                            )
                        )
                    ),
                    timeout=30,
                )
                for instance in json.loads(session.command("ps", "--json")):
                    if instance["observed"]["kind"] == "removed":
                        continue
                    session.command("stop", instance["id"], timeout=40)
                    session.command("rm", instance["id"], timeout=40)
                session.wait(lambda: terminal(root), timeout=40)
            except (AssertionError, RuntimeError, TimeoutError):
                pass
            session.stop_daemon()
        identities = observer.stop()
        limits.stop()
        forced, remaining = terminate_owned(identities)
        report.update(
            binary_sha256=digest(session.cell),
            processes=identities,
            all_processes_terminal=not remaining,
            forced_cleanup=forced,
            disk_free_bytes=shutil.disk_usage(REPO).free,
            peak_vmm_count=limits.peak_vmm_count,
            minimum_disk_free_bytes=limits.minimum_disk_free_bytes,
        )
        report["ok"] = report["ok"] and not forced and not remaining and limits.valid()
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        print(output, flush=True)
    return 0 if report["ok"] else 1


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
        except Exception as error:  # noqa: BLE001 - report a failed accounting thread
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
        connection = UnixHTTP(self.session.socket_path)
        try:
            connection.request(
                method,
                path,
                json.dumps(body) if body is not None else None,
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            value = json.loads(response.read())
            assert response.status in (
                expected if isinstance(expected, tuple) else (expected,)
            ), (response.status, value)
            return value
        finally:
            connection.close()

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
        assert timeline["version"] == 1 and timeline["attempt"] == instance["attempt"]
        names = [
            "preparation_started",
            "files_ready",
            "vmm_started",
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


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def terminal(root, categories=None):
    return all(
        attempt_terminal(path)
        for category in categories or ["attempts", "publishers", "preparations"]
        for path in (root / category).glob("*/status.json")
    )


def attempt_terminal(path):
    value = json.loads(path.read_text())
    return (
        value.get("runtime", {}).get("kind") != "running"
        or not process(value["runtime"]["process"])
    ) and not process(value.get("supervisor", value.get("process")))


if __name__ == "__main__":
    raise SystemExit(main())
