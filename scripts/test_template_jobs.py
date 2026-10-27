"""Run local finite jobs from a pinned Python template with bounded group concurrency."""

import argparse
import json
import shutil
import sys
import tempfile
import time
import uuid
from pathlib import Path

from acceptance_process import terminate_owned
from cli_session import CliSession
from node_observer import NodeObserver
from smoke import prerequisites
from test_templates import WHEEL_SHA256, Fixture, ResourceLimits, digest, terminal

REPO = Path(__file__).resolve().parent.parent
TASK = """import json, os, pathlib, sys, time
sys.path.insert(0, '/work/deps')
import six
assert six.__version__ == '1.17.0'
assert os.environ.get('SOURCE_TOKEN') is None
assert pathlib.Path('/work/project/base').read_text() == 'prepared once'
journal = pathlib.Path('/proc/1/root/run/data/.cell-copy/journal')
assert not journal.exists() or not list(journal.iterdir())
identity = pathlib.Path('/etc/machine-id').read_text().strip()
marker = pathlib.Path('/work/counter')
count = int(marker.read_text()) + 1 if marker.exists() else 1
with marker.open('w') as f:
    f.write(str(count)); f.flush(); os.fsync(f.fileno())
initial = pathlib.Path('/work/initial-machine-id')
if count == 1:
    with initial.open('w') as f:
        f.write(identity); f.flush(); os.fsync(f.fileno())
assert initial.read_text() == identity
if os.environ.get('FAIL_ONCE') == 'yes' and count == 1:
    print(json.dumps({'retry_marker': count, 'machine_id': identity}), flush=True)
    sys.exit(7)
pathlib.Path('/work/ready').touch()
mode = os.environ.get('MODE', 'hold')
if mode == 'timeout':
    time.sleep(30)
while mode == 'hold' and not pathlib.Path('/work/release').exists():
    time.sleep(0.05)
value = int(os.environ['TASK_INPUT'])
result = {'input': value, 'result': value * value, 'dependency': six.__version__,
          'executions': count, 'machine_id': identity, 'initial_machine_id': initial.read_text(),
          'boot_id': pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip()}
with pathlib.Path('/work/result.json').open('w') as f:
    json.dump(result, f); f.flush(); os.fsync(f.fileno())
print(json.dumps(result), flush=True)
"""


def definition(name, value=0, *, fail_once=False, mode="hold", timeout_ms=90000):
    return {
        "name": name,
        "kind": "job",
        "template": "python",
        "egress": "none",
        "command": ["/usr/local/bin/python3", "/work/project/job.py"],
        "environment": {
            "TASK_INPUT": str(value),
            "FAIL_ONCE": "yes" if fail_once else "no",
            "MODE": mode,
        },
        "resources": {"cpu": 1, "memory": "512MiB", "writable": "128MiB"},
        "job": {
            "retry": "on-failure" if fail_once else "never",
            "max_attempts": 2 if fail_once else 1,
            "backoff_ms": 100,
            "timeout_ms": timeout_ms,
        },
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


class Jobs(Fixture):
    def group(self, target):
        return self.request("GET", f"/v1/job-groups/{target}")

    def workload(self, target):
        return self.request("GET", f"/v1/workloads/{target}")

    def create_group(self, name, concurrency):
        return json.loads(
            self.session.command(
                "job-group", "create", name, "--concurrency", concurrency, "--json"
            )
        )["group"]["id"]

    def submit(self, group, spec, request=None):
        request = request or str(uuid.uuid4())
        path = write_definition(self.session.root, spec)
        value = json.loads(
            self.session.command(
                "job-group", "submit", group, path, "--request-id", request, "--json"
            )
        )
        return request, path, value

    def running_members(self, group, count):
        def ready():
            value = self.group(group)
            active = []
            for member in value["members"]:
                if (
                    member["instance"]
                    and self.session.inspect(member["instance"])["observed"]["kind"]
                    == "running"
                ):
                    active.append(member)
            return (value, active) if len(active) == count else None

        return self.session.wait(ready, timeout=60)

    def remove_group(self, group):
        self.session.command("job-group", "rm", group, "--json")
        self.session.wait(
            lambda: self.group(group)["progress"] == "removed", timeout=60
        )
        self.session.wait(
            lambda: terminal(self.session.root, ["attempts", "management"]), timeout=30
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--prepared", type=Path)
    parser.add_argument("--image", default="docker.io/library/python:3.13-alpine")
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED: " + reason, file=sys.stderr)
        return 77
    assert digest(args.wheel) == WHEEL_SHA256
    assert shutil.disk_usage(REPO).free >= 20 * 1024**3
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(tempfile.mkdtemp(prefix="tj", dir="/var/tmp"))
    session = CliSession(
        args.cell.resolve(),
        root,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    observer = NodeObserver(session)
    limits = ResourceLimits()
    lab = Jobs(session)
    groups = []
    checks = []
    report = {
        "ok": False,
        "root": str(root),
        "checks": checks,
        "driver_sha256": digest(Path(__file__)),
        "helpers_sha256": digest(REPO / "scripts/test_templates.py"),
        "assets_sha256": digest(args.assets),
        "dependency_sha256": digest(args.wheel),
        "native_mode": "diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
    }

    def check(name, condition=True):
        assert condition, name
        checks.append(name)
        print("PASS", name, flush=True)

    try:
        session.start()
        if args.prepared:
            selection = ["--prepared", args.prepared.resolve()]
        else:
            session.command("pull", args.image, "--json", timeout=300)
            session.wait(lambda: terminal(root, ["preparations"]), timeout=30)
            selection = [args.image, "--pull", "never"]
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
            *selection,
            "--",
            "/bin/sh",
            "-c",
            "while :; do sleep 1; done",
            timeout=180,
        )
        source = lab.running("source")
        lab.exec(source, "/bin/mkdir", "-p", "/work")
        project = root / "project"
        project.mkdir()
        (project / "job.py").write_text(TASK)
        (project / "base").write_text("prepared once")
        session.command("cp", project, f"{source['id']}:/work/project", timeout=60)
        session.command(
            "cp",
            args.wheel.resolve(),
            f"{source['id']}:/tmp/{args.wheel.name}",
            timeout=60,
        )
        lab.exec(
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
        session.command("stop", source["id"], timeout=40)
        template = json.loads(
            session.command(
                "template",
                "create",
                "python",
                "--from",
                source["id"],
                "--json",
                timeout=180,
            )
        )
        template_id = template["id"]
        report["template"] = template
        sealed = root / "templates" / template_id / "private.ext4"
        sealed_digest = digest(sealed)
        session.command("rm", source["id"], timeout=60)
        session.command("image", "prune", "--all", "--json", timeout=120)
        check("one prepared Python template survives source removal and image pruning")

        service = definition("invalid-service")
        service["kind"] = "service"
        service.pop("job")
        remote = definition("invalid-remote")
        remote["placement"] = {"mode": "cluster", "labels": {}}
        wrong_size = definition("invalid-size")
        wrong_size["resources"]["writable"] = "256MiB"
        for invalid in (service, remote, wrong_size):
            lab.request(
                "POST",
                "/v1/workloads",
                {"request_id": str(uuid.uuid4()), "spec": invalid},
                expected=422,
            )
        check(
            "unsupported template jobs and disk resizing are rejected before acceptance",
            not lab.request("GET", "/v1/workloads"),
        )

        # Exercise cancellation before the main batch so application and copy guests stay bounded.
        cancelled = lab.create_group("cancelled", 1)
        groups.append(cancelled)
        lab.submit(cancelled, definition("cancel-active"))
        lab.submit(cancelled, definition("cancel-queued"))
        lab.running_members(cancelled, 1)
        session.command("job-group", "cancel", cancelled, "--json")
        cancelled_state = session.wait(
            lambda: (
                lab.group(cancelled)
                if lab.group(cancelled)["progress"] == "cancelled"
                else None
            ),
            timeout=60,
        )
        check(
            "cancellation stops active template work and never allocates the queued member",
            all(
                m["run"]["state"]["result"]["kind"] == "cancelled"
                for m in cancelled_state["members"]
            )
            and next(
                m for m in cancelled_state["members"] if m["name"] == "cancel-queued"
            )["instance"]
            is None,
        )
        lab.remove_group(cancelled)

        timed = definition("timed", mode="timeout", timeout_ms=5000)
        path = write_definition(root, timed)
        timed_job = json.loads(session.command("deploy", path, "--json", "--detach"))
        timed_id = timed_job["workload"]["id"]
        timed_result = session.wait(
            lambda: (
                lab.workload(timed_id)
                if lab.workload(timed_id)["job"]["state"]["kind"] == "finished"
                else None
            ),
            timeout=45,
        )
        check(
            "ordinary local template job records a confirmed timeout without retry",
            timed_result["job"]["state"]["result"]["kind"] == "timed_out"
            and timed_result["job"]["attempts"] == 1,
        )
        session.command("workload", "rm", timed_id, "--json")
        session.wait(
            lambda: lab.workload(timed_id)["workload"]["state"]["kind"] == "removed",
            timeout=60,
        )
        session.wait(lambda: terminal(root, ["attempts", "management"]), timeout=30)

        group = lab.create_group("batch", 2)
        groups.append(group)
        submissions = [
            lab.submit(group, definition(f"task-{i}", i + 2, fail_once=i == 2))
            for i in range(4)
        ]
        before, active = lab.running_members(group, 2)
        report["initial_batch"] = before
        lab.request(
            "POST",
            f"/v1/job-groups/{group}/submit",
            {
                "request_id": submissions[0][0],
                "spec": definition("conflicting-replay", 99),
            },
            expected=409,
        )
        check(
            "conflicting submission replay leaves the accepted batch unchanged",
            len(lab.group(group)["members"]) == 4,
        )
        report["initial_template_consumers"] = lab.template(template_id)[
            "workload_consumers"
        ]
        check(
            "four accepted jobs pin the template before the last two receive slots",
            before["occupied"] == 2
            and before["queued"] == 2
            and len(lab.template(template_id)["workload_consumers"]) == 4,
        )
        check(
            "inspection retains immutable template and manifest selections for queued jobs",
            all(
                value[2]["source"]["state"]["template"] == template_id
                and value[2]["source"]["state"]["manifest"]
                for value in submissions
            ),
        )
        identities = {
            member["workload"]: (member["instance"], member["attempt"])
            for member in active
        }
        first, second = [session.inspect(member["instance"]) for member in active]
        lab.exec(first, "/bin/touch", "/work/only-first")
        lab.exec(second, "/bin/sh", "-c", "test ! -e /work/only-first")
        check(
            "active jobs own independent writable disks and leave sealed bytes unchanged",
            digest(sealed) == sealed_digest,
        )
        deletion = json.loads(session.command("template", "rm", template_id, "--json"))
        check(
            "template deletion retains queued and active job references",
            deletion["state"]["kind"] == "deleting"
            and len(deletion["workload_consumers"]) == 4,
        )
        lab.request(
            "POST",
            f"/v1/job-groups/{group}/submit",
            {"request_id": str(uuid.uuid4()), "spec": definition("rejected")},
            expected=409,
        )
        check("new template job submissions are rejected after deletion intent")
        session.crash_daemon()
        session.start()
        resumed = lab.group(group)
        check(
            "daemon restart preserves queued membership and the same active attempts",
            resumed["queued"] == 2
            and identities
            == {
                m["workload"]: (m["instance"], m["attempt"])
                for m in resumed["members"]
                if m["workload"] in identities
            },
        )
        session.command("image", "prune", "--all", "--json", timeout=120)
        released = set()
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            state = lab.group(group)
            if state["progress"] == "succeeded":
                break
            assert state["progress"] not in (
                "failed",
                "unknown",
                "cancelled",
                "removed",
            ), state
            for member in state["members"]:
                if member["name"] == "task-2" and member["run"]["attempts"] < 2:
                    # Its first execution deliberately exits before waiting for release.
                    continue
                if member["instance"] and member["attempt"] not in released:
                    instance = session.inspect(member["instance"])
                    if instance["observed"]["kind"] == "running":
                        lab.exec(instance, "/bin/touch", "/work/release")
                        released.add(member["attempt"])
            time.sleep(0.05)
        else:
            raise TimeoutError("batch did not finish")
        final = json.loads(
            session.command(
                "job-group", "wait", group, "--timeout-seconds", "30", "--json"
            )
        )
        report["batch"] = final
        session.wait(lambda: terminal(root, ["attempts", "management"]), timeout=40)
        results = []
        for member in sorted(final["members"], key=lambda value: value["name"]):
            destination = output / f"{member['name']}.json"
            session.command(
                "cp", f"{member['instance']}:/work/result.json", destination, timeout=90
            )
            session.wait(lambda: terminal(root, ["management"]), timeout=40)
            results.append(json.loads(destination.read_text()))
            assert session.command("logs", member["instance"]).strip()
        report["results"] = results
        check(
            "all four tasks use saved dependencies and return their own results",
            [r["result"] for r in results] == [4, 9, 16, 25]
            and all(r["dependency"] == "1.17.0" for r in results),
        )
        check(
            "known-failure retry retains its disk marker and initial machine identity",
            [r["executions"] for r in results] == [1, 1, 2, 1]
            and all(r["machine_id"] == r["initial_machine_id"] for r in results)
            and len({r["machine_id"] for r in results}) == 4,
        )
        check(
            "successful jobs stop retrying and finished jobs retain template ownership",
            [
                m["run"]["attempts"]
                for m in sorted(final["members"], key=lambda m: m["name"])
            ]
            == [1, 1, 2, 1]
            and len(lab.template(template_id)["workload_consumers"]) == 4
            and digest(sealed) == sealed_digest,
        )
        retained = next(
            member for member in final["members"] if member["name"] == "task-0"
        )
        retry_request = str(uuid.uuid4())
        rerun = json.loads(
            session.command(
                "workload",
                "retry",
                retained["workload"],
                "--request-id",
                retry_request,
                "--detach",
                "--json",
            )
        )
        completed = session.wait(
            lambda: (
                lab.workload(retained["workload"])
                if lab.workload(retained["workload"])["job"]["state"]["kind"]
                == "finished"
                else None
            ),
            timeout=60,
        )
        session.wait(lambda: terminal(root, ["attempts", "management"]), timeout=40)
        rerun_path = output / "task-0-rerun.json"
        session.command(
            "cp", f"{retained['instance']}:/work/result.json", rerun_path, timeout=90
        )
        session.wait(lambda: terminal(root, ["management"]), timeout=40)
        rerun_result = json.loads(rerun_path.read_text())
        report["explicit_rerun"] = {"inspection": completed, "result": rerun_result}
        replayed = json.loads(
            session.command(
                "workload",
                "retry",
                retained["workload"],
                "--request-id",
                retry_request,
                "--detach",
                "--json",
            )
        )
        check(
            "explicit rerun and its replay retain the original disk after template deletion intent",
            completed["instance"]["id"] == retained["instance"]
            and completed["instance"]["attempt"] != retained["attempt"]
            and rerun_result["executions"] == 2
            and rerun_result["machine_id"] == results[0]["machine_id"]
            and rerun["job"]["id"] == replayed["job"]["id"]
            and completed["source"]["state"]["template"] == template_id,
        )
        lab.remove_group(group)
        session.wait(
            lambda: lab.template(template_id)["state"]["kind"] == "deleted", timeout=40
        )
        check(
            "removing retained jobs and copy owners releases template artifacts",
            not sealed.parent.exists(),
        )
        for request, path, value in submissions:
            replay = json.loads(
                session.command(
                    "job-group",
                    "submit",
                    group,
                    path,
                    "--request-id",
                    request,
                    "--json",
                )
            )
            assert replay["workload"]["id"] == value["workload"]["id"]
            assert replay["source"]["state"]["template"] == template_id
        check("submission replay returns original removed jobs without new execution")
        prepared = root / "images" / template["image"] / "prepared.json"
        session.command(
            "run",
            "-d",
            "--name",
            "replacement-source",
            "--memory-mib",
            "512",
            "--writable-mib",
            "128",
            "--egress",
            "none",
            "--prepared",
            prepared,
            "--",
            "/bin/sh",
            "-c",
            "while :; do sleep 1; done",
            timeout=180,
        )
        replacement_source = lab.running("replacement-source")
        session.command("stop", replacement_source["id"], timeout=40)
        replacement = json.loads(
            session.command(
                "template",
                "create",
                "python",
                "--from",
                replacement_source["id"],
                "--json",
                timeout=180,
            )
        )
        assert replacement["id"] != template_id
        for request, path, value in submissions:
            replay = json.loads(
                session.command(
                    "job-group",
                    "submit",
                    group,
                    path,
                    "--request-id",
                    request,
                    "--json",
                )
            )
            assert replay["workload"]["id"] == value["workload"]["id"]
            assert replay["source"]["state"]["template"] == template_id
        check(
            "template name reuse cannot redirect accepted submission receipts",
            not lab.template(replacement["id"])["workload_consumers"],
        )
        session.command("rm", replacement_source["id"], timeout=60)
        session.command("template", "rm", replacement["id"], "--json")
        session.wait(
            lambda: lab.template(replacement["id"])["state"]["kind"] == "deleted",
            timeout=30,
        )
        report["ok"] = True
    finally:
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                for group in groups:
                    state = lab.group(group)
                    if state["group"]["state"] not in ("removed", "removing"):
                        session.command("job-group", "cancel", group, "--json")
                        session.wait(
                            lambda: (
                                lab.group(group)["progress"]
                                in ("cancelled", "succeeded", "failed")
                            ),
                            timeout=60,
                        )
                        lab.remove_group(group)
                for value in json.loads(session.command("workload", "ls", "--json")):
                    target = (
                        value["workload"]["id"] if "workload" in value else value["id"]
                    )
                    session.command("workload", "rm", target, "--json")
                for value in json.loads(session.command("template", "ls", "--json")):
                    if value["deletion_request"] is None:
                        session.command("template", "rm", value["id"], "--json")
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"], timeout=40)
                    session.command("rm", instance["id"], timeout=40)
                session.wait(
                    lambda: terminal(root, ["attempts", "management", "preparations"]),
                    timeout=45,
                )
            except (AssertionError, RuntimeError, TimeoutError) as error:
                report["cleanup_error"] = str(error)
            session.stop_daemon()
        identities = observer.stop()
        limits.stop()
        forced, remaining = terminate_owned(identities)
        report.update(
            binary_sha256=digest(session.cell),
            processes=identities,
            all_processes_terminal=not remaining,
            forced_cleanup=forced,
            peak_vmm_count=limits.peak_vmm_count,
            minimum_disk_free_bytes=limits.minimum_disk_free_bytes,
            disk_free_bytes=shutil.disk_usage(REPO).free,
        )
        report["ok"] = report["ok"] and not remaining and not forced and limits.valid()
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        print(output, flush=True)
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
