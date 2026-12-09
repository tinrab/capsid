#!/usr/bin/env python3
"""Run local finite jobs from a committed Python image with bounded group concurrency."""

import json
import shutil
import uuid

from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_process import terminal, terminate_owned
from acceptance_suite import REPO, suite
from cli_session import CliSession
from committed_image import (
    WHEEL_SHA256,
    Fixture,
    ResourceLimits,
    commit,
    image_disk,
    import_python,
    write_definition,
)
from guest_images import digest
from node_observer import NodeObserver

TASK = """import json, os, pathlib, sys, time
sys.path.insert(0, '/work/deps')
import six
assert six.__version__ == '1.17.0'
assert os.environ.get('SOURCE_TOKEN') is None
assert pathlib.Path('/work/project/base').read_text() == 'prepared once'
journal = pathlib.Path('/proc/1/root/run/data/.capsid-copy/journal')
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
        "image": "python",
        "egress": "none",
        "argv": ["/usr/local/bin/python3", "/work/project/job.py"],
        "environment": {
            "TASK_INPUT": str(value),
            "FAIL_ONCE": "yes" if fail_once else "no",
            "MODE": mode,
        },
        "resources": {"vcpus": 1, "memory_mib": 512, "writable_mib": 128},
        "job": {
            "retry": "on_failure" if fail_once else "never",
            "max_attempts": 2 if fail_once else 1,
            "backoff_ms": 100,
            "timeout_ms": timeout_ms,
        },
    }


class Jobs(Fixture):
    def group(self, target):
        return self.request("GET", f"/v1/job-groups/{target}")

    def workload(self, target):
        return self.request("GET", f"/v1/workloads/{target}")

    def pinned(self, target):
        """The source a job resolved: its prepared image and manifest."""

        def resolved():
            state = self.workload(target)["source"]["state"]
            assert state["kind"] != "failed", state
            return state if state["kind"] == "ready" else None

        state = self.session.wait(resolved, timeout=60)
        return state["resolved"]["image"], state["manifest"]

    def create_group(self, name, concurrency):
        return self.session.json(
            "job-group", "create", name, "--concurrency", concurrency
        )["group"]["id"]

    def submit(self, group, spec, request=None):
        request = request or str(uuid.uuid4())
        path = write_definition(self.session.root, spec)
        value = self.session.json(
            "job-group", "submit", group, path, "--request-id", request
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
        self.session.command("--json", "job-group", "rm", group)
        self.session.wait(
            lambda: self.group(group)["progress"] == "removed", timeout=60
        )
        self.session.wait(
            lambda: terminal(self.session.root, ["attempts", "management"]), timeout=30
        )


def main():
    parser = suite_parser(
        __doc__,
        "capsid",
        "assets",
        "wheel",
        "diagnostic-unjailed",
        python_layout=PYTHON_LAYOUT,
    )
    args = parser.parse_args()
    with suite(
        args,
        "ij",
        native_mode="diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
    ) as report:
        assert digest(args.wheel) == WHEEL_SHA256
        assert shutil.disk_usage(REPO).free >= 20 * 1024**3
        root, output = report.root, report.directory
        report["root"] = str(root)
        report["helpers_sha256"] = digest(REPO / "scripts/committed_image.py")
        report["assets_sha256"] = digest(args.assets)
        report["dependency_sha256"] = digest(args.wheel)
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
        )
        observer = NodeObserver(session)
        limits = ResourceLimits()
        lab = Jobs(session)
        groups = []

        @report.defer
        def stop_everything():
            identities = observer.stop()
            limits.stop()
            forced, remaining = terminate_owned(identities)
            report.update(
                processes=identities,
                all_processes_terminal=not remaining,
                forced_cleanup=forced,
                peak_vmm_count=limits.peak_vmm_count,
                minimum_disk_free_bytes=limits.minimum_disk_free_bytes,
                disk_free_bytes=shutil.disk_usage(REPO).free,
            )
            assert not forced and not remaining, "owned processes outlived cleanup"
            assert limits.valid(), "VMM count or free storage left local limits"

        @report.defer
        def remove_everything():
            if session.daemon is not None and session.daemon.poll() is None:
                try:
                    for group in groups:
                        state = lab.group(group)
                        if state["group"]["state"] not in ("removed", "removing"):
                            session.command("--json", "job-group", "cancel", group)
                            session.wait(
                                lambda: (
                                    lab.group(group)["progress"]
                                    in ("cancelled", "succeeded", "failed")
                                ),
                                timeout=60,
                            )
                            lab.remove_group(group)
                    for value in session.json("workload", "ls"):
                        target = (
                            value["workload"]["id"]
                            if "workload" in value
                            else value["id"]
                        )
                        session.command("--json", "workload", "rm", target)
                    for instance in session.json("ps"):
                        session.command("stop", instance["id"], timeout=40)
                        session.command("rm", instance["id"], timeout=40)
                    session.wait(
                        lambda: terminal(
                            root, ["attempts", "management", "preparations"]
                        ),
                        timeout=45,
                    )
                except (AssertionError, RuntimeError, TimeoutError) as error:
                    report["cleanup_error"] = str(error)
                session.stop_daemon()

        session.start()
        import_python(session, args.python_layout)
        project = root / "project"
        project.mkdir()
        (project / "job.py").write_text(TASK)
        (project / "base").write_text("prepared once")
        source = lab.python_source(project, args.wheel)
        committed = commit(session, source["id"], "python")
        report["committed"] = committed
        image = committed["state"]["image"]["id"]
        disk = image_disk(root, image)
        disk_digest = digest(disk)
        lab.remove(source)
        session.command("--json", "image", "prune", timeout=120)
        report.check(
            "the committed Python image survives source removal and cache pruning",
            disk.is_file(),
        )

        # Exercise cancellation before the main batch so application and copy guests stay bounded.
        cancelled = lab.create_group("cancelled", 1)
        groups.append(cancelled)
        lab.submit(cancelled, definition("cancel-active"))
        lab.submit(cancelled, definition("cancel-queued"))
        lab.running_members(cancelled, 1)
        session.command("--json", "job-group", "cancel", cancelled)
        cancelled_state = session.wait(
            lambda: (
                lab.group(cancelled)
                if lab.group(cancelled)["progress"] == "cancelled"
                else None
            ),
            timeout=60,
        )
        report.check(
            "cancellation stops active work and never allocates the queued member",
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
        timed_job = session.json("deploy", path, "--detach")
        timed_id = timed_job["workload"]["id"]
        timed_result = session.wait(
            lambda: (
                lab.workload(timed_id)
                if lab.workload(timed_id)["job"]["state"]["kind"] == "finished"
                else None
            ),
            timeout=45,
        )
        report.check(
            "a local job records a confirmed timeout without retry",
            timed_result["job"]["state"]["result"]["kind"] == "timed_out"
            and timed_result["job"]["attempts"] == 1,
        )
        session.command("--json", "workload", "rm", timed_id)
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
        report.check(
            "conflicting submission replay leaves the accepted batch unchanged",
            len(lab.group(group)["members"]) == 4,
        )
        report.check(
            "two of four accepted jobs hold slots while the other two wait",
            before["occupied"] == 2 and before["queued"] == 2,
        )
        # A queued job resolves its image when it starts.
        active_pins = [lab.pinned(member["workload"]) for member in active]
        report["active_pins"] = active_pins
        report.check(
            "active jobs pin the committed image and its manifest",
            all(pinned == image and manifest for pinned, manifest in active_pins),
        )
        identities = {
            member["workload"]: (member["instance"], member["attempt"])
            for member in active
        }
        first, second = [session.inspect(member["instance"]) for member in active]
        lab.exec(first, "/bin/touch", "/work/only-first")
        lab.exec(second, "/bin/sh", "-c", "test ! -e /work/only-first")
        report.check(
            "active jobs own independent writable disks and leave the image's disk unchanged",
            digest(disk) == disk_digest,
        )
        session.crash_daemon()
        session.start()
        resumed = lab.group(group)
        report.check(
            "daemon restart preserves queued membership and the same active attempts",
            resumed["queued"] == 2
            and identities
            == {
                m["workload"]: (m["instance"], m["attempt"])
                for m in resumed["members"]
                if m["workload"] in identities
            },
        )
        # The queued jobs have not resolved the image yet, so keep its name.
        session.command("--json", "image", "prune", timeout=120)
        released = set()

        def batch_finished():
            state = lab.group(group)
            if state["progress"] == "succeeded":
                return True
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
                        # The job exits within one poll of the release file, and the
                        # guest can stop before the exec status is read back, or
                        # before it answers the exec request itself.
                        result = session.execute(
                            "exec",
                            instance["id"],
                            "--attempt",
                            instance["attempt"],
                            "--",
                            "/bin/touch",
                            "/work/release",
                            expected=None,
                        )
                        assert (
                            result.returncode == 0
                            or "outcome is unknown" in result.stderr
                            or "unexpected end of file" in result.stderr
                        ), result.stderr
                        released.add(member["attempt"])
            return False

        session.wait(batch_finished, timeout=120)
        pins = [lab.pinned(value[2]["workload"]["id"]) for value in submissions]
        report["pins"] = pins
        report.check(
            "queued jobs pin the same committed image once they start",
            all(pinned == image and manifest for pinned, manifest in pins),
        )
        final = session.json("job-group", "wait", group, "--timeout", "30s")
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
        report.check(
            "all four tasks use saved dependencies and return their own results",
            [r["result"] for r in results] == [4, 9, 16, 25]
            and all(r["dependency"] == "1.17.0" for r in results),
        )
        report.check(
            "known-failure retry retains its disk marker and initial machine identity",
            [r["executions"] for r in results] == [1, 1, 2, 1]
            and all(r["machine_id"] == r["initial_machine_id"] for r in results)
            and len({r["machine_id"] for r in results}) == 4,
        )
        report.check(
            "successful jobs stop retrying and leave the image's disk unchanged",
            [
                m["run"]["attempts"]
                for m in sorted(final["members"], key=lambda m: m["name"])
            ]
            == [1, 1, 2, 1]
            and digest(disk) == disk_digest,
        )
        retained = next(
            member for member in final["members"] if member["name"] == "task-0"
        )
        retry_request = str(uuid.uuid4())
        rerun = session.json(
            "workload",
            "retry",
            retained["workload"],
            "--request-id",
            retry_request,
            "--detach",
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
        replayed = session.json(
            "workload",
            "retry",
            retained["workload"],
            "--request-id",
            retry_request,
            "--detach",
        )
        report.check(
            "explicit rerun and its replay retain the original disk and image",
            completed["instance"]["id"] == retained["instance"]
            and completed["instance"]["attempt"] != retained["attempt"]
            and rerun_result["executions"] == 2
            and rerun_result["machine_id"] == results[0]["machine_id"]
            and rerun["job"]["id"] == replayed["job"]["id"]
            and completed["source"]["state"]["resolved"]["image"] == image,
        )
        lab.remove_group(group)
        for request, path, value in submissions:
            replay = session.json(
                "job-group",
                "submit",
                group,
                path,
                "--request-id",
                request,
            )
            assert replay["workload"]["id"] == value["workload"]["id"]
            assert replay["source"]["state"]["resolved"]["image"] == image
        report.check(
            "submission replay returns original removed jobs without new execution"
        )
        report.succeed()
        print(report.directory, flush=True)


if __name__ == "__main__":
    main()
