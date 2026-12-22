#!/usr/bin/env python3
"""Run local finite jobs from a committed Python image with bounded group concurrency."""

import json
import uuid

from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_process import terminal
from committed_image import (
    PYTHON,
    RESOURCES,
    Fixture,
    commit,
    image_disk,
    python_suite,
)
from guest_images import digest
from manifest import write_manifest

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
        "argv": [PYTHON, "/work/project/job.py"],
        "environment": {
            "TASK_INPUT": str(value),
            "FAIL_ONCE": "yes" if fail_once else "no",
            "MODE": mode,
        },
        "resources": RESOURCES,
        "job": {
            "retry": "on_failure" if fail_once else "never",
            "max_attempts": 2 if fail_once else 1,
            "backoff_ms": 100,
            "timeout_ms": timeout_ms,
        },
    }


class Jobs(Fixture):
    def group(self, target):
        return self.session.request("GET", f"/v1/job-groups/{target}")

    def workload(self, target):
        return self.session.request("GET", f"/v1/workloads/{target}")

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
        path = write_manifest(self.session.root, spec)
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
        self.session.command("job-group", "rm", group)
        self.session.wait(
            lambda: self.group(group)["progress"] == "removed", timeout=60
        )
        self.session.wait(lambda: terminal(self.session.root), timeout=30)

    def finished(self, workload):
        """A job, once its run has finished."""

        def ended():
            value = self.workload(workload)
            return value if value["job"]["state"]["kind"] == "finished" else None

        return self.session.wait(ended, timeout=60)

    def result(self, instance, destination):
        """The result that a job left on its disk, copied out of it."""
        self.session.command("cp", f"{instance}:/work/result.json", destination)
        return json.loads(destination.read_text())


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "wheel", python_layout=PYTHON_LAYOUT
    )
    args = parser.parse_args()
    with python_suite(args) as (report, session, _):
        root, output = session.root, report.directory
        lab = Jobs(session)
        files = {"job.py": TASK, "base": "prepared once"}
        source = lab.python_source(files, args.wheel)
        committed = commit(session, source["id"], "python")
        image = committed["state"]["image"]["id"]
        disk = image_disk(root, image)
        disk_digest = digest(disk)
        lab.remove(source)
        session.command("image", "prune")
        report.check(
            "the committed Python image survives source removal and cache pruning",
            disk.is_file(),
        )

        # Exercise cancellation before the main batch so application and copy guests stay bounded.
        cancelled = lab.create_group("cancelled", 1)
        lab.submit(cancelled, definition("cancel-active"))
        lab.submit(cancelled, definition("cancel-queued"))
        lab.running_members(cancelled, 1)
        session.command("job-group", "cancel", cancelled)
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
        path = write_manifest(root, timed)
        timed_id = session.json("deploy", path, "--detach")["workload"]["id"]
        timed_result = lab.finished(timed_id)
        report.check(
            "a local job records a confirmed timeout without retry",
            timed_result["job"]["state"]["result"]["kind"] == "timed_out"
            and timed_result["job"]["attempts"] == 1,
        )
        session.command("workload", "rm", timed_id)
        session.wait(lambda: terminal(root), timeout=30)

        group = lab.create_group("batch", 2)
        submissions = [
            lab.submit(group, definition(f"task-{i}", i + 2, fail_once=i == 2))
            for i in range(4)
        ]
        before, active = lab.running_members(group, 2)
        session.request(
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
        session.command("image", "prune")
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
                        # The job exits within one poll of the release file, so
                        # its guest may be gone before it answers. A release that
                        # failed for a job that goes on is tried again.
                        observed = session.inspect(instance["id"])["observed"]["kind"]
                        if result.returncode != 0 and observed == "running":
                            continue
                        released.add(member["attempt"])
            return False

        session.wait(batch_finished, timeout=120)
        pins = [lab.pinned(value[2]["workload"]["id"]) for value in submissions]
        report.check(
            "queued jobs pin the same committed image once they start",
            all(pinned == image and manifest for pinned, manifest in pins),
        )
        final = session.json("job-group", "wait", group, "--timeout", "30s")
        session.wait(lambda: terminal(root), timeout=40)
        members = sorted(final["members"], key=lambda member: member["name"])
        results = [
            lab.result(member["instance"], output / f"{member['name']}.json")
            for member in members
        ]
        assert all(session.command("logs", member["instance"]) for member in members)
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
            [member["run"]["attempts"] for member in members] == [1, 1, 2, 1]
            and digest(disk) == disk_digest,
        )
        retained = members[0]
        retry = (
            *("workload", "retry", retained["workload"]),
            *("--request-id", str(uuid.uuid4()), "--detach"),
        )
        rerun = session.json(*retry)
        completed = lab.finished(retained["workload"])
        session.wait(lambda: terminal(root), timeout=40)
        rerun_result = lab.result(retained["instance"], output / "task-0-rerun.json")
        replayed = session.json(*retry)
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
                "job-group", "submit", group, path, "--request-id", request
            )
            assert replay["workload"]["id"] == value["workload"]["id"]
            assert replay["source"]["state"]["resolved"]["image"] == image
        report.check(
            "submission replay returns original removed jobs without new execution"
        )
        report.succeed()


if __name__ == "__main__":
    main()
