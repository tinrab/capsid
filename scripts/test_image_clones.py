#!/usr/bin/env python3
"""Prepare Python once in a sandbox, commit it as an image, and run independent
local clones of that image."""

import concurrent.futures
import json
import threading
import uuid

from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_process import attempt_terminal, holds, terminal
from cli_session import fault_injection
from committed_image import RESOURCES, SIZE, commit, image_disk, python_suite
from guest_images import digest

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
journal = pathlib.Path('/proc/1/root/run/data/.capsid-copy/journal')
assert not journal.exists() or not list(journal.iterdir())
print(json.dumps({'dependency': six.__version__, 'result': sum(six.moves.range(10)),
    'content': data.read_text(), 'machine_id': pathlib.Path('/etc/machine-id').read_text().strip(),
    'boot_id': pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
    'configuration': os.environ.get('FRESH')}))
"""
# Files whose owner, mode, links, and removal a commit must keep.
CHANGE = """import os, pathlib
project = pathlib.Path('/work/project')
os.chmod(project / 'data', 0o640)
os.chown(project / 'data', 123, 456)
os.link(project / 'data', project / 'hard')
os.symlink('data', project / 'link')
pathlib.Path('/usr/local/bin/pip3').unlink()
pathlib.Path('/etc/machine-id').write_text('SOURCE-MACHINE-ID')
journal = pathlib.Path('/proc/1/root/run/data/.capsid-copy/journal')
assert len(list(journal.iterdir())) >= 1
"""
CHANGE_CLONE = """import pathlib
pathlib.Path('/work/project/data').write_text('private change')
pathlib.Path('/work/project/task.py').unlink()
"""
READ_CLONE = """import json, pathlib
print(json.dumps({'data': pathlib.Path('/work/project/data').read_text(),
    'task': pathlib.Path('/work/project/task.py').exists(),
    'machine': pathlib.Path('/etc/machine-id').read_text().strip()}))
"""


def run_status(session, request):
    return session.request("GET", f"/v1/runs/{request}")


def accept_clone(session, name, image, request, expected=200):
    run = {
        "name": name,
        "image": image,
        "environment": {"FRESH": name},
        "egress": "none",
        "resources": RESOURCES,
    }
    body = {"request_id": request, "run": run}
    return session.request("POST", "/v1/runs", body, expected)


def created(session, request):
    def selected():
        value = run_status(session, request)
        if "instance" in value:
            return value["instance"]
        assert value["state"]["kind"] == "pending", value
        return None

    return session.wait(selected, timeout=60)


def capacity_wait(report, session, fixture):
    """Hold a clone back as if the host had no room for it."""
    root = session.root
    report.defer(session.release_faults)
    flag = session.pause("run_capacity")
    request = str(uuid.uuid4())
    accept_clone(session, "waiting", "python", request)
    session.wait(
        lambda: run_status(session, request).get("state", {}).get("stage") == "capacity"
    )

    def attempts():
        return sorted(path.name for path in (root / "attempts").iterdir())

    before = attempts()
    holds(lambda: attempts() == before, 1)
    report.check("a clone without room waits as one request, without an attempt")
    accept_clone(session, "conflicting", "python", request, expected=409)
    report.check("a pending run rejects another run under its request ID")
    flag.unlink()
    clone = fixture.running(created(session, request)["id"])
    imported = "import sys; sys.path.insert(0, '/work/deps'); import six"
    fixture.python(clone, "-c", imported)
    report.check("a clone that waited boots once there is room")
    fixture.remove(clone)


def main():
    args = suite_parser(
        __doc__, "capsid", "assets", "wheel", python_layout=PYTHON_LAYOUT
    ).parse_args()
    with python_suite(args) as (report, session, fixture):
        root = session.root
        files = {"task.py": TASK, "data": "prepared once"}
        source = fixture.python_source(files, args.wheel)
        fixture.python(source, "-c", CHANGE)
        committed = commit(session, source["id"], "python")
        image = committed["state"]["image"]["id"]
        report.check(
            "the source keeps running in the same attempt after its commit",
            fixture.running(source["id"])["attempt"] == source["attempt"],
        )
        report.check(
            "the committed image keeps none of the source's environment values",
            "not-inherited" not in json.dumps(committed),
        )
        session.crash_daemon()
        session.start()
        report.check(
            "the committed image survives a daemon restart",
            "python" in {entry["name"] for entry in session.json("image", "ls")},
        )
        fixture.remove(source)
        session.command("image", "prune")
        disk = image_disk(root, image)
        disk_digest = digest(disk)
        report.check(
            "the committed image remains after source removal and cache pruning",
            "python" in {entry["name"] for entry in session.json("image", "ls")},
        )

        first_request = str(uuid.uuid4())
        accept_clone(session, "clone-a", "python", first_request)
        session.crash_daemon()
        session.start()
        first = fixture.running(created(session, first_request)["id"])

        def run_clone(name, request):
            session.command(
                *("run", "--detach", "--name", name, "--request-id", request, *SIZE),
                *("--env", f"FRESH={name}", "python"),
            )
            return fixture.running(name)

        second = run_clone("clone-b", str(uuid.uuid4()))
        report.check(
            "an accepted clone survives daemon restart with the committed image",
            first["creation_input"]["run"]["image"] == "python"
            and first["spec"]["image"] == image,
        )

        barrier = threading.Barrier(2)

        def task(instance):
            barrier.wait(timeout=5)
            return json.loads(fixture.python(instance, "/work/project/task.py"))

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(task, [first, second]))
        report.check(
            "each clone applies its fresh environment overrides",
            [value["configuration"] for value in results] == ["clone-a", "clone-b"],
        )
        report.check(
            "two clones execute the installed Python dependency without installation",
            all(
                value["dependency"] == "1.17.0" and value["result"] == 45
                for value in results
            ),
        )
        report.check(
            "clone guest, attempt, and machine identities are fresh",
            first["id"] != second["id"]
            and first["attempt"] != second["attempt"]
            and results[0]["boot_id"] != results[1]["boot_id"]
            and results[0]["machine_id"] != results[1]["machine_id"]
            and all(value["machine_id"] != "SOURCE-MACHINE-ID" for value in results),
        )
        report.check(
            "filesystem metadata, source deletions, and fresh management state survive the commit",
            all(value["content"] == "prepared once" for value in results),
        )
        fixture.python(first, "-c", CHANGE_CLONE)
        report.check(
            "clone changes leave the sibling and the image's disk unchanged",
            fixture.exec(second, "/bin/cat", "/work/project/data").strip()
            == "prepared once"
            and digest(disk) == disk_digest,
        )
        previous_attempt = first["attempt"]
        session.command("stop", first["id"])
        session.wait(
            lambda: attempt_terminal(
                root / "attempts" / previous_attempt / "status.json"
            ),
            timeout=30,
        )
        session.command("start", first["id"])
        first = fixture.running(first["id"])
        retained = json.loads(fixture.python(first, "-c", READ_CLONE))
        report.check(
            "ordinary clone restart retains its disk changes and machine identity",
            first["attempt"] != previous_attempt
            and retained
            == {
                "data": "private change",
                "task": False,
                "machine": results[0]["machine_id"],
            },
        )

        if fault_injection(args.capsid):
            capacity_wait(report, session, fixture)
        run_clone("clone-a", first_request)
        report.check(
            "a replayed run request returns the original clone",
            run_status(session, first_request)["instance"]["id"] == first["id"],
        )
        fixture.remove(second)
        fixture.remove(first)
        session.wait(lambda: terminal(root), timeout=40)
        report.succeed()


if __name__ == "__main__":
    main()
