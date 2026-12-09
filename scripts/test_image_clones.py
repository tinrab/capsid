#!/usr/bin/env python3
"""Prepare Python once in a sandbox, commit it as an image, and run independent
local clones of that image."""

import concurrent.futures
import json
import shutil
import threading
import time
import uuid
from pathlib import Path

import scratch
from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_process import attempt_terminal, terminal, terminate_owned
from acceptance_report import Report
from cli_session import CliSession
from committed_image import (
    WHEEL_SHA256,
    Fixture,
    ResourceLimits,
    commit,
    image_disk,
    import_python,
)
from guest_images import digest
from host_prerequisites import block, prerequisites
from node_observer import NodeObserver

REPO = Path(__file__).resolve().parent.parent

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


def main():
    parser = suite_parser(
        __doc__,
        "capsid",
        "assets",
        "wheel",
        "diagnostic-unjailed",
        python_layout=PYTHON_LAYOUT,
    )
    parser.add_argument("--faults", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    assert digest(args.wheel) == WHEEL_SHA256, "unexpected dependency wheel"
    assert shutil.disk_usage(REPO).free >= 20 * 1024**3
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="ic", default_dir="/var/tmp"))
    session = CliSession(
        args.capsid.resolve(),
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
    capacity_flag = root / "faults/run_capacity"
    report = Report(
        output,
        capsid=session.capsid,
        root=str(root),
        checks=checks,
        timings=timings,
        faults=args.faults,
        native_mode="diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
        assets_sha256=digest(args.assets),
        dependency_sha256=digest(args.wheel),
    )

    try:
        session.start()
        started = time.monotonic()
        import_python(session, args.python_layout)
        report["image_acquisition_seconds"] = time.monotonic() - started
        started = time.monotonic()
        source = fixture.start_source()
        fixture.exec(
            source,
            "/bin/sh",
            "-c",
            "test -f /usr/local/bin/pip3 && /usr/local/bin/python3 -c 'print(1)'",
        )
        timings.append(fixture.timing(source, "imported base image", started))
        report.check("a sandbox of the imported Python image executes a first command")

        project = root / "project"
        project.mkdir()
        (project / "task.py").write_text(TASK)
        (project / "data").write_text("prepared once")
        installation_started = time.monotonic()
        fixture.install(source, project, args.wheel)
        report["dependency_installation_seconds"] = (
            time.monotonic() - installation_started
        )
        fixture.exec(
            source,
            "/usr/local/bin/python3",
            "-c",
            "import os,pathlib; p=pathlib.Path('/work/project'); os.chmod(p/'data',0o640); os.chown(p/'data',123,456); os.link(p/'data',p/'hard'); os.symlink('data',p/'link'); pathlib.Path('/usr/local/bin/pip3').unlink(); pathlib.Path('/etc/machine-id').write_text('SOURCE-MACHINE-ID'); assert len(list(pathlib.Path('/proc/1/root/run/data/.capsid-copy/journal').iterdir())) >= 1",
        )
        commit_started = time.monotonic()
        committed = commit(session, source["id"], "python")
        report["commit_seconds"] = time.monotonic() - commit_started
        report["committed"] = committed
        image = committed["state"]["image"]["id"]
        report["prepared_image"] = image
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
        session.command("--json", "image", "prune", timeout=90)
        disk = image_disk(root, image)
        disk_digest = digest(disk)
        report.check(
            "the committed image remains after source removal and cache pruning",
            "python" in {entry["name"] for entry in session.json("image", "ls")},
        )

        first_request = str(uuid.uuid4())
        started = time.monotonic()
        fixture.accept_clone("clone-a", "python", first_request)
        session.crash_daemon()
        session.start()
        first = fixture.created(first_request)
        first = fixture.running(first["id"])
        fixture.exec(first, "/usr/local/bin/python3", "-c", "print(1)")
        timings.append(fixture.timing(first, "committed image first clone", started))
        started = time.monotonic()
        session.command(
            *fixture.clone_arguments("clone-b", "python", str(uuid.uuid4()))
        )
        second = session.inspect("clone-b")
        second = fixture.running(second["id"])
        fixture.exec(second, "/usr/local/bin/python3", "-c", "print(1)")
        timings.append(fixture.timing(second, "committed image second clone", started))
        report.check(
            "an accepted clone survives daemon restart with the committed image",
            first["creation_input"]["run"]["image"] == "python"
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
        fixture.exec(
            first,
            "/usr/local/bin/python3",
            "-c",
            "from pathlib import Path; Path('/work/project/data').write_text('private change'); Path('/work/project/task.py').unlink()",
        )
        report.check(
            "clone changes leave the sibling and the image's disk unchanged",
            fixture.exec(second, "/bin/cat", "/work/project/data").strip()
            == "prepared once"
            and digest(disk) == disk_digest,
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

        if args.faults:
            capacity_flag.parent.mkdir(mode=0o700, exist_ok=True)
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
            report.check(
                "capacity pressure leaves one pending request without new attempts",
                attempts == sorted(path.name for path in (root / "attempts").iterdir()),
            )
            fixture.accept_clone("conflicting", "python", pending_request, expected=409)
            report.check("a pending run rejects a conflicting request replay")
            capacity_flag.unlink()
            third = fixture.running(fixture.created(pending_request)["id"])
            fixture.exec(
                third,
                "/usr/local/bin/python3",
                "-c",
                "import sys; sys.path.insert(0,'/work/deps'); import six; assert six.__version__ == '1.17.0'",
            )
            report.check("an accepted pending clone boots once capacity returns")
            fixture.remove(third)
        session.command(*fixture.clone_arguments("clone-a", "python", first_request))
        report.check(
            "a replayed run request returns the original clone",
            fixture.run_status(first_request)["instance"]["id"] == first["id"],
        )
        fixture.remove(second)
        fixture.remove(first)
        session.wait(lambda: terminal(root), timeout=40)
        report.check(
            "VMM count and free storage remain within local limits", limits.valid()
        )
        report.succeed()
    finally:
        capacity_flag.unlink(missing_ok=True)
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                for instance in session.json("ps"):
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
            processes=identities,
            all_processes_terminal=not remaining,
            forced_cleanup=forced,
            disk_free_bytes=shutil.disk_usage(REPO).free,
            peak_vmm_count=limits.peak_vmm_count,
            minimum_disk_free_bytes=limits.minimum_disk_free_bytes,
        )
        if forced or remaining or not limits.valid():
            report.fail()
        report.save()
        print(output, flush=True)
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
