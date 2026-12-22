"""Shared pieces of the suites that run Python sandboxes from a committed image: their
frame, the commit step, and the sandbox that images are committed from."""

import contextlib
import json

from acceptance_suite import suite
from cli_session import CliSession
from node_observer import NodeObserver

# The name the Python layout is imported under; commits extend it.
PYTHON_BASE = "python-base"
IDLE = ["/bin/sh", "-c", "while :; do sleep 1; done"]
PYTHON = "/usr/local/bin/python3"
RESOURCES = {"vcpus": 1, "memory_mib": 512, "writable_mib": 128}
SIZE = ("--memory-mib", "512", "--writable-mib", "128", "--egress", "none")
# A commit pauses the sandbox, writes its layer, and prepares the image in the
# builder VM.
COMMIT_TIMEOUT = 900
# How many VMs a suite may run at once, the builder's included.
MAX_VMS = 3


@contextlib.contextmanager
def python_suite(args, **session_options):
    """Run one suite on a local daemon that has the Python layout as `PYTHON_BASE`.

    Yields the report, the started session, and its `Fixture`.
    """
    with suite(args, free_disk_gib=20) as report:
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            **session_options,
        )
        observer = NodeObserver(session)

        @report.defer
        def close_observer():
            observer.close()
            assert observer.peak_vmms <= MAX_VMS, observer.peak_vmms

        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        session.start()
        session.import_image(args.python_layout, PYTHON_BASE)
        yield report, session, Fixture(session)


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


class Fixture:
    def __init__(self, session):
        self.session = session

    def run_status(self, request):
        return self.session.request("GET", f"/v1/runs/{request}")

    def accept_clone(self, name, image, request, expected=200):
        run = {
            "name": name,
            "image": image,
            "environment": {"FRESH": name},
            "egress": "none",
            "resources": RESOURCES,
        }
        body = {"request_id": request, "run": run}
        return self.session.request("POST", "/v1/runs", body, expected)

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
            kind = value["observed"]["kind"]
            assert kind not in ("failed", "unknown", "removed"), value
            return value if kind == "running" else None

        return self.session.wait(ready, timeout=45)

    def start_source(self):
        """Start an idle sandbox from `PYTHON_BASE` with an environment value a
        commit must not keep. Returns the running instance."""
        self.session.command(
            *("run", "--detach", "--name", "source", *SIZE),
            *("--env", "SOURCE_TOKEN=not-inherited", PYTHON_BASE, "--", *IDLE),
            timeout=180,
        )
        return self.running("source")

    def install(self, source, project, wheel):
        """Copy `project` to /work/project and install the pinned wheel into
        /work/deps."""
        self.exec(source, "/bin/mkdir", "-p", "/work")
        self.session.command("cp", project, f"{source['id']}:/work/project")
        self.session.command("cp", wheel, f"{source['id']}:/tmp/{wheel.name}")
        self.exec(
            source,
            *(PYTHON, "-m", "pip", "install", "--no-index", "--no-deps"),
            *("--no-cache-dir", "--target", "/work/deps", f"/tmp/{wheel.name}"),
        )
        self.exec(source, "/bin/rm", f"/tmp/{wheel.name}")

    def python_source(self, files, wheel):
        """A source with the wheel, and with `files`, which maps names to texts, in
        /work/project."""
        project = self.session.root / "project"
        project.mkdir()
        for name, text in files.items():
            (project / name).write_text(text)
        source = self.start_source()
        self.install(source, project, wheel)
        return source

    def remove(self, instance):
        self.session.command("stop", instance["id"])
        self.session.command("rm", instance["id"])

    def exec(self, instance, *argv):
        return self.session.command(
            *("exec", instance["id"], "--attempt", instance["attempt"], "--", *argv)
        )

    def python(self, instance, *argv):
        """Run Python in the attempt that `instance` names."""
        return self.exec(instance, PYTHON, *argv)


def image_disk(root, image):
    """The application disk of a prepared image, which no sandbox writes to."""
    directory = root / "images" / image.removeprefix("sha256:")
    manifest = json.loads((directory / "prepared.json").read_text())
    return directory / manifest["application"]["path"]
