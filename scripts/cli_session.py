"""Reusable driver for real Capsid CLI and daemon acceptance tests."""

import copy
import http.client
import json
import os
import shutil
import socket
import subprocess
import time

from acceptance_arguments import ASSETS
from acceptance_http import free_endpoint
from acceptance_process import process, remember, stop, wait_until
from acceptance_suite import Blocked
from guest_images import rust_constant

API_VERSION = rust_constant("capsid-model/src/api/mod.rs", "VERSION")

# The exit codes of a failure of Capsid itself, one for each category, and the
# category each stands for.
EXIT_CODES = {
    "internal": 1,
    "invalid_input": 2,
    "not_found": 3,
    "conflict": 4,
    "precondition_failed": 5,
    "busy": 6,
    "quota_exceeded": 7,
    "storage_full": 8,
    "permission_denied": 9,
    "unauthenticated": 10,
    "unsupported": 11,
    "timed_out": 124,
}

# Any failure of Capsid itself, for a command whose category the check leaves open.
FAILURE = frozenset(EXIT_CODES.values())

# Longer than the CLI waits for a launch, so that its own failure shows.
COMMAND_TIMEOUT = 330

# How long the import and preparation of an image may take.
IMPORT_TIMEOUT = 900

# States of an instance that has no supervisor any more.
ENDED = ("stopped", "failed", "removed")


def build(capsid):
    """What the binary says of its build: its version, features, and formats."""
    return json.loads(subprocess.check_output([capsid, "--json", "version"]))


def fault_injection(capsid):
    """Whether the binary was built with the `fault-injection` feature, and so
    whether a suite runs its fault cases."""
    return build(capsid)["fault_injection"]


def require_fault_injection(capsid):
    """Block a suite that can't do without the fault points."""
    if not fault_injection(capsid):
        raise Blocked(f"{capsid} is built without the fault-injection feature")


def seal_key(capsid, path):
    """Write a new key for a daemon's `--seal-file` to `path`, and return the path."""
    subprocess.run(
        [capsid, "keyring", "keygen", "--output", path],
        capture_output=True,
        check=True,
        timeout=30,
    )
    return path


def details(events, kind):
    """The details of `kind` in what `capsid events` lists."""
    return [
        detail
        for event in events
        for detail in event.get("details", [])
        if detail["kind"] == kind
    ]


def vm_directory(root, attempt):
    """The directory of an attempt's VM: its jail's root, or the attempt's `vm`."""
    jail = root / "jails" / "firecracker" / attempt / "root"
    return jail if jail.exists() else root / "attempts" / attempt / "vm"


class UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path, timeout=5):
        super().__init__("capsid", timeout=timeout)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(str(self.path))


class CliSession:
    def __init__(
        self,
        capsid,
        root,
        report_dir,
        guest_assets=ASSETS,
        image_storage_mib=None,
        daemon_args=(),
        default_egress="none",
        environment=None,
        worker=True,
    ):
        self.environment = {
            **os.environ,
            # Never the contexts and credentials of whoever runs the suite.
            "CAPSID_CONFIG_DIR": str(root / "client"),
            **(environment or {}),
        }
        # Workers that the suite starts find the bundle here: a worker without
        # one has no Firecracker runtime.
        if guest_assets is not None:
            self.environment["CAPSID_GUEST_ASSETS"] = str(guest_assets)
        if default_egress is None:
            self.environment.pop("CAPSID_EGRESS", None)
        else:
            self.environment["CAPSID_EGRESS"] = default_egress
        # Keep a rebuild in another terminal from changing executables halfway
        # through a run or invalidating the report's binary checksum.
        directory = root / "test-bin"
        directory.mkdir(mode=0o700)
        self.capsid = directory / "capsid"
        shutil.copyfile(capsid, self.capsid)
        self.capsid.chmod(0o700)
        self.root = root
        self.socket_path = root / "api.sock"
        self.report_dir = report_dir
        self.guest_assets = guest_assets
        self.image_storage_mib = image_storage_mib
        self.daemon_args = tuple(daemon_args)
        # Whether the daemon also runs a worker on this host.
        self.worker = worker
        self.cluster_open = False
        self.credentials = None
        self.daemon = None
        self.daemon_logs = []
        self.daemon_startups = []
        # What the daemon started, by identity; see `remember`.
        self.identities = {}

    def with_credentials(self, credentials):
        """A view of this session whose commands authenticate with a credentials
        file over the network API instead of the daemon socket."""
        view = copy.copy(self)
        view.credentials = credentials
        view.environment = {**self.environment, "CAPSID_CREDENTIALS": str(credentials)}
        return view

    def command(self, *argv, expected=0, timeout=COMMAND_TIMEOUT, input=None):
        return self.execute(
            *argv, expected=expected, timeout=timeout, input=input
        ).stdout

    def import_image(self, archive, name, *scope, runtime=None, timeout=IMPORT_TIMEOUT):
        """Imports an OCI archive or layout under `name`, in the project that
        `scope` selects, such as `("--project", "alpha")`, and returns the name."""
        selected = ("--runtime", runtime) if runtime else ()
        self.command(
            *(*scope, "image", "import", *selected, archive, "--name", name),
            timeout=timeout,
        )
        return name

    def json(self, *argv, expected=0, timeout=COMMAND_TIMEOUT, input=None):
        """Runs a command with --json and parses its output. With `expected=None`
        a command that fails answers None."""
        result = self.execute(
            "--json", *argv, expected=expected, timeout=timeout, input=input
        )
        if expected is None and result.returncode != 0:
            return None
        return json.loads(result.stdout)

    def command_line(self, argv):
        """The whole command line of the CLI command `argv` to this daemon."""
        endpoint = () if self.credentials else ("--socket", self.socket_path)
        return [str(value) for value in (self.capsid, *endpoint, *argv)]

    def spawn(self, *argv, **options):
        """Start a command, and return its process without waiting for it. It has no
        input unless `options`, which are those of `Popen`, name one."""
        return subprocess.Popen(
            self.command_line(argv),
            **{"stdin": subprocess.DEVNULL, "env": self.environment, **options},
        )

    def execute(
        self, *argv, expected=0, timeout=COMMAND_TIMEOUT, input=None, text=True
    ):
        """Retain both output streams when the diagnostic itself is under test.

        `expected` is an exit code, a set of them such as `FAILURE`, or None to
        accept any. Without `text` the input and the output are bytes.
        """
        result = subprocess.run(
            self.command_line(argv),
            input=input,
            capture_output=True,
            text=text,
            timeout=timeout,
            check=False,
            env=self.environment,
        )
        accepted = (
            expected if isinstance(expected, frozenset) else frozenset([expected])
        )
        if expected is not None and result.returncode not in accepted:
            raise AssertionError(
                f"capsid {' '.join(map(str, argv))} exited {result.returncode}:\n{result.stdout}\n{result.stderr}"
            )
        return result

    def refused(self, *argv, contains):
        """Run a command that must fail with `contains` in its error output."""
        result = self.execute(*argv, expected=FAILURE)
        assert contains in result.stderr, result.stderr
        return result.stderr

    def request(self, method, path, body=None, expected=200, timeout=5):
        """Call the daemon API directly and return the decoded JSON reply.

        `expected` is one status or a tuple of accepted statuses.
        """
        connection = UnixHTTP(self.socket_path, timeout)
        try:
            connection.request(
                method,
                path,
                json.dumps(body) if body is not None else None,
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            data = response.read()
            value = json.loads(data) if data else None
            statuses = expected if isinstance(expected, tuple) else (expected,)
            assert response.status in statuses, (response.status, value)
            return value
        finally:
            connection.close()

    def metrics(self, path="/v1/metrics"):
        """The samples of a metrics page, by their names and labels."""
        connection = UnixHTTP(self.socket_path, 10)
        try:
            connection.request("GET", path)
            response = connection.getresponse()
            text = response.read().decode()
        finally:
            connection.close()
        assert response.status == 200, (response.status, text)
        samples = (
            line.rsplit(" ", 1)
            for line in text.splitlines()
            if not line.startswith("#")
        )
        return {name: float(value) for name, value in samples}

    def initialize_cluster(self, endpoint=None, api_listen=None):
        """Make the daemon the controller of a new cluster, by default at a free
        loopback endpoint, and with `api_listen` serve the network API there."""
        opened = self.json(
            *("cluster", "init", "--endpoint", endpoint or free_endpoint()),
            *(("--api-listen", api_listen) if api_listen else ()),
        )
        self.cluster_open = True
        return opened

    def wait(
        self,
        predicate,
        timeout=10,
        interval=0.05,
        *,
        description="expected test state",
        ignored=(OSError, http.client.HTTPException),
        daemon=True,
    ):
        """Poll `predicate` until it returns a true value and return it.

        With `daemon`, the wait ends as soon as the daemon exits; cleanup, which
        runs after the daemon stops, passes False.
        """
        return wait_until(
            predicate,
            timeout,
            interval,
            description=description,
            ignored=ignored,
            alive=self.alive if daemon else None,
        )

    @property
    def running(self):
        """Whether the daemon this session started still runs."""
        return self.daemon is not None and self.daemon.poll() is None

    def alive(self):
        if self.daemon.poll() is not None:
            raise RuntimeError(
                f"daemon exited {self.daemon.returncode}; inspect {self.daemon_logs[-1]}"
            )

    def health(self):
        connection = UnixHTTP(self.socket_path)
        try:
            connection.request("GET", "/v1/health")
            response = connection.getresponse()
            health = json.loads(response.read())
            return response.status == 200 and health["api_version"] == API_VERSION
        finally:
            connection.close()

    def launch(self):
        """Start the daemon without waiting for it, and return its log."""
        path = self.report_dir / f"daemon-{len(self.daemon_logs)}.log"
        self.daemon_logs.append(path)
        argv = [
            str(self.capsid),
            "--socket",
            str(self.socket_path),
            "daemon",
            "--state-dir",
            str(self.root),
        ]
        if self.guest_assets is not None:
            argv += ["--guest-assets", str(self.guest_assets)]
        if self.image_storage_mib is not None:
            argv += ["--image-storage", f"{self.image_storage_mib}MiB"]
        if not self.worker:
            argv.append("--no-worker")
        argv.extend(map(str, self.daemon_args))
        with path.open("wb") as log:
            self.daemon = subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                env=self.environment,
            )
        return path

    def start(self):
        path = self.launch()
        startup = {"pid": self.daemon.pid, "log": str(path), "ready": False}
        self.daemon_startups.append(startup)
        started = time.monotonic()
        try:
            # Debug builds verify large pinned guest assets before binding the API.
            self.wait(self.health, timeout=30)
            startup["ready"] = True
        finally:
            startup["seconds"] = time.monotonic() - started

    def pause(self, point, *, root=None, hold_reply=False):
        """Raise the fault `point` in the daemon, or in the node whose state is in
        `root`, until the flag file that is returned goes. Most points hold the
        node there; one that loses a reply does so at once, or holds it as well with
        `hold_reply`. Needs a binary with `fault_injection`."""
        flag = (root or self.root) / "faults" / point
        flag.parent.mkdir(mode=0o700, exist_ok=True)
        flag.with_suffix(".reached").unlink(missing_ok=True)
        if hold_reply:
            flag.with_suffix(".hold").touch()
        flag.touch()
        return flag

    def reached(self, flag, timeout=10):
        """Wait until a node is at the fault point of `flag`, and return what it was
        acting on."""
        record = flag.with_suffix(".reached")
        self.wait(record.exists, timeout, description=f"the fault point {flag.name}")
        return json.loads(record.read_text())

    def resume(self, flag):
        flag.unlink(missing_ok=True)
        flag.with_suffix(".hold").unlink(missing_ok=True)

    def release_faults(self):
        """Remove every flag, so that nothing the daemon does waits any more."""
        for flag in (self.root / "faults").glob("*"):
            flag.unlink(missing_ok=True)

    def stop_daemon(self, timeout=30):
        """Stop the daemon if it runs. Sandboxes outlive it: `remove_everything`
        goes first."""
        if self.running and not stop(self.daemon, timeout):
            raise AssertionError(
                f"the daemon was killed {timeout} seconds after SIGTERM; inspect {self.daemon_logs[-1]}"
            )

    def crash_daemon(self):
        self.daemon.kill()
        self.daemon.wait(timeout=5)

    def remove_everything(self, timeout=300):
        """Remove every script, durable class, workload, pool, function, and
        instance in every project.

        Nothing happens when the daemon doesn't run. Something may go by itself
        meanwhile, so what counts is that no instance is left running."""
        if not self.running:
            return
        self.remember()

        def every(*argv):
            return self.json("--all-projects", *argv)

        def attempt(*argv):
            self.execute("--all-projects", *argv, expected=None, timeout=timeout)

        for project in self.json("project", "ls"):
            scoped = ("--project", project["path"])
            # Capsid keeps the hosts of scripts and the sandboxes of durables.
            for script in self.json(*scoped, "script", "ls"):
                self.execute(*scoped, "script", "rm", script["name"], expected=None)
            for durable in self.json(*scoped, "durable", "class", "ls"):
                name = durable["spec"]["name"]
                # The objects of a script's class are no sandboxes.
                if "script" not in durable["spec"]:
                    for entry in self.json(*scoped, "durable", "ls", name):
                        key = f"{name}/{entry['key']}"
                        self.execute(
                            *(*scoped, "durable", "rm", key, "--yes"), expected=None
                        )
                self.execute(*scoped, "durable", "class", "rm", name, expected=None)
        for workload in every("workload", "ls"):
            attempt("workload", "rm", workload["id"])
        for pool in every("pool", "ls"):
            attempt("pool", "rm", pool["id"], "--force")
        for function in every("function", "ls"):
            attempt("function", "rm", function["id"])
        for instance in every("ps"):
            attempt("stop", instance["id"])
            attempt("rm", instance["id"])
        self.wait(
            lambda: all(i["observed"]["kind"] in ENDED for i in every("ps")),
            timeout,
            0.5,
            description="the end of every instance",
        )

    def save_instances(self):
        """Write the record and the logs of every instance to the report's
        directory, for a suite that failed."""
        for instance in self.json("--all-projects", "ps"):
            kept = self.report_dir / instance["id"]
            kept.with_suffix(".json").write_text(json.dumps(instance, indent=2))
            logs = self.execute("--all-projects", "logs", instance["id"], expected=None)
            kept.with_suffix(".log").write_text(logs.stdout + logs.stderr)

    def remember(self, *categories):
        """Note the processes that the state directory names now, for
        `processes_gone`; a removed record names none."""
        remember(self.root, self.identities, categories or ("attempts", "publishers"))

    def processes_gone(self, timeout=10):
        """Fail unless every process that `remember` noted ends."""

        def live():
            return [record for record in self.identities.values() if process(record)]

        try:
            wait_until(lambda: not live(), timeout)
        except TimeoutError:
            raise AssertionError(f"processes outlived the suite: {live()}") from None

    def inspect(self, name):
        return self.json("inspect", name)

    def send(self, path, body):
        """Submit a mutation and let the caller discard or read its response."""
        connection = UnixHTTP(self.socket_path)
        connection.request(
            "POST", path, json.dumps(body), {"Content-Type": "application/json"}
        )
        return connection
