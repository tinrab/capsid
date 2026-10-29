"""Reusable driver for real Cell CLI and daemon acceptance tests."""

import http.client
import json
import os
import re
import shutil
import socket
import subprocess
import time


class UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("cell", timeout=5)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(5)
        self.sock.connect(str(self.path))


class CliSession:
    def __init__(
        self,
        cell,
        root,
        report_dir,
        diagnostic_unjailed,
        guest_assets=None,
        cache_limit_mib=None,
        daemon_args=(),
        default_egress="none",
        environment=None,
    ):
        self.environment = {**os.environ, **(environment or {})}
        if default_egress is None:
            self.environment.pop("CELL_EGRESS", None)
        else:
            self.environment["CELL_EGRESS"] = default_egress
        # Keep a rebuild in another terminal from changing executables halfway
        # through a run or invalidating the report's binary checksum.
        directory = root / "test-bin"
        directory.mkdir(mode=0o700)
        self.cell = directory / "cell"
        shutil.copyfile(cell, self.cell)
        self.cell.chmod(0o700)
        self.root = root
        self.socket_path = root / "api.sock"
        self.report_dir = report_dir
        self.diagnostic_unjailed = diagnostic_unjailed
        self.guest_assets = guest_assets
        self.cache_limit_mib = cache_limit_mib
        self.daemon_args = tuple(daemon_args)
        self.daemon = None
        self.daemon_logs = []
        self.daemon_startups = []
        self.bootstrap_retry = None

    def command(self, *argv, expected=0, timeout=60):
        return self.execute(*argv, expected=expected, timeout=timeout).stdout

    def execute(self, *argv, expected=0, timeout=60):
        """Retain both output streams when the diagnostic itself is under test."""
        result = subprocess.run(
            [str(self.cell), "--socket", str(self.socket_path), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
            env=self.environment,
        )
        if expected is not None and result.returncode != expected:
            raise AssertionError(
                f"cell {' '.join(map(str, argv))} exited {result.returncode}:\n{result.stdout}\n{result.stderr}"
            )
        return result

    def initialize_cluster(self, endpoint):
        """Retry a genuine older binary's migration race with its original endpoint."""
        try:
            return json.loads(self.command("cluster", "init", "--endpoint", endpoint))
        except AssertionError as error:
            if not re.search(
                r"table (controller_epoch|credential_recoveries|proxy_routes) already exists",
                str(error),
            ):
                raise
            self.bootstrap_retry = str(error)
            return json.loads(self.command("cluster", "init", "--endpoint", endpoint))

    def wait(self, predicate, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.daemon.poll() is not None:
                raise RuntimeError(
                    f"daemon exited {self.daemon.returncode}; inspect {self.daemon_logs[-1]}"
                )
            try:
                result = predicate()
                if result:
                    return result
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(0.05)
        raise TimeoutError("expected test state was not observed")

    def health(self):
        connection = UnixHTTP(self.socket_path)
        try:
            connection.request("GET", "/v1/health")
            response = connection.getresponse()
            return (
                response.status == 200
                and json.loads(response.read())["api_version"] == 1
            )
        finally:
            connection.close()

    def start(self):
        path = self.report_dir / f"daemon-{len(self.daemon_logs)}.log"
        self.daemon_logs.append(path)
        argv = [
            str(self.cell),
            "--socket",
            str(self.socket_path),
            "daemon",
            "--state-dir",
            str(self.root),
        ]
        if self.diagnostic_unjailed:
            argv.append("--diagnostic-unjailed")
        if self.guest_assets is not None:
            argv += ["--guest-assets", str(self.guest_assets)]
        if self.cache_limit_mib is not None:
            argv += ["--cache-limit-mib", str(self.cache_limit_mib)]
        argv.extend(map(str, self.daemon_args))
        with path.open("wb") as log:
            self.daemon = subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                env=self.environment,
            )
        startup = {"pid": self.daemon.pid, "log": str(path), "ready": False}
        self.daemon_startups.append(startup)
        started = time.monotonic()
        try:
            # Debug builds verify large pinned guest assets before binding the API.
            self.wait(self.health, timeout=30)
            startup["ready"] = True
        finally:
            startup["seconds"] = time.monotonic() - started

    def stop_daemon(self):
        if self.daemon is not None and self.daemon.poll() is None:
            self.daemon.terminate()
            self.daemon.wait(timeout=15)

    def crash_daemon(self):
        self.daemon.kill()
        self.daemon.wait(timeout=5)

    def inspect(self, name):
        return json.loads(self.command("inspect", name))

    def send(self, path, body):
        """Submit a mutation and let the caller discard or read its response."""
        connection = UnixHTTP(self.socket_path)
        connection.request(
            "POST", path, json.dumps(body), {"Content-Type": "application/json"}
        )
        return connection
