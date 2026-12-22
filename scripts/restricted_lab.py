"""One node, or a controller with a worker, whose sandboxes reach the fixture upstream
through a restricted egress policy."""

import json
import signal
import subprocess
from types import SimpleNamespace

from acceptance_arguments import CAPSID
from acceptance_http import free_endpoint, listening
from acceptance_process import stop
from cli_session import CliSession, seal_key
from cluster_fixture import start_worker
from node_observer import NodeObserver
from proxy_fixture import UPSTREAM_DNS
from restricted_peer_path import PeerPath

LIMITS = {
    "concurrent": 2,
    "requests": 64,
    "bytes": 262144,
    "lifetime_seconds": 60,
    "idle_seconds": 20,
}


def broker_route(secret, *paths, host="page.fixture.test", limits=(), **fields):
    """An egress route that adds the credential `secret` to what a sandbox posts, with
    what differs from the usual `limits`."""
    usual = {**LIMITS, "concurrent": 1, "requests": 16, "bytes": 131072}
    return {
        "kind": "broker",
        "spec": {
            "upstream": {"host": host, "port": 443},
            "methods": ["POST"],
            "paths": list(paths),
            "secret": secret,
            "credential_header": "authorization",
            "credential_prefix": "Bearer ",
            **fields,
            "limits": {**usual, **dict(limits)},
        },
    }


def page_policy(brokers):
    """An egress policy that allows the upstream's page and the given broker routes."""
    page = {"host": "page.fixture.test", "port": 80}
    return {
        "kind": "policy",
        "spec": {
            "brokers": brokers,
            "permissions": [{"destination": page, "operation": "http"}],
            "limits": LIMITS,
        },
    }


class Lab:
    """`execution` is the state directory of the node that runs sandboxes. With
    `enrolled` that is a worker beside the controller, and with `peers` the two talk
    over libp2p, "direct" or through a "relay"."""

    def __init__(
        self,
        report,
        upstream,
        *,
        runtime="firecracker",
        enrolled=False,
        peers=None,
        daemon_args=(),
    ):
        self.report = report
        self.root = report.root
        self.directory = report.directory
        self.upstream = upstream
        self.runtime = runtime
        self.worker = self.node = self.peer_path = None
        self.execution = state = report.state()
        self.session = CliSession(
            CAPSID,
            state,
            report.directory,
            daemon_args=[
                *("--dns-upstream", UPSTREAM_DNS),
                *("--seal-file", seal_key(CAPSID, report.root / "seal.key")),
                *daemon_args,
            ],
            default_egress=None,
            environment={"SSL_CERT_FILE": str(upstream.authority)},
            worker=not enrolled,
        )
        self.observers = [NodeObserver(self.session)]
        if enrolled:
            worker = SimpleNamespace(root=report.root / "w", daemon=None)
            self.observers.append(NodeObserver(worker))
        for observer in self.observers:
            report.defer(observer.close)
        report.defer(self.close)
        report.defer(self.session.remove_everything)
        self.session.start()
        if enrolled:
            self.enroll(peers)

    def enroll(self, peers):
        session, state = self.session, self.report.state("w")
        joining, initialize = [], ["cluster", "init"]
        if peers:
            self.peer_path = PeerPath(session, self.root, self.directory, peers)
            profiles = self.peer_path.profiles(
                {"controller": self.execution, "worker": state}
            )
            joining = ["--peer-config", profiles["worker"]]
            initialize += ["--peer-config", profiles["controller"]]
            initialize += ["--control-transport", "libp2p"]
        self.execution = state
        endpoint = free_endpoint()
        session.command(*initialize, "--endpoint", endpoint)
        if peers:
            self.report.check(
                "a controller that peers reach over libp2p opens no TCP listener",
                not listening(endpoint),
            )
        enrollment = self.root / "enrollment.json"
        session.command("cluster", "token", "--output", enrollment)
        joined = subprocess.run(
            [
                *(session.capsid, "--json", "node", "join", "--state-dir", state),
                *("--enrollment-file", enrollment, *joining),
            ],
            capture_output=True,
            check=True,
            timeout=30,
            env=session.environment,
        )
        self.node = json.loads(joined.stdout)["node"]
        self.worker = start_worker(
            session,
            state,
            self.directory / "worker.log",
            node=self.node,
            ingress=not peers,
            arguments=[
                *("--dns-upstream", UPSTREAM_DNS),
                *(["--libp2p-ingress"] if peers else []),
            ],
        )
        session.wait(self.serves_restricted_egress, timeout=20)

    def listed(self):
        """The worker as the controller lists it."""
        nodes = self.session.json("cluster", "nodes")
        return next(node for node in nodes if node["id"] == self.node)

    def serves_restricted_egress(self):
        report = self.listed().get("report") or {}
        return "restricted_egress" in report.get("capabilities", []) and report.get(
            "ingress"
        )

    def restart_worker(self, while_down):
        """Kill the worker, call `while_down`, and wait for another to report."""
        agent = self.listed()["agent"]
        arguments = self.worker.args
        self.worker.send_signal(signal.SIGKILL)
        self.worker.wait(timeout=5)
        while_down()
        with (self.directory / "worker.log").open("ab") as log:
            self.worker = subprocess.Popen(
                arguments,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                env=self.session.environment,
            )

        def fresh():
            assert self.worker.poll() is None, "the worker exited; see worker.log"
            node = self.listed()
            return node["availability"] == "online" and node["agent"] != agent

        self.session.wait(fresh, timeout=30)

    def publish(self, name, definition, prior=None):
        """Store an egress route or policy, and return its reference."""
        path = self.root / f"{name}.json"
        path.write_text(json.dumps(definition))
        expected = ("--expect", reference(prior)) if prior else ()
        return self.session.json("egress", "put", name, "--file", path, *expected)[
            "reference"
        ]

    def attempt(self, instance, name):
        """A record that the node keeps of an instance's attempt."""
        path = self.execution / "attempts" / instance["attempt"] / f"{name}.json"
        return json.loads(path.read_text())

    def save(self, name, value):
        """Keep `value` in the report's directory."""
        path = self.directory / f"{name}.json"
        path.write_text(json.dumps(value, indent=2) + "\n")

    def close(self):
        """Stop the node, a second time without effect."""
        try:
            if self.worker is not None and stop(self.worker, 15):
                assert not (self.execution / "egress.sock").exists()
        finally:
            try:
                self.session.stop_daemon()
            finally:
                if self.peer_path is not None:
                    self.peer_path.close()

    def finish(self, *tokens):
        """Stop the node, and check that no credential is in what it leaves."""
        assert self.session.json("ps") == []
        if self.peer_path is not None:
            self.save("peer-path", self.peer_path.observe())
        self.close()
        for observer in self.observers:
            observer.close()
        states = {self.session.root, self.execution}
        kept = [
            *(path for state in states for path in state.rglob("*.json")),
            *(path for state in states for path in state.rglob("*.db")),
            *self.directory.rglob("*.json"),
            *self.directory.glob("*.log"),
        ]
        for path in kept:
            content = path.read_bytes()
            assert not any(token.encode() in content for token in tokens), path
        self.report.check(
            "no credential is in the state, the logs, or the replies, and no process is left"
        )


def reference(value):
    return f"{value['id']}:{value['revision']}"
