"""The controllers and enrolled workers of a cluster, for acceptance scripts."""

import http.client
import json
import os
import signal
import subprocess
from pathlib import Path

from acceptance_http import free_endpoint, listening, unused_port
from acceptance_process import kill, process, stop, wait_until
from acceptance_suite import Blocked
from cli_session import CliSession, seal_key
from node_observer import NodeObserver

AGENT_TIMEOUT = 120

# How long a worker or a controller may take to stop.
STOP_TIMEOUT = 30

# A request that finds a controller between two leaders.
UNSETTLED = (AssertionError, OSError, http.client.HTTPException)


def stop_attempts(root):
    """Stop the supervisors of the sandboxes that the node in `root` left running."""
    for path in (root / "attempts").glob("*/status.json"):
        saved = json.loads(path.read_bytes())
        if saved.get("runtime", {}).get("kind") == "running":
            kill(saved["runtime"]["process"], signal.SIGTERM)


def join(session, state, enrollment, timeout=15):
    """Join a node from `enrollment` into `state` and return its node ID."""
    # `node join` acts on the invoking host and refuses a daemon socket.
    joined = subprocess.run(
        [
            str(session.capsid),
            "--json",
            "node",
            "join",
            "--state-dir",
            str(state),
            "--enrollment-file",
            str(enrollment),
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=timeout,
        env=session.environment,
    )
    return json.loads(joined.stdout)["node"]


def online(session, root, child, node=None):
    """Whether the worker process `child` is the agent the controller lists as online."""
    if child.poll() is not None:
        raise AssertionError(f"worker in {root} exited {child.returncode}")
    status = Path(root) / "agent-status.json"
    if not status.exists():
        return False
    saved = json.loads(status.read_bytes())
    return saved["process"]["pid"] == child.pid and any(
        entry["availability"] == "online"
        and entry["agent"] == saved["agent"]
        and (node is None or entry["id"] == node)
        for entry in session.json("cluster", "nodes")
    )


def start_worker(
    session,
    root,
    log,
    *,
    node=None,
    labels=(),
    ingress=True,
    cpus=None,
    namespace=None,
    arguments=(),
    expect_online=True,
    timeout=90,
):
    """Start `capsid worker` on the joined state directory `root`.

    `ingress` is True for a free loopback endpoint, an endpoint string, or False
    for none. `namespace` is a network namespace path the worker runs in. A
    worker pinned to `cpus` promises no more than those. With `expect_online`,
    waits until the controller lists this process as an online agent.
    """
    argv = ["nsenter", f"--net={namespace}"] if namespace else []
    if cpus:
        argv += ["taskset", "-c", ",".join(map(str, cpus))]
    argv += [str(session.capsid), "worker", "--state-dir", str(root)]
    if cpus:
        argv += ["--cpu-overcommit", "1"]
    for label in labels:
        argv += ["--label", label]
    if ingress:
        argv += ["--ingress-endpoint", free_endpoint() if ingress is True else ingress]
    argv += [str(argument) for argument in arguments]
    with Path(log).open("wb") as output:
        child = subprocess.Popen(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=subprocess.STDOUT,
            env=session.environment,
        )
    if expect_online:
        session.wait(lambda: online(session, root, child, node), timeout)
    return child


def join_controller(session, controller, timeout=60):
    """Join the stopped `Controller` to the cluster of `session`, and start it."""
    grant = controller.root.parent / f"{controller.root.name}-grant.json"
    session.command("cluster", "token", "--role", "controller", "--output", grant)

    def joined():
        result = subprocess.run(
            [
                *(controller.capsid, "node", "join-controller"),
                *("--state-dir", controller.root, "--enrollment-file", grant),
                *("--address", controller.address, "--api-listen", controller.api),
            ],
            capture_output=True,
            text=True,
            timeout=30,
            env=controller.environment,
        )
        # The change of membership that let the previous one in may still settle.
        if "undergoing a configuration change" in result.stderr:
            return False
        assert result.returncode == 0, f"join-controller failed: {result.stderr}"
        return True

    session.wait(joined, timeout, 1, description=f"{controller.root.name} to join")
    controller.start()


def enroll(
    session,
    root,
    execution,
    report_dir,
    dns_upstream=None,
    capability=None,
    worker_args=(),
    initialize=True,
):
    """Run one enrolled worker beside the controller and return it with its node ID.

    With `initialize`, initializes the controller first. The worker keeps its
    state in `execution` and logs to `worker.log` in `report_dir`. Waits until it
    is online and, if given, reports `capability`.
    """
    execution.mkdir(mode=0o700)
    if initialize:
        session.command("cluster", "init", "--endpoint", free_endpoint())
    enrollment = root / "enrollment.json"
    session.command("cluster", "token", "--output", enrollment)
    node = join(session, execution, enrollment)
    arguments = [*worker_args]
    if dns_upstream is not None:
        arguments = ["--dns-upstream", dns_upstream, *arguments]
    worker = start_worker(
        session,
        execution,
        report_dir / "worker.log",
        node=node,
        arguments=arguments,
        expect_online=False,
    )

    def ready():
        return online(session, execution, worker, node) and any(
            entry["id"] == node
            and (
                capability is None
                or capability in (entry.get("report") or {}).get("capabilities", [])
            )
            for entry in session.json("cluster", "nodes")
        )

    session.wait(ready, 60)
    return worker, node


def start_cluster(session, root, output, assets, workers, ingress=False):
    """Join two workers; with `ingress`, each serves cluster services on its own loopback address."""
    session.initialize_cluster(free_endpoint())
    nodes = []
    for index in range(2):
        state = root / f"worker{index}"
        grant = root / f"worker{index}-grant.json"
        session.command("cluster", "token", "--output", grant)
        nodes.append(join(session, state, grant, timeout=120))
        workers.append(
            start_worker(
                session,
                state,
                output / f"worker{index}.log",
                labels=["pool=functions"],
                ingress=f"127.0.0.{index + 2}:{unused_port()}" if ingress else False,
                arguments=[
                    "--guest-assets",
                    assets,
                    *([] if ingress else ["--control-only"]),
                ],
                expect_online=False,
            )
        )

    def all_online():
        listed = session.json("cluster", "nodes")
        return sum(
            node["id"] in nodes and node["availability"] == "online" for node in listed
        ) == len(nodes)

    session.wait(all_online, 60)
    return nodes


class Worker:
    """One enrolled worker's state directory, CPUs, node ID, and current process."""

    def __init__(self, root, cpus):
        self.root = root
        self.cpus = cpus
        self.node = None
        self.daemon = None

    @property
    def running(self):
        return self.daemon is not None and self.daemon.poll() is None


class Cluster:
    """A controller session and its enrolled workers, each on its own CPUs.

    `cpus` is how many CPUs each worker is pinned to, all of them the same ones
    when `shared`, or None for no pinning; a host with too few CPUs blocks the
    suite. The cluster observes every process the controller and the workers
    own, and `close()`, which the report runs at the end of the suite, stops them.
    A failed suite reports the nodes, the instances, and the moves.
    """

    def __init__(self, report, session, count, *, cpus=2, shared=False):
        available = sorted(os.sched_getaffinity(0))
        needed = 0 if cpus is None else cpus if shared else cpus * count
        if len(available) < needed:
            raise Blocked(
                f"the suite needs {needed} CPUs; this host has {len(available)}"
            )
        self.report = report
        self.session = session
        self.workers = []
        for index in range(count):
            first = 0 if shared else index * (cpus or 0)
            selected = None if cpus is None else available[first : first + cpus]
            self.workers.append(Worker(report.root / f"w{index}", selected))
        self.agents = []
        self.observers = [NodeObserver(node) for node in [session, *self.workers]]
        self.closed = False
        report.defer(self.close)
        report.diagnose(
            session,
            {
                "nodes": ("cluster", "nodes"),
                "instances": ("--all-projects", "ps"),
                "moves": ("--all-projects", "moves"),
            },
        )

    @property
    def nodes(self):
        return [worker.node for worker in self.workers]

    def up(self, each=None, *, drain_controller=False, **options):
        """Start the daemon unless it runs, make it a controller unless it is one,
        and join and start every worker. Returns the IDs of their nodes.

        `options` are those of `start_worker` for every worker, and `each` has a
        dict of them for each worker. With `drain_controller`, the controller's
        own worker, which has no ingress that the others reach, takes no work."""
        if not self.session.running:
            self.session.start()
        if "controller" not in self.session.json("whoami"):
            self.session.initialize_cluster()
        for index in range(len(self.workers)):
            self.join(index)
            self.start(index, **options, **(each[index] if each else {}))
        if drain_controller:
            own = self.session.json("whoami")["controller"]
            self.session.command("cluster", "drain", own, "--timeout", "1s", "-d")
        return self.nodes

    def serving_on(self, node, name):
        """The inspection of workload `name` once its instance runs on `node`, or
        None."""
        current = self.session.json("workload", "inspect", name)
        instance = current["instance"]
        ready = (
            instance
            and instance["worker"] == node
            and instance["observed"]["kind"] == "running"
        )
        return current if ready else None

    def observe(self, node):
        """Also observe the processes another node, such as a proxy, owns."""
        self.observers.append(NodeObserver(node))

    def join(self, index, timeout=90):
        grant = self.report.root / f"grant-{index}.json"
        self.session.command("cluster", "token", "--output", grant)
        worker = self.workers[index]
        worker.node = join(self.session, worker.root, grant, timeout=timeout)
        return worker.node

    def start(self, index, labels=(), **options):
        """Start worker `index` with `start_worker` options and return its process."""
        worker = self.workers[index]
        log = self.report.directory / f"agent-{index}-{len(self.agents)}.log"
        child = start_worker(
            self.session,
            worker.root,
            log,
            node=worker.node,
            labels=labels,
            cpus=worker.cpus,
            **{"timeout": AGENT_TIMEOUT, **options},
        )
        worker.daemon = child
        self.agents.append(child)
        return child

    def stop(self, index, timeout=STOP_TIMEOUT):
        child = self.workers[index].daemon
        if child is not None and not stop(child, timeout):
            raise AssertionError(
                f"worker {index} was killed {timeout} seconds after SIGTERM"
            )

    def kill(self, index):
        """End worker `index` and everything it ran at once, as when its host is lost."""
        child = self.workers[index].daemon
        if child.poll() is None:
            child.send_signal(signal.SIGKILL)
            child.wait(timeout=15)
        identities = self.observers[index + 1].identities
        for identity in list(identities.values()):
            kill(identity)
        self.session.wait(
            lambda: not any(process(identity) for identity in identities.values()),
            timeout=30,
            daemon=False,
        )

    def restart(self, index, labels=(), **options):
        self.stop(index)
        return self.start(index, labels, **options)

    def close(self):
        """Stop the workers and the controller, then every process they owned."""
        if self.closed:
            return
        self.closed = True
        # One that doesn't stop is a failure, but not a reason to leave the rest.
        stuck = [child.args for child in self.agents if not stop(child, STOP_TIMEOUT)]
        try:
            self.session.stop_daemon()
        except AssertionError as error:
            stuck.append(str(error))
        for node in [self.session, *self.workers]:
            stop_attempts(node.root)
            for path in (node.root / "publishers").glob("*/status.json"):
                kill(json.loads(path.read_bytes())["process"], signal.SIGTERM)
        identities = [i for observer in self.observers for i in observer.stop()]
        self.report["processes"] = identities
        self.session.wait(
            lambda: not any(process(identity) for identity in identities),
            30,
            0.2,
            description="the end of every owned process",
            ignored=(OSError, http.client.HTTPException),
            daemon=False,
        )
        assert not stuck, f"killed {STOP_TIMEOUT} seconds after SIGTERM: {stuck}"


class Controller(CliSession):
    """The session of one of several controllers, which knows the addresses it
    serves the others and the network API at."""

    def __init__(self, *arguments, **options):
        super().__init__(*arguments, **options)
        self.address = free_endpoint()
        self.api = free_endpoint()

    def status(self):
        return self.json("cluster", "controllers")

    def unsealed(self):
        return not self.json("keyring", "inspect")["sealed"]


class Controllers:
    """The controllers of one cluster, which a suite indexes and iterates in the
    order they join.

    Each keeps its state in `cN` below the scratch directory and logs to `cN` in
    the report's. With `seal`, the first has a seal file, from which the others
    unseal. `options` are those of `CliSession`. Between the constructor and
    `up()`, a suite may still change a controller's `daemon_args`. The report
    stops them at the end of the suite.
    """

    def __init__(
        self, report, capsid, assets, count=3, *, seal=False, daemon_args=(), **options
    ):
        self.report = report
        self.sessions = []
        for index in range(count):
            logs = report.directory / f"c{index}"
            logs.mkdir(mode=0o700)
            state = report.state(f"c{index}")
            arguments = tuple(daemon_args)
            if seal and index == 0:
                key = seal_key(capsid, report.root / "seal.key")
                arguments += ("--seal-file", key)
            self.sessions.append(
                Controller(
                    capsid, state, logs, assets, daemon_args=arguments, **options
                )
            )
        report.defer(self.close)

    def __iter__(self):
        return iter(self.sessions)

    def __getitem__(self, index):
        return self.sessions[index]

    def up(self):
        """Start the first controller and join the others to it, and return it."""
        first, *others = self.sessions
        first.start()
        first.initialize_cluster(first.address, first.api)
        for controller in others:
            join_controller(first, controller)
        first.wait(
            lambda: len(first.status()["voters"]) == len(self.sessions),
            120,
            description="every controller a voter",
        )
        return first

    def leader(self, excluding=None, timeout=120):
        """The controller that leads, once one other than `excluding` does."""

        def found():
            for controller in self.sessions:
                if controller is excluding or not controller.running:
                    continue
                try:
                    if controller.status()["role"] == "leader":
                        return controller
                except UNSETTLED:
                    continue
            return None

        return wait_until(found, timeout, description="a leader")

    def followers(self):
        leader = self.leader()
        return [controller for controller in self.sessions if controller is not leader]

    def credentials(self, name, path):
        """Create a cluster administrator's token `name`, and write credentials to
        `path` that list every controller's network API, followers first, so that
        a change starts at one that has to pass it on. Returns the path."""
        leader = self.leader()
        servers = []
        for controller in [*self.followers(), leader]:
            controller.wait(lambda api=controller.api: listening(api), 30)
            node = controller.json("whoami")["controller"]
            servers += ["--server", f"{node}={controller.api}"]
        leader.command(
            *("token", "create", name, "--role", "cluster-admin", "--on", "cluster"),
            *("--credentials", path, *servers),
        )
        return path

    def remove_everything(self):
        """`CliSession.remove_everything` at the leader, if a controller runs."""
        if any(controller.running for controller in self.sessions):
            self.leader().remove_everything()

    def close(self):
        """Stop the controllers one after the other, which loses the quorum, and
        what their own workers left running."""
        stuck = []
        for controller in self.sessions:
            try:
                controller.stop_daemon()
            except AssertionError as error:
                stuck.append(str(error))
            stop_attempts(controller.root)
        assert not stuck, stuck
