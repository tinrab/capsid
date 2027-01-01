"""The controllers and enrolled workers of a cluster, for acceptance scripts."""

import http.client
import json
import os
import signal
import subprocess
from pathlib import Path

from acceptance_http import free_endpoint, listening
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


def offline(session, *argv, expected=0, timeout=120):
    """Run a command that acts on the host of `session` and takes no daemon socket.

    Returns what it answers, or its standard error with an `expected` failure."""
    result = subprocess.run(
        [session.capsid, "--json", *map(str, argv)],
        capture_output=True,
        text=True,
        timeout=timeout,
        env=session.environment,
    )
    accepted = expected if isinstance(expected, frozenset) else {expected}
    assert result.returncode in accepted, (argv, result.stdout, result.stderr)
    return json.loads(result.stdout) if expected == 0 else result.stderr


def join(session, state, enrollment, *arguments, timeout=15):
    """Join a node from `enrollment` into `state` and return its node ID."""
    joined = offline(
        session,
        *("node", "join", "--state-dir", state),
        *("--enrollment-file", enrollment, *arguments),
        timeout=timeout,
    )
    return joined["node"]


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
    if not session.kvm:
        argv += session.without_kvm()
    argv += [str(session.capsid), "worker", "--state-dir", str(root)]
    if cpus:
        argv += ["--cpu-overcommit", "1"]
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


def join_controller(session, controller, taints=(), *, replace=False, timeout=60):
    """Join the stopped `Controller` to the cluster of `session`, and start it. With
    `replace`, its host has a controller that the cluster lost."""
    grant = controller.root.parent / f"{controller.root.name}-grant.json"
    grant.unlink(missing_ok=True)
    session.command(
        *("cluster", "token", "--role", "controller", "--output", grant),
        *(f"--taint={taint}" for taint in taints),
    )

    def joined():
        try:
            offline(
                controller,
                *("node", "join-controller", "--state-dir", controller.root),
                *("--enrollment-file", grant, "--address", controller.address),
                *("--api-listen", controller.api, *(["--replace"] if replace else [])),
            )
        except AssertionError as error:
            # The change of membership that let the previous one in may still settle.
            if "undergoing a configuration change" in str(error):
                return False
            raise
        return True

    session.wait(joined, timeout, 1, description=f"{controller.root.name} to join")
    controller.start()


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

    def files_of(self, ids):
        """What the worker has named after one of `ids`, but for the records of
        removed disks."""
        return [
            path
            for path in self.root.rglob("*")
            if any(id in path.name for id in ids) and path.parent.name != "disk-leases"
        ]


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
        # Clusters of suites that run at the same time start on different CPUs.
        start = os.getpid() % len(available)
        available = available[start:] + available[:start]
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

        `options` are the `labels` and `taints` of every worker and those of
        `start_worker`, and `each` has a dict of them for each worker. With
        `drain_controller`, the controller's own worker, which has no ingress that
        the others reach, takes no work."""
        if not self.session.running:
            self.session.start()
        if not self.session.cluster_open:
            self.session.initialize_cluster()
        for index in range(len(self.workers)):
            own = {**options, **(each[index] if each else {})}
            marks = {key: own.pop(key) for key in ("labels", "taints") if key in own}
            self.join(index, **marks)
            self.start(index, **own)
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

    def join(self, index, labels=(), taints=(), timeout=90):
        grant = self.report.root / f"grant-{index}.json"
        self.session.command(
            *("cluster", "token", "--output", grant),
            *(f"--label={label}" for label in labels),
            *(f"--taint={taint}" for taint in taints),
        )
        worker = self.workers[index]
        worker.node = join(self.session, worker.root, grant, timeout=timeout)
        return worker.node

    def label(self, index, *changes):
        """Set the labels KEY=VALUE of worker `index`, and remove those of KEY-."""
        self.session.command("cluster", "label", self.workers[index].node, *changes)

    def start(self, index, **options):
        """Start worker `index` with `start_worker` options and return its process."""
        worker = self.workers[index]
        log = self.report.directory / f"agent-{index}-{len(self.agents)}.log"
        child = start_worker(
            self.session,
            worker.root,
            log,
            node=worker.node,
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

    def restart(self, index, **options):
        self.stop(index)
        return self.start(index, **options)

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

    def node(self):
        return self.json("whoami")["controller"]

    def unsealed(self):
        return not self.json("keyring", "inspect")["sealed"]


def sandbox(session, name, node, *options, volume=False):
    """Run a sandbox on `node`, with a file in a volume if asked for one."""
    mounts = ()
    if volume:
        session.command(
            "volume", "create", f"{name}-data", "--node", node, "--size", "32MiB"
        )
        mounts = ("--mount", f"volume={name}-data,target=/data")
    session.command(
        *("run", "-d", "--node", node, "--name", name, *mounts, *options),
        *("--memory-mib", "128", "--writable-mib", "32"),
        *("--entrypoint", "/bin/busybox", "base", "--", "sleep", "3600"),
    )
    session.wait(lambda: session.inspect(name)["observed"]["kind"] == "running", 120)
    if volume:
        command = f"echo {name} > /data/name && /bin/busybox sync"
        session.command("exec", name, "--", "/bin/busybox", "sh", "-c", command)
    return session.inspect(name)


class Controllers:
    """The controllers of one cluster, which a suite indexes and iterates in the
    order they join.

    Each keeps its state in `cN` below the scratch directory and logs to `cN` in
    the report's. With `seal`, the first has a seal file, from which the others
    unseal. The workers beside them get `taints`. `options` are those of
    `CliSession`. Between the constructor and `up()`, a suite may still change a
    controller's `daemon_args`. The report stops them at the end of the suite.
    """

    def __init__(
        self,
        report,
        capsid,
        assets,
        count=3,
        *,
        seal=False,
        taints=(),
        daemon_args=(),
        **options,
    ):
        self.report = report
        self.taints = taints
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
        if self.taints:
            first.command("cluster", "taint", first.node(), *self.taints)
        for controller in others:
            join_controller(first, controller, self.taints)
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
            servers += ["--server", f"{controller.node()}={controller.api}"]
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
