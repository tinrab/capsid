"""Enrolled workers beside a CLI session's controller, for acceptance scripts."""

import http.client
import json
import os
import signal
import subprocess
from pathlib import Path

from acceptance_http import unused_port
from acceptance_process import kill, process
from acceptance_suite import Blocked
from node_observer import NodeObserver

AGENT_TIMEOUT = 120


def stop_attempts(root):
    """Stop the supervisors of the sandboxes that the node in `root` left running."""
    for path in (root / "attempts").glob("*/status.json"):
        saved = json.loads(path.read_bytes())
        if saved.get("runtime", {}).get("kind") == "running":
            kill(saved["runtime"]["process"], signal.SIGTERM)


def free_endpoint():
    """A loopback address with a currently free port."""
    return f"127.0.0.1:{unused_port()}"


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
    unjailed=True,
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
    if unjailed:
        argv.append("--diagnostic-unjailed")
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


def enroll(
    session,
    root,
    execution,
    report_dir,
    dns_upstream=None,
    capability=None,
    worker_args=(),
    diagnostic_unjailed=True,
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
        unjailed=diagnostic_unjailed,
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


class Cluster:
    """A controller session and its enrolled workers, each on its own CPUs.

    `cpus` is how many CPUs each worker is pinned to, all of them the same ones
    when `shared`, or None for no pinning; a host with too few CPUs blocks the
    suite. The cluster observes every process the controller and the workers
    own, and `close()`, which the report runs at the end of the suite, stops them.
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

    @property
    def nodes(self):
        return [worker.node for worker in self.workers]

    def observe(self, node):
        """Also observe the processes another node, such as a proxy, owns."""
        self.observers.append(NodeObserver(node))

    def join(self, index, timeout=30):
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

    def stop(self, index, timeout=30):
        child = self.workers[index].daemon
        if child is not None and child.poll() is None:
            child.terminate()
            child.wait(timeout=timeout)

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
        for child in self.agents:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=30)
        self.session.stop_daemon()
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
