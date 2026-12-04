"""Enrolled workers beside a CLI session's controller, for acceptance scripts."""

import json
import subprocess
from pathlib import Path

from acceptance_http import unused_port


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
    unjailed=True,
    arguments=(),
    expect_online=True,
    timeout=90,
):
    """Start `capsid worker` on the joined state directory `root`.

    `ingress` is True for a free loopback endpoint, an endpoint string, or False
    for none. With `expect_online`, waits until the controller lists this process
    as an online agent.
    """
    argv = ["taskset", "-c", ",".join(map(str, cpus))] if cpus else []
    argv += [str(session.capsid), "worker", "--state-dir", str(root)]
    if unjailed:
        argv.append("--diagnostic-unjailed")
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
):
    """Initialize a controller and run one enrolled worker beside it.

    The worker keeps its state in `execution` and logs to `worker.log` in
    `report_dir`. Waits until it is online and, if given, reports `capability`.
    """
    execution.mkdir(mode=0o700)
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
    return worker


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
