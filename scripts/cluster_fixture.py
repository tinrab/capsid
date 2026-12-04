"""One enrolled worker beside a CLI session's controller, for acceptance scripts."""

import json
import socket
import subprocess


def free_endpoint():
    """A loopback address with a currently free port."""
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{listener.getsockname()[1]}"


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
    joined = subprocess.run(
        [
            session.capsid,
            "--json",
            "node",
            "join",
            "--state-dir",
            execution,
            "--enrollment-file",
            enrollment,
        ],
        capture_output=True,
        check=True,
        timeout=15,
        env=session.environment,
    )
    node = json.loads(joined.stdout)["node"]
    arguments = [
        session.capsid,
        "worker",
        "--state-dir",
        execution,
        *(["--diagnostic-unjailed"] if diagnostic_unjailed else []),
        "--ingress-endpoint",
        free_endpoint(),
    ]
    if dns_upstream is not None:
        arguments += ["--dns-upstream", dns_upstream]
    arguments += [str(argument) for argument in worker_args]
    with (report_dir / "worker.log").open("wb") as output:
        worker = subprocess.Popen(
            arguments,
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=output,
            env=session.environment,
        )

    def ready():
        if worker.poll() is not None:
            raise RuntimeError("enrolled worker exited; inspect worker.log")
        nodes = session.json("cluster", "nodes")
        return any(
            entry["id"] == node
            and entry["availability"] == "online"
            and (
                capability is None
                or capability in (entry.get("report") or {}).get("capabilities", [])
            )
            for entry in nodes
        )

    session.wait(ready, 60)
    return worker
