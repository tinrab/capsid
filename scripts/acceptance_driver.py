"""Small shared process and observation operations for acceptance scenarios."""

import json
import subprocess
from pathlib import Path


def command(binary, *argv, expected=0, timeout=40, env=None):
    result = subprocess.run(
        [str(binary), *map(str, argv)],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
        env=env,
    )
    if result.returncode != expected:
        raise AssertionError((result.stdout, result.stderr))
    return result


def start_worker(binary, worker, report_dir, agents, node_id, controller, wait):
    with (report_dir / f"worker-{len(agents)}.log").open("wb") as log:
        child = subprocess.Popen(
            [
                str(binary),
                "worker",
                "--state-dir",
                str(worker.root),
                "--diagnostic-unjailed",
            ],
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=log,
            env=controller.environment,
        )
    agents.append(child)
    worker.daemon = child

    def online():
        if child.poll() is not None:
            raise AssertionError("worker exited")
        path = worker.root / "agent-status.json"
        if not path.exists():
            return False
        saved = json.loads(path.read_bytes())
        return saved["process"]["pid"] == child.pid and any(
            node["id"] == node_id
            and node["availability"] == "online"
            and node["agent"] == saved["agent"]
            for node in json.loads(controller.command("cluster", "nodes", "--json"))
        )

    wait(online)
    return child


def remember_execution(root, identities, categories=("attempts", "publishers")):
    for category in categories:
        for path in (Path(root) / category).glob("*/status.json"):
            try:
                value = json.loads(path.read_bytes())
            except FileNotFoundError:
                continue
            records = (
                [value["process"]] if "process" in value else [value["supervisor"]]
            )
            if value.get("runtime", {}).get("kind") == "running":
                records.append(value["runtime"]["process"])
            for record in records:
                identities[(record["pid"], record["start_ticks"])] = record
