#!/usr/bin/env python3
"""Run the guest protocol examples in real VMs, locally or on an enrolled worker.

The image comes from `just build-ledger-image`. The swarm coordinator starts its
workers as children, which measure each item, so the scenario needs no egress.
"""

import argparse
import json
import shutil
import socket
import subprocess
import sys
import traceback
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
EXAMPLES = REPO / "examples/ledgers"
ITEMS = ["https://example.com", "https://example.org", "https://example.net"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--image", type=Path, required=True)
    parser.add_argument("--enrolled", action="store_true")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, args.report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-ledgers-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    execution = root / "worker" if args.enrolled else root
    worker = None
    checks, identities = [], {}
    clean = False
    report = {
        "result": "failed",
        "checks": checks,
        "execution": "enrolled_tcp" if args.enrolled else "local",
        "cell_sha256": digest(session.cell),
        "image_sha256": digest(args.image),
        "driver_sha256": digest(Path(__file__)),
        "guest_assets": json.loads(args.assets.read_bytes()),
    }

    def checked(name):
        checks.append(name)
        print(f"PASS: {name}", flush=True)

    def remember():
        for path in (execution / "attempts").glob("*/status.json"):
            try:
                value = json.loads(path.read_bytes())
            except FileNotFoundError:
                continue
            records = [value["supervisor"]]
            if value.get("vmm", {}).get("kind") == "running":
                records.append(value["vmm"]["process"])
            for record in records:
                identities[(record["pid"], record["start_ticks"])] = record

    def definition(source, name, *, events=False):
        text = (EXAMPLES / source).read_text()
        if events:
            text = text.replace("\nkind = ", "\nevents = true\nkind = ", 1)
        if args.enrolled:
            text += '\n[placement]\nmode = "cluster"\n'
        path = root / name
        path.write_text(text)
        return path

    def entries(ledger):
        output = session.command("ledger", "read", ledger)
        return [json.loads(line) for line in output.splitlines() if line.strip()]

    def logs(name):
        instance = json.loads(session.command("workload", "inspect", name))
        return session.command("logs", instance["instance"]["id"])

    def wait(name):
        return json.loads(
            session.command("workload", "wait", name, "--json", timeout=300)
        )

    try:
        session.start()
        if args.enrolled:
            worker = enroll(session, root, execution, args.report_dir)
        session.command("image", "import", "--name", "ledger-examples", args.image)
        for name in ("tasks", "claims", "results", "session"):
            session.command("ledger", "create", name)

        session.command(
            "deploy", definition("session.toml", "session.toml"), timeout=300
        )
        remember()
        first = entries("session")
        assert [entry["data"]["step"] for entry in first] == [1, 2, 3, 4, 5], first
        session.command("workload", "retry", "session", "-d")
        run = wait("session")
        assert run["state"]["result"]["outcome"] == {"kind": "code", "value": 0}, (
            run,
            logs("session"),
        )
        remember()
        resumed = entries("session")
        assert [entry["data"]["step"] for entry in resumed] == list(range(1, 11)), (
            resumed
        )
        writers = {entry["writer"]["attempt"] for entry in resumed}
        assert len(writers) == 2, writers
        assert {entry["writer"]["attempt"] for entry in resumed[:5]} != {
            entry["writer"]["attempt"] for entry in resumed[5:]
        }
        checked("session_resumes_from_its_ledger_in_a_new_attempt")

        # A sandbox makes many calls over its lifetime; each connection must end.
        chatty = root / "chatty.toml"
        chatty.write_text(
            'name = "chatty"\nkind = "job"\nimage = "ledger-examples"\negress = "none"\n'
            'command = ["python", "-c", "import sys; sys.path.insert(0, \'/app\'); '
            "import cell\\nfor _ in range(150): cell.identity()\\nprint('done')\"]\n"
            + ('\n[placement]\nmode = "cluster"\n' if args.enrolled else "")
        )
        session.command("deploy", chatty, timeout=300)
        assert wait("chatty")["state"]["result"]["outcome"] == {
            "kind": "code",
            "value": 0,
        }
        assert "done" in logs("chatty")
        checked("a_sandbox_makes_many_local_socket_calls")

        # A parent follows a running child's output and runs a command in it,
        # on the child's worker when enrolled.
        supervisor = root / "supervisor.toml"
        supervisor.write_text(
            'name = "supervisor"\nkind = "job"\nimage = "ledger-examples"\negress = "none"\n'
            'command = ["python", "/app/supervise.py", "ledger-examples"]\n'
            'children = { max = 1, cpu = 1, memory = "256MiB", images = ["ledger-examples"] }\n'
            + ('\n[placement]\nmode = "cluster"\n' if args.enrolled else "")
        )
        session.command("deploy", supervisor, timeout=300)
        run = wait("supervisor")
        output = logs("supervisor")
        assert run["state"]["result"]["outcome"] == {"kind": "code", "value": 0}, (
            run,
            output,
        )
        summary = json.loads(
            next(line for line in output.splitlines() if line.startswith("{"))
        )
        assert summary["followed"] >= 4, summary
        result = summary["exec"]
        assert result["state"] == "exited", summary
        assert result["outcome"] == {"kind": "code", "value": 3}, summary
        assert result["stdout"].startswith("hello from ticker-"), summary
        assert result["stderr"] == "oops\n", summary
        for repeated in (summary["retried"], summary["status"]):
            assert repeated["outcome"] == result["outcome"], summary
            assert repeated["stdout"] == result["stdout"], summary
        checked("a_parent_follows_and_runs_commands_in_a_running_child")

        coordinator = definition(
            "swarm-coordinator.toml", "swarm-coordinator.toml", events=True
        )
        text = coordinator.read_text()
        text = text.replace(
            '"https://example.com", "https://example.org",',
            ", ".join(json.dumps(item) for item in ITEMS) + ",",
        )
        # Offline workers measure each item instead of fetching it.
        text = text.replace(
            'egress = "public"',
            'egress = "none"\nenvironment = { SWARM_OFFLINE = "1" }',
        )
        coordinator.write_text(text)
        run = json.loads(session.command("deploy", coordinator, "--json", timeout=300))
        remember()
        tasks = {entry["index"]: entry["data"]["item"] for entry in entries("tasks")}
        assert sorted(tasks.values()) == sorted(ITEMS), (tasks, run)
        winners = {}
        for claim in entries("claims"):
            winners.setdefault(claim["data"]["task"], claim["data"]["worker"])
        results = entries("results")
        assert sorted(result["data"]["task"] for result in results) == sorted(tasks)
        for result in results:
            task = result["data"]["task"]
            assert result["data"]["worker"] == winners[task], (result, winners)
            assert result["data"]["result"] == len(tasks[task])
        claimants = {claim["data"]["worker"] for claim in entries("claims")}
        # Workers that boot after the tasks are done never claim one.
        assert claimants and all(name.startswith("workers-") for name in claimants), (
            claimants
        )
        checked("coordinator_spawns_its_workers_and_completes_each_task_once")

        def workers_gone():
            return all(
                not entry["name"].startswith("workers-")
                or entry["state"]["kind"] == "removed"
                for entry in json.loads(session.command("workload", "ls", "--json"))
            )

        session.wait(workers_gone, 120)
        checked("children_end_with_their_coordinator")

        events = entries("swarm-coordinator-events")
        assert any(event["data"]["kind"] == "replica" for event in events), events
        assert all(event["writer"]["kind"] == "controller" for event in events)
        checked("workload_events_record_the_coordinator_binding")

        session.command("deploy", coordinator, timeout=60)
        assert len(entries("tasks")) == len(ITEMS)
        assert len(entries("results")) == len(results)
        checked("rerun_coordinator_replays_its_task_appends")

        for workload in json.loads(session.command("workload", "ls", "--json")):
            session.command("workload", "rm", workload["id"])
        session.wait(lambda: json.loads(session.command("ps", "--json")) == [], 60)
        session.wait(
            lambda: all(not process(record) for record in identities.values()), 30
        )
        checked("all_owned_instances_and_observed_processes_are_removed")
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                remember()
                for workload in json.loads(session.command("workload", "ls", "--json")):
                    session.command("workload", "rm", workload["id"])
        except Exception:
            clean = False
            report["cleanup_error"] = traceback.format_exc()
        finally:
            if worker is not None:
                worker.terminate()
                worker.wait(timeout=30)
            session.stop_daemon()
        if any(process(record) for record in identities.values()):
            clean = False
        report["observed_processes"] = list(identities.values())
        report["state_root"] = None if clean else str(root)
        report["result"] = (
            ("diagnostic_pass" if args.diagnostic_unjailed else "pass")
            if clean
            else "failed"
        )
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(f"RETAINED: {root}", file=sys.stderr)
    return 0 if clean else 1


def enroll(session, root, execution, report_dir):
    """Initialize a controller and run one enrolled worker beside it."""
    execution.mkdir(mode=0o700)
    endpoint, ingress = free_endpoint(), free_endpoint()
    session.command("cluster", "init", "--endpoint", endpoint)
    enrollment = root / "enrollment.json"
    session.command("cluster", "token", "--output", enrollment)
    joined = subprocess.run(
        [
            session.cell,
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
    with (report_dir / "worker.log").open("wb") as output:
        worker = subprocess.Popen(
            [
                session.cell,
                "worker",
                "--state-dir",
                execution,
                "--diagnostic-unjailed",
                "--ingress-endpoint",
                ingress,
            ],
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=output,
            env=session.environment,
        )

    def online():
        if worker.poll() is not None:
            raise RuntimeError("enrolled worker exited; inspect worker.log")
        nodes = json.loads(session.command("cluster", "nodes", "--json"))
        return any(
            entry["id"] == node and entry["availability"] == "online" for entry in nodes
        )

    session.wait(online, 60)
    return worker


def free_endpoint():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{listener.getsockname()[1]}"


if __name__ == "__main__":
    sys.exit(main())
