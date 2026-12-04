"""Stall application data streams and require stop and stream release over control."""

import json
import signal
import subprocess
import time
import uuid

from test_egress_proxy import end


def run(session, root, report, instance, execution_state, replace):
    def command(*args):
        return session.json(*args)

    def active(directory):
        result = subprocess.run(
            [
                session.capsid,
                "--json",
                "peer",
                "inspect",
                "--state-dir",
                directory / "peer",
            ],
            capture_output=True,
            check=True,
            timeout=10,
            env=session.environment,
        )
        return json.loads(result.stdout)["active_streams"]

    peers = {"controller": session.root, "worker": execution_state}

    baseline = {name: active(directory) for name, directory in peers.items()}

    def relay():
        directory = root / "relay" / "peer"
        if not directory.exists():
            return None
        result = subprocess.run(
            [session.capsid, "--json", "peer", "inspect", "--state-dir", directory],
            capture_output=True,
            timeout=10,
            env=session.environment,
        )
        if result.returncode != 0:
            return None
        status = json.loads(result.stdout)["status"]["relay_server"]
        return {key: value for key, value in status.items() if "circuit" in key}

    limits = json.loads(
        subprocess.run(
            [
                session.capsid,
                "--json",
                "peer",
                "inspect",
                "--state-dir",
                execution_state / "peer",
            ],
            capture_output=True,
            check=True,
            timeout=10,
            env=session.environment,
        ).stdout
    )["status"]["limits"]
    data_permits = limits["management_streams"] - limits["management_reserved"]
    stalled = []
    evidence = {
        "instance": instance["id"],
        "attempt": instance["attempt"],
        "baseline_active_streams": baseline,
        "limits": limits,
        "relay_before": relay(),
    }
    destination = report / "management-pressure.json"
    try:
        # Unbounded output with unread client pipes stalls every forwarding hop.
        for _ in range(data_permits + 2):
            stalled.append(
                subprocess.Popen(
                    [
                        session.capsid,
                        "--socket",
                        session.socket_path,
                        "exec",
                        "-i",
                        instance["id"],
                        "--",
                        "/bin/busybox",
                        "cat",
                        "/dev/zero",
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    env=session.environment,
                )
            )
            time.sleep(0.2)
        samples = []

        def saturated_streams():
            value = {name: active(path) for name, path in peers.items()}
            samples.append(value)
            return value if value["worker"] >= data_permits else None

        try:
            saturated = session.wait(saturated_streams, timeout=30)["worker"]
        except TimeoutError:
            evidence["samples"] = samples[-5:]
            evidence["clients"] = [
                {
                    "code": process.poll(),
                    "stderr": process.stderr.read().decode(errors="replace")[-400:]
                    if process.poll() is not None
                    else None,
                }
                for process in stalled
            ]
            raise
        # Excess tickets wait for at most the pending lifetime, then fail.
        session.wait(
            lambda: sum(process.poll() is not None for process in stalled) >= 2,
            timeout=15,
        )
        rejected = []
        for process in stalled:
            if process.poll() is not None:
                rejected.append(
                    {
                        "code": process.returncode,
                        "stderr": process.stderr.read().decode(errors="replace")[-400:],
                    }
                )
        evidence.update(
            {
                "saturated_worker_streams": saturated,
                "saturated_controller_streams": active(session.root),
                "rejected_excess_opens": rejected,
            }
        )
        for name, directory in peers.items():
            status = json.loads(
                subprocess.run(
                    [
                        session.capsid,
                        "--json",
                        "peer",
                        "inspect",
                        "--state-dir",
                        directory / "peer",
                    ],
                    capture_output=True,
                    check=True,
                    timeout=10,
                    env=session.environment,
                ).stdout
            )["status"]
            evidence[f"{name}_peer_failures"] = {
                "failures": status["failures"],
                "last_error": status["last_error"],
                "connections": status["connections"],
            }
        evidence["relay_after_excess"] = relay()
        assert len(rejected) == 2, evidence
        # Excess tickets expire unclaimed: a typed capacity failure, never uncertainty.
        # A claimed ticket whose stream later breaks is explicitly uncertain instead.
        outcomes = [
            "not_started"
            if "capacity is unavailable" in value["stderr"]
            and "not started" in value["stderr"]
            else "uncertain"
            if "uncertain" in value["stderr"]
            else "unexpected"
            for value in rejected
        ]
        evidence["excess_outcomes"] = outcomes
        assert "unexpected" not in outcomes, evidence
        # Heartbeats keep the worker online beyond several reporting intervals.
        time.sleep(8)
        nodes = command("cluster", "nodes", "--json")
        evidence["nodes_while_saturated"] = nodes
        assert any(
            node["id"] == instance["worker"] and node["availability"] == "online"
            for node in nodes
        ), evidence
        assert active(execution_state) >= data_permits, evidence
        started = time.monotonic()
        session.command("stop", instance["id"], timeout=60)
        evidence["stop_seconds"] = round(time.monotonic() - started, 3)
        stopped = session.wait(
            lambda: (
                value
                if (value := session.inspect(instance["id"]))["observed"]["kind"]
                == "stopped"
                else None
            ),
            timeout=30,
        )
        evidence["stopped"] = stopped
        assert evidence["stop_seconds"] < 30, evidence

        # Stopping the attempt releases peer streams even while every client stays
        # blocked writing to its own unread output pipe.
        # Short polls and heartbeats hold at most one stream briefly.
        def drained():
            values = [
                {name: active(path) for name, path in peers.items()} for _ in range(3)
            ]
            return values if all(max(v.values()) <= 1 for v in values) else None

        released = session.wait(drained, timeout=30)
        evidence["released_active_streams"] = released
        evidence["clients_still_blocked_after_release"] = sum(
            process.poll() is None for process in stalled
        )
    finally:
        for process in stalled:
            if process.poll() is None:
                process.send_signal(signal.SIGKILL)
            end(process)
        destination.write_text(json.dumps(evidence, indent=2) + "\n")
    replacement = replace()
    assert replacement["attempt"] != instance["attempt"]
    # Relayed circuits may be replaced; an uncertain exec is retried only explicitly
    # with its original request and attempt identities.
    request = str(uuid.uuid4())
    probe = (
        "exec",
        replacement["id"],
        "--request-id",
        request,
        "--attempt",
        replacement["attempt"],
        "--",
        "/bin/busybox",
        "echo",
        "pressure-ok",
    )
    first = session.execute(*probe, expected=None)
    if first.returncode != 0:
        assert "uncertain" in first.stderr, first.stderr
        evidence["uncertain_exec_retried"] = first.stderr.splitlines()[-1]
        first = session.execute(*probe)
    assert "pressure-ok" in first.stdout
    evidence["replacement"] = replacement
    destination.write_text(json.dumps(evidence, indent=2) + "\n")
    return replacement
