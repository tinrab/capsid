"""Fill a worker's data streams with commands nobody reads, and check that control still
gets through."""

import subprocess
import time
import uuid

from proxy_fixture import end

# The most that a member's polls and heartbeats hold at a time.
CONTROL_STREAMS = 3


def run(lab):
    session, instance = lab.session, lab.service
    states = {"controller": session.root, "worker": lab.execution}

    def active():
        return {
            name: lab.peer_path.inspect(state / "peer")["active_streams"]
            for name, state in states.items()
        }

    limits = lab.peer_path.inspect(lab.execution / "peer")["status"]["limits"]
    permits = limits["management_streams"] - limits["management_reserved"]
    evidence = {"limits": limits, "before": active()}
    stalled = []

    def ended():
        """The error of each command that ended."""
        return [path.read_text() for child, path in stalled if child.poll() is not None]

    try:
        # Output without end into pipes that nobody reads stalls every hop.
        for index in range(permits + 2):
            errors = lab.directory / f"stalled-{index}.log"
            with errors.open("wb") as log:
                child = subprocess.Popen(
                    [
                        *(session.capsid, "--socket", session.socket_path),
                        *("exec", "-i", instance["id"], "--"),
                        *("/bin/busybox", "cat", "/dev/zero"),
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=log,
                    env=session.environment,
                )
            stalled.append((child, errors))
            time.sleep(0.2)
        session.wait(lambda: active()["worker"] >= permits, timeout=30)
        evidence["full"] = active()
        # The two commands over the limit wait for a stream until they give up.
        session.wait(lambda: len(ended()) >= 2, timeout=15)
        evidence["refused"] = refused = ended()
        assert len(refused) == 2, refused
        lab.report.check(
            "a command that finds no stream says that it didn't start, or that it can't know",
            all(
                ("capacity is unavailable" in error and "not started" in error)
                or "uncertain" in error
                for error in refused
            ),
        )
        # Several of the worker's reports.
        time.sleep(8)
        assert active()["worker"] >= permits
        lab.report.check(
            "a worker with every data stream in use stays online",
            lab.listed()["availability"] == "online",
        )
        started = time.monotonic()
        session.command("stop", instance["id"], timeout=60)
        evidence["stop_seconds"] = time.monotonic() - started
        session.wait(
            lambda: session.inspect(instance["id"])["observed"]["kind"] == "stopped",
            timeout=30,
        )
        lab.report.check(
            "a sandbox stops within 30 seconds while every data stream is in use",
            evidence["stop_seconds"] < 30,
        )

        def drained():
            return max(active().values()) <= CONTROL_STREAMS

        session.wait(drained, timeout=30)
        lab.report.check("stopping the sandbox frees its streams, though nobody reads")
    finally:
        for child, _ in stalled:
            child.kill()
            child.stdout.close()
            end(child)
        lab.save("pressure", evidence)
    lab.start_service()
    # A relayed circuit may be replaced meanwhile, and then the command is retried under
    # its own ID.
    probe = (
        *("exec", lab.service["id"], "--request-id", str(uuid.uuid4())),
        *("--attempt", lab.service["attempt"]),
        *("--", "/bin/busybox", "echo", "after-pressure"),
    )
    answer = session.execute(*probe, expected=None)
    if answer.returncode != 0:
        assert "uncertain" in answer.stderr, answer.stderr
        answer = session.execute(*probe)
    lab.report.check(
        "the restarted sandbox takes commands again", "after-pressure" in answer.stdout
    )
