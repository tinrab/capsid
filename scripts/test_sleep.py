#!/usr/bin/env python3
"""Put idle Firecracker sandboxes to sleep and wake them on use.

The suite runs a sandbox with `--sleep-after 1m` against a disposable daemon:
it sleeps after a minute with nothing attached, `ps` shows it sleeping, and
`exec` wakes it with its files and processes as it left them. `capsid sleep`
puts it to sleep at once; `start`, `capsid fs`, and a port forward wake it; a
detached exec session keeps it awake; and `stop` discards the checkpoint it
sleeps in, so the next start boots it afresh.
"""

import socket
import subprocess
import time
import urllib.request

from acceptance_arguments import suite_parser
from acceptance_process import terminal
from acceptance_suite import suite
from cli_session import CliSession

IMAGE = "docker.io/library/python:3.13-slim"

NAME = "napper"

GUEST_PORT = 8000

# A process that outlives the exec that starts it, so it is no exec session.
BACKGROUND = (
    "setsid sleep 1d </dev/null >/dev/null 2>&1 & echo $! > /root/pid; "
    "cd /root && setsid python3 -m http.server 8000 </dev/null >/dev/null 2>&1 &"
)

ALIVE = "kill -0 $(cat /root/pid) && cat /root/note"

# An idle minute, the worker's two-second reports, and the capture.
SLEEP_WAIT = 180

WAKE_WAIT = 150


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    parser.add_argument("--image", default=IMAGE)
    args = parser.parse_args()
    with suite(args, "csl", image=args.image) as report:
        root, output = report.root, report.directory
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
        )
        report.defer(session.stop_daemon)
        session.start()
        session.command("pull", args.image, timeout=900)

        def inspect():
            return session.inspect(NAME)

        def asleep():
            instance = inspect()
            return (
                instance.get("sleep") is not None
                and instance["desired"] == "stopped"
                and instance["observed"]["kind"] == "stopped"
            )

        def sleeping_in_ps():
            return any(
                instance["spec"]["name"] == NAME
                and instance.get("sleep") is not None
                and instance["desired"] == "stopped"
                for instance in session.json("ps")
            )

        def put_to_sleep():
            session.command("sleep", NAME, timeout=WAKE_WAIT)
            return session.wait(asleep, SLEEP_WAIT, 0.5, description="a sleep")

        def remembers():
            woke = session.execute(
                "exec", NAME, "--", "sh", "-c", ALIVE, timeout=WAKE_WAIT
            )
            return woke.stdout == "left in memory\n"

        session.refused(
            "run",
            "-d",
            "--name",
            "short",
            "--sleep-after",
            "10s",
            args.image,
            contains="1 minute to 30 days",
        )
        session.refused(
            "run",
            "-d",
            "--name",
            "docker",
            "--runtime",
            "docker",
            "--sleep-after",
            "1m",
            args.image,
            contains="only a Firecracker sandbox can sleep",
        )
        report.check(
            "a sleep after less than a minute, or outside Firecracker, is refused"
        )

        session.command(
            "run",
            "-d",
            "--name",
            NAME,
            "--sleep-after",
            "1m",
            "--expose",
            str(GUEST_PORT),
            "-w",
            "/root",
            args.image,
            "--",
            "sleep",
            "infinity",
            timeout=300,
        )
        session.command(
            "exec",
            NAME,
            "--",
            "sh",
            "-c",
            f"echo left in memory > /root/note; {BACKGROUND}",
        )
        first = inspect()["attempt"]
        started = time.monotonic()
        session.wait(asleep, SLEEP_WAIT, 1, description="an idle sleep")
        report["idle_sleep_seconds"] = round(time.monotonic() - started, 3)
        slept = inspect()["sleep"]
        report.check(
            "a sandbox idle for its sleep-after sleeps, and ps shows it sleeping",
            slept["reason"] == "idle" and sleeping_in_ps(),
        )

        started = time.monotonic()
        report.check(
            "exec wakes a sleeping sandbox with its files and processes",
            remembers(),
        )
        report["exec_wake_seconds"] = round(time.monotonic() - started, 3)
        woke = inspect()
        report.check(
            "a woken sandbox runs a new attempt of the same instance",
            woke["attempt"] != first and woke["desired"] == "running",
        )

        put_to_sleep()
        report.check(
            "capsid sleep puts a sandbox to sleep at once",
            inspect()["sleep"]["reason"] == "requested",
        )
        session.command("start", NAME, timeout=WAKE_WAIT)
        session.wait(
            lambda: inspect()["observed"]["kind"] == "running",
            WAKE_WAIT,
            0.5,
            description="a start waking the sandbox",
        )
        report.check("start wakes a sleeping sandbox", remembers())

        put_to_sleep()
        read = session.command("fs", "cat", NAME, "/root/note", timeout=WAKE_WAIT)
        report.check(
            "capsid fs wakes a sleeping sandbox",
            read == "left in memory\n" and not asleep(),
        )

        put_to_sleep()
        local = free_port()
        forward = subprocess.Popen(
            [
                str(session.capsid),
                "--socket",
                str(session.socket_path),
                "forward",
                NAME,
                f"{local}:{GUEST_PORT}",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            env=session.environment,
        )
        try:

            def served():
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{local}/note", timeout=5
                ) as response:
                    return response.read().decode()

            answer = session.wait(
                served, WAKE_WAIT, 0.5, ignored=(OSError,), description="a forward"
            )
        finally:
            forward.terminate()
            forward.wait(timeout=30)
        report.check(
            "a port forward wakes a sleeping sandbox and reaches its server",
            answer == "left in memory\n",
        )

        held = session.command(
            "exec", "-d", NAME, "--", "sleep", "100", timeout=WAKE_WAIT
        ).strip()
        report["held_request"] = held
        time.sleep(80)
        awake = inspect()
        report.check(
            "a detached exec session keeps a sandbox awake past its sleep-after",
            awake.get("sleep") is None and awake["observed"]["kind"] == "running",
        )

        put_to_sleep()
        checkpoint = inspect()["sleep"]["checkpoint"]
        session.command("stop", NAME, timeout=WAKE_WAIT)
        stopped = inspect()
        report.check(
            "stop discards the checkpoint a sandbox sleeps in",
            stopped.get("sleep") is None
            and all(
                record["id"] != checkpoint or record["state"]["kind"] != "ready"
                for record in session.json("checkpoint", "ls")
            ),
        )
        session.command("start", NAME, timeout=WAKE_WAIT)
        session.wait(
            lambda: inspect()["observed"]["kind"] == "running",
            WAKE_WAIT,
            0.5,
            description="a fresh boot",
        )
        fresh = session.execute("exec", NAME, "--", "sh", "-c", ALIVE, expected=None)
        report.check(
            "after a stop, start boots the sandbox afresh",
            fresh.returncode != 0
            and session.command("exec", NAME, "--", "cat", "/root/note")
            == "left in memory\n",
        )

        put_to_sleep()
        session.command("rm", NAME, timeout=WAKE_WAIT)
        session.wait(lambda: session.json("ps") == [], 120)
        session.wait(lambda: terminal(root), 60)
        report.check(
            "a sleeping sandbox can be removed, and nothing outlives the suite"
        )
        report.succeed()


if __name__ == "__main__":
    main()
