#!/usr/bin/env python3
"""Send the logs of real Firecracker guests to an OTLP address, and read them by owner.

A small HTTP server takes the place of the customer's log system. The suite
sends it the output of calls that share a sandbox, while it is down and after it
came back, and the last line of an instance that is removed as soon as it ends.
A project whose profile names no destination sends nothing until it gets one.
"""

import http.server
import json
import os
import subprocess
import sys
import threading
import time

from acceptance_arguments import suite_parser
from acceptance_suite import REPO, suite
from cli_session import FAILURE, CliSession

sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

APP = """
import os
import time

import capsid

app = capsid.App("logs", cli=capsid.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")))
IMAGE = os.environ.get("TEST_IMAGE", "")


@app.function(
    image=IMAGE,
    memory_mib=256,
    writable_mib=256,
    reuse=True,
    calls_per_sandbox=4,
    max_sandboxes=1,
)
async def together(number):
    import asyncio

    for step in range(3):
        print("call", number, end=" ")
        await asyncio.sleep(0.5)
        print("step", step)
    return number


if __name__ == "__main__":
    app.deploy()
"""


class Sink(http.server.ThreadingHTTPServer):
    """Keeps the log records that it gets, unless it is down."""

    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.down = True
        self.refused = 0
        self.records = []
        self.lock = threading.Lock()

    def bodies(self, path="/v1/logs", **attributes):
        with self.lock:
            return [
                record["body"]
                for record in self.records
                if record["path"] == path
                and all(
                    record.get(name.replace("_", ".")) == value
                    for name, value in attributes.items()
                )
            ]


def texts(attributes):
    return {item["key"]: item["value"]["stringValue"] for item in attributes}


class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        sink = self.server
        with sink.lock:
            sink.refused += sink.down
            for resource in [] if sink.down else body["resourceLogs"]:
                about = texts(resource["resource"]["attributes"])
                for record in resource["scopeLogs"][0]["logRecords"]:
                    sink.records.append(
                        {
                            **about,
                            **texts(record.get("attributes", [])),
                            "path": self.path,
                            "key": self.headers.get("x-api-key"),
                            "body": record["body"]["stringValue"],
                        }
                    )
        self.send_response(503 if sink.down else 200)
        self.send_header("content-length", "0")
        self.end_headers()

    def log_message(self, *_):
        pass


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    args = parser.parse_args()
    with suite(args, "clg", image=args.image) as report:
        root, output = report.root, report.directory
        key = root / "seal.key"
        state = root / "s"
        state.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            state,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
            daemon_args=("--seal-file", key),
        )
        report.defer(session.stop_daemon)

        # Sandboxes have supervisors that outlive the daemon.
        @report.defer
        def remove_instances():
            if session.daemon is None or session.daemon.poll() is not None:
                return
            for function in session.json("function", "ls", expected=None) or []:
                session.execute(
                    "function",
                    "rm",
                    function["name"],
                    expected=None,
                    timeout=300,
                )
            for instance in session.json("--all-projects", "ps", expected=None) or []:
                session.execute(
                    "--all-projects", "stop", instance["id"], expected=None, timeout=120
                )
                session.execute("--all-projects", "rm", instance["id"], expected=None)

        subprocess.run(
            [session.capsid, "keyring", "keygen", "--output", key],
            capture_output=True,
            check=True,
            timeout=10,
        )
        sink = Sink()
        report.defer(sink.shutdown)
        threading.Thread(target=sink.serve_forever, daemon=True).start()
        address = f"127.0.0.1:{sink.server_port}"

        session.start()
        session.command("pull", args.image, timeout=900)
        session.json("secret", "put", "otel", input="word")
        url = f"http://{address}/v1/logs"
        session.command("log-sink", "set", url, "--header", "x-api-key=otel")
        session.execute("secret", "rm", "otel", expected=FAILURE)
        report.check("a_log_sink_keeps_the_secret_that_it_uses")

        project = root / "project"
        project.mkdir()
        (project / "app.py").write_text(APP)
        deployed = subprocess.run(
            [sys.executable, "app.py"],
            cwd=project,
            env={
                **os.environ,
                "CAPSID": str(session.capsid),
                "PYTHONPATH": str(REPO / "sdk/python"),
                "TEST_CAPSID_SOCKET": str(session.socket_path),
                "TEST_IMAGE": args.image,
            },
            capture_output=True,
            text=True,
            timeout=600,
            check=False,
        )
        assert deployed.returncode == 0, deployed.stderr[-4000:]

        calls = [
            session.command(
                "function", "call", "logs-together", "--detach", number
            ).strip()
            for number in range(3)
        ]
        for number, call in enumerate(calls):
            result = session.command("function", "result", call, timeout=180)
            assert result.strip() == str(number), result

        def lines(number):
            return [f"call {number} step {step}" for step in range(3)]

        for number, call in enumerate(calls):
            printed = session.command("function", "logs", call).splitlines()
            assert printed == lines(number), printed
        report.check("calls_that_share_a_sandbox_have_their_own_lines")

        printed = session.command("logs", "function/logs-together").splitlines()
        assert len(printed) == 9 and all(" | [" in line for line in printed), printed
        report.check("the_logs_of_a_function_come_from_all_its_sandboxes")

        session.wait(lambda: sink.refused > 0, 60)
        assert not sink.records
        sink.down = False
        session.wait(lambda: len(sink.bodies()) >= 9, 90)
        for number, call in enumerate(calls):
            assert sink.bodies(capsid_call=call) == lines(number), sink.records
        assert {record["key"] for record in sink.records} == {"word"}
        assert {record["capsid.owner"] for record in sink.records} == {
            "function/logs-together"
        }
        report.check("a_sink_that_was_away_gets_every_line_once_with_its_call")

        session.command(
            "run", "--name", "brief", args.image, "--", "echo", "last words",
            timeout=180,
        )  # fmt: skip
        session.wait(lambda: sink.bodies(capsid_instance="brief"), 60)
        assert sink.bodies(capsid_instance="brief") == ["last words"], sink.records
        report.check("the_last_line_of_a_removed_instance_arrives")

        session.command("profile", "set", "customer", "--instances", "10")
        acme = ("--project", "acme")
        session.command("project", "create", "acme", "--profile", "customer")
        session.command(*acme, "pull", args.image, timeout=900)
        session.command(*acme, "log-sink", "set", f"http://{address}/acme")
        created = session.json(
            *acme, "run", "-d", "--name", "box", args.image, "--",
            "sh", "-c", "while true; do echo alive; sleep 1; done", timeout=180,
        )  # fmt: skip
        assert created, created
        time.sleep(20)
        assert not sink.bodies("/acme")
        session.command("profile", "set", "customer", "--destination", address)
        session.wait(lambda: sink.bodies("/acme", capsid_project="acme"), 120)
        report.check("a_project_sends_logs_only_where_its_profile_allows")

        kinds = {
            (event["kind"], event["change"])
            for event in session.json("events", "--kind", "function")
        }
        assert ("function", "created") in kinds, kinds
        report.check("functions_have_events")
        report.succeed()


if __name__ == "__main__":
    main()
