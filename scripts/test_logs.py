#!/usr/bin/env python3
"""Send the logs of real Firecracker guests to an OTLP address, and read them by owner.

A small HTTP server takes the place of the customer's log system. The suite
sends it the output of calls that share a sandbox, while it is down and after it
came back, and the last line of an instance that is removed as soon as it ends.
A project whose profile names no destination sends nothing until it gets one.
"""

import http.server
import json
import threading

from acceptance_arguments import suite_parser
from acceptance_process import holds
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, seal_key
from node_observer import NodeObserver
from sdk_project import SdkProject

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
    args = suite_parser(__doc__, "capsid", "assets", "image").parse_args()
    with suite(args, image=args.image) as report:
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            daemon_args=(
                "--seal-file",
                seal_key(args.capsid, report.root / "seal.key"),
            ),
        )
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        sink = Sink()
        report.defer(sink.shutdown)
        threading.Thread(target=sink.serve_forever, daemon=True).start()
        address = f"127.0.0.1:{sink.server_port}"

        session.start()
        session.command("pull", args.image, timeout=900)
        session.json("secret", "put", "otel", input="word")
        url = f"http://{address}/v1/logs"
        session.command("log-sink", "put", url, "--header", "x-api-key=otel")
        session.execute("secret", "rm", "otel", expected=FAILURE)
        report.check("a log sink keeps the secret that it uses")

        SdkProject(report, session, args.image, {"app.py": APP}).run("app.py")
        calls = [
            session.command(
                "function", "call", "logs-together", "--detach", number
            ).strip()
            for number in range(3)
        ]
        for number, call in enumerate(calls):
            result = session.command("function", "result", call)
            assert result.strip() == str(number), result

        def lines(number):
            return [f"call {number} step {step}" for step in range(3)]

        for number, call in enumerate(calls):
            printed = session.command("function", "logs", call).splitlines()
            assert printed == lines(number), printed
        report.check("calls that share a sandbox have their own lines")

        printed = session.command("logs", "function/logs-together").splitlines()
        assert len(printed) == 9 and all(" | [" in line for line in printed), printed
        report.check("the logs of a function come from all its sandboxes")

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
        report.check("a sink that was away gets every line once with its call")

        session.command(
            "run", "--name", "brief", args.image, "--", "echo", "last words",
        )  # fmt: skip
        session.wait(lambda: sink.bodies(capsid_instance="brief"), 60)
        assert sink.bodies(capsid_instance="brief") == ["last words"], sink.records
        report.check("the last line of a removed instance arrives")

        session.command("profile", "put", "customer", "--instances", "10")
        acme = ("--project", "acme")
        session.command("project", "create", "acme", "--profile", "customer")
        session.command(*acme, "pull", args.image, timeout=900)
        session.command(*acme, "log-sink", "put", f"http://{address}/acme")
        session.command(
            *acme, "run", "-d", "--name", "box", args.image, "--",
            "sh", "-c", "while true; do echo alive; sleep 1; done",
        )  # fmt: skip
        assert holds(lambda: not sink.bodies("/acme"), 20), sink.records
        session.command("profile", "put", "customer", "--destination", address)
        session.wait(lambda: sink.bodies("/acme", capsid_project="acme"), 120)
        report.check("a project sends logs only where its profile allows")

        kinds = {
            (event["kind"], event["change"])
            for event in session.json("events", "--kind", "function")
        }
        assert ("function", "created") in kinds, kinds
        report.check("functions have events")
        report.succeed()


if __name__ == "__main__":
    main()
