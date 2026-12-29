#!/usr/bin/env python3
"""Steps, sleeps, and messages of Python function calls in real sandboxes.

A project script deploys an app with a durable class `tally`, which counts
side effects by key, and two functions.
`order` charges in a step, sleeps 45 seconds, and ships in a step; while it
sleeps the suite checks that it holds no sandbox, then restarts the daemon,
the only worker.
The call finishes after the restart, and the tally shows that the charge ran
once.
`approve` waits for a message that `capsid function send` delivers, and runs
again from the start once it came, as the tally of its code outside steps
shows.
"""

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from node_observer import NodeObserver
from sdk_project import SdkProject

FLOW = """
import json
import os
import sys

import capsidpy

app = capsidpy.App("flow", cli=capsidpy.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")))
IMAGE = os.environ.get("TEST_IMAGE", "")
SMALL = {"image": IMAGE, "memory_mib": 256, "writable_mib": 256}


@app.durable(**SMALL, storage_mib=16, idle=10)
class Tally:
    def add(self, name):
        count = self.storage.get(name, 0) + 1
        self.storage.put(name, count)
        return count

    def read(self):
        return self.storage.list()


@app.function(**SMALL)
def order(key):
    charged = capsidpy.step("charge", lambda: Tally.get(key).add.remote("charge"))
    capsidpy.sleep(45)
    shipped = capsidpy.step("ship", lambda: Tally.get(key).add.remote("ship"))
    return {"charged": charged, "shipped": shipped}


@app.function(**SMALL)
def approve(key):
    Tally.get(key).add.remote("asked")
    return capsidpy.receive("approval", timeout=600)


if __name__ == "__main__":
    if sys.argv[1] == "start":
        app.deploy()
        order_call = order.spawn("o1")
        approve_call = approve.spawn("a1")
        seen = {"order": order_call.id, "approve": approve_call.id}
    else:
        seen = {key: capsidpy.Durable("flow-tally", key, cli=app.cli).read.remote() for key in ("o1", "a1")}
    print(json.dumps(seen))
"""


def call_record(session, function, call):
    for entry in session.json("function", "inspect", function)["calls"]:
        if entry["id"] == call:
            return entry
    return None


def waiting(session, function, call, kind):
    entry = call_record(session, function, call)
    return (
        entry is not None
        and entry["state"]["kind"] == "queued"
        and (entry.get("waiting") or {}).get("kind") == kind
    )


def sandboxes(session, name):
    for function in session.json("function", "ls"):
        if function["name"] == name:
            counts = function["counts"]
            return counts["starting"] + counts["idle"] + counts["busy"]
    return None


def check(report, args):
    session = CliSession(args.capsid, report.state(), report.directory, args.assets)
    report.defer(NodeObserver(session).close)
    report.defer(session.stop_daemon)
    report.defer(session.remove_everything)
    session.start()
    session.command("pull", args.image, timeout=900)
    project = SdkProject(report, session, args.image, {"flow.py": FLOW})

    calls = project.json("flow.py", "start")
    report["calls"] = calls
    session.wait(
        lambda: waiting(session, "flow-order", calls["order"], "sleep"), timeout=300
    )
    session.wait(lambda: sandboxes(session, "flow-order") == 0, timeout=60)
    report.check("a sleeping call holds no sandbox")

    # A guest API request in flight when the daemon stops fails in the guest,
    # so the restart waits until the other call is parked on its message.
    session.wait(
        lambda: waiting(session, "flow-approve", calls["approve"], "message"),
        timeout=300,
    )
    session.stop_daemon()
    session.start()
    report.check(
        "the call still sleeps after the daemon restarted",
        waiting(session, "flow-order", calls["order"], "sleep"),
    )
    finished = session.json("function", "result", calls["order"], timeout=600)
    report["order"] = finished
    report.check(
        "the call finishes after its sleep", finished == {"charged": 1, "shipped": 1}
    )

    session.wait(
        lambda: waiting(session, "flow-approve", calls["approve"], "message"),
        timeout=300,
    )
    session.command("function", "send", calls["approve"], "approval", '"yes"')
    approved = session.json("function", "result", calls["approve"], timeout=600)
    report.check("a call gets the message that the CLI sent", approved == "yes")

    tallies = project.json("flow.py", "read")
    report["tallies"] = tallies
    report.check(
        "steps that finished don't run again",
        tallies["o1"] == {"charge": 1, "ship": 1},
    )
    report.check(
        "the code outside steps runs again after the message",
        tallies["a1"] == {"asked": 2},
    )


def main():
    args = suite_parser(__doc__, "capsid", "assets", "image").parse_args()
    with suite(args, image=args.image) as report:
        check(report, args)
        report.succeed()


if __name__ == "__main__":
    main()
