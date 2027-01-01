#!/usr/bin/env python3
"""What agents and their programs rely on, against a real sandbox.

A failure prints one JSON line on stderr under `--json` and exits with its
category's code, a bad command line included, and the API answers with the
same body. `capsid fs` stats, lists, reads, writes, makes, removes, and renames
files in a running sandbox, refuses paths that leave it, and names the
category of each refusal.

`capsid mcp`, driven as an agent's client would drive it, lists its tools,
runs a sandbox, runs commands in it, writes and reads its files, checkpoints,
restores, and forks it, and answers a failure with the same body. What takes
long returns a handle in time, and goes on until it is done or cancelled.

A program in a service's sandbox runs a command in another sandbox through the
guest API, with the roles of its workload: the exec's upgrade reaches the
leader and back.
"""

import base64
import json
import time
import uuid

from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_suite import suite
from cli_session import EXIT_CODES, CliSession
from manifest import write_manifest
from mcp_client import Mcp
from node_observer import NodeObserver

# A PNG of one pixel.
DOT = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
)


def failure(result):
    """The failure line a `--json` command ended stderr with."""
    return json.loads(result.stderr.strip().splitlines()[-1])


def idle(session, name):
    """Run a sandbox that waits for commands."""
    session.command(
        *("run", "-d", "--name", name, "--memory-mib", 128, "--writable-mib", 64),
        *("--user", "0:0", "--entrypoint", "/bin/sh"),
        *("base", "--", "-c", "exec sleep 3600"),
    )
    session.wait(
        lambda: session.inspect(name)["observed"]["kind"] == "running",
        120,
        description=f"{name} to run",
    )


def mcp_waits(report, session, mcp):
    """Long work goes on without its call, and answers to its handle."""

    def shell(script, **options):
        command = ["/bin/sh", "-c", script]
        return mcp.first("sandbox_exec", sandbox="agent", command=command, **options)

    began = time.monotonic()
    slow = shell("echo started; sleep 40; echo done")
    took = time.monotonic() - began
    report["slow_command"] = {"first": slow, "seconds": took}
    assert slow["running"] and slow["stdout"] == "started\n" and took < 35, slow
    done = mcp.first("wait", handle=slow["handle"])
    assert done["exit"] == {"kind": "code", "value": 0}, done
    report.check(
        "MCP returns a handle for a long command, and wait what it wrote since",
        done["stdout"] == "done\n",
    )

    endless = shell("sleep 3600", wait_ms=0)
    waiting = mcp.start("wait", handle=endless["handle"])
    cancelled = mcp.first("cancel", handle=endless["handle"])
    waited, _, _ = mcp.finish(waiting)
    report.check(
        "MCP cancels a command while another call waits for it",
        cancelled["exit"] == waited["exit"] == {"kind": "signal", "value": 15},
    )

    request = str(uuid.uuid4())
    for _ in range(2):
        shell("echo once >> /tmp/count", request_id=request)
    report.check(
        "MCP runs a command once for a request ID",
        shell("cat /tmp/count")["stdout"] == "once\n",
    )

    fork = mcp.first("sandbox_fork", sandbox="agent", wait_ms=0)
    assert fork["running"], fork

    def forked():
        names = [box["name"] for box in mcp.answer("sandbox_list")]
        forks = [name for name in names if name.startswith("agent-")]
        captures = session.json("checkpoint", "ls")
        return forks if forks and not captures else None

    [name] = session.wait(forked, 120, description="the fork to run by itself")
    wait = mcp.first("wait", handle=fork["handle"])
    report.check(
        "MCP forks a sandbox without its caller, and leaves no checkpoint",
        wait == {"names": [name]},
    )
    mcp.answer("sandbox_remove", sandbox=name)

    lost, failed = mcp.call("wait", handle="command/what")
    report.check(
        "MCP finds nothing for a damaged handle",
        failed and lost["failure"] == "not_found",
    )


def mcp_session(report, session, mcp):
    initialized = mcp.initialize()
    assert initialized["serverInfo"]["name"] == "capsid", initialized
    assert "sandbox_run" in initialized["instructions"], initialized
    tools = {tool["name"]: tool for tool in mcp.request("tools/list", {})["tools"]}
    assert {"sandbox_run", "sandbox_exec", "fs_read", "checkpoint_fork"} <= set(tools)
    report.check("MCP lists its tools")

    wanted = {
        "name": "agent",
        "user": "0:0",
        "memory_mib": 128,
        "writable_mib": 64,
    }
    request = str(uuid.uuid4())
    started = mcp.answer("sandbox_run", **wanted, request_id=request)
    assert started["name"] == "agent", started
    again = mcp.answer("sandbox_run", **wanted, request_id=request)
    assert again["id"] == started["id"], (started, again)
    report.check("MCP runs a sandbox once for a request ID")
    report.check(
        "MCP starts a sandbox to work in without an image or a command, and lets it sleep",
        started["sleep_after_ms"] == 30 * 60 * 1000,
    )

    echoed = mcp.answer(
        "sandbox_exec", sandbox="agent", command=["/bin/busybox", "echo", "hi"]
    )
    assert echoed["exit"] == {"kind": "code", "value": 0}, echoed
    assert echoed["stdout"] == "hi\n" and "timed_out" not in echoed, echoed
    slow = mcp.answer(
        "sandbox_exec",
        sandbox="agent",
        command=["/bin/busybox", "sleep", "60"],
        timeout_ms=1_000,
    )
    assert slow["timed_out"], slow
    report.check("MCP exec stops at its timeout")
    mcp_waits(report, session, mcp)

    mcp.answer("fs_mkdir", sandbox="agent", path="/work", parents=True)
    mcp.answer("fs_write", sandbox="agent", path="/work/plan.txt", content="first")
    read = mcp.answer("fs_read", sandbox="agent", path="/work/plan.txt")
    assert (read["encoding"], read["content"], read["end"]) == ("text", "first", True)
    binary = base64.b64encode(b"\xff\x00\x01").decode()
    mcp.answer(
        "fs_write",
        sandbox="agent",
        path="/work/data.bin",
        content=binary,
        encoding="base64",
    )
    read = mcp.answer("fs_read", sandbox="agent", path="/work/data.bin")
    assert (read["encoding"], read["content"]) == ("base64", binary), read
    mcp.answer(
        "fs_write",
        sandbox="agent",
        path="/work/dot.png",
        content=base64.b64encode(DOT).decode(),
        encoding="base64",
    )
    about, picture = mcp.picture("fs_read", sandbox="agent", path="/work/dot.png")
    assert about == {"type": "image/png", "bytes": len(DOT)} and picture == DOT, about
    missing, failed = mcp.call("fs_read", sandbox="agent", path="/work/absent")
    assert failed and missing["failure"] == "not_found", missing
    report.check("MCP reads files as text, base64, or a picture, and writes them")

    captured = mcp.answer("checkpoint_create", sandbox="agent", name="before")
    mcp.answer("fs_write", sandbox="agent", path="/work/plan.txt", content="second")
    mcp.answer("checkpoint_restore", checkpoint=captured["id"])
    read = mcp.answer("fs_read", sandbox="agent", path="/work/plan.txt")
    assert read["content"] == "first", read
    report.check("MCP restores a sandbox to its checkpoint")

    forked = mcp.answer("sandbox_fork", sandbox="agent", count=2)
    assert len(forked["names"]) == 2, forked
    for name in forked["names"]:
        read = mcp.answer("fs_read", sandbox=name, path="/work/plan.txt")
        assert read["content"] == "first", (name, read)
        mcp.answer("sandbox_remove", sandbox=name)
    report.check(
        "MCP forks a running sandbox and keeps it running",
        mcp.answer("fs_read", sandbox="agent", path="/work/plan.txt")["end"],
    )

    refused, _ = mcp.call("image_commit", sandbox="agent", name="base")
    assert refused["failure"] == "permission_denied", refused
    made = mcp.answer("image_commit", sandbox="agent", name="agent-plan")
    assert made in [{"image": image["image"]} for image in mcp.answer("image_list")]
    size = {"memory_mib": 128, "writable_mib": 64}
    mcp.answer("sandbox_run", image="agent-plan", name="planned", **size)
    read = mcp.answer("fs_read", sandbox="planned", path="/work/plan.txt")
    mcp.answer("sandbox_remove", sandbox="planned")
    report.check(
        "MCP makes an image of a sandbox under its own prefix, and starts others from it",
        read["content"] == "first",
    )

    mcp.answer("checkpoint_remove", checkpoint=captured["id"])
    mcp.answer("sandbox_remove", sandbox="agent")
    report.check("MCP removes what it started")


# Runs a command in the sandbox named by its argument through the guest API,
# as `capsid exec` does: it starts it, then an upgrade carries its frames.
GUEST_EXEC = r"""
import base64, http.client, json, socket, struct, sys, uuid

CHILD = sys.argv[1]
API = "/v1/api"
GUEST = ("127.0.0.1", 7377)


def call(method, path, body=None):
    connection = http.client.HTTPConnection(*GUEST, timeout=60)
    headers = {"x-capsid-request-id": str(uuid.uuid4())}
    payload = None
    if body is not None:
        payload = json.dumps(body)
        headers["content-type"] = "application/json"
    connection.request(method, API + path, body=payload, headers=headers)
    response = connection.getresponse()
    data = response.read()
    if response.status >= 300:
        raise SystemExit(f"{method} {path}: {response.status} {data!r}")
    return json.loads(data) if data else None


woken = call("POST", f"/instances/{CHILD}/wake")
request = str(uuid.uuid4())
command = "echo from the parent > /tmp/parent.txt; cat /tmp/parent.txt"
call(
    "POST",
    f"/instances/{CHILD}/exec",
    {
        "expected_attempt": woken["attempt"],
        "request_id": request,
        "argv": ["/bin/sh", "-c", command],
    },
)
stream = socket.create_connection(GUEST, timeout=60)
target = f"{API}/instances/{CHILD}/exec/{request}/attach"
target += f"?offset=0&attempt={woken['attempt']}"
head = f"GET {target} HTTP/1.1\r\nHost: capsid\r\n"
head += "Connection: upgrade\r\nUpgrade: capsid-exec-v1\r\n\r\n"
stream.sendall(head.encode())
reader = stream.makefile("rb")
status = reader.readline()
if b" 101 " not in status:
    raise SystemExit(status + reader.read())
while reader.readline() not in (b"\r\n", b""):
    pass
stdout = b""
while True:
    prefix = reader.read(4)
    if len(prefix) < 4:
        raise SystemExit("the session ended before the command exited")
    (length,) = struct.unpack(">I", prefix)
    event = json.loads(reader.read(length))
    if event["kind"] == "data" and not event["stderr"]:
        stdout += base64.b64decode(event["bytes"])
    elif event["kind"] == "error":
        raise SystemExit(event["message"])
    elif event["kind"] == "exit":
        print(json.dumps({"stdout": stdout.decode(), "exit": event["outcome"]}))
        break
"""


def exec_from_a_sandbox(report, session):
    session.import_image(PYTHON_LAYOUT, "python")
    manifest = write_manifest(
        report.root,
        {
            "name": "agent",
            "kind": "service",
            "image": "python",
            "egress": "none",
            "argv": ["python3", "-c", "import time; time.sleep(3600)"],
            "resources": {"vcpus": 1, "memory_mib": 256, "writable_mib": 64},
        },
    )
    session.command("deploy", manifest)
    session.command("access", "grant", "member", "--to", "workload/agent")
    idle(session, "child")

    def running():
        replicas = session.json("workload", "inspect", "agent")["replicas"]
        instance = (replicas[0].get("instance") or {}) if replicas else {}
        observed = instance.get("observed", {}).get("kind")
        return instance["id"] if observed == "running" else None

    agent = session.wait(running, 300)
    ran = session.command("exec", agent, "--", "python3", "-c", GUEST_EXEC, "child")
    answer = json.loads(ran.strip().splitlines()[-1])
    written = session.command("fs", "cat", "child", "/tmp/parent.txt")
    report["exec_from_a_sandbox"] = answer
    report.check(
        "a sandbox execs in another through the guest API with its workload's roles",
        answer == {"stdout": "from the parent\n", "exit": {"kind": "code", "value": 0}}
        and written == "from the parent\n",
    )


def main():
    args = suite_parser(__doc__, "capsid", "assets", "layout").parse_args()
    with suite(args) as report:
        session = CliSession(args.capsid, report.state(), report.directory, args.assets)
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        session.start()
        session.import_image(args.layout, "base")

        missing = session.execute(
            "--json", "inspect", "nowhere", expected=EXIT_CODES["not_found"]
        )
        body = failure(missing)
        assert body["failure"] == "not_found" and "nowhere" in body["reason"], body
        assert missing.stdout == "", missing.stdout
        report.check("a failure is a JSON line on stderr and exits with its category")

        refused = session.execute(
            "--json", "inspect", "--no-such-flag", expected=EXIT_CODES["invalid_input"]
        )
        assert failure(refused)["failure"] == "invalid_input", refused.stderr
        report.check("a bad command line fails the same way")

        reply = session.request(
            "POST",
            "/v1/instances/nowhere/fs",
            {"operation": {"op": "stat", "path": "/"}},
            expected=404,
        )
        assert set(reply) == {"failure", "reason"}, reply
        assert reply["failure"] == "not_found", reply
        report.check("the API answers with the same failure body")

        idle(session, "box")

        def fs(*argv, expected=0, input=None):
            return session.execute("fs", *argv, expected=expected, input=input)

        text = "".join(f"line {number}\n" for number in range(200_000))
        fs("mkdir", "-p", "box", "/work/notes")
        fs("mkdir", "-p", "box", "/work/notes")
        fs("write", "box", "/work/notes/big.txt", input=text)
        assert fs("cat", "box", "/work/notes/big.txt").stdout == text
        fs("write", "box", "/work/notes/big.txt", "--append", input="end\n")
        stat = session.json("fs", "stat", "box", "/work/notes/big.txt")
        assert stat["kind"] == "file" and stat["size"] == len(text) + 4, stat
        fs("write", "box", "/work/notes/small.txt", input="short")
        fs("mv", "box", "/work/notes/small.txt", "/work/kept.txt")
        listed = session.json("fs", "ls", "box", "/work")
        assert [entry["name"] for entry in listed] == ["kept.txt", "notes"], listed
        exec_cat = session.command("exec", "box", "--", "cat", "/work/kept.txt")
        assert exec_cat == "short", exec_cat
        report.check("fs writes, reads, lists, and renames files in a running sandbox")

        def category(*argv):
            result = session.execute("--json", "fs", *argv, expected=None)
            body = failure(result)
            assert result.returncode == EXIT_CODES[body["failure"]], (result, body)
            return body["failure"]

        assert category("cat", "box", "/work/absent") == "not_found"
        assert category("rm", "box", "/work/notes") == "conflict"
        assert category("cat", "box", "/work/../etc/hostname") == "invalid_input"
        assert category("rm", "-r", "box", "/") == "invalid_input"
        fs("rm", "box", "-f", "/work/absent")
        fs("rm", "box", "-r", "/work/notes")
        report.check(
            "fs refusals name their category",
            category("stat", "box", "/work/notes") == "not_found",
        )

        session.command(
            "exec", "box", "--", "/bin/busybox", "ln", "-s", "../../../..", "/work/up"
        )
        link = session.json("fs", "stat", "box", "/work/up")
        assert link["kind"] == "symlink", link
        assert fs("cat", "box", "/work/up/work/kept.txt").stdout == "short"
        fs("rm", "-r", "box", "/work/up")
        report.check(
            "fs resolves symlinks inside the sandbox",
            fs("cat", "box", "/work/kept.txt").stdout == "short",
        )

        session.command("stop", "box")
        report.check(
            "fs on a stopped sandbox is a conflict",
            category("stat", "box", "/") == "conflict",
        )

        with (report.directory / "mcp.log").open("wb") as log:
            mcp = Mcp(session, log, "--image", "base", "--sleep-after", "30m")
        report.defer(mcp.process.kill)
        mcp_session(report, session, mcp)
        mcp.close()
        exec_from_a_sandbox(report, session)
        report.succeed()


if __name__ == "__main__":
    main()
