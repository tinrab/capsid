#!/usr/bin/env python3
"""What agents and their programs rely on, against a real sandbox.

A failure prints one JSON line on stderr under `--json` and exits with its
category's code, a bad command line included, and the API answers with the
same body. `capsid fs` stats, lists, reads, writes, makes, removes, and renames
files in a running sandbox, refuses paths that leave it, and names the
category of each refusal.

`capsid mcp`, driven as an agent's client would drive it, lists its tools,
runs a sandbox, runs commands in it, writes and reads its files, checkpoints,
restores, and forks it, and answers a failure with the same body.

A program in a service's sandbox runs a command in another sandbox through the
guest API, with the roles of its workload: the exec's upgrade reaches the
leader and back.
"""

import base64
import json
import os
import selectors
import subprocess
import time

from acceptance_arguments import suite_parser
from acceptance_suite import REPO, suite
from cli_session import EXIT_CODES, CliSession


def failure(result):
    """The failure line a `--json` command ended stderr with."""
    return json.loads(result.stderr.strip().splitlines()[-1])


class Mcp:
    """A client of `capsid mcp` over its standard input and output."""

    def __init__(self, session, log):
        self.process = subprocess.Popen(
            [str(session.capsid), "--socket", str(session.socket_path), "mcp"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=log,
            env=session.environment,
        )
        self.selector = selectors.DefaultSelector()
        self.selector.register(self.process.stdout, selectors.EVENT_READ)
        self.buffer = b""
        self.last_id = 0

    def send(self, message):
        self.process.stdin.write(json.dumps(message).encode() + b"\n")
        self.process.stdin.flush()

    def line(self, deadline):
        while b"\n" not in self.buffer:
            if not self.selector.select(max(deadline - time.monotonic(), 0)):
                raise TimeoutError("capsid mcp did not answer")
            chunk = os.read(self.process.stdout.fileno(), 65536)
            if not chunk:
                raise EOFError("capsid mcp exited")
            self.buffer += chunk
        line, self.buffer = self.buffer.split(b"\n", 1)
        return json.loads(line)

    def request(self, method, params, timeout=300):
        self.last_id += 1
        self.send(
            {"jsonrpc": "2.0", "id": self.last_id, "method": method, "params": params}
        )
        deadline = time.monotonic() + timeout
        while True:
            message = self.line(deadline)
            if message.get("id") == self.last_id:
                assert "error" not in message, message
                return message["result"]

    def call(self, tool, /, **arguments):
        """A tool's answer, and whether it is a failure."""
        result = self.request("tools/call", {"name": tool, "arguments": arguments})
        [content] = result["content"]
        return json.loads(content["text"]), result.get("isError", False)

    def answer(self, tool, /, **arguments):
        value, failed = self.call(tool, **arguments)
        assert not failed, (tool, value)
        return value

    def close(self):
        self.process.stdin.close()
        self.process.wait(timeout=30)


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args, "capsid-ac-") as report:
        root = report.root
        state = root / "s"
        state.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            state,
            report.directory,
            args.assets.resolve(),
        )
        report.defer(session.stop_daemon)
        session.start()
        session.command("image", "import", args.layout, "--name", "base", timeout=300)

        missing = session.execute(
            "--json", "inspect", "nowhere", expected=EXIT_CODES["not_found"]
        )
        body = failure(missing)
        assert body["failure"] == "not_found" and "nowhere" in body["reason"], body
        assert missing.stdout == "", missing.stdout
        plain = session.execute("inspect", "nowhere", expected=EXIT_CODES["not_found"])
        assert plain.stderr.startswith("capsid: "), plain.stderr
        report.check("a_failure_is_a_json_line_on_stderr_and_exits_with_its_category")

        refused = session.execute(
            "--json", "inspect", "--no-such-flag", expected=EXIT_CODES["invalid_input"]
        )
        assert failure(refused)["failure"] == "invalid_input", refused.stderr
        report.check("a_bad_command_line_fails_the_same_way")

        reply = session.request(
            "POST",
            "/v1/instances/nowhere/fs",
            {"operation": {"op": "stat", "path": "/"}},
            expected=404,
        )
        assert set(reply) == {"failure", "reason"}, reply
        assert reply["failure"] == "not_found", reply
        report.check("the_api_answers_with_the_same_failure_body")

        session.command(
            *("run", "-d", "--name", "box", "--memory-mib", "128"),
            *("--writable-mib", "64", "--user", "0:0", "--entrypoint", "/bin/sh"),
            *("base", "--", "-c", "exec sleep 3600"),
            timeout=300,
        )
        session.wait(
            lambda: session.json("inspect", "box")["observed"]["kind"] == "running",
            120,
        )

        def fs(*argv, expected=0, input=None):
            return session.execute("fs", *argv, expected=expected, input=input)

        text = "".join(f"line {number}\n" for number in range(200_000))
        assert len(text) > 2 * 1024 * 1024
        fs("mkdir", "-p", "box", "/work/notes")
        fs("mkdir", "-p", "box", "/work/notes")
        fs("write", "box", "/work/notes/big.txt", input=text)
        assert fs("cat", "box", "/work/notes/big.txt").stdout == text
        part = fs("cat", "box", "/work/notes/big.txt", "--offset", 5, "--length", 6)
        assert part.stdout == "0\nline", part.stdout
        fs("write", "box", "/work/notes/big.txt", "--append", input="end\n")
        stat = session.json("fs", "stat", "box", "/work/notes/big.txt")
        assert stat["kind"] == "file" and stat["size"] == len(text) + 4, stat
        fs("write", "box", "/work/notes/small.txt", input="short")
        fs("mv", "box", "/work/notes/small.txt", "/work/kept.txt")
        listed = session.json("fs", "ls", "box", "/work")
        assert [entry["name"] for entry in listed] == ["kept.txt", "notes"], listed
        exec_cat = session.command("exec", "box", "--", "cat", "/work/kept.txt")
        assert exec_cat == "short", exec_cat
        report.check("fs_writes_reads_lists_and_renames_files_in_a_running_sandbox")

        def category(*argv):
            result = session.execute("--json", "fs", *argv, expected=None)
            body = failure(result)
            assert result.returncode == EXIT_CODES[body["failure"]], (result, body)
            return body["failure"]

        assert category("cat", "box", "/work/absent") == "not_found"
        assert category("rm", "box", "/work/notes") == "conflict"
        assert category("mkdir", "box", "/work") == "conflict"
        assert category("cat", "box", "/work/../etc/hostname") == "invalid_input"
        assert category("rm", "-r", "box", "/") == "invalid_input"
        fs("rm", "box", "-f", "/work/absent")
        fs("rm", "box", "-r", "/work/notes")
        assert category("stat", "box", "/work/notes") == "not_found"
        report.check("fs_refusals_name_their_category")

        session.command(
            "exec", "box", "--", "/bin/busybox", "ln", "-s", "../../../..", "/work/up"
        )
        link = session.json("fs", "stat", "box", "/work/up")
        assert link["kind"] == "symlink", link
        assert fs("cat", "box", "/work/up/work/kept.txt").stdout == "short"
        fs("rm", "-r", "box", "/work/up")
        assert fs("cat", "box", "/work/kept.txt").stdout == "short"
        report.check("fs_resolves_symlinks_inside_the_sandbox")

        session.command("stop", "box", timeout=120)
        assert category("stat", "box", "/") == "conflict"
        report.check("fs_on_a_stopped_sandbox_is_a_conflict")
        session.command("rm", "box", timeout=120)

        with open(report.directory / "mcp.log", "wb") as log:
            mcp = Mcp(session, log)
            report.defer(mcp.process.kill)
            mcp_session(mcp, report)
            mcp.close()
        exec_from_a_sandbox(session, report)
        report.succeed()


def mcp_session(mcp, report):
    initialized = mcp.request(
        "initialize",
        {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "acceptance", "version": "0"},
        },
    )
    assert initialized["serverInfo"]["name"] == "capsid", initialized
    assert "sandbox_run" in initialized["instructions"], initialized
    mcp.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
    tools = {tool["name"]: tool for tool in mcp.request("tools/list", {})["tools"]}
    assert {"sandbox_run", "sandbox_exec", "fs_read", "checkpoint_fork"} <= set(tools)
    assert tools["fs_write"]["inputSchema"]["required"] == [
        "sandbox",
        "path",
        "content",
    ]
    report.check("mcp_lists_its_tools_with_their_schemas")

    started = mcp.answer(
        "sandbox_run",
        image="base",
        name="agent",
        entrypoint="/bin/sh",
        command=["-c", "exec sleep 3600"],
        user="0:0",
        memory_mib=128,
        writable_mib=64,
    )
    assert started["name"] == "agent", started
    again = mcp.answer(
        "sandbox_run",
        image="base",
        name="agent",
        entrypoint="/bin/sh",
        command=["-c", "exec sleep 3600"],
        user="0:0",
        memory_mib=128,
        writable_mib=64,
        request_id=started["request_id"],
    )
    assert again["id"] == started["id"], (started, again)
    listed = mcp.answer("sandbox_list")
    assert started["id"] in [sandbox["id"] for sandbox in listed], listed
    report.check("mcp_runs_a_sandbox_once_for_a_request_id")

    echoed = mcp.answer(
        "sandbox_exec", sandbox="agent", command=["/bin/busybox", "echo", "hi"]
    )
    assert echoed["exit"] == {"kind": "code", "value": 0}, echoed
    assert echoed["stdout"] == "hi\n" and not echoed["timed_out"], echoed
    loud = mcp.answer(
        "sandbox_exec",
        sandbox="agent",
        command=["/bin/sh", "-c", "/bin/busybox yes | /bin/busybox head -c 100000"],
    )
    assert len(loud["stdout"]) == 65536, len(loud["stdout"])
    # The guest may drop output a slow reader hasn't taken, as `lost`.
    assert loud["stdout_dropped"] + loud["lost"] == 100000 - 65536, loud
    slow = mcp.answer(
        "sandbox_exec",
        sandbox="agent",
        command=["/bin/busybox", "sleep", "60"],
        timeout_seconds=1,
    )
    assert slow["timed_out"], slow
    report.check("mcp_exec_keeps_the_tail_of_its_output_and_stops_at_its_timeout")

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
    names = [
        entry["name"] for entry in mcp.answer("fs_list", sandbox="agent", path="/work")
    ]
    assert names == ["data.bin", "plan.txt"], names
    missing, failed = mcp.call("fs_read", sandbox="agent", path="/work/absent")
    assert failed and missing["failure"] == "not_found", missing
    report.check("mcp_reads_and_writes_files_as_text_or_base64")

    captured = mcp.answer("checkpoint_create", sandbox="agent", name="before")
    mcp.answer("fs_write", sandbox="agent", path="/work/plan.txt", content="second")
    mcp.answer("checkpoint_restore", checkpoint=captured["id"])
    read = mcp.answer("fs_read", sandbox="agent", path="/work/plan.txt")
    assert read["content"] == "first", read
    report.check("mcp_restores_a_sandbox_to_its_checkpoint")

    forked = mcp.answer("sandbox_fork", sandbox="agent", count=2)
    assert len(forked["names"]) == 2, forked
    for name in forked["names"]:
        read = mcp.answer("fs_read", sandbox=name, path="/work/plan.txt")
        assert read["content"] == "first", (name, read)
        mcp.answer("sandbox_remove", sandbox=name)
    assert mcp.answer("fs_read", sandbox="agent", path="/work/plan.txt")["end"]
    report.check("mcp_forks_a_running_sandbox_and_keeps_it_running")

    mcp.answer("checkpoint_remove", checkpoint=captured["id"])
    mcp.answer("sandbox_remove", sandbox="agent")
    gone = mcp.answer("sandbox_inspect", sandbox=started["id"])
    assert gone["observed"]["kind"] == "removed", gone["observed"]
    report.check("mcp_removes_what_it_started")


# Runs a command in the sandbox named by its argument through the guest API,
# as `capsid exec` does: a session, then an upgrade that carries its frames.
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
    f"/instances/{CHILD}/exec-sessions",
    {
        "expected_attempt": woken["attempt"],
        "request_id": request,
        "argv": ["/bin/sh", "-c", command],
        "overrides": {"environment": {}},
        "options": {"tty": False, "stdin": False},
    },
)
stream = socket.create_connection(GUEST, timeout=60)
target = f"{API}/instances/{CHILD}/exec-sessions/{request}/attach"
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


def exec_from_a_sandbox(session, report):
    session.import_image(REPO / "fixtures/oci/python", "python")
    manifest = report.root / "agent.toml"
    manifest.write_text(
        'name = "agent"\nkind = "service"\nimage = "python"\negress = "none"\n'
        'argv = ["python3", "-c", "import time; time.sleep(3600)"]\n'
        "[resources]\nvcpus = 1\nmemory_mib = 256\nwritable_mib = 64\n"
    )
    session.command("deploy", manifest, timeout=300)
    session.command("access", "grant", "member", "--to", "workload/agent")
    session.command(
        *("run", "-d", "--name", "child", "--memory-mib", "128"),
        *("--writable-mib", "64", "--user", "0:0", "--entrypoint", "/bin/sh"),
        *("base", "--", "-c", "exec sleep 3600"),
        timeout=300,
    )

    def running():
        replicas = session.json("workload", "inspect", "agent")["replicas"]
        instance = (replicas[0].get("instance") or {}) if replicas else {}
        if instance.get("observed", {}).get("kind") != "running":
            return None
        child = session.json("inspect", "child")["observed"]["kind"]
        return instance["id"] if child == "running" else None

    agent = session.wait(running, 300)
    ran = session.command(
        "exec", agent, "--", "python3", "-c", GUEST_EXEC, "child", timeout=120
    )
    answer = json.loads(ran.strip().splitlines()[-1])
    written = session.command("fs", "cat", "child", "/tmp/parent.txt")
    report["exec_from_a_sandbox"] = answer
    assert answer["stdout"] == "from the parent\n", answer
    assert answer["exit"] == {"kind": "code", "value": 0}, answer
    assert written == "from the parent\n", written
    report.check(
        "a_sandbox_execs_in_another_through_the_guest_api_with_its_workloads_roles"
    )
    session.command("workload", "rm", "agent", timeout=300)
    session.command("stop", "child", timeout=120)
    session.command("rm", "child", timeout=120)


if __name__ == "__main__":
    main()
