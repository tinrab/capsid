#!/usr/bin/env python3
"""Lose controllers, certificates, and hosts, and bring the cluster back.

Each case builds a cluster of its own, breaks it, and recovers it with the commands
that the guides name. A snapshot is restored on the host of one of three
controllers, whose sandbox keeps running; the other two come back as they were and
are fenced, then join again. Of three controllers one survives and goes on alone
with everything it had. A worker that is revoked loses its streams to the others
within seconds. A controller that starts sealed carries calls to sandboxes,
buckets, and durables but lets no host join, and no file has the plain key of the
cluster's CA once a keyring seals it.
`--only` runs the cases it names.
"""

import base64
import json
import socket
import sqlite3
import time

from acceptance_arguments import suite_parser
from acceptance_http import free_endpoint
from acceptance_process import process, wait_until
from acceptance_report import Report
from acceptance_suite import suite
from cli_session import FAILURE
from cluster_fixture import (
    Cluster,
    Controllers,
    Worker,
    join,
    join_controller,
    offline,
    sandbox,
)

# The longest that the streams of a revoked worker may stay open.
REVOKED_SECONDS = 10

# Answers one request with a line each second for as long as the caller stays.
STREAM = """/bin/busybox cat > /tmp/stream <<'END'
#!/bin/busybox sh
read line
printf 'HTTP/1.1 200 OK\\r\\nConnection: close\\r\\n\\r\\n'
while echo tick; do /bin/busybox sleep 1; done
END
/bin/busybox chmod +x /tmp/stream
exec /bin/busybox nc -lk -p 8080 -e /tmp/stream
"""

# Answers every request with what its durable is called.
ECHO = """name = "echo"
image = "app"
port = 8080
idle_ms = 3600000
egress = "none"
argv = ["/bin/sh", "-c", '''
/bin/busybox mkdir -p /tmp/www
echo here > /tmp/www/name
exec /bin/busybox httpd -f -p 8080 -h /tmp/www
''']

[placement.labels]
pool = "durable"

[resources]
vcpus = 1
memory_mib = 128
writable_mib = 32

[readiness]
kind = "tcp"
port = 8080
"""

GONE = "the controllers of this state directory were replaced"


class Scene(Report):
    """The controllers and workers of one case, in directories of its own, which
    stop when the case ends."""

    def __init__(
        self,
        suite_report,
        args,
        name,
        controllers=1,
        workers=0,
        seal=True,
        **options,
    ):
        directory = suite_report.directory / name
        directory.mkdir(mode=0o700)
        root = suite_report.root / name[:3]
        root.mkdir(mode=0o700)
        super().__init__(directory, root)
        self.args = args
        self.seal = root / "seal.key"
        self.controllers = Controllers(
            self, args.capsid, args.assets, controllers, seal=seal, **options
        )
        self.first = self.controllers.up()
        self.cluster = Cluster(self, self.first, workers, cpus=None)
        if workers:
            self.cluster.up()
        self.first.import_image(args.layout, "base")

    def snapshot(self):
        file = self.root / "cluster.snapshot"
        self.controllers.leader().command("cluster", "snapshot", "save", file)
        return file


def restore(session, file, seal, *options, expected=0):
    return offline(
        session,
        *("cluster", "snapshot", "restore", file),
        *("--state-dir", session.root, "--seal-file", seal, *options),
        expected=expected,
    )


def shell(session, name, command):
    return session.command("exec", name, "--", "/bin/busybox", "sh", "-c", command)


def check_kept(session, before, volume=False):
    """Check that the sandbox `before` still runs, as the attempt it was, with its
    data."""
    name = before["spec"]["name"]
    current = session.inspect(name)
    assert current["observed"]["kind"] == "running", current
    assert current["attempt"] == before["attempt"], (before, current)
    if volume:
        session.wait(
            lambda: shell(session, name, "cat /data/name").strip() == name,
            60,
            1,
            ignored=(AssertionError,),
        )


def wait_online(session, node, timeout=120):
    def found():
        return any(
            entry["id"] == node and entry["availability"] == "online"
            for entry in session.json("cluster", "nodes")
        )

    session.wait(found, timeout, 0.5, description=f"worker {node} online")


def runtime(node, attempt):
    """What the supervisor on `node` last said of `attempt`."""
    status = node.root / "attempts" / attempt / "status.json"
    return json.loads(status.read_bytes())["runtime"]


def lose(session):
    """End a controller's daemon as when its host goes. What its worker ran goes
    on, unless the case never looks at that host again."""
    session.crash_daemon()


def check_fenced(sessions):
    """Start the daemons of controllers from an earlier era, which end by themselves
    and say why."""
    logs = [session.launch() for session in sessions]
    wait_until(
        lambda: not any(session.running for session in sessions),
        120,
        0.5,
        description="the end of the old controllers",
    )
    for log in logs:
        assert GONE in log.read_text(), log


def other_controller(scene, report):
    """Restore on the host of the second of three controllers, whose sandbox and
    volume stay, while the other two start again as they were."""
    seal = scene.seal
    first, second, third = scene.controllers
    node = second.node()
    leader = scene.controllers.leader()
    wait_online(leader, node)
    before = sandbox(leader, "stays", node, volume=True)
    file = scene.snapshot()
    for controller in scene.controllers:
        controller.stop_daemon()

    refused = restore(second, file, seal, expected=FAILURE)
    assert "--replace" in refused, refused
    restored = restore(second, file, seal, "--replace")["succession"]
    assert restored["node"] == node, restored
    second.daemon_args += ("--seal-file", seal)
    second.start()
    second.wait(second.unsealed, 60)
    wait_online(second, node)
    check_kept(second, before, volume=True)
    assert second.status()["voters"] == [second.status()["member"]]
    report.check("a restore on another controller's host keeps its sandbox and volume")

    # Two of the old three are a quorum of the old group.
    old = [first, third]
    check_fenced(old)
    check_kept(second, before, volume=True)
    report.check("controllers from before the restore stop, and say why")

    for controller in old:
        join_controller(second, controller, replace=True)
    second.wait(lambda: len(second.status()["voters"]) == 3, 120)
    report.check("they join the restored controller again")


def survivor(scene, report):
    """Two of three controllers are gone, and the third has an entry that they
    never got. Then their hosts come back with what ran on them."""
    controllers = list(scene.controllers)
    nodes = {controller.root: controller.node() for controller in controllers}
    leader = scene.controllers.leader()
    for node in nodes.values():
        wait_online(leader, node)
    before = {
        node: sandbox(leader, f"on-{index}", node, volume=True)
        for index, node in enumerate(nodes.values())
    }
    leader.json("secret", "put", "committed", input="on all three")
    # The record of that request follows it, and the next write waits for it.
    leader.wait(
        lambda: any(
            entry["path"].endswith("/committed") for entry in leader.json("activity")
        )
    )
    others = [controller for controller in controllers if controller is not leader]
    for controller in others:
        lose(controller)
    # The leader keeps the entry in its log and gives up on its quorum.
    leader.execute("secret", "put", "newest", input="on one", expected=None)
    wait_until(lambda: not leader.running, 120, 0.5, description="its end")

    said = offline(leader, "cluster", "rebuild", "--state-dir", leader.root)
    assert "succession" not in said and said["last"] > said["applied"], said
    rebuilt = offline(leader, "cluster", "rebuild", "--state-dir", leader.root, "--yes")
    assert "succession" in rebuilt and rebuilt["last"] == said["last"], rebuilt
    leader.start()
    leader.wait(leader.unsealed, 60)
    assert leader.status()["voters"] == [rebuilt["member"]], leader.status()
    names = {secret["name"] for secret in leader.json("secret", "ls")}
    assert names == {"committed", "newest"}, names
    own = nodes[leader.root]
    wait_online(leader, own)
    check_kept(leader, before[own], volume=True)
    report.check("one controller of three goes on alone with everything it had")

    supervisors = {
        controller.root: runtime(controller, before[nodes[controller.root]]["attempt"])[
            "process"
        ]
        for controller in others
    }
    for controller in others:
        join_controller(leader, controller, replace=True)
        node = nodes[controller.root]
        wait_online(leader, node)
        check_kept(leader, before[node], volume=True)
        assert process(supervisors[controller.root]), "the sandbox restarted"
    leader.wait(lambda: len(leader.status()["voters"]) == 3, 120)
    report.check("the hosts of the others join again and keep what runs on them")


def revoked(scene, report):
    """An edge on one worker streams from a service on the other when it is cut off."""
    first, cluster = scene.first, scene.cluster
    edge, home = cluster.nodes
    listen = free_endpoint()
    cluster.restart(0, arguments=("--edge", listen))
    first.command("node", "allow-edge", edge)
    cluster.label(1, "pool=stream")
    before = sandbox(first, "before", home)
    manifest = scene.root / "stream.toml"
    manifest.write_text(
        f"""name = "stream"
kind = "service"
image = "base"
user = "0:0"
egress = "none"
entrypoint = "/bin/busybox"
argv = ["sh", "-c", {json.dumps(STREAM)}]
exposed_ports = [8080]
[placement.labels]
pool = "stream"
[resources]
vcpus = 1
memory_mib = 128
writable_mib = 32
[readiness]
kind = "tcp"
port = 8080
"""
    )
    first.command("deploy", manifest)
    first.command(
        *("route", "put", "stream", "--service", "stream", "--port", "8080"),
        *("--host", "stream.example", "--access", "public"),
    )

    host, port = listen.rsplit(":", 1)

    def opened():
        stream = socket.create_connection((host, int(port)), timeout=30)
        stream.sendall(b"GET / HTTP/1.1\r\nHost: stream.example\r\n\r\n")
        lines = stream.makefile("rb")
        if b" 200 " in lines.readline():
            return lines
        stream.close()
        return None

    lines = first.wait(opened, 60, 1)
    while lines.readline() != b"tick\n":
        pass
    first.command("cluster", "revoke", edge)
    started = time.monotonic()
    try:
        while lines.readline() and time.monotonic() - started < 60:
            pass
    except ConnectionError:
        pass
    report["revoked_seconds"] = seconds = time.monotonic() - started
    assert seconds < REVOKED_SECONDS, seconds
    check_kept(first, before)
    shell(first, "before", "true")
    report.check("a revoked worker loses its streams, and the other one goes on")


def authority_key(session):
    """The private key of the CA, which a cluster without a keyring keeps plain."""
    path = session.root / "controller.db.registry"
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as registry:
        [(key, sealed)] = registry.execute("SELECT key, sealed FROM cluster_identity")
    assert not sealed, "the key is sealed already"
    return key


def files_with(key, directory):
    """The files below `directory` that have the private number of `key`, plain or in
    base64, as the log has it."""
    # Without what every P-256 key has around it.
    number = key[36:68]
    forms = [number]
    for offset in range(3):
        forms.append(base64.b64encode(bytes(offset) + number)[4:-4])
    found = []
    for path in directory.rglob("*"):
        if path.is_symlink() or not path.is_file():
            continue
        try:
            content = path.read_bytes()
        except FileNotFoundError:
            continue
        if any(form in content for form in forms):
            found.append(path)
    return found


def sealed(scene, report):
    """A cluster starts without a keyring, gets one that only shares open, and its
    one controller starts again."""
    first, cluster = scene.first, scene.cluster
    [node] = cluster.nodes
    key = authority_key(first)
    assert files_with(key, scene.root), "the search does not find a plain key"
    made = first.json("keyring", "init", "--shares", "3", "--threshold", "2")
    first.wait(
        lambda: not files_with(key, scene.root),
        60,
        1,
        description="the plain key to leave the files",
    )
    report.check("the plain key of the CA leaves every file once a keyring seals it")

    cluster.label(0, "pool=durable")
    before = sandbox(first, "before", node)
    first.command("bucket", "create", "files")
    kept_file = scene.root / "object"
    kept_file.write_text("before the restart")
    first.command("bucket", "object", "put", "files", "one", kept_file)
    first.import_image(scene.args.app, "app")
    definition = scene.root / "echo.toml"
    definition.write_text(ECHO)
    first.command("durable", "class", "create", definition)

    def called():
        return first.command("durable", "fetch", "echo/one", "/name").strip() == "here"

    assert called()

    first.stop_daemon()
    first.start()
    assert not first.unsealed()
    wait_online(first, node)
    check_kept(first, before)
    assert shell(first, "before", "echo reached").strip() == "reached"
    fetched = first.command("bucket", "object", "get", "files", "one", "-")
    assert fetched == "before the restart", fetched
    assert called()
    report.check(
        "a sealed controller carries calls to sandboxes, buckets, and durables"
    )

    late = Worker(scene.root / "w1", None)
    cluster.workers.append(late)
    grant = scene.root / "late.json"
    first.command("cluster", "token", "--output", grant)
    refused = offline(
        first,
        *("node", "join", "--state-dir", late.root, "--enrollment-file", grant),
        expected=FAILURE,
    )
    assert "keyring is sealed" in refused, refused
    for share in made["shares"][:2]:
        first.command("keyring", "unseal", input=share)
    assert first.unsealed()
    # The file of the join that was refused still works.
    late.node = join(first, late.root, grant)
    cluster.start(1)
    report.check("a sealed controller lets no host join until its shares open it")

    scene.snapshot()
    found = files_with(key, scene.root)
    assert not found, found
    report.check("no file of the cluster or its snapshot has the plain key")


# Each case with the controllers and workers it starts from. The controllers' hosts
# run workers of their own only where a case needs them.
CASES = {
    "other-controller": (other_controller, {"controllers": 3}),
    "survivor": (survivor, {"controllers": 3}),
    "revoked": (revoked, {"workers": 2, "worker": False}),
    "sealed": (sealed, {"workers": 1, "seal": False}),
}


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout", "app")
    parser.add_argument("--only", action="append", choices=CASES, metavar="CASE")
    args = parser.parse_args()
    with suite(args) as report:
        failed = []
        for index, name in enumerate(CASES):
            if args.only and name not in args.only:
                continue
            case, options = CASES[name]
            scene = Scene(report, args, f"{index}-{name}", **options)
            try:
                case(scene, report)
                scene.succeed()
            except Exception as error:
                failed.append(f"{name}: {error!r}")
                print(f"FAILED {name}: {error!r}", flush=True)
            finally:
                errors = scene.close()
            assert not errors, "\n".join(errors)
        assert not failed, "\n".join(failed)
        report.succeed()


if __name__ == "__main__":
    main()
