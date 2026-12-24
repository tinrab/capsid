#!/usr/bin/env python3
"""Lose controllers, certificates, and hosts, and bring the cluster back.

Each case builds a cluster of its own, breaks it, and recovers it with the commands
that the guides name. A snapshot is restored where nothing is left of the old
controller, at its address and at another one, and on the host of another
controller, whose sandbox keeps running; the controllers that were lost come back
as they were and are fenced, then join again. Of three controllers one survives and
goes on alone with everything it had. Workers come back by themselves after a
renewal or a join that the snapshot never saw, and after their certificate ended.
A worker that is revoked loses its streams to the others within seconds. A
controller that starts sealed carries calls to sandboxes, buckets, and durables but
lets no host join, and no file has the plain key of the cluster's CA once a keyring
seals it.
`--only` runs the cases it names. Requires a fault-injection build.
"""

import base64
import json
import socket
import sqlite3
import subprocess
import time

from acceptance_arguments import suite_parser
from acceptance_http import free_endpoint
from acceptance_process import process, wait_until
from acceptance_report import Report
from acceptance_suite import suite
from cli_session import FAILURE, require_fault_injection
from cluster_fixture import (
    Cluster,
    Controller,
    Controllers,
    Worker,
    join,
    join_controller,
)

# A certificate this short ends while a case waits, and its worker renews it on
# every heartbeat until then.
SHORT_CERTIFICATE_MS = 15000

# What the docs promise for the streams of a revoked worker.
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

    def controller(self, name, address=None):
        """A controller's session for the empty state directory `name`, which opens
        the snapshots of the case and answers at `address`."""
        logs = self.directory / name
        logs.mkdir()
        fresh = Controller(
            self.args.capsid,
            self.state(name),
            logs,
            self.args.assets,
            daemon_args=("--seal-file", self.seal),
            worker=False,
        )
        fresh.address = address or fresh.address
        self.defer(fresh.stop_daemon)
        return fresh

    def snapshot(self):
        file = self.root / "cluster.snapshot"
        self.controllers.leader().command("cluster", "snapshot", "save", file)
        return file


def offline(session, *argv, expected=0):
    """Run a command on the host of `session`, whose daemon does not run."""
    result = subprocess.run(
        [session.capsid, "--json", *map(str, argv)],
        capture_output=True,
        text=True,
        timeout=120,
        env=session.environment,
    )
    accepted = expected if isinstance(expected, frozenset) else {expected}
    assert result.returncode in accepted, (argv, result.stdout, result.stderr)
    return json.loads(result.stdout) if expected == 0 else result.stderr


def restore(session, file, seal, *options, expected=0):
    return offline(
        session,
        *("cluster", "snapshot", "restore", file),
        *("--state-dir", session.root, "--seal-file", seal, *options),
        expected=expected,
    )


def own_node(session):
    return session.json("whoami")["controller"]


def sandbox(session, name, node, volume=False):
    """Run a sandbox on `node`, with a file in a volume if asked for one."""
    mounts = ()
    if volume:
        session.command(
            "volume", "create", f"{name}-data", "--node", node, "--size", "32MiB"
        )
        mounts = ("--mount", f"volume={name}-data,target=/data")
    session.command(
        *("run", "-d", "--node", node, "--name", name, *mounts),
        *("--memory-mib", "128", "--writable-mib", "32"),
        *("--entrypoint", "/bin/busybox", "base", "--", "sleep", "3600"),
    )
    session.wait(lambda: session.inspect(name)["observed"]["kind"] == "running", 120)
    if volume:
        shell(session, name, f"echo {name} > /data/name && /bin/busybox sync")
    return session.inspect(name)


def shell(session, name, command):
    return session.command("exec", name, "--", "/bin/busybox", "sh", "-c", command)


def kept(session, before, volume=False):
    """Whether the sandbox `before` still runs, as the attempt it was, with its data."""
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
    return True


def online(session, node, timeout=120):
    def found():
        return any(
            entry["id"] == node and entry["availability"] == "online"
            for entry in session.json("cluster", "nodes")
        )

    session.wait(found, timeout, 0.5, description=f"worker {node} online")


def lose(session):
    """End a controller's daemon as when its host goes. What its worker ran goes
    on, unless the case never looks at that host again."""
    session.crash_daemon()


def refused_start(session, contains, timeout=120):
    """Start a daemon that must end by itself, with `contains` in its log."""
    log = session.report_dir / f"daemon-{len(session.daemon_logs)}.log"
    try:
        session.start()
    except (RuntimeError, TimeoutError):
        pass
    wait_until(lambda: not session.running, timeout, 0.5, description="its end")
    assert contains in log.read_text(), log


def empty_directory(scene, report):
    """The old host is gone, and the address is the same."""
    first, seal = scene.first, scene.seal
    [node] = scene.cluster.nodes
    first.json("secret", "put", "kept", input="before the snapshot")
    before = sandbox(first, "before", node)
    sandbox(first, "again", node)
    sandbox(first, "removed", node)
    file = scene.snapshot()
    first.command("stop", "again")
    first.command("start", "again")
    first.wait(lambda: first.inspect("again")["observed"]["kind"] == "running", 120)
    again = first.inspect("again")
    first.command("stop", "removed")
    first.command("rm", "removed")
    old = own_node(first)
    lose(first)

    fresh = scene.controller("n0", first.address)
    restored = restore(fresh, file, seal)
    assert restored["node"] != old, restored
    fresh.start()
    fresh.wait(fresh.unsealed, 60)
    online(fresh, node)
    kept(fresh, before)
    fresh.wait(lambda: fresh.inspect("again")["observed"]["kind"] == "running", 60)
    kept(fresh, again)
    fresh.wait(lambda: fresh.inspect("removed")["observed"]["kind"] == "failed", 60)
    assert {secret["name"] for secret in fresh.json("secret", "ls")} == {"kept"}
    assert own_node(fresh) == restored["node"], restored
    fresh.command("stop", "before")
    report.check("a snapshot restores into an empty directory, and the worker follows")

    second = scene.controller("n1")
    join_controller(fresh, second)
    fresh.wait(lambda: len(fresh.status()["voters"]) == 2, 120)
    report.check("another controller joins the restored one")
    second.stop_daemon()
    fresh.stop_daemon()


def restored_twice(scene, report):
    """The first restored controller is lost too, and the second has an address of
    its own."""
    first, seal = scene.first, scene.seal
    [node] = scene.cluster.nodes
    before = sandbox(first, "before", node)
    file = scene.snapshot()
    lose(first)
    again = scene.controller("n0", first.address)
    restore(again, file, seal)
    again.start()
    online(again, node)
    lose(again)

    # Eras count seconds, and a restore takes longer than one.
    moved = scene.controller("n1")
    restore(moved, file, seal, "--endpoint", moved.address)
    moved.start()
    worker = scene.cluster.workers[0]
    scene.cluster.stop(0)
    offline(
        first,
        *("node", "controllers", moved.address, "--state-dir", worker.root),
    )
    scene.cluster.session = moved
    scene.cluster.start(0, expect_online=False)
    online(moved, node)
    kept(moved, before)
    report.check("a snapshot restores twice, and at another address the second time")
    moved.stop_daemon()


def other_controller(scene, report):
    """Restore on the host of the second of three controllers, whose sandbox and
    volume stay, while the other two start again as they were."""
    seal = scene.seal
    first, second, third = scene.controllers
    node = own_node(second)
    leader = scene.controllers.leader()
    online(leader, node)
    before = sandbox(leader, "stays", node, volume=True)
    file = scene.snapshot()
    for controller in scene.controllers:
        controller.stop_daemon()

    refused = restore(second, file, seal, expected=FAILURE)
    assert "--replace" in refused, refused
    restored = restore(second, file, seal, "--replace")
    assert restored["node"] == node, restored
    second.daemon_args += ("--seal-file", seal)
    second.start()
    second.wait(second.unsealed, 60)
    online(second, node)
    kept(second, before, volume=True)
    assert second.status()["voters"] == [second.status()["member"]]
    report.check("a restore on another controller's host keeps its sandbox and volume")

    # Two of the old three are a quorum of the old group.
    old = [first, third]
    logs = [controller.report_dir / "old.log" for controller in old]
    daemons = []
    for controller, log in zip(old, logs, strict=True):
        with log.open("wb") as output:
            daemons.append(
                subprocess.Popen(
                    [
                        *(controller.capsid, "--socket", controller.socket_path),
                        *("daemon", "--state-dir", controller.root),
                        *("--guest-assets", controller.guest_assets),
                        *controller.daemon_args,
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=output,
                    stderr=output,
                    env=controller.environment,
                )
            )
    try:
        wait_until(
            lambda: all(daemon.poll() is not None for daemon in daemons),
            120,
            0.5,
            description="the end of the old controllers",
        )
    finally:
        for daemon in daemons:
            if daemon.poll() is None:
                daemon.kill()
                daemon.wait()
    for log in logs:
        assert GONE in log.read_text(), log
    refused_start(first, GONE)
    kept(second, before, volume=True)
    report.check("controllers from before the restore stop, and say why")

    for controller in old:
        rejoin(second, controller)
    second.wait(lambda: len(second.status()["voters"]) == 3, 120)
    report.check("they join the restored controller again")


def rejoin(leader, controller):
    """Bring the host of a controller that the cluster lost back as another one."""
    grant = controller.root.parent / f"{controller.root.name}-again.json"
    leader.command("cluster", "token", "--role", "controller", "--output", grant)
    argv = (
        *("node", "join-controller", "--state-dir", controller.root),
        *("--enrollment-file", grant, "--address", controller.address),
        *("--api-listen", controller.api),
    )
    refused = offline(controller, *argv, expected=FAILURE)
    assert "--replace" in refused, refused

    def joined():
        try:
            offline(controller, *argv, "--replace")
        except AssertionError as error:
            # The change of membership that let the previous one in may still settle.
            if "undergoing a configuration change" in str(error):
                return False
            raise
        return True

    leader.wait(joined, 60, 1, description=f"{controller.root.name} to join")
    controller.start()


def survivor(scene, report):
    """Two of three controllers are gone, and the third has an entry that they
    never got. Then their hosts come back with what ran on them."""
    controllers = list(scene.controllers)
    nodes = {controller.root: own_node(controller) for controller in controllers}
    leader = scene.controllers.leader()
    for node in nodes.values():
        online(leader, node)
    before = {
        node: sandbox(leader, f"on-{index}", node, volume=True)
        for index, node in enumerate(nodes.values())
    }
    leader.json("secret", "put", "committed", input="on all three")
    others = [controller for controller in controllers if controller is not leader]
    for controller in others:
        lose(controller)
    # The leader keeps the entry in its log and gives up on its quorum.
    leader.execute("secret", "put", "newest", input="on one", expected=None)
    wait_until(lambda: not leader.running, 120, 0.5, description="its end")

    said = offline(leader, "cluster", "rebuild", "--state-dir", leader.root)
    assert not said["done"] and said["last"] > said["applied"], said
    rebuilt = offline(leader, "cluster", "rebuild", "--state-dir", leader.root, "--yes")
    assert rebuilt["done"] and rebuilt["last"] == said["last"], (said, rebuilt)
    leader.start()
    leader.wait(leader.unsealed, 60)
    assert leader.status()["voters"] == [rebuilt["member"]], leader.status()
    names = {secret["name"] for secret in leader.json("secret", "ls")}
    assert names == {"committed", "newest"}, names
    own = nodes[leader.root]
    online(leader, own)
    kept(leader, before[own], volume=True)
    report.check("one controller of three goes on alone with everything it had")

    supervisors = {
        controller.root: running(controller, before[nodes[controller.root]])
        for controller in others
    }
    for controller in others:
        rejoin(leader, controller)
        node = nodes[controller.root]
        online(leader, node)
        kept(leader, before[node], volume=True)
        assert process(supervisors[controller.root]), "the sandbox restarted"
    leader.wait(lambda: len(leader.status()["voters"]) == 3, 120)
    report.check("the hosts of the others join again and keep what runs on them")


def running(session, instance):
    status = session.root / "attempts" / instance["attempt"] / "status.json"
    return json.loads(status.read_bytes())["runtime"]["process"]


def unseen_nodes(scene, report):
    """After the snapshot one worker renews its certificate, one joins, and one
    joins that the restore revokes."""
    first, seal, cluster = scene.first, scene.seal, scene.cluster
    renewed = cluster.workers[0]
    before = sandbox(first, "before", renewed.node)
    file = scene.snapshot()
    cluster.stop(0)
    offline(first, "node", "renew", "--state-dir", renewed.root)
    cluster.start(0)
    cluster.workers += [Worker(scene.root / name, None) for name in ("w1", "w2")]
    for index in (1, 2):
        cluster.join(index)
        cluster.start(index)
    _, joined, unwanted = cluster.nodes
    lost_later = sandbox(first, "after", joined)
    lose(first)

    fresh = scene.controller("n0", first.address)
    restored = restore(fresh, file, seal, "--revoke", unwanted)
    assert unwanted in restored["revoked"], restored
    fresh.start()
    online(fresh, renewed.node)
    kept(fresh, before)
    report.check("a worker that renewed after the snapshot comes back by itself")
    online(fresh, joined)
    status = (
        cluster.workers[1].root / "attempts" / lost_later["attempt"] / "status.json"
    )
    fresh.wait(
        lambda: json.loads(status.read_bytes())["runtime"]["kind"] != "running", 120
    )
    report.check("a worker that joined after the snapshot is adopted")
    nodes = {n["id"]: n["availability"] for n in fresh.json("cluster", "nodes")}
    assert nodes[unwanted] == "revoked", nodes
    report.check("one that the restore revokes stays out")
    fresh.stop_daemon()


def expired(scene, report):
    """A worker is off until its certificate has ended."""
    first, cluster = scene.first, scene.cluster
    [node] = cluster.nodes
    before = sandbox(first, "before", node)
    ttl = first.root / "faults" / "certificate_ttl_ms"
    ttl.parent.mkdir(mode=0o700, exist_ok=True)
    ttl.write_text(str(SHORT_CERTIFICATE_MS))
    cluster.stop(0)
    offline(first, "node", "renew", "--state-dir", cluster.workers[0].root)
    time.sleep(SHORT_CERTIFICATE_MS / 1000 + 2)
    ttl.unlink()
    cluster.start(0, expect_online=False)
    online(first, node)
    kept(first, before)
    report.check("a worker whose certificate ended renews it by itself")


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
    kept(first, before)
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
    online(first, node)
    kept(first, before)
    assert shell(first, "before", "echo reached").strip() == "reached"
    fetched = first.command("bucket", "object", "get", "files", "one", "-")
    assert fetched == "before the restart", fetched
    assert called()
    report.check(
        "a sealed controller carries calls to sandboxes, buckets, and durables"
    )

    cluster.workers.append(Worker(scene.root / "w1", None))
    try:
        cluster.join(1)
    except subprocess.CalledProcessError as error:
        assert "keyring is sealed" in error.stderr, error.stderr
    else:
        raise AssertionError("a sealed controller let a worker join")
    for share in made["shares"][:2]:
        first.command("keyring", "unseal", input=share)
    assert first.unsealed()
    # The file of the join that was refused still works.
    late = cluster.workers[1]
    late.node = join(first, late.root, scene.root / "grant-1.json")
    cluster.start(1)
    report.check("a sealed controller lets no host join until its shares open it")

    scene.snapshot()
    found = files_with(key, scene.root)
    assert not found, found
    report.check("no file of the cluster or its snapshot has the plain key")


# Each case with the controllers and workers it starts from. The controllers' hosts
# run workers of their own only where a case needs them.
CASES = {
    "empty-directory": (empty_directory, {"workers": 1, "worker": False}),
    "restored-twice": (restored_twice, {"workers": 1, "worker": False}),
    "other-controller": (other_controller, {"controllers": 3}),
    "survivor": (survivor, {"controllers": 3}),
    "unseen-nodes": (unseen_nodes, {"workers": 1, "worker": False}),
    "expired": (expired, {"workers": 1, "worker": False}),
    "revoked": (revoked, {"workers": 2, "worker": False}),
    "sealed": (sealed, {"workers": 1, "seal": False}),
}


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout", "app")
    parser.add_argument("--only", action="append", choices=CASES, metavar="CASE")
    args = parser.parse_args()
    with suite(args) as report:
        require_fault_injection(args.capsid)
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
