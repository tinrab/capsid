#!/usr/bin/env python3
"""Lose the leading controller of three during dispatch, rollout, and cleanup.

The controllers' own workers carry a taint, so one enrolled worker runs every
workload but one sandbox, which runs on a controller's host and keeps running
while that controller loses the lead and gets it back. Each fault case pauses the leader at
a named seam, kills it, and checks that a new leader finishes the work without
a duplicate launch or lost cleanup, and that the worker follows it. The killed
controller then restarts as a follower. A bundle that no workload names yet
runs on the worker from the next leader, and a durable sandbox that was
active when the leader died is the one the next leader reaches. A leader cut
off from the others for longer than a write may wait exits, as one whose
database can't be trusted, and follows once it starts again.
Requires a fault-injection build.
"""

import json
import signal
import subprocess
import threading
import uuid

from acceptance_arguments import suite_parser
from acceptance_http import fetch_ready, unused_port
from acceptance_process import process, stop
from acceptance_suite import suite
from cli_session import FAILURE
from cluster_fixture import Cluster, Controllers
from committed_image import commit
from registry_fixture import RegistryFixture
from service_programs import COUNTER, LOOP

HOST_TAINT = "host=controller"
CLOCK_OFFSETS_MS = (0, 3000, -3000)
MIN_HEALTHY_MS = 30000
TICK = "n=0; while :; do n=$((n+1)); echo $n > /tmp/ticks; sleep 1; done"
# Two candidates are left when a leader dies, so this many elections without the
# host winning one is a 1 in 1024 chance.
MAX_ELECTIONS = 10
# How long a leader whose followers stand still may take to exit: a write
# waits 30 seconds for them, and stopping takes the rest.
GIVE_UP_WAIT = 100
# What a controller exits with after a write that went without an answer.
TEMPORARY_FAILURE = 75
WEB = (
    "mkdir -p /tmp/www && echo {body} > /tmp/www/data && "
    "exec /bin/busybox httpd -f -p 8080 -h /tmp/www"
)
READINESS = (
    '[readiness]\nkind = "http"\nport = 8080\npath = "/data"\ninterval_ms = 200\n'
    "timeout_ms = 100\nsuccess_threshold = 1\nfailure_threshold = 3\n"
)


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    failovers = []
    with suite(args, failovers=failovers) as report:
        root = report.root
        registry = RegistryFixture(args.layout)
        report.defer(registry.close)
        # Only the first controller has a seal file; the others unseal from it.
        # And no `--api-listen`: each daemon serves the network API at the
        # address its membership stores, from `cluster init` or
        # `node join-controller`.
        controllers = Controllers(
            report,
            args.capsid,
            args.assets,
            seal=True,
            daemon_args=(
                *("--registry-http-loopback", registry.authority),
                *("--taint", HOST_TAINT),
            ),
        )
        for controller, offset in zip(controllers, CLOCK_OFFSETS_MS, strict=True):
            faults = controller.root / "faults"
            faults.mkdir(mode=0o700)
            # Three hosts' clocks never agree exactly.
            (faults / "clock_offset_ms").write_text(str(offset))
        leader = controllers.leader

        def live_vmms():
            count = 0
            for path in (execution / "attempts").glob("*/status.json"):
                try:
                    value = json.loads(path.read_bytes())
                except FileNotFoundError:
                    continue
                if value.get("runtime", {}).get("kind") == "running" and process(
                    value["runtime"]["process"]
                ):
                    count += 1
            return count

        def definition(name, command, *, kind="job", extra="", tables=""):
            path = root / f"{name}.toml"
            path.write_text(
                f'name = "{name}"\nkind = "{kind}"\n'
                f'image = "{registry.authority}/test/app:latest"\n'
                f'entrypoint = "/bin/sh"\nargv = ["-c", {json.dumps(command)}]\n'
                'user = "0:0"\negress = "none"\n' + extra + "\n"
                "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n\n"
                + tables
            )
            return path

        def inspect(controller, name):
            return controller.json("workload", "inspect", name)

        def pause(name):
            for controller in controllers:
                flag = controller.root / "faults" / name
                flag.with_suffix(".reached").unlink(missing_ok=True)
                flag.touch()

        def release(name):
            for controller in controllers:
                (controller.root / "faults" / name).unlink(missing_ok=True)

        def node_epoch(controller):
            for entry in controller.json("cluster", "nodes"):
                if entry["id"] == node and entry["availability"] == "online":
                    return entry["controller_epoch"]
            return None

        def fail_over(seam=None):
            """Kill the leader, once it reaches `seam` if given, then return the new one."""
            old = leader()
            if seam:
                reached = old.root / "faults" / f"{seam}.reached"
                old.wait(reached.exists, 120)
            before = node_epoch(old)
            term = old.status()["term"]
            old.crash_daemon()
            if seam:
                release(seam)
            new = leader(excluding=old)
            assert new.status()["term"] > term
            # The replicated registry shows the old session until the worker
            # reconnects to the new leader under its new controller epoch.
            epoch = new.wait(
                lambda: (value := node_epoch(new)) != before and value, 120
            )
            failovers.append(
                {
                    "seam": seam,
                    "old_member": status_member[old.root],
                    "new_member": status_member[new.root],
                    "node_epoch_before": before,
                    "node_epoch_after": epoch,
                }
            )
            return old, new

        def rejoin(old, new):
            """Restart a killed leader and check that it follows the new one."""
            old.start()
            old.wait(
                lambda: (
                    (value := old.status())["role"] == "follower"
                    and value["leader"] == status_member[new.root]
                ),
                60,
            )
            assert leader() is new
            old.wait(old.unsealed, 60)

        status_member = {}
        controllers.up()
        image = f"{registry.authority}/test/app:latest"
        for controller in controllers:
            status_member[controller.root] = controller.status()["member"]
        report.check("three controllers form one group")

        for controller in controllers:
            controller.wait(controller.unsealed, 60)
        report.check("controllers without a seal file unseal from a peer")

        current = leader()
        follower = controllers.followers()[0]
        read = follower.execute("--json", "workload", "ls")
        assert "may be stale" in read.stderr, read.stderr
        refused = follower.execute(
            "deploy", "-d", definition("refused", "exit 0"), expected=FAILURE
        )
        assert "not the leader" in refused.stderr, refused.stderr
        assert f"the leader is {current.address}" in refused.stderr, refused.stderr
        assert current.json("workload", "ls") == []
        report.check("follower reads warn and writes name the leader")

        # The credentials list every controller's network API, followers first,
        # so a change starts at a follower.
        credentials = controllers.credentials("ha", root / "ha-credentials.json")

        with_token = current.with_credentials(credentials).command

        def projects(controller):
            return {project["name"] for project in controller.json("project", "ls")}

        with_token("project", "create", "before-failover")
        assert "before-failover" in projects(current)
        report.check(
            "a change sent to a follower over the network api reaches the leader"
        )

        # A context made from credentials that name one controller learns
        # the others from `whoami`.
        single = root / "single-credentials.json"
        known = follower.json("whoami")["controller"]
        current.command(
            *("token", "create", "single", "--role", "cluster-admin"),
            *("--on", "cluster", "--credentials", single),
            *("--server", f"{known}={follower.api}"),
        )
        config = root / "client-config"
        config.mkdir(mode=0o700)
        context_env = {**current.environment, "CAPSID_CONFIG_DIR": str(config)}
        context_env.pop("CAPSID_CREDENTIALS", None)

        def in_context(*argv):
            return subprocess.run(
                [current.capsid, "--context", "ha", *map(str, argv)],
                capture_output=True,
                text=True,
                check=True,
                timeout=60,
                env=context_env,
            )

        subprocess.run(
            [current.capsid, "context", "add", "ha", "--credentials", single],
            capture_output=True,
            check=True,
            timeout=30,
            env=context_env,
        )
        endpoints = json.loads(in_context("--json", "whoami").stdout)["api_endpoints"]
        assert sorted(endpoint["address"] for endpoint in endpoints) == sorted(
            controller.api for controller in controllers
        ), endpoints
        kept = json.loads(next((config / "credentials").glob("*.json")).read_text())
        assert len(kept["servers"]) == 3, kept["servers"]
        report.check(
            "controllers store their api addresses and whoami refreshes a context"
        )

        current = leader()
        cluster = Cluster(report, current, 1, cpus=None)
        execution = cluster.workers[0].root
        report.defer(controllers.remove_everything)

        @report.defer
        def clear_faults():
            for controller in controllers:
                for flag in (controller.root / "faults").iterdir():
                    flag.unlink()

        [node] = cluster.up()
        current.wait(lambda: node_epoch(current), 60)
        # Warm the worker's image cache so the paused run below is the only one.
        current.command("deploy", definition("job", COUNTER), timeout=300)
        # A paused leader stops serving artifacts, so followers must hold the
        # image before the pause or the new leader has nothing to dispatch.
        current.wait(
            lambda: all(
                any((controller.root / "images").glob("*/prepared.json"))
                for controller in controllers
            ),
            120,
        )
        current.wait(lambda: current.json("identity", "jwks")["keys"], 60)
        published = current.json("identity", "jwks")
        pause("workload_created")
        # Every controller pauses at the seam, so the deploy goes to whichever
        # leads now: a slow host may have elected another since the warm-up.
        current = leader()
        current.command("deploy", "-d", definition("dispatch", COUNTER + "sleep 5"))
        old, current = fail_over("workload_created")
        assert current.json("identity", "jwks") == published
        report.check("the new leader publishes the same identity keys")
        with_token("project", "create", "after-failover")
        assert "after-failover" in projects(current)
        report.check(
            "a token created before the leader died works against the new leader"
        )
        result = current.json("workload", "wait", "dispatch", timeout=300)
        assert result["attempts"] == 1, result
        assert result["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
        logs = current.command("logs", inspect(current, "dispatch")["instance"]["id"])
        assert "attempt-1" in logs and "attempt-2" not in logs, logs
        rejoin(old, current)
        assert inspect(current, "dispatch")["job"]["attempts"] == 1
        report.check("job dispatch survives leader loss with one execution")
        report.check("restarted leader follows without dispatching")

        current.command("deploy", definition("service", LOOP, kind="service"))
        before = inspect(current, "service")
        pause("rollout_before_create")
        current.command(
            "deploy",
            "-d",
            definition("service", "echo v2; " + LOOP, kind="service"),
        )
        old, current = fail_over("rollout_before_create")

        def rolled():
            value = inspect(current, "service")
            replica = value["workload"]["replicas"][0]
            phase = (replica.get("rollout") or {}).get("phase", {})
            return (
                value
                if phase.get("kind") == "succeeded"
                and replica["revision"] == value["workload"]["revision"]
                and value["workload"]["revision"] != before["workload"]["revision"]
                and value["instance"]["observed"]["kind"] == "running"
                else None
            )

        after = current.wait(rolled, 180)
        current.wait(lambda: live_vmms() == 1, 60)
        assert after["instance"]["id"] != before["instance"]["id"]
        rejoin(old, current)
        assert live_vmms() == 1
        report.check("rollout survives leader loss with one candidate and old removed")

        # The candidate has been ready for part of `min_healthy_ms` when its
        # leader dies, and the next leader counts on from there.
        settled = after["workload"]["revision"]
        current.command(
            "deploy",
            "-d",
            definition(
                "service",
                "echo v3; " + LOOP,
                kind="service",
                tables=f"[update]\nmin_healthy_ms = {MIN_HEALTHY_MS}\n",
            ),
        )

        def healthy_since(controller):
            replica = inspect(controller, "service")["workload"]["replicas"][0]
            phase = (replica.get("rollout") or {}).get("phase", {})
            if phase.get("kind") != "starting" or not phase.get("ready_since"):
                return None
            return {key: phase[key] for key in ("ready_since", "deadline")}

        since = current.wait(lambda: healthy_since(current), 120)
        old, current = fail_over()
        assert current.wait(lambda: healthy_since(current), 60) == since
        before = {"workload": {"revision": settled}}
        current.wait(rolled, 120)
        current.wait(lambda: live_vmms() == 1, 60)
        rejoin(old, current)
        report.check("a rollout keeps its healthy time and deadline under a new leader")

        # The only worker that may run the service drains, so the drain waits.
        current.command("cluster", "drain", node, "--timeout", "600s", "-d")
        draining = current.json("cluster", "drain-status", node)
        assert draining["phase"] != "drained", draining
        old, current = fail_over()
        continued = current.json("cluster", "drain-status", node)
        assert continued["policy"] == draining["policy"], (draining, continued)
        assert continued["phase"] != "drained", continued
        current.command("cluster", "resume", node)
        assert inspect(current, "service")["instance"]["observed"]["kind"] == "running"
        rejoin(old, current)
        report.check("a drain keeps its deadline under a new leader")

        pause("workload_deleting")
        removal = subprocess.Popen(
            [
                str(current.capsid),
                "--socket",
                str(current.socket_path),
                "workload",
                "rm",
                "service",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=current.environment,
        )
        old, current = fail_over("workload_deleting")
        removal.wait(timeout=30)
        current.wait(
            lambda: all(
                entry["name"] != "service" for entry in current.json("workload", "ls")
            ),
            180,
        )
        current.wait(lambda: live_vmms() == 0 or None, 60)
        rejoin(old, current)
        report.check("cleanup survives leader loss and finishes on the new leader")
        report.check("worker follows each new leader with a new session epoch")

        # A bundle that no workload names yet runs on the worker from whichever
        # controller leads next.
        current = leader()
        content = root / "bundle"
        content.mkdir()
        (content / "value").write_text("bundled\n")
        pushed = current.json("bundle", "import", content)["id"]
        mount = f'[[bundles]]\nbundle = "{pushed}"\ntarget = "/tmp/bundle"\n'

        held = [controller for controller in controllers if controller is not current]
        current.wait(
            lambda: all(
                (controller.root / "bundles" / pushed.split(":", 1)[-1]).is_file()
                for controller in held
            ),
            180,
        )
        old = current
        old.crash_daemon()
        current = leader(excluding=old)
        current.command(
            "deploy",
            definition("artifacts-after", "cat /tmp/bundle/value", tables=mount),
            timeout=300,
        )
        result = current.json("workload", "wait", "artifacts-after", timeout=300)
        assert result["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
        logs = current.command(
            "logs", inspect(current, "artifacts-after")["instance"]["id"]
        )
        assert logs.split() == ["bundled"], logs
        rejoin(old, current)
        report.check("an unnamed bundle runs from the new leader")

        # A durable sandbox activated before the leader dies is the one the
        # next leader reaches, and the next leader stops it when it goes idle.
        # A class has no entrypoint, so its image is committed from a sandbox
        # whose command is the shell rather than the base image's echo. A
        # commit extends a source archive in the leader's own cache, which an
        # import puts there.
        current.import_image(args.layout, "base")
        current.command(
            "run",
            "-d",
            "--node",
            node,
            "--name",
            "source",
            "--user",
            "0:0",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--egress",
            "none",
            "--entrypoint",
            "/bin/sh",
            "base",
            "--",
            "-c",
            "sleep 600",
            timeout=300,
        )
        commit(current, "source", "prepared")
        current.command("stop", "source", timeout=120)
        current.command("rm", "source", timeout=120)
        rooms = root / "rooms.toml"
        rooms.write_text(
            'name = "rooms"\nimage = "prepared"\nport = 8080\nidle_ms = 15000\n'
            'egress = "none"\nargv = ["/bin/sh", "-c", "sleep 600"]\n'
            f'[placement]\nnode = "{node}"\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
        )
        current.json("durable", "class", "create", rooms)
        warm = root / "warm.toml"
        warm.write_text(
            'name = "warm"\nimage = "prepared"\nmax_total = 3\negress = "none"\n'
            'argv = ["/bin/sh", "-c", "sleep 600"]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
        )
        first = current.json("durable", "activate", "rooms/r1", timeout=300)
        prepared = current.json("image", "inspect", "prepared")["preparation"]
        digest = prepared["state"]["image"]["id"].removeprefix("sha256:")
        current.wait(
            lambda: all(
                (controller.root / "images" / digest / "prepared.json").is_file()
                for controller in controllers
            ),
            60,
        )
        old = current
        old.crash_daemon()
        current = leader(excluding=old)

        def named():
            return {entry["name"] for entry in current.json("image", "ls")}

        current.wait(lambda: {"base", "prepared"} <= named(), 30)
        current.command("pool", "deploy", warm)
        report.check("an image committed on the old leader has its name on the new one")
        again = current.json("durable", "activate", "rooms/r1", timeout=300)
        assert again["instance"]["id"] == first["instance"]["id"], (first, again)
        current.wait(
            lambda: (
                current.json("durable", "inspect", "rooms/r1")["durable"]["state"]
                == "stopped"
                or None
            ),
            180,
        )
        current.json("durable", "rm", "rooms/r1", "--yes")
        current.wait(lambda: current.json("durable", "ls", "rooms") == [], 180)
        current.json("durable", "class", "rm", "rooms")
        rejoin(old, current)
        report.check("a durable sandbox serves from the new leader and stops when idle")

        current.wait(
            lambda: current.json("pool", "inspect", "warm")["counts"]["ready"] == 1, 180
        )
        unreported = execution / "faults" / "lease_unreported"
        unreported.parent.mkdir(exist_ok=True)
        unreported.touch()
        request = str(uuid.uuid4())
        claim = ("pool", "claim", "warm", "--request-id", request, "--lease", "10m")
        asked = threading.Thread(
            target=current.execute,
            args=claim,
            kwargs={"expected": None},
            daemon=True,
        )
        asked.start()
        current.wait(unreported.with_suffix(".reached").exists, 60)
        reserved = current.json("pool", "lease", request)
        assert reserved["state"]["kind"] == "reserved", reserved
        old, current = fail_over()
        unreported.unlink()
        claimed = current.json(*claim, timeout=120)
        assert claimed["id"] == reserved["id"], (reserved, claimed)
        assert claimed["state"]["selection"] == reserved["state"]["selection"]
        rejoin(old, current)
        report.check(
            "a claim the old leader reserved gets its sandbox from the new one"
        )
        sandbox = claimed["state"]["selection"]["instance"]
        current.command("exec", sandbox, "--", "/bin/sh", "-c", "echo mine > /tmp/mark")
        old, current = fail_over()
        assert current.json(*claim, timeout=120)["state"] == claimed["state"]
        mark = current.command("exec", sandbox, "--", "/bin/sh", "-c", "cat /tmp/mark")
        assert mark.strip() == "mine", mark
        current.json("pool", "renew", request)
        current.json("pool", "release", request)
        current.command("pool", "rm", "warm")
        rejoin(old, current)
        current.wait(lambda: current.json("pool", "ls") == [], 120)
        report.check("a claimed sandbox stays with its caller under a new leader")

        # A checkpoint exported to the controllers forks from the next leader.
        current.command(
            "run",
            "-d",
            "--node",
            node,
            "--name",
            "saved",
            "--user",
            "0:0",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--egress",
            "none",
            "--entrypoint",
            "/bin/sh",
            image,
            "--",
            "-c",
            "echo checkpointed > /saved; sleep 600",
            timeout=300,
        )
        current.wait(
            lambda: (
                current.json("inspect", "saved")["observed"]["kind"] == "running"
                or None
            ),
            120,
        )
        saved = current.json(
            "checkpoint", "create", "saved", "--name", "saved", timeout=300
        )
        current.json("checkpoint", "export", "saved", timeout=600)
        held = [controller for controller in controllers if controller is not current]
        current.wait(
            lambda: all(
                (
                    controller.root / "checkpoints" / saved["id"] / "manifest.json"
                ).is_file()
                for controller in held
            ),
            180,
        )
        old = current
        old.crash_daemon()
        current = leader(excluding=old)
        current.command(
            "checkpoint",
            "fork",
            "saved",
            "--name",
            "forked",
            "--node",
            node,
            timeout=300,
        )
        forked = current.command(
            "exec", "forked", "--", "/bin/sh", "-c", "cat /saved", timeout=60
        )
        assert forked.split() == ["checkpointed"], forked
        for name in ("forked", "saved"):
            current.command("stop", name, timeout=120)
        current.command("rm", "forked", timeout=120)
        current.command("checkpoint", "rm", "saved", timeout=120)
        current.command("rm", "saved", timeout=120)
        rejoin(old, current)
        report.check("an exported checkpoint forks from the new leader")

        # A volume backup that reached every controller restores from the
        # next leader.
        current = leader()
        current.command(
            "volume", "create", "kept", "--node", node, "--size", "32MiB", timeout=300
        )
        current.command(
            "run",
            "-d",
            "--node",
            node,
            "--name",
            "writer",
            "--user",
            "0:0",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--egress",
            "none",
            "--mount",
            "volume=kept,target=/data",
            "--entrypoint",
            "/bin/sh",
            image,
            "--",
            "-c",
            "sleep 600",
            timeout=300,
        )

        def writer_running():
            return current.json("inspect", "writer")["observed"]["kind"] == "running"

        current.wait(lambda: writer_running() or None, 120)

        def write(text):
            current.command(
                "exec",
                "writer",
                "--",
                "/bin/sh",
                "-c",
                f"echo {text} > /data/marker",
                timeout=60,
            )

        write("backed-up")
        backup = current.json("volume", "backup", "create", "kept", timeout=300)
        held = [controller for controller in controllers if controller is not current]
        current.wait(
            lambda: all(
                (
                    controller.root / "volume-backups" / backup["id"] / "manifest.json"
                ).is_file()
                for controller in held
            ),
            180,
        )
        current = leader()
        write("changed")
        current.command("stop", "writer", timeout=120)
        old = current
        old.crash_daemon()
        current = leader(excluding=old)
        current.command(
            "volume", "restore", "kept", "--backup", backup["id"], timeout=300
        )
        current.command("start", "writer", timeout=300)
        current.wait(lambda: writer_running() or None, 120)
        restored = current.command(
            "exec", "writer", "--", "/bin/sh", "-c", "cat /data/marker", timeout=60
        )
        assert restored.split() == ["backed-up"], restored
        current.command("stop", "writer", timeout=120)
        current.command("rm", "writer", timeout=120)
        current.command("volume", "rm", "kept", "--yes", timeout=300)
        current.command("volume", "backup", "rm", backup["id"], timeout=120)
        rejoin(old, current)
        report.check("a volume backup restores from the new leader")

        # A purge one leader started finishes on the next.
        current = leader()
        tenant = ("--project", "before-failover")
        current.command(
            *tenant,
            "run",
            "-d",
            "--node",
            node,
            "--name",
            "doomed",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--egress",
            "none",
            "--entrypoint",
            "/bin/sh",
            image,
            "--",
            "-c",
            "sleep 600",
            timeout=300,
        )
        current.wait(
            lambda: (
                current.json(*tenant, "inspect", "doomed")["observed"]["kind"]
                == "running"
                or None
            ),
            120,
        )
        current.command(*tenant, "ledger", "create", "doomed-events")
        current.command("project", "rm", "before-failover", "--purge", "--yes", "-d")
        old = current
        old.crash_daemon()
        current = leader(excluding=old)
        current.wait(lambda: "before-failover" not in projects(current) or None, 300)
        leftover = [
            entry
            for entry in current.json("--all-projects", "ps")
            if "doomed" in json.dumps(entry)
        ]
        assert not leftover, leftover
        rejoin(old, current)
        report.check("a purge one leader started finishes on the next")

        host = leader()
        host_node = host.json("whoami")["controller"]
        host.command(
            "run",
            "-d",
            "--node",
            host_node,
            "--tolerate",
            HOST_TAINT,
            "--name",
            "resident",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--egress",
            "none",
            "--entrypoint",
            "/bin/sh",
            image,
            "--",
            "-c",
            TICK,
            timeout=300,
        )

        def resident(controller):
            value = controller.json("inspect", "resident")
            return value["observed"]["kind"] == "running" and value

        def ticks(controller):
            return int(
                controller.command("exec", "resident", "--", "cat", "/tmp/ticks")
            )

        placed = host.wait(lambda: resident(host), 120)
        assert placed["worker"] == host_node, placed
        host.wait(lambda: (host.root / "attempts" / placed["attempt"]).exists(), 30)
        host.remember()
        before = host.wait(lambda: ticks(host), 60, ignored=(AssertionError,))
        # The host's controller and worker die together; its VM does not.
        host.crash_daemon()
        current = leader(excluding=host)
        rejoin(host, current)

        def counting(controller, past):
            return (value := ticks(controller)) > past and value

        after = current.wait(
            lambda: counting(current, before), 120, ignored=(AssertionError,)
        )
        assert resident(current)["attempt"] == placed["attempt"]
        for _ in range(MAX_ELECTIONS):
            if current is host:
                break
            old = current
            old.crash_daemon()
            current = leader(excluding=old)
            rejoin(old, current)
        assert current is host, "the host's controller never led again"
        host.wait(lambda: counting(host, after), 120, ignored=(AssertionError,))
        assert resident(host)["attempt"] == placed["attempt"]
        host.command("stop", "resident", timeout=120)
        host.command("rm", "resident", timeout=120)
        host.processes_gone(60)
        report.check(
            "a sandbox on a controller's host runs on while it loses and regains the lead"
        )

        port, public = unused_port(), unused_port()

        def web(body):
            return definition(
                "web",
                WEB.format(body=body),
                kind="service",
                extra=f'published_ports = ["127.0.0.1:{port}:8080"]',
                tables=READINESS,
            )

        current.command("deploy", web("one"), timeout=300)
        report.defer(stop, serve_proxy(current, root, report.directory, public), 30)
        current.wait(lambda: fetch_ready(public) == b"one\n", 120)
        old = leader()
        old.crash_daemon()
        # Published traffic does not pass through any controller.
        assert fetch_ready(public) == b"one\n"
        current = leader(excluding=old)
        assert fetch_ready(public) == b"one\n"
        # Every controller here shares one host, so the old leader's
        # publisher holds the declared port until it rejoins and withdraws.
        rejoin(old, current)
        current.command("deploy", web("two"), timeout=300)
        current.wait(lambda: fetch_ready(public) == b"two\n", 120)
        assert fetch_ready(port) == b"two\n"
        report.check("published service keeps serving and proxy follows the new leader")

        # The worker's heartbeats keep a write pending on the leader while the
        # others stand still.
        old = leader()
        others = [controller for controller in controllers if controller is not old]
        for other in others:
            other.daemon.send_signal(signal.SIGSTOP)
        try:
            exited = old.daemon.wait(timeout=GIVE_UP_WAIT)
        finally:
            for other in others:
                other.daemon.send_signal(signal.SIGCONT)
        assert exited == TEMPORARY_FAILURE, exited
        current = leader(excluding=old)
        rejoin(old, current)
        assert fetch_ready(public) == b"two\n"
        report.check("a leader whose write went unanswered exits and follows again")

        for workload in current.json("workload", "ls"):
            current.command("workload", "rm", workload["id"])
        current.wait(lambda: current.json("ps") == [], 120)
        current.wait(lambda: live_vmms() == 0, 60)
        report.check("every instance is removed, and no VM is left")
        report.succeed()


def serve_proxy(controller, root, report_dir, public):
    """Enroll a service proxy and publish `web` on `public`."""
    state = root / "proxy"
    grant = root / "proxy.json"
    controller.command("cluster", "token", "--role", "proxy", "--output", grant)
    subprocess.run(
        [
            controller.capsid,
            "--json",
            "proxy",
            "join",
            "--state-dir",
            state,
            "--enrollment-file",
            grant,
        ],
        capture_output=True,
        check=True,
        timeout=15,
        env=controller.environment,
    )
    with (report_dir / "proxy.log").open("wb") as output:
        return subprocess.Popen(
            [
                controller.capsid,
                "proxy",
                "serve",
                "--state-dir",
                state,
                "--service",
                "web",
                "--publish",
                f"127.0.0.1:{public}:8080",
            ],
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=output,
            env=controller.environment,
        )


if __name__ == "__main__":
    main()
