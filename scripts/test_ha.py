#!/usr/bin/env python3
"""Lose the leading controller of three during dispatch, rollout, and cleanup.

One enrolled worker runs every workload. Each fault case pauses the leader at
a named seam, kills it, and checks that a new leader finishes the work without
a duplicate launch or lost cleanup, and that the worker follows it. The killed
controller then restarts as a follower. A bundle that no workload names yet
and a template captured on the worker run on the worker from the next leader.
Requires a fault-injection build.
"""

import json
import shutil
import socket
import subprocess
import sys
import traceback
from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_http import fetch_ready, unused_port
from acceptance_process import process, remember
from acceptance_report import Report
from cli_session import CliSession
from cluster_fixture import free_endpoint, join, start_worker
from host_prerequisites import block, prerequisites
from registry_fixture import RegistryFixture

REPO = Path(__file__).resolve().parent.parent
COUNTER = 'n=0; if [ -e /tmp/count ]; then n=$(cat /tmp/count); fi; n=$((n+1)); echo "$n" > /tmp/count; echo "attempt-$n"; '
LOOP = "while :; do sleep 1; done"
WEB = (
    "mkdir -p /tmp/www && echo {body} > /tmp/www/data && "
    "exec /bin/busybox httpd -f -p 8080 -h /tmp/www"
)
READINESS = (
    '[readiness]\nkind = "http"\nport = 8080\npath = "/data"\ninterval_ms = 200\n'
    "timeout_ms = 100\nsuccess_threshold = 1\nfailure_threshold = 3\n"
)


def listening(endpoint):
    host, port = endpoint.rsplit(":", 1)
    with socket.socket() as probe:
        return probe.connect_ex((host, int(port))) == 0


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, args.report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="capsid-ha-", default_dir="/var/tmp"))
    registry = RegistryFixture(REPO / "fixtures/oci/hello")
    # Only the first controller has a seal file; the others unseal from it.
    seal = root / "seal.key"
    subprocess.run(
        [args.capsid, "keyring", "keygen", "--output", seal],
        capture_output=True,
        check=True,
        timeout=10,
    )
    controllers = []
    for index in range(3):
        state = root / f"c{index}"
        state.mkdir(mode=0o700)
        (state / "faults").mkdir(mode=0o700)
        report = args.report_dir / f"c{index}"
        report.mkdir(mode=0o700)
        api = free_endpoint()
        controller = CliSession(
            args.capsid,
            state,
            report,
            args.diagnostic_unjailed,
            args.assets,
            # No `--api-listen`: each daemon serves the network API at the
            # address its membership stores, from `cluster init` or
            # `node join-controller`.
            daemon_args=(
                "--registry-http-loopback",
                registry.authority,
                *(("--seal-file", seal) if index == 0 else ()),
            ),
        )
        controller.address = free_endpoint()
        controller.api = api
        controllers.append(controller)
    execution = root / "w"
    worker = proxy = None
    identities, failovers = {}, []
    clean = False
    report = Report(
        args.report_dir,
        capsid=controllers[0].capsid,
        failovers=failovers,
        guest_assets=json.loads(args.assets.read_bytes()),
    )
    checked = report.checked

    def running(controller):
        return controller.daemon is not None and controller.daemon.poll() is None

    def status(controller):
        return controller.json("cluster", "controllers")

    def leader(excluding=None):
        def find():
            for controller in controllers:
                if controller is excluding or not running(controller):
                    continue
                try:
                    if status(controller)["role"] == "leader":
                        return controller
                except AssertionError:
                    continue
            return None

        return wait(find, 60)

    def wait(predicate, timeout=60):
        alive = next(controller for controller in controllers if running(controller))
        return alive.wait(predicate, timeout)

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
            '[placement]\nmode = "cluster"\n\n' + tables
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

    def fail_over(seam):
        """Kill the leader once it reaches `seam`, then return the new leader."""
        old = leader()
        reached = old.root / "faults" / f"{seam}.reached"
        old.wait(reached.exists, 120)
        before = node_epoch(old)
        term = status(old)["term"]
        old.crash_daemon()
        release(seam)
        new = leader(excluding=old)
        assert status(new)["term"] > term
        # The replicated registry shows the old session until the worker
        # reconnects to the new leader under its new controller epoch.
        epoch = wait(lambda: (value := node_epoch(new)) != before and value, 120)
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

    def unsealed(controller):
        return not controller.json("keyring", "inspect")["sealed"]

    def rejoin(old, new):
        """Restart a killed leader and check that it follows the new one."""
        old.start()
        old.wait(
            lambda: (
                (value := status(old))["role"] == "follower"
                and value["leader"] == status_member[new.root]
            ),
            60,
        )
        assert leader() is new
        old.wait(lambda: unsealed(old), 60)

    status_member = {}
    try:
        first = controllers[0]
        first.start()
        first.command(
            "cluster", "init", "--endpoint", first.address, "--api-listen", first.api
        )
        image = f"{registry.authority}/test/app:latest"
        for controller in controllers[1:]:
            enrollment = root / f"{controller.root.name}.json"
            first.command(
                "cluster", "token", "--role", "controller", "--output", enrollment
            )
            subprocess.run(
                [
                    controller.capsid,
                    "node",
                    "join-controller",
                    "--state-dir",
                    controller.root,
                    "--enrollment-file",
                    enrollment,
                    "--address",
                    controller.address,
                    "--api-listen",
                    controller.api,
                ],
                capture_output=True,
                check=True,
                timeout=30,
                env=controller.environment,
            )
            controller.start()
        first.wait(lambda: len(status(first)["voters"]) == 3, 120)
        for controller in controllers:
            status_member[controller.root] = status(controller)["member"]
        checked("three_controllers_form_one_group")

        for controller in controllers:
            controller.wait(lambda controller=controller: unsealed(controller), 60)
        checked("controllers_without_a_seal_file_unseal_from_a_peer")

        current = leader()
        follower = next(c for c in controllers if c is not current)
        read = follower.execute("--json", "workload", "ls")
        assert "may be stale" in read.stderr, read.stderr
        refused = follower.execute(
            "deploy", "-d", definition("refused", "exit 0"), expected=1
        )
        assert "not the leader" in refused.stderr, refused.stderr
        assert f"the leader is {current.address}" in refused.stderr, refused.stderr
        assert current.json("workload", "ls") == []
        checked("follower_reads_warn_and_writes_name_the_leader")

        # A cluster token whose credentials list every controller's network
        # API, followers first, so a change starts at a follower.
        servers = []
        for controller in sorted(controllers, key=lambda c: c is current):
            current.wait(lambda: listening(controller.api), 30)
            node = controller.json("whoami")["controller"]
            servers += ["--server", f"{node}={controller.api}"]
        credentials = root / "ha-credentials.json"
        current.command(
            "token",
            "create",
            "ha",
            "--role",
            "cluster-admin",
            "--on",
            "cluster",
            "--credentials",
            credentials,
            *servers,
        )

        with_token = current.with_credentials(credentials).command

        def projects(controller):
            return {project["name"] for project in controller.json("project", "ls")}

        with_token("project", "create", "before-failover")
        assert "before-failover" in projects(current)
        checked("a_change_sent_to_a_follower_over_the_network_api_reaches_the_leader")

        # A context made from credentials that name one controller learns
        # the others from `whoami`.
        single = root / "single-credentials.json"
        current.command(
            "token",
            "create",
            "single",
            "--role",
            "cluster-admin",
            "--on",
            "cluster",
            "--credentials",
            single,
            *servers[:2],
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
        checked("controllers_store_their_api_addresses_and_whoami_refreshes_a_context")

        worker, node = enroll(
            first,
            root,
            execution,
            args.report_dir,
            diagnostic_unjailed=args.diagnostic_unjailed,
        )
        first.wait(lambda: node_epoch(first), 60)

        current = leader()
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
        current.command("deploy", "-d", definition("dispatch", COUNTER + "sleep 5"))
        old, current = fail_over("workload_created")
        assert current.json("identity", "jwks") == published
        checked("the_new_leader_publishes_the_same_identity_keys")
        with_token("project", "create", "after-failover")
        assert "after-failover" in projects(current)
        checked("a_token_created_before_the_leader_died_works_against_the_new_leader")
        result = current.json("workload", "wait", "dispatch", timeout=300)
        remember(execution, identities, ("attempts",))
        assert result["attempts"] == 1, result
        assert result["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
        logs = current.command("logs", inspect(current, "dispatch")["instance"]["id"])
        assert "attempt-1" in logs and "attempt-2" not in logs, logs
        rejoin(old, current)
        assert inspect(current, "dispatch")["job"]["attempts"] == 1
        checked("job_dispatch_survives_leader_loss_with_one_execution")
        checked("restarted_leader_follows_without_dispatching")

        current.command("deploy", definition("service", LOOP, kind="service"))
        remember(execution, identities, ("attempts",))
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
        remember(execution, identities, ("attempts",))
        current.wait(lambda: live_vmms() == 1, 60)
        assert after["instance"]["id"] != before["instance"]["id"]
        rejoin(old, current)
        assert live_vmms() == 1
        checked("rollout_survives_leader_loss_with_one_candidate_and_old_removed")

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
        checked("cleanup_survives_leader_loss_and_finishes_on_the_new_leader")
        checked("worker_follows_each_new_leader_with_a_new_session_epoch")

        # A template captured on the worker and a bundle that no workload
        # names yet run on the worker from whichever controller leads next.
        current = leader()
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
            image,
            "--",
            "-c",
            "echo prepared > /prepared; sleep 600",
            timeout=300,
        )
        current.wait(
            lambda: (
                current.json("inspect", "source")["observed"]["kind"] == "running"
                or None
            ),
            120,
        )
        current.command("stop", "source", timeout=120)
        template = current.json(
            "template", "create", "prepared", "--from", "source", timeout=300
        )
        current.command("rm", "source", timeout=120)
        content = root / "bundle"
        content.mkdir()
        (content / "value").write_text("bundled\n")
        pushed = current.json("bundle", "push", content)["id"]
        mount = f'[[bundles]]\nbundle = "{pushed}"\ntarget = "/tmp/bundle"\n'

        def artifacts(name, command):
            path = definition(name, command, tables=mount)
            text = path.read_text().replace(
                f'image = "{image}"', 'template = "prepared"'
            )
            path.write_text(text)
            return path

        reader = "cat /prepared /tmp/bundle/value"
        held = [controller for controller in controllers if controller is not current]
        current.wait(
            lambda: all(
                (controller.root / "bundles" / pushed.split(":", 1)[-1]).is_file()
                and any(
                    (path / "manifest.json").is_file()
                    for path in (controller.root / "templates").glob(
                        f"{template['id']}*"
                    )
                )
                for controller in held
            ),
            180,
        )
        old = current
        old.crash_daemon()
        current = leader(excluding=old)
        current.command("deploy", artifacts("artifacts-after", reader), timeout=300)
        result = current.json("workload", "wait", "artifacts-after", timeout=300)
        remember(execution, identities, ("attempts",))
        assert result["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
        logs = current.command(
            "logs", inspect(current, "artifacts-after")["instance"]["id"]
        )
        assert logs.split() == ["prepared", "bundled"], logs
        rejoin(old, current)
        checked(
            "an_unnamed_bundle_and_a_template_captured_on_the_worker_run_from_the_new_leader"
        )

        # A durable sandbox activated before the leader dies is the one the
        # next leader reaches, and the next leader stops it when it goes idle.
        rooms = root / "rooms.toml"
        rooms.write_text(
            'name = "rooms"\ntemplate = "prepared"\nport = 8080\nidle_ms = 15000\n'
            f'node = "{node}"\negress = "none"\n'
            'argv = ["/bin/sh", "-c", "sleep 600"]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
        )
        current.json("durable", "class", "create", rooms)
        first = current.json("durable", "activate", "rooms/r1", timeout=300)
        old = current
        old.crash_daemon()
        current = leader(excluding=old)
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
        current.json("durable", "rm", "rooms/r1")
        current.wait(lambda: current.json("durable", "ls", "rooms") == [], 180)
        current.json("durable", "class", "rm", "rooms")
        rejoin(old, current)
        checked("a_durable_sandbox_serves_from_the_new_leader_and_stops_when_idle")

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
        remember(execution, identities, ("attempts",))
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
        checked("an_exported_checkpoint_forks_from_the_new_leader")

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
        remember(execution, identities, ("attempts",))
        restored = current.command(
            "exec", "writer", "--", "/bin/sh", "-c", "cat /data/marker", timeout=60
        )
        assert restored.split() == ["backed-up"], restored
        current.command("stop", "writer", timeout=120)
        current.command("rm", "writer", timeout=120)
        current.command("volume", "rm", "kept", timeout=300)
        current.command("volume", "backup", "rm", backup["id"], timeout=120)
        rejoin(old, current)
        checked("a_volume_backup_restores_from_the_new_leader")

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
        current.command("project", "rm", "before-failover", "--purge")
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
        checked("a_purge_one_leader_started_finishes_on_the_next")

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
        proxy = serve_proxy(current, root, args.report_dir, public)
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
        remember(execution, identities, ("attempts",))
        current.wait(lambda: fetch_ready(public) == b"two\n", 120)
        assert fetch_ready(port) == b"two\n"
        checked("published_service_keeps_serving_and_proxy_follows_the_new_leader")

        for workload in current.json("workload", "ls"):
            current.command("workload", "rm", workload["id"])
        current.wait(lambda: current.json("ps") == [], 120)
        current.wait(
            lambda: all(not process(record) for record in identities.values()), 60
        )
        checked("all_owned_instances_and_observed_processes_are_removed")
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        for controller in controllers:
            for flag in (controller.root / "faults").iterdir():
                flag.unlink()
        try:
            remember(execution, identities, ("attempts",))
            current = next(
                (controller for controller in controllers if running(controller)),
                None,
            )
            if current is not None:
                for workload in current.json("workload", "ls"):
                    current.command("workload", "rm", workload["id"])
        except Exception:
            clean = False
            report["cleanup_error"] = traceback.format_exc()
        finally:
            for child in (proxy, worker):
                if child is not None:
                    child.terminate()
                    child.wait(timeout=30)
            for controller in controllers:
                controller.stop_daemon()
            registry.close()
        if any(process(record) for record in identities.values()):
            clean = False
        report["observed_processes"] = list(identities.values())
        report["state_root"] = None if clean else str(root)
        if clean:
            report.succeed(diagnostic=args.diagnostic_unjailed)
        report.save()
        if clean:
            shutil.rmtree(root)
        else:
            print(f"RETAINED: {root}", file=sys.stderr)
    return 0 if clean else 1


def enroll(controller, root, execution, report_dir, diagnostic_unjailed=True):
    """Run one enrolled worker and return it with its node identity."""
    execution.mkdir(mode=0o700)
    enrollment = root / "worker.json"
    controller.command("cluster", "token", "--output", enrollment)
    node = join(controller, execution, enrollment)
    worker = start_worker(
        controller,
        execution,
        report_dir / "worker.log",
        unjailed=diagnostic_unjailed,
        expect_online=False,
    )
    return worker, node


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
    raise SystemExit(main())
