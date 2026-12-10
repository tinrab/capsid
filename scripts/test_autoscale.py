#!/usr/bin/env python3
"""Small local autoscale workflow using real managed publications and two guests."""

import http.client
import json
import shutil
import signal
import time
import uuid

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_process import kill, process, terminal, terminate_owned
from acceptance_suite import REPO, suite
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from registry_fixture import RegistryFixture
from service_programs import PROGRAM


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    parser.add_argument(
        "--faults",
        action="store_true",
        help="Use a binary built with --features fault-injection to exercise capacity waits.",
    )
    args = parser.parse_args()
    with suite(
        args,
        "as",
        faults=args.faults,
        native_mode="diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
    ) as report:
        root, output = report.root, report.directory
        report.update(
            run=str(output), root=str(root), assets_sha256=digest(args.assets)
        )
        registry = RegistryFixture(REPO / "fixtures/oci/hello")
        faults = args.faults
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        observer = NodeObserver(session)
        clients = []
        held = None
        peak_application_vms = 0

        @report.defer
        def stop():
            if held is not None:
                kill(held, signal.SIGCONT)
            for item in list(clients):
                close(item)
            (root / "faults/service_capacity_busy").unlink(missing_ok=True)
            if session.daemon is not None and session.daemon.poll() is None:
                try:
                    session.command("--json", "workload", "rm", "web")
                    session.wait(lambda: terminal(root), timeout=45)
                except (AssertionError, RuntimeError, TimeoutError):
                    pass
                session.stop_daemon()
            registry.close()
            identities = observer.stop()
            forced, remaining = terminate_owned(identities)
            report.update(
                peak_observed_application_vms=peak_application_vms,
                processes=identities,
                all_processes_terminal=not remaining,
                forced_cleanup=forced,
                disk_free_bytes=shutil.disk_usage(REPO).free,
            )
            if forced or remaining:
                report.fail()
            print(output, flush=True)

        port = unused_port()
        program = PROGRAM.replace(
            "echo served > /tmp/www/data",
            "cat /proc/sys/kernel/random/boot_id > /tmp/www/data",
        ).replace("while :; do echo tick", "cat /tmp/www/data; while :; do echo tick")

        def inspect():
            nonlocal peak_application_vms
            live = 0
            for path in (root / "attempts").glob("*/status.json"):
                value = json.loads(path.read_text())
                if value.get("runtime", {}).get("kind") == "running" and process(
                    value["runtime"]["process"]
                ):
                    live += 1
            peak_application_vms = max(peak_application_vms, live)
            assert live <= 3, "application VMM ceiling exceeded"
            return session.json("workload", "inspect", "web")

        def settled(count):
            value = inspect()
            if (
                value["workload"]["desired_replicas"] != count
                or len(value["replicas"]) != count
            ):
                return None
            if (
                all(
                    entry["replica"]["state"]["kind"] == "bound"
                    and entry["instance"]
                    and entry["instance"]["observed"].get("application_ready")
                    for entry in value["replicas"]
                )
                and len(value["publication"]["targets"]) == count
            ):
                return value
            return None

        def definition(bad=False):
            path = root / ("bad.toml" if bad else "web.toml")
            path.write_text(
                f'name="web"\nkind="service"\nimage="{registry.authority}/test/app:latest"\nreplicas=1\nentrypoint="/bin/sh"\nargv=["-c",{json.dumps(program)}]\npublished_ports=["{port}:8080"]\negress="none"\nrestart="never"\n[resources]\nvcpus=1\nmemory_mib=256\nwritable_mib=64\n[update]\nready_timeout_ms=30000\ndrain_timeout_ms=20000\n[readiness]\nkind="file"\npath="'
                + ("/missing" if bad else "/tmp/www/data")
                + '"\n[autoscale]\nmin_replicas=1\nmax_replicas=2\nscale_up_window_ms=2000\nscale_down_window_ms=8000\n[autoscale.source]\nkind="connections"\nconnections_per_replica=2\n'
            )
            return path

        def stream():
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request("GET", "/cgi-bin/stream")
            response = conn.getresponse()
            if response.status != 200:
                raise AssertionError(
                    ("stream status", response.status, response.read())
                )
            boot = response.readline().strip().decode()
            assert response.readline().strip() == b"tick"
            item = [conn, response, boot]
            clients.append(item)
            return item

        def close(item):
            item[1].close()
            item[0].close()
            if item in clients:
                clients.remove(item)

        def stable(predicate, seconds):
            deadline = time.monotonic() + seconds
            while time.monotonic() < deadline:
                assert predicate(), "state changed during hold"
                time.sleep(0.15)

        def publication_body():
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
            conn.request("GET", "/data")
            response = conn.getresponse()
            body = response.read().strip().decode()
            assert response.status == 200
            conn.close()
            return body

        def retiring():
            value = inspect()
            return (
                value
                if any(
                    entry["replica"]["state"]["kind"] == "retiring"
                    for entry in value["replicas"]
                )
                else None
            )

        session.start()
        session.command(
            "--json", "pull", f"{registry.authority}/test/app:latest", timeout=240
        )
        (root / "faults").mkdir(mode=0o700)
        capacity = root / "faults/service_capacity_busy"
        config = definition()
        session.command("--json", "deploy", config, timeout=150)
        first = session.wait(lambda: settled(1), timeout=40)
        original = first["replicas"][0]["instance"]
        original_revision = first["workload"]["revision"]
        original_boot = publication_body()
        report.check(
            "one ready service with an active local policy",
            first["autoscale"]["mode"]["kind"] == "active",
        )

        def measured():
            """What the leader counts, once everyone reports."""
            status = inspect()["autoscale"]["status"]
            return status and not status["missing"] and status

        idle = session.wait(measured, timeout=10)
        report.check(
            "an idle service needs no replica and keeps its minimum",
            idle["measured"] == {"waiting": 0, "active": 0}
            and idle["target"] == 0
            and idle["progress"] == {"kind": "at_limit", "direction": "down"},
        )
        if faults:
            capacity.touch(mode=0o600)
        for _ in range(3):
            stream()
        session.wait(
            lambda: (status := measured()) and status["measured"]["active"] == 3,
            timeout=10,
        )
        report.check("the leader counts open connections and shows them")
        decision = session.wait(
            lambda: (
                value
                if (value := inspect())["workload"]["desired_replicas"] == 2
                else None
            ),
            timeout=30,
        )
        if faults:
            session.wait(lambda: capacity.with_suffix(".reached").exists(), timeout=20)
            pending = session.wait(
                lambda: (
                    (
                        value
                        if any(
                            "capacity"
                            in (entry["replica"].get("blocked") or {}).get("reason", "")
                            for entry in value["replicas"]
                        )
                        else None
                    )
                    if (value := inspect())
                    else None
                ),
                timeout=20,
            )
            attempts = set((root / "attempts").iterdir())
            stable(
                lambda: (
                    inspect()["workload"]["desired_replicas"] == 2
                    and set((root / "attempts").iterdir()) == attempts
                ),
                3,
            )
            report.check(
                "capacity pressure preserves pending intent without allocating attempts",
                len(attempts) == 1
                and publication_body() == original_boot
                and pending["autoscale"]["last_decision"]["desired_replicas"] == 2,
            )
            capacity.unlink()
        receipt = decision["autoscale"]["last_decision"]["request_id"]
        selected = {entry["replica"]["id"] for entry in decision["replicas"]}
        session.crash_daemon()
        session.start()
        two = session.wait(lambda: settled(2), timeout=50)
        report.check(
            "automatic decision survives daemon crash without duplicate replicas",
            {entry["replica"]["id"] for entry in two["replicas"]} == selected
            and two["autoscale"]["last_decision"]["request_id"] == receipt,
        )
        boots = {publication_body() for _ in range(8)}
        report.check(
            "second replica becomes ready and receives connections",
            len(boots) == 2 and original_boot in boots,
        )
        report.check(
            "automatic scaling preserves the revision and image",
            two["workload"]["revision"] == original_revision
            and len({entry["instance"]["spec"]["image"] for entry in two["replicas"]})
            == 1,
        )
        latest = max(two["replicas"], key=lambda entry: entry["replica"]["ordinal"])[
            "instance"
        ]
        session.command("stop", latest["id"])
        session.wait(
            lambda: session.inspect(latest["id"])["observed"]["kind"] == "stopped",
            timeout=20,
        )
        stable(
            lambda: (
                inspect()["workload"]["desired_replicas"] == 2
                and {entry["replica"]["id"] for entry in inspect()["replicas"]}
                == selected
            ),
            3,
        )
        report.check("active policy preserves a manually suspended replica")
        session.command("start", latest["id"])
        session.wait(lambda: settled(2), timeout=40)
        latest_boot = session.command(
            "exec", latest["id"], "--", "cat", "/proc/sys/kernel/random/boot_id"
        ).strip()
        # One connection each, so the higher ordinal goes.
        keep = other = None
        for _ in range(8):
            item = stream()
            if item[2] == latest_boot:
                keep = keep or item
            else:
                other = other or item
        assert keep is not None and other is not None
        for item in list(clients):
            if item is not keep and item is not other:
                close(item)
        session.wait(lambda: inspect()["workload"]["desired_replicas"] == 1, timeout=30)
        draining = session.wait(retiring, timeout=10)
        report.check(
            "scale-down keeps an existing retiring connection alive",
            keep[1].readline().strip() == b"tick" and len(draining["replicas"]) == 2,
        )
        close(keep)
        close(other)
        one = session.wait(lambda: settled(1), timeout=40)
        report.check(
            "scale-down drains back to the original healthy replica",
            one["replicas"][0]["instance"]["id"] == original["id"],
        )
        manual = str(uuid.uuid4())
        for _ in range(3):
            stream()
        session.command(
            "--json", "scale", "web", "--replicas", 1, "--request-id", manual
        )
        stable(
            lambda: (
                inspect()["workload"]["desired_replicas"] == 1
                and inspect()["autoscale"]["mode"]["kind"] == "paused"
            ),
            4,
        )
        report.check("manual scale owns the count while demand remains high")
        session.command("--json", "workload", "autoscale", "resume", "web")
        generation = inspect()["autoscale"]["generation"]
        session.command(
            "--json", "scale", "web", "--replicas", 1, "--request-id", manual
        )
        report.check(
            "historical manual replay cannot pause a resumed policy",
            inspect()["autoscale"]["mode"]["kind"] == "active"
            and inspect()["autoscale"]["generation"] == generation,
        )
        session.wait(lambda: settled(2), timeout=40)
        for item in list(clients):
            close(item)
        session.wait(
            lambda: (status := measured()) and status["measured"]["active"] == 0,
            timeout=10,
        )
        held = inspect()["publication"]["process"]
        assert kill(held, signal.SIGSTOP)
        stable(lambda: inspect()["workload"]["desired_replicas"] == 2, 12)
        stale = inspect()["autoscale"]
        report.check(
            "stale zero metrics hold the current count",
            stale["status"]["progress"]["kind"] == "incomplete"
            and stale["status"]["missing"] == [{"kind": "publisher"}],
        )
        kill(held, signal.SIGCONT)
        held = None
        session.wait(lambda: settled(1), timeout=40)
        report.check(
            "fresh zero metrics allow scale-down after a new stabilization window"
        )
        source = inspect()
        stable_revision = source["workload"]["revision"]
        session.command("--json", "deploy", definition(True), "--detach")
        session.wait(
            lambda: any(
                entry["replica"].get("rollout")
                and entry["replica"]["rollout"]["phase"]["kind"]
                not in ["succeeded", "failed"]
                for entry in inspect()["replicas"]
            ),
            timeout=20,
        )
        for _ in range(3):
            stream()
        session.wait(lambda: inspect()["workload"]["desired_replicas"] == 2, timeout=20)
        report.check(
            "the count rises during an update and the healthy replica keeps serving",
            publication_body() == original_boot,
        )
        for item in list(clients):
            close(item)
        session.wait(
            lambda: all(
                not entry["replica"].get("rollout")
                or entry["replica"]["rollout"]["phase"]["kind"]
                in ["succeeded", "failed"]
                for entry in inspect()["replicas"]
            ),
            timeout=45,
        )
        session.command(
            "--json", "workload", "rollback", "web", stable_revision, "--detach"
        )
        report.check(
            "explicit rollback pauses policy ownership",
            inspect()["autoscale"]["mode"]["kind"] == "paused",
        )
        session.command("--json", "workload", "rm", "web")
        session.wait(lambda: terminal(root), timeout=45)

        # A service without ports follows the CPUs of its replicas.
        def deploy(name, program, rest):
            path = root / f"{name}.toml"
            path.write_text(
                f'name = "{name}"\nkind = "service"\n'
                f'image = "{registry.authority}/test/app:latest"\nreplicas = 1\n'
                f'entrypoint = "/bin/sh"\nargv = ["-c", {json.dumps(program)}]\n'
                'egress = "none"\n' + rest
            )
            session.command("deploy", path, timeout=120)

        def replicas(name):
            return session.json("workload", "inspect", name)["replicas"]

        def ready(name, probed=True):
            return [
                entry["instance"]["id"]
                for entry in replicas(name)
                if entry["instance"]
                and entry["instance"]["observed"]["kind"] == "running"
                and (entry["instance"]["observed"]["application_ready"] or not probed)
            ]

        resources = "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
        deploy(
            "cruncher",
            "while :; do [ -e /tmp/busy ] || sleep 1; done",
            resources + "[autoscale]\nmin_replicas = 1\nmax_replicas = 2\n"
            "cpu_percent = 60\nscale_up_window_ms = 2000\n"
            "scale_down_window_ms = 8000\n",
        )
        session.wait(lambda: len(ready("cruncher", probed=False)) == 1, timeout=60)
        stable(lambda: len(replicas("cruncher")) == 1, 12)
        busy = ready("cruncher", probed=False)[0]
        session.command("exec", busy, "--", "/bin/sh", "-c", "echo > /tmp/busy")
        session.wait(lambda: len(ready("cruncher", probed=False)) == 2, timeout=60)
        report.check("a busy replica gets a second one")
        session.command("exec", busy, "--", "/bin/busybox", "rm", "/tmp/busy")
        session.wait(lambda: len(replicas("cruncher")) == 1, timeout=90)
        report.check("the second one goes once the CPUs are idle")
        session.command("workload", "rm", "cruncher")
        session.wait(lambda: terminal(root), timeout=45)

        port = unused_port()
        deploy(
            "wide",
            program,
            f'published_ports = ["{port}:8080"]\n' + resources + "[readiness]\n"
            'kind = "file"\npath = "/tmp/www/data"\n'
            "[autoscale]\nmin_replicas = 1\nmax_replicas = 16\n"
            "scale_up_window_ms = 0\n"
            '[autoscale.source]\nkind = "connections"\nconnections_per_replica = 1\n',
        )
        session.wait(lambda: len(ready("wide")) == 1, timeout=60)
        for _ in range(16):
            stream()
        started = time.monotonic()
        session.wait(lambda: len(ready("wide")) == 16, timeout=60)
        report.update(seconds_to_16_replicas=round(time.monotonic() - started, 1))
        report.check("a service goes from 1 to 16 replicas in under a minute")
        for item in list(clients):
            close(item)
        session.command("workload", "rm", "wide")
        session.wait(lambda: terminal(root), timeout=90)
        report.succeed(diagnostic=args.diagnostic_unjailed)


if __name__ == "__main__":
    main()
