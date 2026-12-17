#!/usr/bin/env python3
"""Exercise declared replica counts, routing, draining, and recovery through real KVM."""

import errno
import http.client
import json
import socket
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from acceptance_arguments import suite_parser
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import kill, process, remember, wait_until
from acceptance_suite import REPO, suite
from cli_session import FAILURE, CliSession
from registry_fixture import RegistryFixture
from service_programs import PROGRAM

PROGRAM = PROGRAM.replace(
    "echo served > /tmp/www/data",
    'printf "%s\\n" "$VALUE" > /tmp/www/data; cat /proc/sys/kernel/random/boot_id >> /tmp/www/data',
)
PROGRAM = PROGRAM.replace(
    "while :; do echo tick", "cat /tmp/www/data; while :; do echo tick"
)


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    args = parser.parse_args()
    with suite(args, "capsid-scaling-") as report:
        root = report.root
        report["guest_assets"] = json.loads(args.assets.read_bytes())
        registry = RegistryFixture(
            REPO / "fixtures/oci/hello", REPO / "fixtures/oci/identity"
        )
        report.defer(registry.close)
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.diagnostic_unjailed,
            args.assets,
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        identities, clients = {}, []

        @report.defer
        def no_process_remains():
            report["observed_processes"] = list(identities.values())
            live = [record for record in identities.values() if process(record)]
            assert not live, f"observed processes outlived the suite: {live}"

        report.defer(session.stop_daemon)

        @report.defer
        def remove_workloads():
            if session.daemon is None or session.daemon.poll() is not None:
                session.start()
            remember(root, identities)
            for workload in session.json("workload", "ls"):
                session.command("workload", "rm", workload["id"])

        @report.defer
        def close_clients():
            for connection, response, _ in clients:
                response.close()
                connection.close()

        def inspect(name="web"):
            remember(root, identities)
            return session.json("workload", "inspect", name)

        def definition(count, value="first", name="web", volume=None, read_only=False):
            path = root / f"{name}-{value}-{count}.toml"
            text = (
                f'name="{name}"\nkind="service"\nimage="{registry.authority}/test/app:latest"\nreplicas={count}\n'
                f'entrypoint="/bin/sh"\nargv=["-c",{json.dumps(PROGRAM)}]\n'
                f'published_ports=["{port if name == "web" else unused_port()}:8080"]\nuser="0:0"\negress="none"\nrestart="never"\n'
                f'[environment]\nVALUE="{value}"\n'
                "[resources]\nvcpus=1\nmemory_mib=128\nwritable_mib=32\n"
                "[update]\nready_timeout_ms=30000\ndrain_timeout_ms=10000\n"
                '[readiness]\nkind="http"\nport=8080\npath="/data"\ninterval_ms=100\ntimeout_ms=100\nsuccess_threshold=1\nfailure_threshold=1\n'
            )
            if volume:
                text += f'[[mounts]]\nvolume="{volume}"\ntarget="/data"\nread_only={str(read_only).lower()}\n'
            path.write_text(text)
            return path

        def deploy(path, *options):
            return session.json("deploy", path, *options)

        def scale(count, *options):
            return session.json("scale", "web", "--replicas", str(count), *options)

        def active(value):
            return [
                entry
                for entry in value["replicas"]
                if entry["replica"]["state"]["kind"]
                not in ("retiring", "deleting", "removed")
            ]

        def settled(count):
            value = inspect()
            entries = active(value)
            if len(entries) != count or len(value["replicas"]) != count:
                return None
            if not all(
                entry["instance"]
                and entry["instance"]["observed"]["kind"] == "running"
                and entry["instance"]["observed"].get("application_ready")
                for entry in entries
            ):
                return None
            if len(value["publication"]["targets"]) != count:
                return None
            return value

        session.start()
        port = unused_port()
        request = str(uuid.uuid4())
        zero = deploy(definition(0), "--request-id", request)
        publisher = session.wait(lambda: inspect()["publication"]["process"])
        assert zero["replicas"] == [] and zero["source"]["state"]["kind"] == "deferred"
        assert registry.records == []
        assert fetch(port) is None
        report.check(
            "zero_replica_declaration_reserves_listener_without_image_acquisition_or_vm"
        )

        first = scale(1)
        session.wait(lambda: settled(1), timeout=40)
        first = inspect()
        original = first["replicas"][0]["instance"]
        source = first["source"]
        image = original["spec"]["image"]
        scale_request = str(uuid.uuid4())
        three = scale(3, "--request-id", scale_request)
        three = session.wait(lambda: settled(3), timeout=40)
        assert three["workload"]["revision"] == first["workload"]["revision"]
        assert (
            three["workload"]["template_generation"]
            == first["workload"]["template_generation"]
        )
        assert three["replicas"][0]["instance"]["attempt"] == original["attempt"]
        assert all(
            entry["instance"]["spec"]["image"] == image for entry in three["replicas"]
        )
        assert three["publication"]["process"] == publisher
        counts = Counter(fetch(port) for _ in range(18))
        assert len(counts) == 3 and set(counts.values()) == {6}, counts
        report.check(
            "scale_one_to_three_keeps_original_attempt_and_pinned_revision_and_round_robins_ready_vms"
        )

        # Replayed deploy/scale receipts return their historical selection only.
        replay = deploy(definition(0), "--request-id", request)
        assert replay["submission"]["replicas"] == 0
        assert replay["workload"]["desired_replicas"] == 3
        with ThreadPoolExecutor(max_workers=4) as pool:
            replayed = list(
                pool.map(lambda _: scale(3, "--request-id", scale_request), range(4))
            )
        assert all(
            value["submission"] == replayed[0]["submission"] for value in replayed
        )
        assert len(inspect()["replicas"]) == 3
        report.check(
            "concurrent_receipt_replay_does_not_reassert_old_count_or_allocate_duplicate_replicas"
        )

        for _ in range(3):
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            connection.request("GET", "/cgi-bin/stream")
            response = connection.getresponse()
            assert response.status == 200
            assert response.readline() == b"first\n"
            boot = response.readline().strip()
            assert response.readline() == b"tick\n"
            clients.append((connection, response, boot))
        assert len({boot for _, _, boot in clients}) == 3
        scale(1, "-d")

        def draining(count):
            value = inspect()
            retired = [
                entry
                for entry in value["replicas"]
                if entry["replica"]["state"]["kind"] == "retiring"
            ]
            if len(retired) != count or not all(
                entry["replica"]["state"]["phase"]["kind"] == "draining"
                for entry in retired
            ):
                return None
            return value

        one = session.wait(lambda: draining(2))
        assert len(one["publication"]["targets"]) == 1
        survivor = active(one)[0]["instance"]
        survivor_boot = (
            session.command(
                "exec",
                survivor["id"],
                "--",
                "/bin/cat",
                "/proc/sys/kernel/random/boot_id",
            )
            .strip()
            .encode()
        )
        assert all(
            entry["instance"]["observed"]["kind"] == "running"
            for entry in one["replicas"]
        )
        for connection, response, boot in clients:
            assert response.readline() == b"tick\n"
            if boot != survivor_boot:
                response.close()
                connection.close()
        clients = [item for item in clients if item[2] == survivor_boot]
        session.wait(lambda: settled(1), timeout=20)
        report.check(
            "scale_down_withdraws_new_routes_and_preserves_existing_streams_until_clients_close"
        )

        scale(0, "-d")
        pending = session.wait(lambda: draining(1))
        deadline = pending["replicas"][0]["replica"]["state"]["phase"]["deadline"]
        assert pending["publication"]["targets"] == []
        assert fetch(port) is None
        assert clients[0][1].readline() == b"tick\n"
        session.crash_daemon()
        assert clients[0][1].readline() == b"tick\n"
        session.start()
        recovered = inspect()
        assert recovered["publication"]["process"] == publisher
        assert (
            recovered["replicas"][0]["replica"]["state"]["phase"]["deadline"]
            == deadline
        )
        for connection, response, _ in clients:
            response.close()
            connection.close()
        clients.clear()
        session.wait(lambda: settled(0), timeout=20)
        assert session.json("ps") == []
        report.check(
            "scale_to_zero_recovers_same_drain_deadline_and_listener_after_controller_loss_then_removes_all_vms"
        )

        registry.selected = registry.other
        before = len(registry.records)
        session.command("--json", "image", "prune", "--all")
        session.crash_daemon()
        session.start()
        two = scale(2)
        two = session.wait(lambda: settled(2), timeout=40)
        assert two["source"] == source
        assert all(
            entry["instance"]["spec"]["image"] == image for entry in two["replicas"]
        )
        assert not {entry["instance"]["id"] for entry in two["replicas"]} & {
            entry["instance"]["id"] for entry in three["replicas"]
        }
        assert len(registry.records) == before
        assert two["publication"]["process"] == publisher
        report.check(
            "scale_up_after_zero_prune_tag_movement_and_recovery_reuses_pinned_image_with_fresh_incarnations"
        )

        stopped = two["replicas"][0]["instance"]
        session.command("stop", stopped["id"])
        session.crash_daemon()
        session.start()
        value = scale(2)
        assert {entry["instance"]["id"] for entry in value["replicas"]} == {
            entry["instance"]["id"] for entry in two["replicas"]
        }
        assert session.inspect(stopped["id"])["desired"] == "stopped"
        session.command("start", stopped["id"])
        session.wait(lambda: settled(2), timeout=30)
        report.check(
            "manual_stop_remains_a_suspended_logical_replica_across_reconcile_and_controller_recovery"
        )

        session.command("--json", "volume", "create", "data", "--size", "32MiB")
        for read_only in (False, True):
            name = "mounted-ro" if read_only else "mounted-rw"
            mounted = deploy(
                definition(0, name=name, volume="data", read_only=read_only)
            )
            rejected_request = str(uuid.uuid4())
            rejected = session.execute(
                "scale",
                name,
                "--replicas",
                "2",
                "--request-id",
                rejected_request,
                expected=FAILURE,
            )
            assert "exclusive volumes" in rejected.stderr
            after = inspect(name)
            assert (
                after["workload"]["desired_replicas"] == 0 and after["replicas"] == []
            )
            assert after["source"]["state"]["kind"] == "deferred"
            assert after["workload"]["revision"] == mounted["workload"]["revision"]
            session.command("workload", "rm", name)
        session.command("volume", "rm", "data")
        report.check(
            "exclusive_writable_and_read_only_volumes_reject_multi_replica_scale_before_acquisition_or_vm_creation"
        )

        remember(root, identities)
        old_publisher = inspect()["publication"]["process"]
        session.stop_daemon()
        assert kill(old_publisher), old_publisher
        wait_until(
            lambda: not process(old_publisher), 5, description="old publisher exit"
        )
        with socket.socket() as foreign:
            foreign.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            # Observe listener release directly. A dead process leader can be
            # visible before its last thread releases the shared descriptor table.
            released_by = time.monotonic() + 5
            while True:
                try:
                    foreign.bind(("127.0.0.1", port))
                    break
                except OSError as error:
                    if (
                        error.errno != errno.EADDRINUSE
                        or time.monotonic() >= released_by
                    ):
                        raise
                    time.sleep(0.02)
            foreign.listen()
            session.start()

            def bind_blocked():
                value = inspect()
                publication = value["publication"]
                return (
                    value
                    if publication["process"]
                    and not publication["bound"]
                    and publication["error"]
                    else None
                )

            recovered = session.wait(bind_blocked)
            assert recovered["publication"]["process"] != old_publisher
            scale(0)
            empty = session.wait(lambda: settled(0), timeout=20)
            assert not empty["publication"]["bound"]
            assert session.json("ps") == []
            assert foreign.getsockname()[1] == port
        session.wait(lambda: inspect()["publication"]["bound"])
        report.check(
            "scale_to_zero_completes_with_fenced_withdrawal_when_recovering_publisher_cannot_bind"
        )

        remember(root, identities)
        session.command("workload", "rm", "web")
        session.wait(
            lambda: all(not process(record) for record in identities.values()),
            timeout=20,
        )
        assert session.json("ps") == []
        report.check(
            "removal_terminates_every_observed_publisher_builder_and_application_process"
        )
        report.succeed(diagnostic=args.diagnostic_unjailed)
        print(f"PASS: {len(report.checks)} scaling checks through real CLI and KVM")


if __name__ == "__main__":
    main()
