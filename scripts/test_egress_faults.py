#!/usr/bin/env python3
"""Kill actual supervisors at network boundaries and verify cleanup through the CLI."""

import argparse
import errno
import json
import os
import socket
import sqlite3
import subprocess
import time
import traceback
import uuid

from acceptance_arguments import suite_parser
from acceptance_network import command, host_namespace, namespaced
from acceptance_process import kill, process
from acceptance_suite import suite
from cli_session import FAILURE, CliSession
from host_prerequisites import jailed

SETUP = (
    "network_reserved",
    "network_namespace",
    "network_link_private",
    "network_link_tagged",
    "network_link_created",
    "network_node_policy",
    "network_instance_policy",
    "network_dns_ready",
)
CLEANUP = (
    "network_dns_stopped",
    "network_link_deleted",
    "network_conntrack_deleted",
    "network_table_deleted",
)
# A confined attempt has no veth or table on the node; its uplink is a pasta
# that the supervisor starts before it leaves the node's namespaces.
CONFINED_SETUP = (
    "network_reserved",
    "network_namespace",
    "network_uplink_ready",
    "network_instance_policy",
    "network_dns_ready",
)
CONFINED_CLEANUP = ("network_dns_stopped",)


def stop_request(session, target):
    session.request(
        "POST", f"/v1/instances/{target}/stop", {"request_id": str(uuid.uuid4())}
    )


def worker_record(session, root, attempt):
    # Two sequential actor replies bracket a reconciliation after the first.
    session.command("--json", "ps")
    session.command("--json", "ps")
    with sqlite3.connect(root / "worker.db") as journal:
        return json.loads(
            journal.execute(
                "SELECT record FROM attempts WHERE id=?", (attempt,)
            ).fetchone()[0]
        )


def lab(args):
    original = host_namespace()
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError("network fault tests require a disposable node namespace")
    assert {
        v["ifname"] for v in json.loads(command("ip", "-json", "link", "show"))
    } == {"lo"}
    confined = not jailed()
    setup, cleanup = (
        (CONFINED_SETUP, CONFINED_CLEANUP) if confined else (SETUP, CLEANUP)
    )
    cases = args.cases or setup + cleanup
    if unknown := set(cases) - set(setup + cleanup):
        raise RuntimeError(f"no such boundary in this mode: {sorted(unknown)}")
    with suite(args, "capsid-ef-", cases=[], confined=confined) as report:
        root = report.root
        report["guest_assets"] = json.loads(args.assets.read_bytes())
        session = CliSession(
            args.capsid, root, report.directory, args.assets, default_egress=None
        )
        report.defer(session.stop_daemon)
        faults = root / "faults"
        faults.mkdir(mode=0o700)
        clients = []

        @report.defer
        def release():
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in session.json("ps"):
                    if instance["observed"]["kind"] != "removed":
                        stop_request(session, instance["id"])
            for flag in faults.iterdir():
                if flag.is_file() and not flag.name.endswith(".reached"):
                    flag.unlink()
            for client in clients:
                if client.poll() is None:
                    client.terminate()
                    client.wait(timeout=5)

        command("ip", "link", "set", "lo", "up")
        command("ip", "link", "add", "wan0", "type", "dummy")
        command("ip", "addr", "add", "192.0.2.1/24", "dev", "wan0")
        command("ip", "link", "set", "wan0", "up")
        command("ip", "route", "add", "default", "dev", "wan0")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
        command(
            "nft",
            "-f",
            "-",
            input='table inet foreign_keep { comment "fixture sentinel"; counter witness { packets 7 bytes 777; }\n}\n',
        )
        session.start()
        session.command("image", "import", args.layout, "--name", "hello")
        for index, point in enumerate(cases):
            flag = faults / point
            flag.with_suffix(".reached").unlink(missing_ok=True)
            flag.touch(mode=0o600)
            name, request = f"fault-{index}", str(uuid.uuid4())
            argv = [
                str(session.capsid),
                "--socket",
                str(session.socket_path),
                "run",
                "-d",
                "--name",
                name,
                "--request-id",
                request,
                "--memory-mib",
                "128",
                "--writable-mib",
                "64",
                "--egress",
                "public",
                "--entrypoint",
                "/bin/busybox",
                "hello",
                "--",
                *(["sleep", "3600"] if point in setup else ["true"]),
            ]
            with (args.report_dir / f"client-{index}.log").open("wb") as log:
                client = subprocess.Popen(argv, stdout=log, stderr=log)
            clients.append(client)
            reached = session.wait(
                lambda: json.loads(flag.with_suffix(".reached").read_text()), timeout=15
            )
            instance = session.inspect(name)
            directory = root / "attempts" / instance["attempt"]
            snapshot = json.loads((directory / "status.json").read_bytes())
            lease = json.loads((directory / "network.json").read_bytes())
            case = {"point": point, "snapshot": snapshot, "lease": lease}
            report["cases"].append(case)
            helper = lease.get("uplink_helper")
            if confined:
                # The uplink starts right after the reservation.
                assert "slot" not in lease, lease
                assert (helper is None) == (point == "network_reserved"), lease
            else:
                interface = "ce" + instance["attempt"].replace("-", "")[:12]
                node_link = [
                    row
                    for row in json.loads(command("ip", "-json", "link", "show"))
                    if row["ifname"] == interface
                ]
                if point in SETUP[:4] or point in CLEANUP[1:]:
                    assert not node_link, node_link
                else:
                    assert (
                        len(node_link) == 1
                        and node_link[0].get("ifalias")
                        == f"capsid:{lease['supervisor']['boot']}:{instance['attempt']}"
                    ), node_link
                case["node_interface_at_boundary"] = node_link
            assert reached["attempt"] == instance["attempt"]
            assert reached["process"] == snapshot["supervisor"]
            assert session.health()
            session.command("--json", "ps")
            if not confined:
                with socket.socket(socket.AF_UNIX) as reserve:
                    try:
                        reserve.bind("\0" + f"capsid-egress-slot-{lease['slot']}")
                        raise AssertionError(
                            "live supervisor did not retain its subnet reservation"
                        )
                    except OSError as error:
                        assert error.errno == errno.EADDRINUSE
            if point in setup:
                assert snapshot["runtime"]["kind"] == "not_started"
            else:
                assert snapshot["observed"]["kind"] == "stopped" and snapshot[
                    "observed"
                ]["outcome"] == {"kind": "code", "value": 0}
            assert kill(reached["process"])
            flag.unlink()
            session.wait(lambda: not process(reached["process"]))
            saved = worker_record(session, root, instance["attempt"])
            case["worker_after_death"] = saved
            if point in cleanup:
                assert saved["observed"] == snapshot["observed"], saved
                session.wait(
                    lambda: (
                        session.inspect(name)["observed"].get("outcome")
                        == {"kind": "code", "value": 0}
                    ),
                    30,
                )
                session.command(*argv[3:])
            else:
                started = time.monotonic()
                retry = session.execute(*argv[3:], expected=FAILURE)
                case["retry_seconds"] = time.monotonic() - started
                assert (
                    case["retry_seconds"] < 2
                    and "creation outcome is unknown" in retry.stderr
                ), retry.stderr
            assert session.inspect(name)["attempt"] == instance["attempt"]
            stop_request(session, name)
            session.wait(
                lambda: session.inspect(name)["observed"]["kind"] == "stopped",
                timeout=4,
            )
            session.command("rm", name)
            client.wait(timeout=5)
            case["after"] = session.inspect(instance["id"])
            assert case["after"]["observed"]["kind"] == "removed"
            if confined:
                # The uplink dies with its supervisor, or the worker collects it.
                if helper is not None:
                    session.wait(lambda: not process(helper))
            else:
                with socket.socket(socket.AF_UNIX) as reserve:
                    reserve.bind("\0" + f"capsid-egress-slot-{lease['slot']}")
            assert not any(
                v["ifname"].startswith("ce")
                for v in json.loads(command("ip", "-json", "link", "show"))
            )
            tables = json.loads(command("nft", "-json", "list", "tables"))
            assert not any(
                v.get("table", {}).get("name", "").startswith("capsid_")
                for v in tables["nftables"]
            )
            report.check(point + "_crash_recovers_without_replay_or_resource_leak")
        if not args.boundaries_only:
            # A confined attempt owns nothing on the node that a foreign interface
            # or table could take the place of.
            actions = (
                ("cancel",)
                if confined
                else ("cancel", "foreign_interface", "foreign_table")
            )
            for action in actions:
                point = "network_dns_ready"
                flag = faults / point
                flag.with_suffix(".reached").unlink(missing_ok=True)
                flag.touch(mode=0o600)
                name = action.replace("_", "-")
                argv = [
                    str(session.capsid),
                    "--socket",
                    str(session.socket_path),
                    "run",
                    "-d",
                    "--name",
                    name,
                    "--memory-mib",
                    "128",
                    "--writable-mib",
                    "64",
                    "--egress",
                    "public",
                    "--entrypoint",
                    "/bin/busybox",
                    "hello",
                    "--",
                    "sleep",
                    "3600",
                ]
                with (args.report_dir / f"{action}.log").open("wb") as log:
                    client = subprocess.Popen(argv, stdout=log, stderr=log)
                clients.append(client)
                reached = session.wait(
                    lambda: json.loads(flag.with_suffix(".reached").read_text()),
                    timeout=15,
                )
                instance = session.inspect(name)
                directory = root / "attempts" / instance["attempt"]
                snapshot = json.loads((directory / "status.json").read_bytes())
                assert snapshot["runtime"]["kind"] == "not_started"
                interface = "ce" + instance["attempt"].replace("-", "")[:12]
                table = "capsid_" + instance["attempt"].replace("-", "")
                case = {"action": action, "snapshot": snapshot}
                report["cases"].append(case)
                if action == "cancel":
                    stop_request(session, name)
                    session.wait(lambda: (directory / "stop.json").exists())
                    flag.unlink()
                    session.wait(
                        lambda: session.inspect(name)["observed"]["kind"] == "stopped"
                    )
                    assert not (directory / "vm/api.sock").exists(), (
                        "a canceled network setup spawned Firecracker"
                    )
                    case["final_snapshot"] = json.loads(
                        (directory / "status.json").read_bytes()
                    )
                    assert case["final_snapshot"]["runtime"] == {
                        "kind": "exited",
                        "code": None,
                    }
                    assert case["final_snapshot"]["observed"] == {
                        "kind": "stopped",
                        "outcome": None,
                    }
                else:
                    assert kill(reached["process"])
                    flag.unlink()
                    session.wait(lambda: not process(reached["process"]))
                    session.wait(
                        lambda: all(
                            v["ifname"] != interface
                            for v in json.loads(command("ip", "-json", "link", "show"))
                        )
                    )
                    if action == "foreign_interface":
                        command("ip", "link", "add", interface, "type", "dummy")
                        command(
                            "ip",
                            "link",
                            "set",
                            interface,
                            "alias",
                            "fixture foreign interface",
                        )
                        before = json.loads(
                            command("ip", "-json", "link", "show", interface)
                        )
                    else:
                        command("nft", "delete", "table", "inet", table)
                        command(
                            "nft",
                            "-f",
                            "-",
                            input=f'table inet {table} {{ comment "fixture foreign table"; counter witness {{ packets 8 bytes 888; }}\n}}\n',
                        )
                        before = json.loads(
                            command("nft", "-json", "list", "table", "inet", table)
                        )
                    stop_request(session, name)
                    saved = worker_record(session, root, instance["attempt"])
                    assert saved["cleanup"] == "pending"
                    assert session.inspect(name)["observed"]["kind"] == "unknown"
                    if action == "foreign_interface":
                        assert (
                            json.loads(
                                command("ip", "-json", "link", "show", interface)
                            )
                            == before
                        )
                        command("ip", "link", "set", interface, "name", "foreign0")
                    else:
                        assert (
                            json.loads(
                                command("nft", "-json", "list", "table", "inet", table)
                            )
                            == before
                        )
                        command("nft", "delete", "table", "inet", table)
                    case["foreign_unchanged_while_blocked"] = before
                    session.wait(
                        lambda: session.inspect(name)["observed"]["kind"] == "stopped"
                    )
                session.command("rm", name)
                client.wait(timeout=5)
                assert not any(
                    v["ifname"].startswith("ce")
                    for v in json.loads(command("ip", "-json", "link", "show"))
                )
                report.check(action + "_preserves_ownership_and_converges")
            if not confined:
                foreign = json.loads(command("ip", "-json", "link", "show", "foreign0"))
                assert foreign[0]["ifalias"] == "fixture foreign interface"
        sentinel = json.loads(
            command("nft", "-json", "list", "table", "inet", "foreign_keep")
        )
        counter = [v["counter"] for v in sentinel["nftables"] if "counter" in v][0]
        assert counter["packets"] == 7 and counter["bytes"] == 777
        report.check("unrelated_host_rules_and_counters_are_unchanged")
        print(f"PASS: {len(report.checks)} network crash recovery checks")
        report.succeed()


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    parser.add_argument(
        "--cases",
        nargs="+",
        choices=sorted(set(SETUP + CLEANUP + CONFINED_SETUP)),
        help="the boundaries to cross; every one of the daemon's mode by default",
    )
    parser.add_argument("--boundaries-only", action="store_true")
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.report_dir = args.report_dir.resolve()
    if not args.inside:
        argv, env = namespaced(
            __file__,
            [
                "--inside",
                "--capsid",
                args.capsid.resolve(),
                "--assets",
                args.assets.resolve(),
                "--layout",
                args.layout.resolve(),
                "--report-dir",
                args.report_dir,
                *(["--boundaries-only"] if args.boundaries_only else []),
                *(["--cases", *args.cases] if args.cases else []),
            ],
            map_root=not jailed(),
        )
        return subprocess.run(argv, env=env).returncode
    return lab(args)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        raise SystemExit(1) from None
