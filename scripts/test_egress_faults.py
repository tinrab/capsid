#!/usr/bin/env python3
"""Kill actual supervisors at network boundaries and verify cleanup through the CLI."""

import argparse
import ctypes
import errno
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_network import command
from cli_session import CliSession
from guest_images import digest

REPO = Path(__file__).resolve().parent.parent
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


def alive(identity):
    try:
        fields = (
            Path(f"/proc/{identity['pid']}/stat").read_text().rsplit(")", 1)[1].split()
        )
        return (
            fields[0] not in ("Z", "X") and int(fields[19]) == identity["start_ticks"]
        )
    except FileNotFoundError:
        return False


def kill(identity):
    # This Python build omits os.pidfd_open; use the libc wrappers with explicit
    # signatures so the check and signal still refer to one pinned process.
    libc = ctypes.CDLL(None, use_errno=True)
    libc.pidfd_open.argtypes = (ctypes.c_int, ctypes.c_uint)
    libc.pidfd_open.restype = ctypes.c_int
    libc.pidfd_send_signal.argtypes = (
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_void_p,
        ctypes.c_uint,
    )
    libc.pidfd_send_signal.restype = ctypes.c_int
    descriptor = libc.pidfd_open(identity["pid"], 0)
    if descriptor < 0:
        raise OSError(ctypes.get_errno(), "pidfd_open")
    try:
        assert alive(identity)
        if libc.pidfd_send_signal(descriptor, signal.SIGKILL, None, 0):
            raise OSError(ctypes.get_errno(), "pidfd_send_signal")
    finally:
        os.close(descriptor)


def stop_request(session, target):
    connection = session.send(
        f"/v1/instances/{target}/stop", {"request_id": str(uuid.uuid4())}
    )
    try:
        response = connection.getresponse()
        data = response.read()
        assert response.status == 200, data
    finally:
        connection.close()


def worker_record(session, root, attempt):
    # Two sequential actor replies bracket a reconciliation after the first.
    session.command("ps", "--json")
    session.command("ps", "--json")
    with sqlite3.connect(root / "worker.db") as journal:
        return json.loads(
            journal.execute(
                "SELECT record FROM attempts WHERE id=?", (attempt,)
            ).fetchone()[0]
        )


def lab(args):
    original = os.environ.get("CAPSID_EGRESS_HOST_NETNS")
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError("network fault tests require a disposable node namespace")
    assert {
        v["ifname"] for v in json.loads(command("ip", "-json", "link", "show"))
    } == {"lo"}
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="capsid-ef-", default_dir="/var/tmp"))
    session = CliSession(
        args.capsid, root, args.report_dir, True, args.assets, default_egress=None
    )
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "cases": [],
        "capsid_sha256": digest(session.capsid),
        "driver_sha256": digest(Path(__file__)),
        "guest_assets": json.loads(args.assets.read_bytes()),
    }
    clean, clients = False, []
    try:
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
        for index, point in enumerate(args.cases):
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
                *(["sleep", "3600"] if point in SETUP else ["true"]),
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
                    == f"capsid:{lease['host_boot_id']}:{instance['attempt']}"
                ), node_link
            case["node_interface_at_boundary"] = node_link
            assert reached["attempt"] == instance["attempt"]
            assert reached["process"] == snapshot["supervisor"]
            assert session.health()
            session.command("ps", "--json")
            with socket.socket(socket.AF_UNIX) as reserve:
                try:
                    reserve.bind("\0" + f"capsid-egress-slot-{lease['slot']}")
                    raise AssertionError(
                        "live supervisor did not retain its subnet reservation"
                    )
                except OSError as error:
                    assert error.errno == errno.EADDRINUSE
            if point in SETUP:
                assert snapshot["runtime"]["kind"] == "not_started"
            else:
                assert snapshot["observed"]["kind"] == "stopped" and snapshot[
                    "observed"
                ]["outcome"] == {"kind": "code", "value": 0}
            kill(reached["process"])
            flag.unlink()
            session.wait(lambda: not alive(reached["process"]))
            saved = worker_record(session, root, instance["attempt"])
            case["worker_after_death"] = saved
            if point in CLEANUP:
                assert saved["observed"] == snapshot["observed"], saved
                assert session.inspect(name)["observed"]["outcome"] == {
                    "kind": "code",
                    "value": 0,
                }
                session.command(*argv[3:])
            else:
                started = time.monotonic()
                retry = session.execute(*argv[3:], expected=1)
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
            report["checks"].append(
                point + "_crash_recovers_without_replay_or_resource_leak"
            )
        if not args.boundaries_only:
            for action in ("cancel", "foreign_interface", "foreign_table"):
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
                    kill(reached["process"])
                    flag.unlink()
                    session.wait(lambda: not alive(reached["process"]))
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
                report["checks"].append(action + "_preserves_ownership_and_converges")
            foreign = json.loads(command("ip", "-json", "link", "show", "foreign0"))
            assert foreign[0]["ifalias"] == "fixture foreign interface"
        sentinel = json.loads(
            command("nft", "-json", "list", "table", "inet", "foreign_keep")
        )
        counter = [v["counter"] for v in sentinel["nftables"] if "counter" in v][0]
        assert counter["packets"] == 7 and counter["bytes"] == 777
        report["checks"].append("unrelated_host_rules_and_counters_are_unchanged")
        clean = True
    finally:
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
        session.stop_daemon()
        report["result"] = "diagnostic_pass" if clean else "failed"
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm all processes stopped before removal",
                file=sys.stderr,
            )
    print(f"PASS: {len(report['checks'])} network crash recovery checks")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--capsid", type=Path, default=REPO / "target/faults/debug/capsid"
    )
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--layout", type=Path, default=REPO / "fixtures/oci/hello")
    parser.add_argument(
        "--cases", nargs="+", choices=SETUP + CLEANUP, default=SETUP + CLEANUP
    )
    parser.add_argument("--boundaries-only", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.report_dir = args.report_dir.resolve()
    if not args.inside:
        return subprocess.run(
            [
                "unshare",
                "--user",
                "--map-root-user",
                "--net",
                sys.executable,
                str(Path(__file__).resolve()),
                "--inside",
                "--capsid",
                str(args.capsid.resolve()),
                "--assets",
                str(args.assets.resolve()),
                "--layout",
                str(args.layout.resolve()),
                "--report-dir",
                str(args.report_dir),
                *(["--boundaries-only"] if args.boundaries_only else []),
                "--cases",
                *args.cases,
            ],
            env=dict(
                os.environ, CAPSID_EGRESS_HOST_NETNS=os.readlink("/proc/self/ns/net")
            ),
        ).returncode
    return lab(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
