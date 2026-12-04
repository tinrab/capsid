#!/usr/bin/env python3
"""Qualify the guest storage service with three real VMs and fixed fixture routes."""

import json
import shutil
import subprocess
import time
from pathlib import Path

import scratch
from acceptance_arguments import SSHFS, suite_parser
from acceptance_process import process, resources, wait_until
from acceptance_report import Report
from guest_images import digest, make_disk
from guest_vm import Guest, launch
from host_prerequisites import block, prerequisites
from workspace_guest import (
    DATA_PORT,
    VERSION,
    Observer,
    connect,
    execute,
    grant,
    identity,
    mount,
    receive,
    rpc,
    send,
    start_service,
    stop_guest,
    storage_guest,
)

REPO = Path(__file__).resolve().parent.parent


def checks(storage, parent, child, routes, report):
    workspace, foreign = identity(), identity()
    create = {
        "kind": "create",
        "workspace": workspace,
        "uid": 1_000_000,
        "quota": {"bytes": 65536, "inodes": 16},
    }
    rpc(storage, create, lose_response=True)
    ready = rpc(storage, create)
    assert ready["state"] == "ready" and ready["uid"] == 1_000_000, ready
    execute(
        storage,
        "/bin/capsid-workspace serve /storage /dev/vdd /bin/sftp-server",
        success=False,
    )
    rpc(storage, {**create, "uid": 1_000_001}, error=True)
    rpc(storage, {**create, "workspace": foreign, "uid": 1_000_001})
    cancelled = {**create, "workspace": identity(), "uid": 1_000_002}
    assert rpc(storage, {**cancelled, "kind": "delete"})["state"] == "removed"
    assert rpc(storage, cancelled)["state"] == "removed"
    report["checks"].append(
        "delete-before-create retains a tombstone that rejects delayed materialization"
    )
    report["checks"].append(
        "durable materialization, distinct quota identities, and lost-create replay"
    )
    writer = grant(storage, workspace, child)
    reader = grant(storage, workspace, parent, "read_only")
    rpc(storage, {"kind": "grant", "grant": writer}, lose_response=True)
    assert (
        rpc(storage, {"kind": "grant", "grant": writer})["grant"]["state"] == "active"
    )
    rpc(storage, {"kind": "grant", "grant": reader})
    with connect(storage, DATA_PORT) as stream:
        send(
            stream,
            {
                "version": VERSION,
                "storage_attempt": storage.id,
                "grant": writer["id"],
                "attempt": parent.id,
            },
        )
        assert receive(stream)["kind"] == "error"
    rpc(
        storage,
        {"kind": "grant", "grant": grant(storage, workspace, parent)},
        error=True,
    )
    mount(child, storage, 2400, writer, routes)
    mount(parent, storage, 2401, reader, routes)
    started = time.monotonic()
    execute(child, "/bin/workspace-probe publish /workspaces/alpha/result first")
    assert execute(parent, "cat /workspaces/alpha/result") == "first"
    execute(child, "/bin/workspace-probe publish /workspaces/alpha/result second")
    assert execute(parent, "cat /workspaces/alpha/result") == "second"
    report["publish_reopen_ms"] = (time.monotonic() - started) * 1000
    report["checks"].append(
        "live reader publication and atomic replacement through service-owned sessions"
    )
    execute(parent, "echo forbidden > /workspaces/alpha/forbidden", success=False)
    execute(
        child,
        f"/bin/busybox ln -s /storage/workspaces/{foreign}/data /workspaces/alpha/foreign",
    )
    execute(parent, "cat /workspaces/alpha/foreign/result", success=False)
    execute(child, "/bin/busybox ln -s /state/private /workspaces/alpha/private")
    execute(parent, "cat /workspaces/alpha/private", success=False)
    report["checks"].append(
        "reader root cannot write or follow foreign and private paths"
    )
    execute(
        child,
        "/bin/busybox dd if=/dev/zero of=/workspaces/alpha/large bs=4096 count=256",
        success=False,
    )
    execute(
        child,
        "for n in $(/bin/busybox seq 1 32); do touch /workspaces/alpha/i-$n || exit 1; done",
        success=False,
    )
    usage = rpc(storage, {"kind": "inspect", "workspace": workspace})
    report["quota_usage"] = usage
    assert usage["bytes"] <= 65536 and usage["inodes"] <= 16, usage
    delayed = grant(storage, foreign, child)
    rpc(storage, {"kind": "revoke", "grant": delayed})
    assert (
        rpc(storage, {"kind": "grant", "grant": delayed})["grant"]["state"] == "revoked"
    )
    rpc(storage, {**create, "kind": "delete"}, error=True)
    report["checks"].append(
        "byte and inode exhaustion preserve control metadata and unknown revocation tombstones"
    )
    rpc(storage, {"kind": "revoke", "grant": writer}, lose_response=True)
    assert (
        rpc(storage, {"kind": "revoke", "grant": writer})["grant"]["state"] == "revoked"
    )
    wait_until(
        lambda: (
            child.request({"kind": "exec_status", "exec_id": "mount-2400"})["state"][
                "kind"
            ]
            == "exited"
        ),
        5,
        description="revoked client transport closing",
    )
    execute(child, "/bin/workspace-probe assert-disconnected /workspaces/alpha/result")
    replacement = grant(storage, workspace, child)
    rpc(storage, {"kind": "grant", "grant": replacement})
    mount(child, storage, 2402, replacement, routes, target="/workspaces/replacement")
    execute(
        child,
        "/bin/busybox rm /workspaces/replacement/large /workspaces/replacement/i-* /workspaces/replacement/foreign /workspaces/replacement/private",
    )
    execute(
        child, "/bin/workspace-probe publish /workspaces/replacement/result retained"
    )
    assert execute(parent, "cat /workspaces/alpha/result") == "retained"
    execute(child, "/bin/workspace-probe assert-disconnected /workspaces/alpha/result")
    report["checks"].append(
        "confirmed writer revocation precedes replacement while old client stays mounted and fenced"
    )
    service_pid = execute(storage, "/bin/busybox pidof capsid-workspace").strip()
    assert service_pid.isdecimal(), service_pid
    execute(storage, f"/bin/busybox kill -KILL {service_pid}")
    storage.wait(
        {"kind": "exec_status", "exec_id": "service-1"},
        lambda r: r.get("state", {}).get("kind") == "exited",
    )
    start_service(storage, 2)
    for old in (reader, replacement):
        assert (
            rpc(storage, {"kind": "grant_status", "grant": old["id"]})["grant"]["state"]
            == "revoked"
        )
        assert (
            rpc(storage, {"kind": "grant", "grant": old})["grant"]["state"] == "revoked"
        )
    for client, port, target in (
        (parent, 2401, "/workspaces/alpha"),
        (child, 2402, "/workspaces/replacement"),
    ):
        client.wait(
            {"kind": "exec_status", "exec_id": f"mount-{port}"},
            lambda r: r.get("state", {}).get("kind") == "exited",
        )
        execute(client, f"/bin/workspace-probe assert-disconnected {target}/result")
    report["checks"].append(
        "service crash recovers files and permanently revokes previous serving grants"
    )
    return workspace, create


def main():
    parser = suite_parser(__doc__, "diagnostic-unjailed", prepared=SSHFS)
    parser.add_argument("--size-mib", type=int, choices=(128, 1024), default=1024)
    args = parser.parse_args()
    if not args.diagnostic_unjailed:
        parser.error("requires explicit --diagnostic-unjailed")
    if reason := prerequisites(True):
        return block(reason)
    assert shutil.disk_usage(args.report_dir.parent).free >= 23 * 1024**3
    args.report_dir.mkdir(parents=True, exist_ok=False)
    work = Path(scratch.mkdtemp(prefix="capsid-ws-service-", default_dir="/var/tmp"))
    guests, routes = [], []
    storage = None
    observer = Observer(guests, work)
    sources = [
        Path("Cargo.lock"),
        Path("capsid-workspace/Cargo.toml"),
        Path("capsid-protocol/src/lib.rs"),
        Path("capsid-protocol/src/ports.rs"),
        Path("capsid-protocol/src/workspace.rs"),
        Path("scripts/guest_vm.py"),
        Path("scripts/workspace_guest.py"),
        Path("scripts/build_workspace_fixture.py"),
        *Path("capsid-workspace/src").rglob("*.rs"),
    ]
    report = Report(
        args.report_dir,
        scope="guest storage service; three local diagnostic VMs; fixture routes, no worker integration",
        prepared_sha256=digest(args.prepared),
        inputs=json.loads((args.prepared.parent / "inputs.json").read_text()),
        source_sha256={str(path): digest(path) for path in sorted(sources)},
        vm_limit=3,
        storage_size_mib=args.size_mib,
        configured_guest_memory_mib=1280,
        cleanup=[],
    )
    try:
        disk = work / "workspaces.ext4"
        make_disk(disk, size_mib=args.size_mib)
        # Trusted empty disk only. No host filesystem tools may touch it after boot.
        subprocess.run(
            ["tune2fs", "-O", "quota", "-Q", "usrquota", "-m", "10", str(disk)],
            check=True,
            capture_output=True,
            timeout=30,
        )
        storage = storage_guest(work, args.prepared, disk, guests)
        parent = Guest(
            work, args.prepared, True, guests, memory_mib=512, attempt_id=identity()
        )
        child = Guest(work, args.prepared, True, guests, attempt_id=identity())
        launch(parent, "parent")
        launch(child, "child")
        workspace, create = checks(storage, parent, child, routes, report)
        stop_guest(storage)
        storage = storage_guest(work, args.prepared, disk, guests)
        assert rpc(storage, create)["state"] == "ready"
        recovered = grant(storage, workspace, parent, "read_only")
        rpc(storage, {"kind": "grant", "grant": recovered})
        mount(parent, storage, 2403, recovered, routes, target="/workspaces/recovered")
        assert execute(parent, "cat /workspaces/recovered/result") == "retained"
        rpc(storage, {"kind": "revoke", "grant": recovered})
        rpc(storage, {**create, "kind": "delete"}, lose_response=True)
        assert rpc(storage, {**create, "kind": "delete"})["state"] == "removed"
        assert rpc(storage, create)["state"] == "removed"
        report["checks"].append(
            "storage VM restart retains files; explicit deletion and create replay never resurrect removed identity"
        )
        report["resources"] = [
            resources(g.process.pid) for g in guests if g.process.poll() is None
        ]
        report["disk_free_bytes"] = shutil.disk_usage(work).free
        assert report["disk_free_bytes"] >= 20 * 1024**3
        for guest in guests:
            if guest.process.poll() is None:
                stop_guest(guest)
        report.succeed()
    except BaseException as error:
        report["error"] = repr(error)
        if storage is not None and storage.process.poll() is None:
            try:
                execute(storage, "/bin/busybox killall -TERM capsid-workspace")
                diagnostics = []
                for number in (1, 2):
                    result = storage.request(
                        {"kind": "exec_status", "exec_id": f"service-{number}"}
                    )
                    if result.get("state", {}).get("kind") != "running":
                        diagnostics.append(result)
                report["service_diagnostics"] = diagnostics
            except Exception as diagnostic_error:
                report["diagnostic_error"] = repr(diagnostic_error)
        raise
    finally:
        for route in routes:
            try:
                route.close()
            except Exception as error:
                report["cleanup"].append({"route_error": repr(error)})
                report.fail()
        for guest in guests:
            forced = guest.process is not None and guest.process.poll() is None
            try:
                if forced:
                    stop_guest(guest)
                    forced = False
                guest.close()
                shutil.copyfile(guest.log_path, args.report_dir / guest.log_path.name)
                report["cleanup"].append(
                    {"identity": guest.identity, "forced": forced, "stopped": True}
                )
            except Exception as error:
                report["cleanup"].append(
                    {"identity": guest.identity, "forced": forced, "error": repr(error)}
                )
                report.fail()
                try:
                    guest.close()
                except Exception as close_error:
                    report["cleanup"].append({"close_error": repr(close_error)})
        if any(item.get("forced") for item in report["cleanup"]):
            report.fail()
        report["observer"] = observer.close()
        report["live_processes"] = [
            g.identity for g in guests if g.identity and process(g.identity)
        ]
        if report["observer"]["errors"] or report["live_processes"]:
            report.fail()
        report.save()
        if all(g.confirmed_stopped for g in guests):
            shutil.rmtree(work)
    print(json.dumps(report, indent=2))
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
