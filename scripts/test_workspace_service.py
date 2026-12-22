#!/usr/bin/env python3
"""Qualify the guest storage service with three real VMs and fixed fixture routes."""

from acceptance_arguments import SSHFS, suite_parser
from acceptance_process import wait_until
from acceptance_suite import suite
from guest_channel import connect, receive, send
from guest_images import digest
from guest_vm import Guest, launch, stop_guest
from workspace_guest import (
    DATA_PORT,
    VERSION,
    execute,
    grant,
    identity,
    mount,
    quota_disk,
    rpc,
    start_service,
    storage_guest,
)


def checks(storage, parent, child, report):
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
        "/bin/capsid-workspace serve /storage /bin/sftp-server",
        success=False,
    )
    rpc(storage, {**create, "uid": 1_000_001}, error=True)
    rpc(storage, {**create, "workspace": foreign, "uid": 1_000_001})
    cancelled = {**create, "workspace": identity(), "uid": 1_000_002}
    assert rpc(storage, {**cancelled, "kind": "delete"})["state"] == "removed"
    assert rpc(storage, cancelled)["state"] == "removed"
    report.check("a creation that arrives after its deletion creates nothing")
    report.check("a creation whose reply was lost is replayed under the same user ID")
    writer = grant(storage, workspace, child)
    reader = grant(storage, workspace, parent, "read_only")
    rpc(storage, {"kind": "grant", "grant": writer}, lose_response=True)
    assert (
        rpc(storage, {"kind": "grant", "grant": writer})["grant"]["state"] == "active"
    )
    rpc(storage, {"kind": "grant", "grant": reader})
    with connect(storage.root, DATA_PORT) as stream:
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
    mount(report, child, storage, 2400, writer)
    mount(report, parent, storage, 2401, reader)
    execute(child, "/bin/workspace-probe publish /mnt/alpha/result first")
    assert execute(parent, "cat /mnt/alpha/result") == "first"
    execute(child, "/bin/workspace-probe publish /mnt/alpha/result second")
    report.check(
        "a reader sees each file that the writer replaces",
        execute(parent, "cat /mnt/alpha/result") == "second",
    )
    execute(parent, "echo forbidden > /mnt/alpha/forbidden", success=False)
    execute(
        child,
        f"/bin/busybox ln -s /storage/workspaces/{foreign}/data /mnt/alpha/foreign",
    )
    execute(parent, "cat /mnt/alpha/foreign/result", success=False)
    execute(child, "/bin/busybox ln -s /state/private /mnt/alpha/private")
    execute(parent, "cat /mnt/alpha/private", success=False)
    report.check("a read-only client can't write, or follow links out of the workspace")
    execute(
        child,
        "/bin/busybox dd if=/dev/zero of=/mnt/alpha/large bs=4096 count=256",
        success=False,
    )
    execute(
        child,
        "for n in $(/bin/busybox seq 1 32); do touch /mnt/alpha/i-$n || exit 1; done",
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
    report.check(
        "the service still answers for a workspace that used up its bytes and inodes"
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
    execute(child, "/bin/workspace-probe assert-disconnected /mnt/alpha/result")
    replacement = grant(storage, workspace, child)
    rpc(storage, {"kind": "grant", "grant": replacement})
    mount(report, child, storage, 2402, replacement, target="/mnt/replacement")
    execute(
        child,
        "/bin/busybox rm /mnt/replacement/large /mnt/replacement/i-* /mnt/replacement/foreign /mnt/replacement/private",
    )
    execute(child, "/bin/workspace-probe publish /mnt/replacement/result retained")
    assert execute(parent, "cat /mnt/alpha/result") == "retained"
    execute(child, "/bin/workspace-probe assert-disconnected /mnt/alpha/result")
    report.check("a revoked writer stays cut off after another takes its place")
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
        (parent, 2401, "/mnt/alpha"),
        (child, 2402, "/mnt/replacement"),
    ):
        client.wait(
            {"kind": "exec_status", "exec_id": f"mount-{port}"},
            lambda r: r.get("state", {}).get("kind") == "exited",
        )
        execute(client, f"/bin/workspace-probe assert-disconnected {target}/result")
    report.check("a restarted service keeps the files and revokes every earlier grant")
    return workspace, create


def main():
    args = suite_parser(__doc__, prepared=SSHFS).parse_args()
    with suite(args, free_disk_gib=23, prepared_sha256=digest(args.prepared)) as report:
        disk = quota_disk(report.root / "workspaces.ext4", size_mib=1024)
        storage = storage_guest(report, args.prepared, disk)

        def diagnose(guest=storage):
            if report.passed or guest.process.poll() is not None:
                return
            execute(guest, "/bin/busybox killall -TERM capsid-workspace")
            report["service"] = [
                guest.request({"kind": "exec_status", "exec_id": f"service-{number}"})
                for number in (1, 2)
            ]

        report.defer(diagnose)
        parent = Guest(report, args.prepared, memory_mib=512)
        child = Guest(report, args.prepared)
        launch(parent, "parent")
        launch(child, "child")
        workspace, create = checks(storage, parent, child, report)
        stop_guest(storage)
        storage = storage_guest(report, args.prepared, disk)
        assert rpc(storage, create)["state"] == "ready"
        recovered = grant(storage, workspace, parent, "read_only")
        rpc(storage, {"kind": "grant", "grant": recovered})
        mount(report, parent, storage, 2403, recovered, target="/mnt/recovered")
        report.check(
            "another storage VM serves the files on the same disk",
            execute(parent, "cat /mnt/recovered/result") == "retained",
        )
        rpc(storage, {"kind": "revoke", "grant": recovered})
        rpc(storage, {**create, "kind": "delete"}, lose_response=True)
        assert rpc(storage, {**create, "kind": "delete"})["state"] == "removed"
        report.check(
            "a replayed creation doesn't bring a deleted workspace back",
            rpc(storage, create)["state"] == "removed",
        )
        for guest in (storage, parent, child):
            stop_guest(guest)
        report.succeed()


if __name__ == "__main__":
    main()
