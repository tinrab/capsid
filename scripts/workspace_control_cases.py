"""CLI storage lifecycle checks shared with the outbound-worker fixture."""

import json
import shutil
import uuid

from acceptance_process import process


def outbound_storage(
    session,
    node,
    prepared,
    worker_root,
    instances,
    checked,
    client_node,
    client_root,
    *,
    mounts=False,
    restart_client_worker=None,
    partition_writer=None,
    run_jobs=None,
):
    name = "workspace-storage"
    session.command(
        "volume",
        "create",
        "workspace-data",
        "--node",
        node,
        "--size",
        "128MiB",
        "--filesystem",
        "ext4-quota",
    )
    instances.append(name)
    session.command(
        "run",
        "-d",
        "--name",
        name,
        "--node",
        node,
        "--prepared",
        prepared,
        "--egress",
        "none",
        "--memory-mib",
        512,
        "--writable-mib",
        64,
        "--mount",
        "volume=workspace-data,target=/storage",
        "--",
        "/bin/cell-workspace",
        "serve",
        "/storage",
        "/dev/vdd",
        "/bin/sftp-server",
        timeout=300,
    )
    storage = session.wait(
        lambda: (
            value
            if (value := session.inspect(name))["observed"]["kind"] == "running"
            else None
        ),
        timeout=60,
    )
    owner = json.loads(
        (worker_root / "attempts" / storage["attempt"] / "status.json").read_bytes()
    )["vmm"]["process"]
    request = str(uuid.uuid4())
    creation = (
        "workspace",
        "create",
        "remote-result",
        "--storage",
        name,
        "--request-id",
        request,
    )
    accepted = json.loads(session.command(*creation))

    def workspace():
        return json.loads(session.command("workspace", "inspect", accepted["id"]))[
            "workspace"
        ]

    ready = session.wait(
        lambda: value if (value := workspace())["state"]["kind"] == "ready" else None,
        timeout=30,
    )
    assert ready["blocked"] is None and ready["storage"] == storage["id"]
    path = f"/storage/workspaces/{ready['id']}/data"
    assert session.command(
        "exec", name, "--", "/bin/busybox", "stat", "-c", "%u", path
    ).strip() == str(ready["uid"])
    assert json.loads(session.command(*creation)) == ready
    checked(
        "workspace_materialization_and_receipt_replay_use_authenticated_outbound_worker_channels"
    )
    client_name = "workspace-client"
    instances.append(client_name)
    session.command(
        "run",
        "-d",
        "--name",
        client_name,
        "--node",
        client_node,
        "--prepared",
        prepared,
        "--egress",
        "none",
        "--memory-mib",
        256,
        "--writable-mib",
        64,
        *(
            [
                "--workspace",
                f"workspace={ready['id']},target=/workspaces/result,mode=rw",
            ]
            if mounts
            else []
        ),
        *(
            [
                "--",
                "/bin/sh",
                "-c",
                "if test -f /state/require-workspace; then "
                "cat /workspaces/result/value > /state/boot-read || exit 73; "
                "else /bin/workspace-probe publish /workspaces/result/initial initial-outbound || exit 74; "
                "fi; exec /app/hello long",
            ]
            if mounts
            else []
        ),
        timeout=300,
    )
    client = session.wait(
        lambda: (
            value
            if (value := session.inspect(client_name))["observed"]["kind"] == "running"
            else None
        ),
        timeout=60,
    )
    client_owner = json.loads(
        (client_root / "attempts" / client["attempt"] / "status.json").read_bytes()
    )["vmm"]["process"]
    if mounts:
        binding = next(
            value
            for value in json.loads(
                session.command("workspace", "inspect", ready["id"])
            )["attachments"]
            if value["instance"] == client["id"]
        )
        assert (
            session.command(
                "exec", client_name, "--", "cat", "/workspaces/result/initial"
            )
            == "initial-outbound"
        )
        checked(
            "outbound_declared_workspace_is_mounted_before_the_first_application_write"
        )
    else:
        binding = json.loads(
            session.command(
                "workspace",
                "attach",
                ready["id"],
                "--instance",
                client_name,
                "--attempt",
                client["attempt"],
                "--target",
                "/workspaces/result",
                "--write",
            )
        )

    def grant():
        return json.loads(session.command("workspace", "attachment", binding["id"]))

    def wait_mounted(*, fresh=None):
        try:
            session.wait(
                lambda: (
                    (value := grant())["execution"]["mount"]["kind"] == "mounted"
                    and (fresh is None or value["execution"]["id"] != fresh)
                ),
                timeout=60,
            )
        except BaseException:
            (session.report_dir / "workspace-client.json").write_text(
                json.dumps(grant(), indent=2) + "\n"
            )
            for filename in ["supervisor.json", "status.json", "serial-log.json"]:
                source = client_root / "attempts" / client["attempt"] / filename
                if source.exists():
                    shutil.copyfile(
                        source, session.report_dir / f"workspace-client-{filename}"
                    )
            raise

    active = session.wait(
        lambda: (
            value
            if (value := grant())["execution"]["grant"]["kind"] == "active"
            else None
        ),
        timeout=30,
    )
    assert active["execution"]["grant"]["storage_attempt"] == storage["attempt"]
    if mounts:
        wait_mounted()
        session.command(
            "exec",
            client_name,
            "--",
            "/bin/workspace-probe",
            "publish",
            "/workspaces/result/value",
            "outbound-data",
        )
        assert (
            session.command("exec", name, "--", "/bin/busybox", "cat", f"{path}/value")
            == "outbound-data"
        )
        if partition_writer is None:
            raise AssertionError(
                "workspace workflow requires the control-partition callback"
            )
        binding = partition_writer(ready, binding, client)
        session.command("workspace", "detach", binding["id"])
        session.wait(
            lambda: (
                (value := grant())["execution"]["mount"]["kind"] == "detached"
                and value["execution"]["grant"]["kind"] == "revoked"
            ),
            timeout=30,
        )
        binding = json.loads(
            session.command(
                "workspace",
                "attach",
                ready["id"],
                "--instance",
                client_name,
                "--attempt",
                client["attempt"],
                "--target",
                "/workspaces/result",
            )
        )
        wait_mounted()
        assert (
            session.command(
                "exec",
                client_name,
                "--",
                "/bin/busybox",
                "cat",
                "/workspaces/result/value",
            )
            == "outbound-data"
        )
        session.execute(
            "exec",
            client_name,
            "--",
            "/bin/sh",
            "-c",
            "echo forbidden > /workspaces/result/denied",
            expected=1,
        )
        checked(
            "workspace_writer_and_reader_use_authenticated_data_routes_across_outbound_workers_without_manual_bridges"
        )
        if restart_client_worker is None:
            raise AssertionError(
                "workspace workflow requires the owned worker restart callback"
            )
        previous_grant = grant()["execution"]["id"]
        restart_client_worker()
        assert process(client_owner), "client VM ended during worker daemon crash"
        wait_mounted(fresh=previous_grant)
        assert session.inspect(client_name)["attempt"] == client["attempt"]
        assert (
            session.command(
                "exec", client_name, "--", "cat", "/workspaces/result/value"
            )
            == "outbound-data"
        )
        checked(
            "worker_daemon_crash_preserves_the_client_vm_and_restores_its_mount_with_fresh_authority"
        )
        session.command(
            "exec", client_name, "--", "/bin/sh", "-c", "touch /state/require-workspace"
        )
        previous = client["attempt"]
        session.command("stop", client_name)
        session.wait(lambda: not process(client_owner), timeout=15)
        session.command("start", client_name, timeout=90)
        client = session.inspect(client_name)
        assert client["attempt"] != previous
        client_owner = json.loads(
            (client_root / "attempts" / client["attempt"] / "status.json").read_bytes()
        )["vmm"]["process"]
        wait_mounted()
        assert session.command(
            "exec", client_name, "--", "cat", "/state/boot-read"
        ) == ("outbound-data")
        checked(
            "outbound_client_restart_restores_required_mounts_before_application_launch"
        )
    session.command("stop", client_name)
    session.wait(lambda: not process(client_owner), timeout=15)
    released = session.wait(
        lambda: (
            value
            if (value := grant())["execution"]["grant"]["kind"] == "revoked"
            else None
        ),
        timeout=30,
    )
    assert released["execution"]["mount"]["kind"] == "detached"
    session.command("rm", client_name)
    instances.remove(client_name)
    checked("outbound_client_vm_termination_revokes_its_storage_grant_across_workers")
    if mounts:
        if run_jobs is None:
            raise AssertionError(
                "workspace workflow requires the bounded OCI jobs callback"
            )
        run_jobs(storage)
    session.execute("rm", name, expected=1)
    session.execute("volume", "rm", "workspace-data", expected=1)
    removal = str(uuid.uuid4())
    session.command("workspace", "rm", ready["id"], "--request-id", removal)
    removed = session.wait(
        lambda: value if (value := workspace())["state"]["kind"] == "removed" else None,
        timeout=30,
    )
    assert removed["state"] == {"kind": "removed", "request": removal}
    assert json.loads(session.command(*creation)) == removed
    session.command("exec", name, "--", "/bin/sh", "-c", f"test ! -e {path}")
    session.command("stop", name)
    session.wait(lambda: not process(owner), timeout=15)
    session.command("rm", name)
    instances.remove(name)
    session.command("volume", "rm", "workspace-data")
    checked(
        "outbound_workspace_deletion_requires_storage_acknowledgement_before_releasing_volume_references"
    )
