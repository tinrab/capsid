#!/usr/bin/env python3
"""Exercise unchanged cluster workloads across distinct Linux SSH hosts."""

import argparse
import json
import os
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_process import process
from acceptance_remote import distinct
from cli_session import CliSession
from node_observer import NodeObserver
from release_bundle import digest, unpack
from remote_node_probe import preflight
from reply_drop import drop_reply
from worker_reply_drop import WorkerReplyDrop

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--ssh-config", type=Path, required=True)
    parser.add_argument("--worker-host", required=True)
    parser.add_argument(
        "--controller-endpoint",
        required=True,
        help="private host IP:port reachable from the worker",
    )
    parser.add_argument("--topology", choices=["virtual", "physical"], required=True)
    parser.add_argument(
        "--worker-vm-inputs",
        type=Path,
        help="hard-reset an owned qualification VM and verify retained-instance recovery",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    parser.add_argument("--lost-replies", action="store_true")
    parser.add_argument("--worker-reply-loss", action="store_true")
    parser.add_argument("--stale-observations", action="store_true")
    parser.add_argument(
        "--worker-memory-pressure",
        type=Path,
        help="owned VM metadata required for global worker memory pressure",
    )
    parser.add_argument(
        "--require-vm-survival",
        action="store_true",
        help="require an unchanged quiet VM to survive worker ENOSPC",
    )
    parser.add_argument(
        "--worker-disk-full",
        action="store_true",
        help="fill only a bounded dedicated worker /var/tmp tmpfs",
    )
    parser.add_argument(
        "--worker-install",
        action="store_true",
        help="install and enable the packaged worker service",
    )
    parser.add_argument(
        "--legacy-archive",
        type=Path,
        help="preceding archive without worker-service support",
    )
    parser.add_argument(
        "--worker-profile",
        type=Path,
        help="public labels and ingress JSON for the installed worker",
    )
    args = parser.parse_args()
    if args.worker_memory_pressure:
        vm = json.loads(args.worker_memory_pressure.read_text())
        vm_root = Path(vm["root"])
        assert args.topology == "virtual" and not vm["runtime_state_removed"]
        assert vm_root.parent == Path("/var/tmp") and vm_root.name.startswith(
            "cell-cluster-vm-"
        )
        assert vm_root.stat().st_uid == os.getuid() and process(vm["vm_process"])
        assert Path(vm["ssh_config"]).resolve() == args.ssh_config.resolve()
    if args.require_vm_survival and not args.worker_disk_full:
        parser.error("--require-vm-survival requires --worker-disk-full")
    if args.worker_reply_loss and args.worker_install:
        parser.error(
            "--worker-reply-loss currently uses the transient owned worker fixture"
        )
    if args.stale_observations and not args.worker_reply_loss:
        parser.error("--stale-observations requires --worker-reply-loss")
    if args.worker_profile and not args.worker_install:
        parser.error("--worker-profile requires --worker-install")
    if args.worker_vm_inputs and args.topology != "virtual":
        parser.error("--worker-vm-inputs requires --topology virtual")
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-ch-", default_dir="/var/tmp"))
    token = uuid.uuid4().hex
    modules = {
        name: (REPO / "scripts" / f"{name}.py").read_text()
        for name in ["release_bundle", "remote_node_probe", "worker_memory_pressure"]
    }
    helper = "import sys,types\n"
    helper += f"for name,source in {modules!r}.items():\n module=types.ModuleType(name)\n sys.modules[name]=module\n exec(source,module.__dict__)\n"
    helper += (REPO / "scripts/cluster_worker_probe.py").read_text()
    shutil.copyfile(__file__, output / "driver.py")
    (output / "worker-probe.py").write_text(helper)
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "driver_sha256": digest(Path(__file__)),
        "worker_probe_sha256": digest(REPO / "scripts/cluster_worker_probe.py"),
        "topology": args.topology,
        "actual_separate_machine": False,
        "physical_hosts_qualified": False,
        "diagnostic_unjailed": True,
        "worker_installed": args.worker_install,
        "lost_replies": args.lost_replies,
        "worker_reply_loss_enabled": args.worker_reply_loss,
        "stale_observations_enabled": args.stale_observations,
        "worker_disk_full_enabled": args.worker_disk_full,
        "worker_memory_pressure_enabled": bool(args.worker_memory_pressure),
        "worker_memory_pressure_sha256": digest(
            REPO / "scripts/worker_memory_pressure.py"
        ),
        "require_vm_survival": args.require_vm_survival,
        "worker_reply_drop_sha256": digest(REPO / "scripts/worker_reply_drop.py"),
        "reply_drop_sha256": digest(REPO / "scripts/reply_drop.py"),
    }
    profile = json.loads(args.worker_profile.read_text()) if args.worker_profile else {}
    if args.worker_profile:
        shutil.copyfile(args.worker_profile, output / "worker-profile.json")
        report["worker_profile"] = profile
        report["worker_profile_sha256"] = digest(args.worker_profile)
    session, observer, source_observer, agent = None, None, None, None
    control_proxy = None
    remote_owned = False
    local_worker = root / "w"
    worker_owner = SimpleNamespace(root=local_worker, daemon=None)

    def remote(mode, data=None, archive=None):
        command = [
            "ssh",
            "-F",
            str(args.ssh_config.resolve()),
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=10",
            args.worker_host,
            shlex.join(
                [
                    "python3",
                    "-c",
                    helper,
                    mode,
                    token,
                    *([report["archive_sha256"]] if mode == "prepare" else []),
                ]
            ),
        ]
        with archive.open("rb") if archive else open(os.devnull, "rb") as source:
            result = subprocess.run(
                command,
                input=data,
                stdin=source if data is None else None,
                capture_output=True,
                timeout=120,
                check=False,
            )
        assert result.returncode == 0, (mode, result.stderr.decode())
        return json.loads(result.stdout)

    def checked(label):
        report["checks"].append(label)
        print("PASS: " + label, flush=True)

    def lose_reply(route, *arguments):
        with drop_reply(
            root / "drop.sock", session.socket_path, "POST", route
        ) as fault:
            result = subprocess.run(
                [str(session.cell), "--socket", str(fault.path), *map(str, arguments)],
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
                env=session.environment,
            )
            assert result.returncode != 0, "CLI observed the supposedly lost reply"
            assert len(fault.dropped) == 1 and not fault.errors, (
                fault.dropped,
                fault.errors,
                result.stderr,
            )
            record = dict(fault.dropped[0], client_exit_code=result.returncode)
            report.setdefault("dropped_replies", []).append(record)
            return record

    def contains_process(observation, record):
        return any(
            p["boot_id"] == observation["boot_id"]
            and p["pid"] == record["pid"]
            and p["start_ticks"] == record["start_ticks"]
            for p in observation["live_processes"]
        )

    def reset_worker_vm():
        assert args.topology == "virtual", "VM reset is unavailable in physical mode"
        info = json.loads(args.worker_vm_inputs.read_text())
        vm_root = Path(info["root"])
        assert (
            vm_root.parent == Path("/var/tmp")
            and vm_root.name.startswith("cell-cluster-vm-")
            and not vm_root.is_symlink()
        )
        assert not info["runtime_state_removed"]
        assert Path(info["ssh_config"]).resolve() == args.ssh_config.resolve()
        assert process(info["vm_process"]), "owned VM process has ended"
        argv = (
            Path(f"/proc/{info['vm_process']['pid']}/cmdline").read_bytes().split(b"\0")
        )
        assert Path(os.fsdecode(argv[0])).name == "qemu-system-x86_64"
        assert any(os.fsencode(vm_root / "node.qcow2") in arg for arg in argv)
        resolved = subprocess.run(
            ["ssh", "-G", "-F", str(args.ssh_config.resolve()), args.worker_host],
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
        )
        settings = dict(line.split(" ", 1) for line in resolved.stdout.splitlines())
        assert settings["hostname"] == "127.0.0.1" and settings["port"] == str(
            info["ssh_port"]
        )
        assert all(
            settings.get(key, "none") == "none"
            for key in ["proxycommand", "proxyjump", "controlpath"]
        ), "VM reset requires a direct SSH connection"
        assert any(
            f"hostfwd=tcp:127.0.0.1:{info['ssh_port']}-:22".encode() in arg
            for arg in argv
        )
        qmp = vm_root / "qmp.sock"
        assert qmp.stat().st_uid == os.geteuid()
        assert any(os.fsencode("unix:" + str(qmp)) in arg for arg in argv)
        with socket.socket(socket.AF_UNIX) as connection:
            connection.settimeout(10)
            connection.connect(str(qmp))
            with connection.makefile("rwb", buffering=0) as stream:
                json.loads(stream.readline())
                for action in ["qmp_capabilities", "system_reset"]:
                    stream.write((json.dumps({"execute": action}) + "\n").encode())
                    while True:
                        reply = json.loads(stream.readline())
                        assert "error" not in reply, reply
                        if "return" in reply:
                            break
        return info["vm_process"]

    def wait(predicate, timeout=120):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if value := predicate():
                return value
            time.sleep(0.2)
        raise TimeoutError("expected cross-host cluster state did not arrive")

    def inspect():
        return json.loads(session.command("workload", "inspect", "distributed"))

    def running(count):
        entries = [
            r
            for r in inspect()["replicas"]
            if r["replica"]["state"]["kind"] not in {"removed", "retiring", "deleting"}
        ]
        current = [
            r["instance"]
            for r in entries
            if r["instance"] and r["instance"]["observed"]["kind"] == "running"
        ]
        return current if len(entries) == count and len(current) == count else None

    def online(node):
        return any(
            n["id"] == node and n["availability"] == "online"
            for n in json.loads(session.command("cluster", "nodes", "--json"))
        )

    def snapshot(instances):
        distant = remote("observe")
        current = {}
        for instance in instances:
            attempt = instance["attempt"]
            status = (
                distant["attempts"][attempt]
                if instance["worker"] == remote_id
                else json.loads(
                    (local_worker / "attempts" / attempt / "status.json").read_text()
                )
            )
            current[instance["id"]] = {
                "attempt": attempt,
                "vmm": status["vmm"]["process"],
            }
        return current

    try:
        source, target = preflight(), remote("preflight")
        report["source_identity"], report["target_identity"] = source, target
        assert distinct(source, target), (
            "source and worker must have distinct boot and machine IDs"
        )
        assert source["kvm"] and target["kvm"] and target["user_manager"]
        if args.topology == "physical":
            detected = subprocess.run(
                ["systemd-detect-virt", "--vm"],
                capture_output=True,
                text=True,
                check=False,
            )
            assert detected.returncode == 1 and target["virtualization"] == "none", (
                "physical mode rejects virtual machines"
            )
        report["actual_separate_machine"] = True
        checked(
            "distinct_linux_kernels_and_filesystems_have_real_kvm_and_remote_user_services"
        )
        package = root / "node"
        manifest = unpack(args.archive.resolve(), package)
        cell = package / "bin/cell"
        report["cell_sha256"] = digest(cell)
        assert report["cell_sha256"] == manifest["files"]["bin/cell"]["sha256"]
        os.environ.update(
            PATH=str(package / "bin") + os.pathsep + os.environ["PATH"],
            CELL_CONFIG_DIR=str(root / "client"),
            MKE2FS_CONFIG=str(package / "share/cell/mke2fs.conf"),
        )
        state = root / "s"
        state.mkdir(mode=0o700)
        session = CliSession(
            cell, state, output, True, package / "share/cell/guests/builder.json"
        )
        observer = NodeObserver(worker_owner)
        source_observer = NodeObserver(session)
        session.start()
        session.initialize_cluster(args.controller_endpoint)
        remote_owned = True
        prepared = remote("prepare", archive=args.archive)
        if args.worker_disk_full:
            report["disk_pressure_preflight"] = remote("disk_status")
        assert prepared["cell_sha256"] == report["cell_sha256"]
        grant = root / "grant.json"
        session.command("cluster", "token", "--output", grant)
        remote_id = remote("enroll", data=grant.read_bytes())["node"]
        if args.worker_install:
            report["worker_installation"] = remote(
                "install", data=json.dumps(profile).encode() if profile else None
            )
        grant.unlink()
        grant = root / "local-grant.json"
        session.command("cluster", "token", "--output", grant)
        joined = subprocess.run(
            [
                str(cell),
                "node",
                "join",
                "--state-dir",
                str(local_worker),
                "--enrollment-file",
                str(grant),
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
        local_id = json.loads(joined.stdout)["node"]
        grant.unlink()
        if args.worker_reply_loss:
            credentials = remote("control_credentials")
            control_proxy = WorkerReplyDrop(
                root / "control-proxy",
                json.loads((state / "cluster/identity.json").read_text()),
                credentials,
            )
            del credentials
            remote(
                "control_endpoint",
                data=json.dumps({"endpoint": control_proxy.endpoint}).encode(),
            )
        remote("start")
        wait(lambda: online(remote_id))
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        definition = root / "distributed.toml"
        definition.write_text(
            'name="distributed"\nkind="service"\nimage="base"\negress="none"\nentrypoint="/bin/sh"\ncommand=["-c","echo once >> /tmp/boots; echo cross-host-live; while :; do sleep 1; done"]\n[resources]\ncpu=1\nmemory="128MiB"\nwritable="32MiB"\n[placement]\nmode="cluster"\n'
            + (
                "\n[placement.labels]\n"
                + "".join(
                    json.dumps(k) + "=" + json.dumps(v) + "\n"
                    for k, v in profile["labels"].items()
                )
                if profile.get("labels")
                else (
                    ""
                    if args.worker_install
                    else '[placement.labels]\npool="compute"\n'
                )
            )
        )
        declaration_sha = digest(definition)
        request = str(uuid.uuid4())
        if args.lost_replies:
            lost = lose_reply(
                "/v1/workloads", "deploy", definition, "-d", "--request-id", request
            )
            assert lost["request_id"] == request
        session.command("deploy", definition, "-d", "--request-id", request)
        first = wait(lambda: running(1))[0]
        assert first["worker"] == remote_id
        assert "cross-host-live" in session.command("logs", first["id"])
        assert not remote("observe")["controller_database_present"]
        checked(
            "unchanged_declaration_transfers_its_image_and_runs_on_the_ssh_host_without_a_worker_controller"
        )
        if control_proxy:
            wait(
                lambda: any(
                    r["event"] == "delivery_replayed"
                    for r in control_proxy.proof()["records"]
                )
            )
            dropped = next(
                r
                for r in control_proxy.proof()["records"]
                if r["event"] == "delivery_reply_dropped"
            )
            assert (dropped["instance"], dropped["attempt"]) == (
                first["id"],
                first["attempt"],
            )
            checked(
                "lost_worker_delivery_reply_replays_the_exact_committed_command_and_original_remote_attempt"
            )
        if args.lost_replies:
            current = inspect()
            assert (
                current["workload"]["id"] == lost["workload"]
                and current["revision"]["id"] == lost["revision"]
            )
            assert current["workload"]["generation"] == lost["generation"]
            assert (
                session.command(
                    "exec", first["id"], "--", "/bin/cat", "/tmp/boots"
                ).strip()
                == "once"
            )
            checked(
                "lost_committed_deploy_reply_replays_the_same_workload_revision_and_single_remote_launch"
            )
        if args.worker_install:
            observed = remote("observe")
            assert observed["service_enabled"] == "enabled"
            if profile:
                node = next(
                    n
                    for n in json.loads(session.command("cluster", "nodes", "--json"))
                    if n["id"] == remote_id
                )
                assert node["report"]["scheduling"]["labels"] == profile.get(
                    "labels", {}
                )
                assert (
                    node["report"]["ingress"]["endpoint"] == profile["ingress_endpoint"]
                )
            installed = remote("install")
            assert (
                installed["worker_pid"] == report["worker_installation"]["worker_pid"]
            )
            assert installed["active"] == report["worker_installation"]["active"]
            assert (
                snapshot([first])[first["id"]]["vmm"]
                == observed["attempts"][first["attempt"]]["vmm"]["process"]
            )
            checked(
                "repeated_packaged_worker_installation_adopts_the_same_service_process_invocation_and_running_vm"
            )
            if args.legacy_archive:
                rejected = remote("reject_legacy", archive=args.legacy_archive)
                assert rejected["rejected"] and rejected["installation_unchanged"]
                assert rejected["observation"]["service_pid"] == installed["worker_pid"]
                checked(
                    "a_release_without_worker_service_support_is_refused_before_selection_or_live_worker_changes"
                )
            remote("crash")
            wait(
                lambda: (
                    observation
                    if (observation := remote("observe"))["service_pid"]
                    not in {0, installed["worker_pid"]}
                    and observation.get("agent")
                    and observation["agent"]["process"]["pid"]
                    == observation["service_pid"]
                    and online(remote_id)
                    else None
                )
            )
            assert contains_process(
                remote("observe"),
                observed["attempts"][first["attempt"]]["vmm"]["process"],
            )
            checked(
                "systemd_automatically_restarts_a_killed_installed_worker_without_terminating_its_application_vm"
            )
        with (output / "local-worker.log").open("wb") as log:
            agent = subprocess.Popen(
                [
                    "taskset",
                    "-c",
                    str(min(os.sched_getaffinity(0))),
                    str(cell),
                    "worker",
                    "--state-dir",
                    str(local_worker),
                    "--diagnostic-unjailed",
                    *[
                        argument
                        for key, value in (
                            profile.get("labels") or {"pool": "compute"}
                        ).items()
                        for argument in ["--label", f"{key}={value}"]
                    ],
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        wait(lambda: online(local_id))
        worker_owner.daemon = agent
        scale_request = str(uuid.uuid4())
        if args.lost_replies:
            lost_scale = lose_reply(
                "/v1/workloads/distributed/scale",
                "scale",
                "distributed",
                "--replicas",
                2,
                "-d",
                "--request-id",
                scale_request,
            )
            assert lost_scale["request_id"] == scale_request
        session.command(
            "scale", "distributed", "--replicas", 2, "-d", "--request-id", scale_request
        )
        both = wait(lambda: running(2))
        assert {i["worker"] for i in both} == {local_id, remote_id}
        assert digest(definition) == declaration_sha
        before = snapshot(both)
        checked(
            "manual_scaling_places_the_same_definition_on_both_hosts_with_independent_cpu_admission"
        )
        if args.lost_replies:
            current = inspect()
            assert (
                current["workload"]["id"] == lost_scale["workload"]
                and current["revision"]["id"] == lost_scale["revision"]
            )
            assert current["workload"]["generation"] == lost_scale["generation"]
            assert (
                current["workload"]["template_generation"]
                == lost_scale["template_generation"]
            )
            assert (
                next(i for i in both if i["id"] == first["id"])["attempt"]
                == first["attempt"]
            )
            for instance in both:
                assert (
                    session.command(
                        "exec", instance["id"], "--", "/bin/cat", "/tmp/boots"
                    ).strip()
                    == "once"
                )
            checked(
                "lost_committed_scale_reply_preserves_the_revision_original_attempt_and_exactly_two_single_launch_replicas"
            )
        session.crash_daemon()
        distant = remote("observe")
        assert contains_process(distant, before[first["id"]]["vmm"])
        session.start()
        wait(lambda: online(local_id) and online(remote_id))
        session.command("deploy", definition, "-d", "--request-id", request)
        recovered = wait(lambda: running(2))
        assert snapshot(recovered) == before
        for instance in recovered:
            assert (
                session.command(
                    "exec", instance["id"], "--", "/bin/cat", "/tmp/boots"
                ).strip()
                == "once"
            )
        checked(
            "controller_sigkill_and_deploy_replay_preserve_both_vms_attempts_and_single_application_launches"
        )
        remote("pause" if args.worker_install else "crash")
        wait(lambda: not online(remote_id), timeout=30)
        session.command("scale", "distributed", "--replicas", 0, "-d")
        distant = remote("observe")
        assert contains_process(distant, before[first["id"]]["vmm"])
        assert any(
            r["instance"]
            and r["instance"]["id"] == first["id"]
            and r["replica"]["state"]["kind"] != "removed"
            for r in inspect()["replicas"]
        )
        checked(
            "remote_agent_loss_delays_termination_observation_and_cannot_erase_live_vm_ownership"
        )
        remote("start")
        wait(
            lambda: all(
                r["replica"]["state"]["kind"] == "removed"
                for r in inspect()["replicas"]
            )
        )
        distant = remote("observe")
        assert not contains_process(distant, before[first["id"]]["vmm"])
        assert not distant["private_disks"]
        assert not process(
            before[next(i["id"] for i in both if i["worker"] == local_id)]["vmm"]
        )
        if control_proxy:
            wait(
                lambda: any(
                    r["event"] == "observation_replayed"
                    for r in control_proxy.proof()["records"]
                )
            )
            dropped = next(
                r
                for r in control_proxy.proof()["records"]
                if r["event"] == "observation_ack_dropped"
            )
            assert (dropped["instance"], dropped["attempt"]) == (
                first["id"],
                first["attempt"],
            )
            checked(
                "lost_committed_terminal_observation_ack_replays_the_exact_worker_outbox_without_relaunching_or_losing_cleanup"
            )
        session.command("workload", "rm", "distributed")
        assert digest(definition) == declaration_sha
        report["declaration_sha256"] = declaration_sha
        report["execution_before_and_after_controller_restart"] = before
        checked(
            "worker_reconnection_finishes_scale_to_zero_with_actual_termination_and_private_disk_removal"
        )
        if args.worker_disk_full:
            session.command(
                "run",
                "-d",
                "--node",
                remote_id,
                "--name",
                "full-target",
                "--entrypoint",
                "/bin/sh",
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                "base",
                "--",
                "-c",
                "echo boot >> /tmp/boots; while :; do /bin/busybox sleep 1; done",
            )
            original = wait(
                lambda: (
                    value
                    if (value := session.inspect("full-target"))["observed"]["kind"]
                    == "running"
                    else None
                )
            )
            original_vmm = remote("observe")["attempts"][original["attempt"]]["vmm"][
                "process"
            ]
            assert session.command(
                "exec", "full-target", "--", "/bin/cat", "/tmp/boots"
            ).splitlines() == ["boot"]
            session.command("exec", "full-target", "--", "/bin/busybox", "sync")
            publication_before = remote("observe")["snapshot_publications"][
                original["attempt"]
            ]
            pressure = remote("disk_fill")
            pressure["guest_sync_completed_before_pressure"] = True
            report["worker_disk_pressure"] = pressure
            checked(
                "dedicated_worker_state_filesystem_reaches_actual_enospc_with_an_existing_live_vm"
            )
            stop_client = None
            try:
                session.command(
                    "run",
                    "-d",
                    "--node",
                    local_id,
                    "--name",
                    "pressure-control",
                    "--entrypoint",
                    "/bin/sh",
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    32,
                    "base",
                    "--",
                    "-c",
                    "echo control > /tmp/proof; while :; do /bin/busybox sleep 1; done",
                )
                wait(
                    lambda: (
                        session.inspect("pressure-control")["observed"]["kind"]
                        == "running"
                    )
                )
                assert (
                    session.command(
                        "exec", "pressure-control", "--", "/bin/cat", "/tmp/proof"
                    ).strip()
                    == "control"
                )
                checked(
                    "another_worker_starts_and_executes_work_while_remote_state_storage_is_full"
                )
                stop_request = str(uuid.uuid4())
                with (output / "disk-pressure-stop.log").open("wb") as log:
                    stop_client = subprocess.Popen(
                        [
                            str(session.cell),
                            "--socket",
                            str(session.socket_path),
                            "stop",
                            "full-target",
                            "--request-id",
                            stop_request,
                        ],
                        stdout=log,
                        stderr=log,
                        env=session.environment,
                    )
                stopped_intent = wait(
                    lambda: (
                        value
                        if (value := session.inspect("full-target"))["desired"]
                        == "stopped"
                        else None
                    )
                )
                under_pressure = remote("disk_status")
                pressure["available_bytes_during_stop"] = under_pressure[
                    "scratch_available_bytes"
                ]
                assert under_pressure["scratch_available_bytes"] == 0, under_pressure
                vmm_live = contains_process(under_pressure, original_vmm)
                if args.require_vm_survival:
                    assert vmm_live, "quiet VM exited during worker state exhaustion"
                    publication_after = under_pressure["snapshot_publications"][
                        original["attempt"]
                    ]
                    assert publication_after == publication_before
                    pressure["unchanged_publications"] = publication_after
                if vmm_live:
                    assert stopped_intent["observed"]["kind"] not in {
                        "stopped",
                        "removed",
                    }
                assert stopped_intent["attempt"] == original["attempt"]
                pressure.update(
                    instance=original["id"],
                    attempt=original["attempt"],
                    vmm=original_vmm,
                    vmm_live_during_full_disk=vmm_live,
                    observed_during_full_disk=stopped_intent["observed"]["kind"],
                    stop_request=stop_request,
                )
                checked(
                    "accepted_stop_under_enospc_retains_the_attempt_and_does_not_claim_a_live_vm_is_stopped"
                )
            finally:
                pressure["release"] = remote("disk_release")
                if stop_client is not None:
                    if not remote("observe")["service_pid"]:
                        remote("start")
                    stop_client.wait(timeout=120)
                    assert stop_client.returncode == 0, (
                        output / "disk-pressure-stop.log"
                    ).read_text()
            stopped = wait(
                lambda: (
                    value
                    if (value := session.inspect("full-target"))["observed"]["kind"]
                    == "stopped"
                    else None
                )
            )
            assert stopped["attempt"] == original["attempt"]
            assert not contains_process(remote("observe"), original_vmm)
            session.command("stop", "full-target", "--request-id", stop_request)
            session.command("start", "full-target")
            restarted = wait(
                lambda: (
                    value
                    if (value := session.inspect("full-target"))["observed"]["kind"]
                    == "running"
                    else None
                )
            )
            assert restarted["attempt"] != original["attempt"]
            pressure["marker_reads_after_restart"] = []

            def application_restarted():
                markers = session.command(
                    "exec", "full-target", "--", "/bin/cat", "/tmp/boots"
                ).splitlines()
                if (
                    not pressure["marker_reads_after_restart"]
                    or pressure["marker_reads_after_restart"][-1] != markers
                ):
                    pressure["marker_reads_after_restart"].append(markers)
                return markers == ["boot", "boot"]

            wait(application_restarted)
            pressure["restarted_attempt"] = restarted["attempt"]
            pressure["retained_launch_markers"] = 2
            for name in ["full-target", "pressure-control"]:
                session.command("stop", name)
                session.command("rm", name)
            assert not remote("observe")["private_disks"]
            checked(
                "releasing_disk_pressure_completes_the_original_stop_and_preserves_flushed_private_data_for_an_explicit_new_attempt"
            )
        if args.worker_memory_pressure:
            session.command(
                "run",
                "-d",
                "--node",
                remote_id,
                "--name",
                "memory-target",
                "--entrypoint",
                "/bin/sh",
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                "base",
                "--",
                "-c",
                "echo memory > /tmp/proof; while :; do /bin/busybox sleep 1; done",
            )
            original = wait(
                lambda: (
                    value
                    if (value := session.inspect("memory-target"))["observed"]["kind"]
                    == "running"
                    else None
                )
            )
            original_vmm = remote("observe")["attempts"][original["attempt"]]["vmm"][
                "process"
            ]
            assert (
                session.command(
                    "exec", "memory-target", "--", "/bin/cat", "/tmp/proof"
                ).strip()
                == "memory"
            )
            remote("memory_start")
            pressured = wait(
                lambda: (
                    value
                    if (value := remote("memory_status"))["state"] is not None
                    and value["state"]["phase"] == "pressured"
                    else None
                )
            )
            report["memory_pressure"] = {
                "held": pressured,
                "instance": original["id"],
                "attempt": original["attempt"],
                "vmm": original_vmm,
            }
            assert pressured["state"]["memory"]["MemAvailable"] <= 512 * 1024**2
            assert contains_process(pressured["observation"], original_vmm)
            session.command(
                "run",
                "-d",
                "--node",
                local_id,
                "--name",
                "memory-control",
                "--entrypoint",
                "/bin/sh",
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                "base",
                "--",
                "-c",
                "echo control > /tmp/proof; while :; do /bin/busybox sleep 1; done",
            )
            wait(
                lambda: (
                    session.inspect("memory-control")["observed"]["kind"] == "running"
                )
            )
            assert (
                session.command(
                    "exec", "memory-control", "--", "/bin/cat", "/tmp/proof"
                ).strip()
                == "control"
            )
            held = remote("memory_status")
            assert (
                held["state"]["phase"] == "pressured"
                and int(held["service"]["MainPID"]) > 0
            )
            assert contains_process(held["observation"], original_vmm)
            report["memory_pressure"]["during_control"] = held
            checked(
                "another_worker_boots_and_executes_while_the_owned_worker_holds_global_memory_pressure"
            )
            remote("memory_trigger")
            ended = wait(
                lambda: (
                    value
                    if int(
                        (value := remote("memory_status"))["service"].get(
                            "ExecMainStatus", "0"
                        )
                    )
                    == 9
                    and value["oom_kill"] > pressured["state"]["oom_before"]
                    else None
                )
            )
            assert ended["service"]["Result"] == "oom-kill", ended
            assert contains_process(ended["observation"], original_vmm)
            assert (
                ended["observation"]["service_pid"]
                == pressured["observation"]["service_pid"]
            )
            after = session.inspect("memory-target")
            assert (
                after["attempt"] == original["attempt"]
                and after["observed"]["kind"] == "running"
            )
            assert (
                session.command(
                    "exec", "memory-target", "--", "/bin/cat", "/tmp/proof"
                ).strip()
                == "memory"
            )
            report["memory_pressure"]["after_oom"] = ended
            checked(
                "kernel_oom_kills_the_preferred_stress_process_while_the_original_worker_agent_and_application_vm_survive"
            )
            remote("memory_cleanup")
            for name in ["memory-target", "memory-control"]:
                session.command("stop", name)
                session.command("rm", name)
            assert not contains_process(remote("observe"), original_vmm)
            assert not remote("observe")["private_disks"]
            checked(
                "both_workers_finish_lifecycle_cleanup_after_global_memory_pressure_and_a_real_kernel_oom"
            )
        if args.stale_observations:
            control_proxy.capture_terminal("delayed-target")
            session.command(
                "run",
                "-d",
                "--node",
                remote_id,
                "--name",
                "delayed-target",
                "--entrypoint",
                "/bin/sh",
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                "base",
                "--",
                "-c",
                "echo boot >> /tmp/boots; while :; do /bin/busybox sleep 1; done",
            )
            original = wait(
                lambda: (
                    value
                    if (value := session.inspect("delayed-target"))["observed"]["kind"]
                    == "running"
                    else None
                )
            )
            original_vmm = remote("observe")["attempts"][original["attempt"]]["vmm"][
                "process"
            ]
            assert session.command(
                "exec", "delayed-target", "--", "/bin/cat", "/tmp/boots"
            ).splitlines() == ["boot"]
            session.command("stop", "delayed-target")
            wait(
                lambda: any(
                    r["event"] == "stale_observation_captured"
                    for r in control_proxy.proof()["records"]
                )
            )
            assert not contains_process(remote("observe"), original_vmm)
            checked(
                "genuine_terminal_worker_observation_is_captured_before_restarting_the_same_retained_instance"
            )
            session.command("start", "delayed-target")
            current = wait(
                lambda: (
                    value
                    if (value := session.inspect("delayed-target"))["observed"]["kind"]
                    == "running"
                    else None
                )
            )
            assert (
                current["id"] == original["id"]
                and current["attempt"] != original["attempt"]
            )
            current_vmm = remote("observe")["attempts"][current["attempt"]]["vmm"][
                "process"
            ]
            assert session.command(
                "exec", "delayed-target", "--", "/bin/cat", "/tmp/boots"
            ).splitlines() == ["boot", "boot"]
            replays = []
            for observation_only in [False, True]:
                replay = control_proxy.replay_stale(observation_only=observation_only)
                replays.append(replay)
                if observation_only:
                    assert replay["status"] == 200 and replay["receipt_present"], replay
                    assert replay["acknowledged"] == {
                        "instance": original["id"],
                        "attempt": original["attempt"],
                        "sequence": replay["sequence"],
                    }, replay
                    assert (
                        replay["observation_sha256"] == replays[0]["observation_sha256"]
                    )
                    assert replay["receipt_sha256"] != replays[0]["receipt_sha256"]
                else:
                    assert replay["status"] in {200, 409}, replay
                after = session.inspect("delayed-target")
                assert (
                    after["id"] == current["id"]
                    and after["attempt"] == current["attempt"]
                )
                assert (
                    after["desired"] == "running"
                    and after["observed"]["kind"] == "running"
                ), after
                observed = remote("observe")
                assert observed["attempts"][current["attempt"]]["vmm"][
                    "process"
                ] == current_vmm and contains_process(observed, current_vmm)
                assert session.command(
                    "exec", "delayed-target", "--", "/bin/cat", "/tmp/boots"
                ).splitlines() == ["boot", "boot"]
                checked(
                    "old_observation_with_a_current_receipt_is_acknowledged_without_changing_the_new_attempt_or_its_vm"
                    if observation_only
                    else "old_authenticated_observation_cannot_replace_the_new_attempt_stop_its_vm_or_replay_application_execution"
                )
            report["stale_attempt"] = {
                "instance": current["id"],
                "previous_attempt": original["attempt"],
                "current_attempt": current["attempt"],
                "current_vmm": current_vmm,
                "reply_status": replays[0]["status"],
                "observation_only_reply_status": replays[1]["status"],
                "observation_only_acknowledged": replays[1]["acknowledged"],
                "launch_markers_after_replay": 2,
            }
            session.command("stop", "delayed-target")
            session.command("rm", "delayed-target")
            observed = remote("observe")
            assert (
                not contains_process(observed, current_vmm)
                and not observed["private_disks"]
            )
        if args.worker_vm_inputs:
            session.command(
                "run",
                "-d",
                "--node",
                remote_id,
                "--name",
                "reboot-target",
                "--entrypoint",
                "/bin/sh",
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                "base",
                "--",
                "-c",
                "echo boot >> /tmp/boots; while :; do /bin/busybox sleep 1; done",
            )
            original = wait(
                lambda: (
                    value
                    if (value := session.inspect("reboot-target"))["observed"]["kind"]
                    == "running"
                    else None
                )
            )
            session.command(
                "exec",
                "reboot-target",
                "--",
                "/bin/sh",
                "-c",
                "echo retained-before-host-reset > /tmp/persisted; /bin/busybox sync",
            )
            observation = remote("observe")
            previous_boot = observation["boot_id"]
            original_vmm = observation["attempts"][original["attempt"]]["vmm"][
                "process"
            ]
            original_disk = observation["private_disk_identities"][original["id"]]
            assert remote("flush")["flushed"]
            vm_process = reset_worker_vm()

            def new_boot():
                assert process(vm_process), "owned QEMU process ended during reset"
                try:
                    probe = subprocess.run(
                        [
                            "ssh",
                            "-F",
                            str(args.ssh_config.resolve()),
                            "-o",
                            "BatchMode=yes",
                            "-o",
                            "ConnectTimeout=3",
                            args.worker_host,
                            "cat /proc/sys/kernel/random/boot_id",
                        ],
                        capture_output=True,
                        text=True,
                        timeout=5,
                        check=False,
                    )
                except subprocess.TimeoutExpired:
                    return None
                value = probe.stdout.strip()
                return (
                    value
                    if probe.returncode == 0 and value and value != previous_boot
                    else None
                )

            current_boot = wait(new_boot)
            assert process(vm_process), "owned QEMU process ended during reset"
            after_reset = remote("preflight")
            assert after_reset["boot_id"] == current_boot
            assert after_reset["machine_id"] == target["machine_id"]
            checked(
                "owned_worker_vm_hard_reset_changes_the_kernel_boot_identity_without_replacing_its_disk"
            )
            if not args.worker_install:
                remote("start")
            wait(
                lambda: any(
                    n["id"] == remote_id
                    and n["availability"] == "online"
                    and (n.get("report") or {}).get("boot_id") == current_boot
                    for n in json.loads(session.command("cluster", "nodes", "--json"))
                )
            )
            interrupted = wait(
                lambda: (
                    value
                    if (value := session.inspect("reboot-target"))["observed"]["kind"]
                    == "unknown"
                    else None
                )
            )
            assert (
                interrupted["id"] == original["id"]
                and interrupted["attempt"] == original["attempt"]
            )
            assert "reboot" in interrupted["observed"]["reason"]
            observation = remote("observe")
            if args.worker_install:
                assert (
                    observation["service_enabled"] == "enabled"
                    and observation["service_pid"] > 0
                )
                if profile:
                    node = next(
                        n
                        for n in json.loads(
                            session.command("cluster", "nodes", "--json")
                        )
                        if n["id"] == remote_id
                    )
                    assert node["report"]["scheduling"]["labels"] == profile.get(
                        "labels", {}
                    )
                    assert (
                        node["report"]["ingress"]["endpoint"]
                        == profile["ingress_endpoint"]
                    )
            assert (
                observation["private_disk_identities"][original["id"]] == original_disk
            )
            assert any(
                p["boot_id"] == previous_boot
                and p["pid"] == original_vmm["pid"]
                and p["start_ticks"] == original_vmm["start_ticks"]
                for p in observation["processes"]
            )
            assert not any(
                p["boot_id"] == previous_boot for p in observation["live_processes"]
            )
            checked(
                "reconnected_worker_preserves_node_instance_attempt_and_private_disk_and_reports_the_interrupted_outcome_as_unknown"
            )
            session.command("stop", "reboot-target")
            session.command("start", "reboot-target")
            restarted = session.inspect("reboot-target")
            assert (
                restarted["id"] == original["id"]
                and restarted["attempt"] != original["attempt"]
            )
            assert (
                session.command(
                    "exec", "reboot-target", "--", "/bin/cat", "/tmp/persisted"
                ).strip()
                == "retained-before-host-reset"
            )
            assert session.command(
                "exec", "reboot-target", "--", "/bin/cat", "/tmp/boots"
            ).splitlines() == ["boot", "boot"]
            assert (
                remote("observe")["private_disk_identities"][original["id"]]
                == original_disk
            )
            session.command("stop", "reboot-target")
            session.command("rm", "reboot-target")
            assert not remote("observe")["private_disks"]
            report["host_reboot"] = {
                "previous_boot_id": previous_boot,
                "current_boot_id": current_boot,
                "instance": original["id"],
                "previous_attempt": original["attempt"],
                "restarted_attempt": restarted["attempt"],
                "private_disk": original_disk,
                "guest_and_worker_filesystems_flushed_before_reset": True,
                "machine_id": after_reset["machine_id"],
                "worker_service_automatically_started": args.worker_install,
            }
            checked(
                "explicit_stop_and_start_after_worker_host_reboot_use_a_new_attempt_retain_flushed_files_and_remove_the_disk_after_confirmation"
            )
        report["physical_hosts_qualified"] = args.topology == "physical"
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain failure alongside owned cleanup
        report["error"] = traceback.format_exc()
    finally:
        try:
            if remote_owned:
                cleaned = remote("cleanup")
                (output / "remote-worker.log").write_text(cleaned.pop("worker_log", ""))
                report["remote_cleanup"] = cleaned
                assert cleaned["state_removed"] and not cleaned["live_processes"]
            if agent is not None and agent.poll() is None:
                agent.terminate()
                agent.wait(timeout=20)
            if session is not None:
                session.stop_daemon()
            if control_proxy:
                control_proxy.close()
                report["worker_reply_loss"] = control_proxy.proof()
                assert not any(
                    error.startswith("ValueError:")
                    for error in report["worker_reply_loss"]["errors"]
                ), report["worker_reply_loss"]["errors"]
            for path in (local_worker / "attempts").glob("*/status.json"):
                value = json.loads(path.read_text())
                for record in [
                    value["supervisor"],
                    *(
                        [value["vmm"]["process"]]
                        if value.get("vmm", {}).get("kind") == "running"
                        else []
                    ),
                ]:
                    if process(record):
                        os.kill(record["pid"], signal.SIGTERM)
            report["local_processes"] = observer.stop() if observer else []
            if source_observer:
                report["local_processes"].extend(source_observer.stop())
            wait(
                lambda: all(not process(p) for p in report["local_processes"]),
                timeout=30,
            )
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - retain uncertain state for inspection
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "failed")))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
