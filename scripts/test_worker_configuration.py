#!/usr/bin/env python3
"""Qualify worker upgrades and interrupted profile changes with a real retained VM."""

import argparse
import json
import os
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
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from node_observer import NodeObserver
from release_bundle import digest, unpack
from test_install import BOUNDARIES

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, output / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-wc-", default_dir="/var/tmp"))
    package, state, worker, prefix = [root / name for name in ["node", "s", "w", "p"]]
    unpack(args.archive.resolve(), package)
    state.mkdir(mode=0o700)
    os.environ.update(
        PATH=str(package / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "client"),
        MKE2FS_CONFIG=str(package / "share/cell/mke2fs.conf"),
    )
    cell = package / "bin/cell"
    session = CliSession(
        cell, state, output, True, package / "share/cell/guests/builder.json"
    )
    observers = [
        NodeObserver(session),
        NodeObserver(SimpleNamespace(root=worker, daemon=None)),
    ]
    unit = "cell-worker-config-" + uuid.uuid4().hex[:16] + ".service"
    processes, children = {}, []
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "unit": unit,
        "archive_sha256": digest(args.archive),
        "older_archive_sha256": digest(args.older),
        "cell_sha256": digest(cell),
        "driver_sha256": digest(Path(__file__)),
        "actual_separate_machine": False,
        "diagnostic_unjailed": True,
    }

    def checked(label):
        report["checks"].append(label)
        print("PASS: " + label, flush=True)

    def wait(predicate, timeout=90, child=None):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if child is not None and child.poll() is not None:
                raise RuntimeError(
                    f"installer exited {child.returncode}; inspect interruption log"
                )
            if value := predicate():
                return value
            time.sleep(0.1)
        raise TimeoutError("expected worker configuration state did not arrive")

    def control(*arguments, check=True):
        return subprocess.run(
            ["systemctl", "--user", *arguments],
            capture_output=True,
            text=True,
            timeout=30,
            check=check,
        )

    def identity():
        result = control("show", unit, "--property=MainPID", "--property=InvocationID")
        fields = dict(line.split("=", 1) for line in result.stdout.splitlines())
        pid = int(fields["MainPID"])
        assert pid
        ticks = int(
            Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()[19]
        )
        record = {"pid": pid, "start_ticks": ticks}
        processes[pid, ticks] = record
        return record, fields["InvocationID"]

    def command(archive, labels=None, ingress=None, reconfigure=False, fault=None):
        result = [
            sys.executable,
            str(package / "libexec/install.py"),
            "--archive",
            str(archive.resolve()),
            "--sha256",
            digest(archive),
            "--user",
            "--runtime",
            "--role",
            "worker",
            "--diagnostic-unjailed",
            "--prefix",
            str(prefix),
            "--state-dir",
            str(worker),
            "--unit",
            unit,
        ]
        for key, value in (labels or {}).items():
            result.extend(["--label", f"{key}={value}"])
        if ingress:
            result.extend(["--ingress-endpoint", ingress])
        if reconfigure:
            result.append("--reconfigure")
        if fault:
            result.extend(["--fault-dir", str(fault)])
        return result

    def install(*arguments, **keywords):
        result = subprocess.run(
            command(*arguments, **keywords),
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        assert result.returncode == 0, (result.stdout, result.stderr)
        return json.loads(result.stdout)

    def online(labels=None, endpoint=None):
        nodes = json.loads(session.command("cluster", "nodes", "--json"))
        agent = json.loads((worker / "agent-status.json").read_text())["agent"]
        for node in nodes:
            if node["id"] != node_id or node["availability"] != "online":
                continue
            if node.get("agent") != agent:
                continue
            scheduling = node.get("report", {}).get("scheduling") or {}
            ingress = node.get("report", {}).get("ingress") or {}
            if labels is not None and scheduling.get("labels") != labels:
                continue
            if endpoint is not None and ingress.get("endpoint") != endpoint:
                continue
            return node
        return None

    def snapshot():
        return json.loads(
            (worker / "attempts" / instance["attempt"] / "status.json").read_text()
        )

    def retained():
        assert process(original_vmm)
        assert snapshot()["vmm"]["process"] == original_vmm
        assert disk.stat().st_ino == disk_inode
        assert (
            session.command("exec", "kept", "--", "/bin/cat", "/tmp/boots").strip()
            == "once"
        )

    try:
        session.start()
        session.initialize_cluster(f"127.0.0.1:{unused_port()}")
        grant = root / "grant.json"
        session.command("cluster", "token", "--output", grant)
        result = subprocess.run(
            [
                str(cell),
                "node",
                "join",
                "--state-dir",
                str(worker),
                "--enrollment-file",
                str(grant),
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
        node_id = json.loads(result.stdout)["node"]
        grant.unlink()
        old = install(args.older)
        wait(online)
        old_identity = identity()
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        session.command(
            "run",
            "-d",
            "--node",
            node_id,
            "--name",
            "kept",
            "--entrypoint",
            "/bin/sh",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "base",
            "--",
            "-c",
            "echo once >> /tmp/boots; while :; do /bin/busybox sleep 1; done",
        )
        instance = wait(
            lambda: (
                value
                if (value := session.inspect("kept"))["observed"]["kind"] == "running"
                else None
            )
        )
        original_vmm = snapshot()["vmm"]["process"]
        disk = worker / "instances" / instance["id"] / "private.ext4"
        disk_inode = disk.stat().st_ino
        upgraded = install(args.archive)
        wait(online)
        assert identity() != old_identity and upgraded["release"] != old["release"]
        assert (prefix / "releases" / old["release"]).is_dir()
        retained()
        checked(
            "genuine_preceding_worker_release_upgrades_its_agent_and_retains_the_original_vm_attempt_private_disk_and_release"
        )

        for index, boundary in enumerate(BOUNDARIES):
            labels = {
                "pool": "compute",
                "revision": str(index),
                "literal": 'value with spaces $dollar %percent "quote" \\slash',
                "path-like": "/releases/" + "a" * 64 + "/bin/cell-node",
            }
            port = unused_port()
            endpoint = f"127.0.0.1:{port}"
            if index == 0:
                before = (prefix / "installation.json").read_bytes()
                pid = identity()
                denied = subprocess.run(
                    command(args.archive, labels, endpoint),
                    capture_output=True,
                    text=True,
                    check=False,
                )
                assert (
                    denied.returncode == 1
                    and "explicit worker --reconfigure" in denied.stderr
                )
                assert (
                    prefix / "installation.json"
                ).read_bytes() == before and identity() == pid
                checked(
                    "worker_profile_changes_require_explicit_reconfiguration_before_selection_or_process_changes"
                )
            fault = root / f"f{index}"
            fault.mkdir()
            marker = fault / boundary
            marker.touch()
            with (output / f"interrupted-{boundary}.log").open("wb") as log:
                child = subprocess.Popen(
                    command(args.archive, labels, endpoint, True, fault),
                    stdout=log,
                    stderr=log,
                )
            children.append(child)
            ticks = int(
                Path(f"/proc/{child.pid}/stat")
                .read_text()
                .rsplit(") ", 1)[1]
                .split()[19]
            )
            processes[child.pid, ticks] = {"pid": child.pid, "start_ticks": ticks}
            wait(
                lambda fault=fault, boundary=boundary: (
                    fault / (boundary + ".reached")
                ).exists(),
                child=child,
            )
            reached_identity = identity()
            child.kill()
            child.wait(timeout=10)
            if boundary == "intent_committed":
                pending = (prefix / "installation.json").read_bytes()
                alternate = {**labels, "revision": "conflicting-target"}
                rejected = subprocess.run(
                    command(args.archive, alternate, endpoint, True),
                    capture_output=True,
                    text=True,
                    check=False,
                )
                assert (
                    rejected.returncode == 1
                    and "finish the interrupted worker reconfiguration"
                    in rejected.stderr
                )
                assert (
                    prefix / "installation.json"
                ).read_bytes() == pending and identity() == reached_identity
                checked(
                    "an_interrupted_worker_configuration_cannot_be_replaced_by_a_different_target_before_completion"
                )
            marker.unlink()
            result = install(args.archive, labels, endpoint, True)
            wait(lambda labels=labels, endpoint=endpoint: online(labels, endpoint))
            assert (
                result["config"]["labels"] == labels
                and result["config"]["ingress_endpoint"] == endpoint
            )
            assert "prior_config" not in result
            if boundary == "controller_ready":
                assert identity() == reached_identity
            retained()
            report.setdefault("profiles", []).append(
                {
                    "boundary": boundary,
                    "labels": labels,
                    "ingress_endpoint": endpoint,
                    "worker": identity()[0],
                }
            )
            checked(
                f"interrupted_worker_reconfiguration_at_{boundary}_converges_and_preserves_the_original_vm_and_disk"
            )

        final_identity = identity()
        install(args.archive, dict(reversed(list(labels.items()))), endpoint)
        assert identity() == final_identity
        retained()
        checked(
            "equivalent_reordered_worker_labels_adopt_the_same_process_invocation_and_vm"
        )
        with socket.socket() as occupied:
            occupied.bind(("127.0.0.1", 0))
            occupied.listen()
            unavailable = f"127.0.0.1:{occupied.getsockname()[1]}"
            broken = subprocess.run(
                command(args.archive, labels, unavailable, True),
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            assert (
                broken.returncode == 1
                and "installed service did not become ready" in broken.stderr
            )
            assert process(original_vmm) and disk.stat().st_ino == disk_inode
            pending = json.loads((prefix / "installation.json").read_text())
            assert pending["config"]["ingress_endpoint"] == unavailable
            assert pending["prior_config"]["ingress_endpoint"] == endpoint
            restored = install(args.archive, labels, endpoint, True)
            wait(lambda: online(labels, endpoint))
            assert "prior_config" not in restored
            retained()
        final_identity = identity()
        checked(
            "a_real_ingress_bind_failure_keeps_the_vm_and_allows_explicit_rollback_to_the_previous_worker_profile"
        )
        before = (prefix / "installation.json").read_bytes()
        immutable = [
            *command(args.archive, labels, endpoint, True),
            "--host-path",
            "/usr/bin:/bin:/nonexistent-cell-test-tools",
        ]
        denied = subprocess.run(immutable, capture_output=True, text=True, check=False)
        assert (
            denied.returncode == 1 and "service configuration differs" in denied.stderr
        )
        assert (
            prefix / "installation.json"
        ).read_bytes() == before and identity() == final_identity
        checked(
            "explicit_worker_reconfiguration_cannot_change_immutable_service_tool_paths"
        )
        before = (prefix / "installation.json").read_bytes()
        denied = subprocess.run(
            command(args.older, labels, endpoint),
            capture_output=True,
            text=True,
            check=False,
        )
        assert (
            denied.returncode == 1
            and "does not support configured worker service installation"
            in denied.stderr
        )
        assert (
            prefix / "installation.json"
        ).read_bytes() == before and identity() == final_identity
        retained()
        checked(
            "the_preceding_worker_installer_release_cannot_silently_drop_persisted_labels_or_ingress"
        )
        session.command("stop", "kept")
        session.command("rm", "kept")
        wait(lambda: not process(original_vmm))
        assert not disk.exists()
        checked(
            "configured_worker_completes_confirmed_stop_removal_and_private_disk_cleanup"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain real failure before owned cleanup
        report["error"] = traceback.format_exc()
    finally:
        try:
            for child in children:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=10)
            control("stop", unit, check=False)
            control("disable", "--runtime", unit, check=False)
            control("daemon-reload", check=False)
            control("reset-failed", unit, check=False)
            session.stop_daemon()
            for path in (worker / "attempts").glob("*/status.json"):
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
            for observer in observers:
                for record in observer.stop():
                    processes[record["pid"], record["start_ticks"]] = record
            wait(lambda: all(not process(p) for p in processes.values()), timeout=30)
            report["processes"] = list(processes.values())
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - keep uncertain ownership for inspection
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "failed")))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
