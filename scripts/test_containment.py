#!/usr/bin/env python3
"""Exercise host containment on a privileged, jailed KVM host. No unjailed mode."""

import argparse
import errno
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import traceback
from pathlib import Path

import scratch
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def denied_to_unprivileged(paths):
    """Use a distinct actual UID, rather than inferring access from mode bits."""
    pid = os.fork()
    if pid == 0:
        try:
            os.setgroups([])
            os.setgid(65533)
            os.setuid(65533)
            for path in paths:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
                    try:
                        connection.connect(str(path))
                    except OSError as error:
                        if error.errno in (errno.EACCES, errno.EPERM):
                            continue
                    os._exit(1)
            os._exit(0)
        except BaseException:
            os._exit(2)
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0, (
        "an unauthorized UID reached a control socket"
    )


def limits(root, instance):
    unit = f"cell-vm-{instance['attempt']}.service"
    properties = subprocess.run(
        [
            "systemctl",
            "show",
            unit,
            "--property=MainPID",
            "--property=ControlGroup",
            "--property=Restart",
            "--property=KillMode",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=5,
    )
    properties = dict(line.split("=", 1) for line in properties.stdout.splitlines())
    assert properties["ControlGroup"] == f"/system.slice/{unit}", properties
    assert properties["Restart"] == "no", properties
    assert properties["KillMode"] == "control-group", properties
    snapshot = json.loads(
        (root / "attempts" / instance["attempt"] / "status.json").read_text()
    )
    assert int(properties["MainPID"]) == snapshot["supervisor"]["pid"]
    vmm = snapshot["vmm"]["process"]["pid"]
    effective_uid = next(
        line.split()[2]
        for line in Path(f"/proc/{vmm}/status").read_text().splitlines()
        if line.startswith("Uid:")
    )
    assert effective_uid == "65534", effective_uid
    cgroup = Path("/sys/fs/cgroup") / properties["ControlGroup"].lstrip("/")
    memory = int((cgroup / "memory.max").read_text())
    pids = int((cgroup / "pids.max").read_text())
    quota, period = map(int, (cgroup / "cpu.max").read_text().split())
    assert memory == (instance["spec"]["resources"]["memory_mib"] + 128) * 1024 * 1024
    assert pids == 64
    assert 0 < quota <= period * instance["spec"]["resources"]["vcpus"]
    membership = Path(f"/proc/{vmm}/cgroup").read_text().splitlines()
    assert f"0::{properties['ControlGroup']}" in membership
    return cgroup, {
        "unit": unit,
        "vmm_pid": vmm,
        "memory_max": memory,
        "pids_max": pids,
        "cpu_max": [quota, period],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(False):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, mode=0o700, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-limits-", default_dir="/var/tmp"))
    session = CliSession(args.cell, root, args.report_dir, False)
    checks, evidence = [], []
    clean = False

    def launch(name):
        session.command(
            "run",
            "-d",
            "--name",
            name,
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
        )
        return session.wait(
            lambda: (
                value
                if (value := session.inspect(name))["observed"].get("application_ready")
                else None
            ),
            timeout=20,
        )

    def remove(instance):
        session.command("stop", instance["id"])
        session.command("rm", instance["id"])
        unit = f"cell-vm-{instance['attempt']}.service"
        assert not (Path("/sys/fs/cgroup/system.slice") / unit).exists()
        assert not (root / "attempts" / instance["attempt"]).exists()
        assert not (root / "instances" / instance["id"]).exists()
        assert not (root / "jails/firecracker" / instance["attempt"]).exists()

    def pressure(name, script):
        instance = launch(name)
        cgroup, record = limits(root, instance)
        # No pressure starts until actual host limits and a dropped VMM UID are confirmed.
        command = [
            str(session.cell),
            "--socket",
            str(session.socket_path),
            "exec",
            name,
            "--",
            "/bin/sh",
            "-c",
            script,
        ]
        with (
            (args.report_dir / f"{name}.stdout").open("wb") as stdout,
            (args.report_dir / f"{name}.stderr").open("wb") as stderr,
        ):
            child = subprocess.Popen(
                command, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr
            )
            try:
                deadline = time.monotonic() + 15
                samples = []
                while child.poll() is None and time.monotonic() < deadline:
                    assert (
                        session.command("exec", "control", "--", "echo", "survived")
                        == "survived\n"
                    )
                    if cgroup.exists():
                        sample = {
                            "memory": int((cgroup / "memory.current").read_text()),
                            "pids": int((cgroup / "pids.current").read_text()),
                        }
                        # Permit a small transient overshoot while asserting a
                        # concrete bound on observed host memory consumption.
                        assert (
                            sample["memory"] <= record["memory_max"] + 8 * 1024 * 1024
                        )
                        assert sample["pids"] <= record["pids_max"]
                        samples.append(sample)
                    time.sleep(0.1)
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=5)
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=5)
            record.update(cli_exit=child.returncode, samples=samples)
        # An OOM can kill the main app. Retain diagnostics without requiring its survival.
        for kind in ("application", "serial"):
            path = root / "attempts" / instance["attempt"] / f"{kind}-log.json"
            if path.exists():
                shutil.copyfile(path, args.report_dir / f"{name}-{kind}.json")
        stdout = (args.report_dir / f"{name}.stdout").read_text(errors="replace")
        assert "CELL_PRESSURE_STARTED" in stdout or "Out of memory" in session.command(
            "logs", name, "--serial"
        ), "pressure was not observed"
        assert (
            session.command("exec", "control", "--", "echo", "survived") == "survived\n"
        )
        remove(instance)
        evidence.append(record)

    try:
        session.start()
        control = launch("control")
        _, record = limits(root, control)
        evidence.append(record)
        vm_root = root / "jails/firecracker" / control["attempt"] / "root"
        denied_to_unprivileged(
            [session.socket_path, vm_root / "api.sock", vm_root / "vsock.sock"]
        )
        checks += [
            "actual_host_cpu_memory_process_limits",
            "vmm_privilege_drop",
            "unauthorized_socket_access_denied",
        ]
        pressure(
            "memory-pressure",
            '/bin/busybox mount -t tmpfs -o size=256m tmpfs /tmp || exit 64; echo CELL_PRESSURE_STARTED; /bin/busybox dd if=/dev/zero of=/tmp/fill bs=1048576 count=256; result=$?; /bin/busybox umount /tmp; exit "$result"',
        )
        checks.append("guest_memory_pressure_contained")
        pressure(
            "process-pressure",
            "echo CELL_PRESSURE_STARTED; exec /bin/busybox timeout -s KILL 4 /bin/sh -c 'i=0; while [ \"$i\" -lt 512 ]; do sleep 60 & i=$((i+1)); done; wait'",
        )
        checks.append("guest_process_flood_contained")
        remove(control)
        assert json.loads(session.command("ps", "--json")) == []
        clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    try:
                        remove(instance)
                    except Exception as error:
                        clean = False
                        print(
                            f"cleanup pending for {instance['id']}: {error}",
                            file=sys.stderr,
                        )
        finally:
            session.stop_daemon()
        report = {
            "schema_version": 1,
            "result": "jailed_pass" if clean else "failed",
            "checks": checks,
            "evidence": evidence,
            "host_kernel": os.uname().release,
            "cell_sha256": digest(session.cell),
            "prepared_sha256": digest(args.prepared),
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"test state retained at {root}; confirm termination before removal",
                file=sys.stderr,
            )
    print(
        "PASS JAILED: host limits, pressure isolation, and unauthorized socket access"
    )
    return 0


if __name__ == "__main__":

    def interrupted(signum, _frame):
        raise KeyboardInterrupt(f"signal {signum}")

    signal.signal(signal.SIGTERM, interrupted)
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt) as error:
        traceback.print_exc()
        print(f"FAIL: {error}", file=sys.stderr)
        sys.exit(1)
