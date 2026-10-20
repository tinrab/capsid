"""Owned SSH worker operations for the cross-kernel cluster acceptance driver.

The driver prepends release_bundle.py before sending this program over SSH.
"""

import errno
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

from release_bundle import digest, unpack
from remote_node_probe import live, preflight


def main():
    mode, token, *arguments = sys.argv[1:]
    assert uuid.UUID(token).hex == token, "invalid fixture identity"
    root = Path("/var/tmp") / ("cell-cw-" + token[:12])
    marker = root / ".owner"
    state = root / "s"
    node = root / "node"
    prefix = root / "p"
    unit = "cell-cluster-worker-" + token + ".service"
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()

    def alive(record):
        return record["boot_id"] == boot and live(record)

    def control(*args, check=True):
        return subprocess.run(
            ["systemctl", "--user", *args],
            capture_output=True,
            text=True,
            timeout=20,
            check=check,
        )

    def observe(*, persist=True):
        ledger = root / "processes.json"
        known = json.loads(ledger.read_text()) if ledger.exists() else []
        known = {(r["boot_id"], r["pid"], r["start_ticks"]): r for r in known}
        pressure_state = root / "memory-state.json"
        if pressure_state.exists():
            record = json.loads(pressure_state.read_text())["process"]
            known[record["boot_id"], record["pid"], record["start_ticks"]] = record
        attempts = {}
        publications = {}
        for path in (state / "attempts").glob("*/status.json"):
            value = json.loads(path.read_text())
            attempts[path.parent.name] = value
            publications[path.parent.name] = {
                candidate.name: {
                    "inode": candidate.stat().st_ino,
                    "mtime_ns": candidate.stat().st_mtime_ns,
                }
                for candidate in [path, path.parent / "application-log.json"]
                if candidate.exists()
            }
            records = [value["supervisor"]]
            if value.get("vmm", {}).get("kind") == "running":
                records.append(value["vmm"]["process"])
            for record in records:
                record = dict(record, boot_id=value["host_boot_id"])
                known[record["boot_id"], record["pid"], record["start_ticks"]] = record
        pid = int(
            control(
                "show", unit, "--property=MainPID", "--value", check=False
            ).stdout.strip()
            or "0"
        )
        if pid:
            try:
                fields = (
                    Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
                )
                record = {"pid": pid, "start_ticks": int(fields[19]), "boot_id": boot}
                known[record["boot_id"], record["pid"], record["start_ticks"]] = record
            except FileNotFoundError:
                pass
        records = list(known.values())
        if persist:
            ledger.write_text(json.dumps(records))
        agent = state / "agent-status.json"
        return {
            "boot_id": boot,
            "processes": records,
            "live_processes": [r for r in records if alive(r)],
            "attempts": attempts,
            "snapshot_publications": publications,
            "agent": json.loads(agent.read_text()) if agent.exists() else None,
            "service_pid": pid,
            "service_enabled": control("is-enabled", unit, check=False).stdout.strip(),
            "controller_database_present": (state / "controller.db").exists(),
            "private_disks": [
                p.relative_to(state).as_posix()
                for p in (state / "instances").glob("*/private.ext4")
            ],
            "private_disk_identities": {
                p.parent.name: {
                    "inode": p.stat().st_ino,
                    "device": p.stat().st_dev,
                    "size_bytes": p.stat().st_size,
                }
                for p in (state / "instances").glob("*/private.ext4")
            },
        }

    if mode == "preflight":
        result = preflight()
        result["cpus"] = sorted(os.sched_getaffinity(0))
        detected = subprocess.run(
            ["systemd-detect-virt", "--vm"], capture_output=True, text=True, check=False
        )
        result["virtualization"] = detected.stdout.strip()
        return result
    if mode == "prepare":
        root.mkdir(mode=0o700)
        marker.write_text(token)
        archive = root / "node.tar.gz"
        with archive.open("xb") as output:
            shutil.copyfileobj(sys.stdin.buffer, output, length=1024 * 1024)
        assert archive.stat().st_size <= 1024 * 1024 * 1024
        assert digest(archive) == arguments[0], "archive checksum differs"
        manifest = unpack(archive, node)
        return {
            "root": str(root),
            "cell_sha256": manifest["files"]["bin/cell"]["sha256"],
        }
    if mode == "cleanup" and not root.exists():
        return {"state_removed": True, "processes": [], "live_processes": []}
    assert root.is_dir() and not root.is_symlink() and marker.read_text() == token
    if mode in {"memory_start", "memory_status", "memory_trigger", "memory_cleanup"}:
        from worker_memory_pressure import operate

        result = operate(mode, root, token)
        result["observation"] = observe()
        return result
    if mode in {"disk_fill", "disk_release", "disk_status"}:
        filler = root / ".disk-pressure"
        if mode == "disk_release":
            filler.unlink(missing_ok=True)
            status = os.statvfs(root)
            return {
                "released": not filler.exists(),
                "available_bytes": status.f_bavail * status.f_frsize,
            }
        # Refuse the host root filesystem or a large/shared scratch mount. Only
        # the bounded /var/tmp tmpfs in the disposable VM is eligible.
        scratch = Path("/var/tmp")
        status = os.statvfs(root)
        assert root.stat().st_dev == scratch.stat().st_dev != Path("/").stat().st_dev
        mounts = [
            line.split() for line in Path("/proc/mounts").read_text().splitlines()
        ]
        assert any(row[1:3] == ["/var/tmp", "tmpfs"] for row in mounts)
        capacity = status.f_blocks * status.f_frsize
        assert 256 * 1024 * 1024 <= capacity <= 1024 * 1024 * 1024
        if mode == "disk_fill":
            written = 0
            with filler.open("xb", buffering=0) as output:
                while True:
                    try:
                        written += output.write(b"p" * 65536)
                    except OSError as error:
                        if error.errno != errno.ENOSPC:
                            raise
                        break
            status = os.statvfs(root)
            assert status.f_bavail == 0, "scratch filesystem did not reach ENOSPC"
            return {
                "errno": errno.ENOSPC,
                "bytes_written": written,
                "capacity_bytes": capacity,
                "available_bytes": 0,
                "device": root.stat().st_dev,
                "filesystem": "tmpfs",
            }
        result = observe(persist=False)
        result["scratch_available_bytes"] = os.statvfs(root).f_bavail * status.f_frsize
        result["scratch_capacity_bytes"] = capacity
        return result
    if mode == "control_credentials":
        assert observe()["service_pid"] == 0, (
            "configure the control fixture before starting its worker"
        )
        member = json.loads((state / "membership.json").read_text())
        return {
            "certificate": member["certificate"]["certificate"],
            "key": member["key"],
        }
    if mode == "control_endpoint":
        from urllib.parse import urlsplit

        assert observe()["service_pid"] == 0, (
            "configure the control fixture before starting its worker"
        )
        member = json.loads((state / "membership.json").read_text())
        endpoint = json.loads(sys.stdin.buffer.read(1024))["endpoint"]
        previous, target = (
            urlsplit("//" + member["cluster"]["endpoint"]),
            urlsplit("//" + endpoint),
        )
        assert (
            target.hostname == previous.hostname
            and target.port
            and 0 < target.port < 65536
        )
        member["cluster"]["endpoint"] = endpoint
        temporary = root / "membership.updated"
        temporary.write_text(json.dumps(member))
        temporary.chmod(0o600)
        os.replace(temporary, state / "membership.json")
        return {"endpoint": endpoint}
    if mode in {"install", "reject_legacy"}:
        archive = root / "node.tar.gz"
        profile_path = root / "worker-profile.json"
        if mode == "install":
            data = sys.stdin.buffer.read(65537)
            assert len(data) <= 65536
            if data:
                profile = json.loads(data)
                assert set(profile) <= {"labels", "ingress_endpoint"}
                assert isinstance(profile.get("labels", {}), dict)
                assert all(
                    isinstance(k, str) and isinstance(v, str)
                    for k, v in profile.get("labels", {}).items()
                )
                profile_path.write_text(json.dumps(profile))
        profile = json.loads(profile_path.read_text()) if profile_path.exists() else {}
        options = []
        for key, value in profile.get("labels", {}).items():
            options.extend(["--label", f"{key}={value}"])
        if profile.get("ingress_endpoint"):
            options.extend(["--ingress-endpoint", profile["ingress_endpoint"]])
        if mode == "reject_legacy":
            archive = root / "legacy.tar.gz"
            with archive.open("xb") as output:
                shutil.copyfileobj(sys.stdin.buffer, output, length=1024 * 1024)
        record = prefix / "installation.json"
        before = record.read_bytes() if record.exists() else None
        previous_selection = os.readlink(prefix / "current") if before else None
        previous_unit = (prefix / "units" / unit).read_bytes() if before else None
        result = subprocess.run(
            [
                sys.executable,
                str(node / "libexec/install.py"),
                "--archive",
                str(archive),
                "--sha256",
                digest(archive),
                "--user",
                "--role",
                "worker",
                "--diagnostic-unjailed",
                "--prefix",
                str(prefix),
                "--state-dir",
                str(state),
                "--unit",
                unit,
                *options,
            ],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        if mode == "reject_legacy":
            assert (
                result.returncode == 1
                and "does not support worker service installation" in result.stderr
            ), result.stderr
            assert record.read_bytes() == before
            assert os.readlink(prefix / "current") == previous_selection
            assert (prefix / "units" / unit).read_bytes() == previous_unit
            return {
                "rejected": True,
                "installation_unchanged": True,
                "observation": observe(),
            }
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)
    if mode == "enroll":
        grant = root / "grant.json"
        with open(
            grant, "x", opener=lambda p, flags: os.open(p, flags, 0o600)
        ) as output:
            output.write(sys.stdin.read(64 * 1024))
        try:
            result = subprocess.run(
                [
                    str(node / "bin/cell-node"),
                    "node",
                    "join",
                    "--state-dir",
                    str(state),
                    "--enrollment-file",
                    str(grant),
                ],
                capture_output=True,
                text=True,
                timeout=30,
                check=True,
            )
            return {"node": json.loads(result.stdout)["node"]}
        finally:
            grant.unlink()
    if mode == "start":
        loaded = control(
            "show", unit, "--property=LoadState", "--value", check=False
        ).stdout.strip()
        if loaded == "loaded":
            control("start", unit)
        else:
            subprocess.run(
                [
                    "systemd-run",
                    "--user",
                    "--unit",
                    unit,
                    "--property=KillMode=process",
                    "--property=CPUAffinity=" + str(min(os.sched_getaffinity(0))),
                    "--property=StandardOutput=append:" + str(root / "worker.log"),
                    "--property=StandardError=append:" + str(root / "worker.log"),
                    "--setenv=PATH="
                    + str(node / "bin")
                    + os.pathsep
                    + os.environ["PATH"],
                    str(node / "bin/cell-node"),
                    "worker",
                    "--state-dir",
                    str(state),
                    "--diagnostic-unjailed",
                    "--label",
                    "pool=compute",
                ],
                capture_output=True,
                text=True,
                timeout=20,
                check=True,
            )
        return observe()
    if mode == "observe":
        return observe()
    if mode == "flush":
        os.sync()
        return {"boot_id": boot, "flushed": True}
    if mode == "crash":
        before = observe()
        control("kill", "--kill-whom=main", "--signal=KILL", unit)
        return before
    if mode == "pause":
        before = observe()
        control("stop", unit)
        return before
    if mode == "cleanup":
        if (root / "memory-pressure.py").exists():
            from worker_memory_pressure import operate

            operate("memory_cleanup", root, token)
        (root / ".disk-pressure").unlink(missing_ok=True)
        before = observe()
        control("stop", unit, check=False)
        if (prefix / "installation.json").exists():
            control("disable", unit, check=False)
        for sig in [signal.SIGTERM, signal.SIGKILL]:
            for record in before["processes"]:
                if alive(record):
                    os.kill(record["pid"], sig)
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and any(
                alive(r) for r in before["processes"]
            ):
                time.sleep(0.1)
        assert not any(alive(r) for r in before["processes"]), (
            "owned processes remain live"
        )
        control("reset-failed", unit, check=False)
        log = (
            (root / "worker.log").read_text() if (root / "worker.log").exists() else ""
        )
        shutil.rmtree(root)
        control("daemon-reload", check=False)
        return {
            "state_removed": not root.exists(),
            "processes": before["processes"],
            "live_processes": [],
            "worker_log": log,
        }
    raise ValueError("unknown worker fixture operation")


if __name__ == "__main__":
    print(json.dumps(main()))
