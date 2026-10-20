"""Standard-library-only server operations for installed-node SSH acceptance."""

import fcntl
import hashlib
import http.client
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tarfile
import time
import uuid
from pathlib import Path


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def layout(token):
    if uuid.UUID(token).hex != token:
        raise ValueError("invalid acceptance identity")
    root = Path("/var/tmp") / ("cell-ra-" + token[:16])
    return root, root / "install", root / "s", "cell-accept-" + token[:16] + ".service"


def control(*argv, check=True):
    result = subprocess.run(
        ["systemctl", "--user", *argv], capture_output=True, text=True, timeout=30
    )
    if check and result.returncode:
        raise RuntimeError(result.stderr.strip())
    return result


def preflight():
    result = {
        "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        "machine_id": Path("/etc/machine-id").read_text().strip(),
        "system": os.uname().sysname,
        "architecture": os.uname().machine,
        "uid": os.geteuid(),
        "python": list(sys.version_info[:3]),
    }
    try:
        with open("/dev/kvm", "rb+", buffering=0) as kvm:
            if fcntl.ioctl(kvm.fileno(), 0xAE00, 0) != 12:
                raise RuntimeError("unsupported KVM API")
            vm = fcntl.ioctl(kvm.fileno(), 0xAE01, 0)
            os.close(vm)
        result["kvm"] = True
    except (OSError, RuntimeError) as error:
        result["kvm"] = False
        result["kvm_error"] = str(error)
    manager = control("show", "--property=Version", check=False)
    result["user_manager"] = manager.returncode == 0 and "Version=" in manager.stdout
    if not result["user_manager"]:
        result["manager_error"] = manager.stderr.strip()
    linger = subprocess.run(
        ["loginctl", "show-user", str(os.geteuid()), "--property=Linger", "--value"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    result["linger"] = linger.stdout.strip() if linger.returncode == 0 else "unknown"
    return result


def live(record):
    try:
        fields = (
            Path(f"/proc/{record['pid']}/stat").read_text().rsplit(") ", 1)[1].split()
        )
        return fields[0] != "Z" and int(fields[19]) == record["start_ticks"]
    except (FileNotFoundError, ProcessLookupError):
        return False


def observe(root, state, unit):
    ledger_path = root / "observed.json"
    records = json.loads(ledger_path.read_bytes()) if ledger_path.exists() else []
    records = {(r["pid"], r["start_ticks"]): r for r in records}
    for category in ("attempts", "preparations", "publishers"):
        for path in (state / category).glob("*/status.json"):
            try:
                value = json.loads(path.read_bytes())
            except FileNotFoundError:
                continue
            current = (
                [value["process"]] if "process" in value else [value["supervisor"]]
            )
            if value.get("vmm", {}).get("kind") == "running":
                current.append(value["vmm"]["process"])
            for record in current:
                records[(record["pid"], record["start_ticks"])] = record
    pid = int(
        control(
            "show", "--property=MainPID", "--value", unit, check=False
        ).stdout.strip()
        or "0"
    )
    if pid:
        try:
            ticks = int(
                Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()[19]
            )
            records[(pid, ticks)] = {"pid": pid, "start_ticks": ticks}
        except (FileNotFoundError, ProcessLookupError):
            pass
    records = list(records.values())
    temporary = root / "observed.tmp"
    temporary.write_text(json.dumps(records))
    os.replace(temporary, ledger_path)
    return {
        "observed_processes": records,
        "live_processes": [r for r in records if live(r)],
        "controller_pid": pid,
    }


def install(root, prefix, state, unit, checksum):
    archive_path = root / "node.tar.gz"
    if digest(archive_path) != checksum:
        raise ValueError("transferred archive identity mismatch")
    bootstrap = root / "bootstrap"
    bootstrap.mkdir(mode=0o700, exist_ok=True)
    with tarfile.open(archive_path, "r:gz") as archive:
        for name in ("install.py", "release_bundle.py"):
            entry = archive.getmember("libexec/" + name)
            if not entry.isreg() or entry.size > 128 * 1024:
                raise ValueError("invalid standalone installer entry")
            with archive.extractfile(entry) as source:
                (bootstrap / name).write_bytes(source.read())
    command = [
        sys.executable,
        str(bootstrap / "install.py"),
        "--archive",
        str(archive_path),
        "--sha256",
        checksum,
        "--user",
        "--runtime",
        "--diagnostic-unjailed",
        "--prefix",
        str(prefix),
        "--state-dir",
        str(state),
        "--socket",
        str(state / "api.sock"),
        "--unit",
        unit,
    ]
    result = subprocess.run(command, capture_output=True, text=True, timeout=120)
    if result.returncode:
        raise RuntimeError(result.stderr)
    return json.loads(result.stdout)


def main():
    mode, token, checksum = sys.argv[1:4]
    extra = json.loads(sys.argv[4]) if len(sys.argv) > 4 else {}
    if not re.fullmatch(r"[0-9a-f]{64}", checksum):
        raise ValueError("invalid archive identity")
    root, prefix, state, unit = layout(token)
    if mode == "preflight":
        return preflight()
    if mode == "paths":
        return {path: Path(path).exists() for path in extra["paths"]}
    if mode == "verify_dead":
        return {
            "all_processes_ended": all(not live(r) for r in extra["processes"]),
            "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        }
    owner = {"token": token, "uid": os.geteuid(), "archive_sha256": checksum}
    if mode == "prepare":
        try:
            root.mkdir(mode=0o700)
            with (root / "owner.json").open("x") as stream:
                json.dump(owner, stream)
                stream.flush()
                os.fsync(stream.fileno())
        except FileExistsError:
            pass
    if mode == "cleanup" and not root.exists():
        return {"removed": True, "already_absent": True}
    metadata = root.lstat()
    if root.is_symlink() or metadata.st_uid != os.geteuid() or metadata.st_mode & 0o077:
        raise ValueError("acceptance directory is not privately owned")
    if json.loads((root / "owner.json").read_bytes()) != owner:
        raise ValueError("acceptance directory belongs to another request")
    with (root / "operation.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if mode == "prepare":
            return {
                "root": str(root),
                "prefix": str(prefix),
                "state": str(state),
                "unit": unit,
            }
        if mode == "receive":
            part = root / "archive.part"
            count = 0
            try:
                with part.open("wb") as output:
                    while data := sys.stdin.buffer.read(1024 * 1024):
                        count += len(data)
                        if count > 2 * 1024 * 1024 * 1024:
                            raise ValueError("archive transfer exceeds byte limit")
                        output.write(data)
                    output.flush()
                    os.fsync(output.fileno())
                if digest(part) != checksum:
                    raise ValueError("archive transfer identity mismatch")
                os.replace(part, root / "node.tar.gz")
            finally:
                part.unlink(missing_ok=True)
            return {"sha256": checksum, "size_bytes": count}
        if mode == "install":
            return install(root, prefix, state, unit, checksum)
        if mode == "observe":
            return observe(root, state, unit)
        if mode == "http":
            connection = http.client.HTTPConnection(
                extra["host"], extra["port"], timeout=3
            )
            try:
                connection.request("GET", "/data")
                response = connection.getresponse()
                return {"status": response.status, "body": response.read().decode()}
            finally:
                connection.close()
        if mode == "port":
            with socket.socket() as listener:
                listener.bind((extra["host"], 0))
                return {"port": listener.getsockname()[1]}
        if mode == "restart":
            control("reset-failed", unit)
            control("restart", unit)
            sys.path.insert(0, str(root / "bootstrap"))
            import install as native

            config = json.loads((prefix / "installation.json").read_bytes())["config"]
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                pid = int(native.service(config).get("MainPID", "0"))
                if native.controller_ready(
                    config, prefix / "releases" / checksum / "bin/cell", pid
                ):
                    return {"ready": True, "controller_pid": pid}
                time.sleep(0.1)
            raise RuntimeError("restarted node did not become ready")
        if mode == "cleanup":
            fragment = control(
                "show", "--property=FragmentPath", "--value", unit, check=False
            ).stdout.strip()
            if fragment and Path(fragment).resolve() != prefix / "units" / unit:
                raise ValueError("refusing cleanup of a foreign service")
            if (prefix / "bin/cell").exists():
                install(root, prefix, state, unit, checksum)
                cli = [str(prefix / "bin/cell"), "--socket", str(state / "api.sock")]
                workloads = json.loads(
                    subprocess.check_output(
                        [*cli, "workload", "ls", "--json"], text=True
                    )
                )
                for workload in workloads:
                    subprocess.run(
                        [*cli, "workload", "rm", workload["id"]],
                        check=True,
                        capture_output=True,
                        text=True,
                        timeout=60,
                    )
                instances = json.loads(
                    subprocess.check_output([*cli, "ps", "--json"], text=True)
                )
                for instance in instances:
                    subprocess.run(
                        [*cli, "stop", instance["id"]],
                        check=True,
                        capture_output=True,
                        timeout=60,
                    )
                    subprocess.run(
                        [*cli, "rm", instance["id"]],
                        check=True,
                        capture_output=True,
                        timeout=60,
                    )
            observed = observe(root, state, unit)
            control("stop", unit, check=False)
            control("disable", "--runtime", unit, check=False)
            control("daemon-reload", check=False)
            control("reset-failed", unit, check=False)
            deadline = time.monotonic() + 10
            while any(live(r) for r in observed["observed_processes"]):
                if time.monotonic() >= deadline:
                    raise RuntimeError("owned node processes have not terminated")
                time.sleep(0.05)
            shutil.rmtree(root)
            return {
                "removed": not root.exists(),
                "observed_processes": observed["observed_processes"],
                "all_processes_ended": True,
            }
        raise ValueError("unknown node acceptance operation")


if __name__ == "__main__":
    print(json.dumps(main(), sort_keys=True))
