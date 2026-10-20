"""Owned server operations for the cold cross-machine restore acceptance test."""

import fcntl
import hashlib
import http.client
import json
import os
import re
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tarfile
import time
import uuid
from pathlib import Path


def identity(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
    return {"pid": pid, "start_ticks": int(fields[19])}


def live(record):
    try:
        return identity(record["pid"]) == record
    except (FileNotFoundError, ProcessLookupError):
        return False


def hashes(root):
    result = {}
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root).as_posix()
        if relative.startswith((".restore-control/", "client-config/")) or relative in {
            "state/daemon.lock",
            "state/recovery.json",
        }:
            continue
        metadata = path.lstat()
        if stat.S_ISREG(metadata.st_mode):
            with path.open("rb") as stream:
                result[relative] = {
                    "sha256": hashlib.file_digest(stream, "sha256").hexdigest(),
                    "mode": stat.S_IMODE(metadata.st_mode),
                }
        elif not stat.S_ISDIR(metadata.st_mode) and not stat.S_ISSOCK(metadata.st_mode):
            raise RuntimeError(f"unsupported snapshot entry: {relative}")
    return result


def flush_tree(root):
    for path in root.rglob("*"):
        if path.is_file():
            with path.open("rb") as stream:
                os.fsync(stream.fileno())
    for path in [
        *sorted((p for p in root.rglob("*") if p.is_dir()), reverse=True),
        root,
    ]:
        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def main():
    mode, directory, token, body = sys.argv[1:]
    root, extra = Path(directory), json.loads(body)
    if (
        str(uuid.UUID(token)) != token
        or root.parent != Path("/var/tmp")
        or not re.fullmatch(r"cell-xrestore-[a-z0-9_]+", root.name)
    ):
        raise ValueError("invalid owned restore fixture")
    state, marker = root / "state", root / ".acceptance-token"
    unit = "cell-xrestore-" + uuid.UUID(token).hex[:16] + ".service"
    control = root / ".restore-control"
    prefix = control / "installation"
    installed = (control / "install-target").exists()
    launcher = (
        prefix / "bin/cell-node"
        if installed and (prefix / "bin/cell-node").exists()
        else root / "node/bin/cell-node"
    )
    cli = [str(launcher), "--socket", str(state / "api.sock")]

    def manager(*arguments, check=True):
        return subprocess.run(
            ["systemctl", "--user", *arguments],
            check=check,
            capture_output=True,
            text=True,
            timeout=30,
        )

    def remember():
        records = (
            json.loads((control / "processes.json").read_text())
            if (control / "processes.json").exists()
            else []
        )
        known = {(p["pid"], p["start_ticks"]): p for p in records}
        pid = int(
            manager(
                "show", unit, "--property=MainPID", "--value", check=False
            ).stdout.strip()
            or 0
        )
        if pid:
            record = identity(pid)
            known[record["pid"], record["start_ticks"]] = record
        for path in (state / "attempts").glob("*/status.json"):
            value = json.loads(path.read_text())
            if (
                value["host_boot_id"]
                != Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            ):
                continue
            for record in [
                value["supervisor"],
                *(
                    [value["vmm"]["process"]]
                    if value["vmm"]["kind"] == "running"
                    else []
                ),
            ]:
                known[record["pid"], record["start_ticks"]] = record
        records = list(known.values())
        (control / "processes.json").write_text(json.dumps(records))
        return records

    if mode == "identify":
        return {
            "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            "machine_id": Path("/etc/machine-id").read_text().strip(),
            "root_exists": root.exists(),
            "external_paths_present": [
                str(path)
                for name in extra.get("external_paths", [])
                if (path := Path(name)).exists()
            ],
        }
    if mode == "prepare":
        root.mkdir(mode=0o700)
        marker.write_text(token)
        marker.chmod(0o600)
        state.mkdir(mode=0o700)
        control.mkdir(mode=0o700)
        if extra.get("install_target"):
            (control / "install-target").write_text("fresh installed target")
        (state / "daemon.lock").touch(mode=0o600)
        (state / "recovery.json").write_text(json.dumps({"token": token}))
        flush_tree(root)
        return {"lock_inode": (state / "daemon.lock").stat().st_ino}
    if marker.read_text() != token:
        raise ValueError("restore fixture ownership does not match")
    if mode == "receive":
        if not (state / "recovery.json").exists():
            raise RuntimeError("restore must remain fenced")
        with (state / "daemon.lock").open("r+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with tarfile.open(fileobj=sys.stdin.buffer, mode="r|gz") as archive:
                for member in archive:
                    relative = Path(member.name)
                    if (
                        relative.is_absolute()
                        or ".." in relative.parts
                        or not (member.isfile() or member.isdir())
                    ):
                        raise ValueError("unsafe snapshot member")
                    if (
                        relative.as_posix()
                        in {
                            "state/daemon.lock",
                            "state/recovery.json",
                            ".acceptance-token",
                        }
                        or ".restore-control" in relative.parts
                    ):
                        raise ValueError("snapshot overwrites recovery ownership")
                    if member.isfile() and (root / relative).exists():
                        if not stat.S_ISREG((root / relative).lstat().st_mode):
                            raise ValueError("snapshot replaces a non-regular file")
                        (root / relative).unlink()
                    archive.extract(member, path=root, filter="data")
                    (root / relative).chmod(member.mode & 0o777)
                    if (
                        member.isfile()
                        and extra.get("pause")
                        and not member.mode & 0o200
                    ):
                        with (root / relative).open("rb") as stream:
                            os.fsync(stream.fileno())
                        (control / "receiver.json").write_text(
                            json.dumps(identity(os.getpid()))
                        )
                        while True:
                            time.sleep(0.05)
            flush_tree(root)
        return {"received": True, "fenced": (state / "recovery.json").exists()}
    if mode == "receiver":
        path = control / "receiver.json"
        return json.loads(path.read_text()) if path.exists() else None
    if mode == "kill_receiver":
        record = json.loads((control / "receiver.json").read_text())
        if not live(record) or os.fsencode(root) not in Path(
            f"/proc/{record['pid']}/cmdline"
        ).read_bytes().split(b"\0"):
            raise RuntimeError("receiver identity no longer matches")
        os.kill(record["pid"], signal.SIGKILL)
        deadline = time.monotonic() + 10
        while live(record) and time.monotonic() < deadline:
            time.sleep(0.05)
        return {
            "receiver": record,
            "ended": not live(record),
            "fenced": (state / "recovery.json").exists(),
        }
    if mode == "verify":
        return {
            "files": hashes(root),
            "lock_inode": (state / "daemon.lock").stat().st_ino,
            "inventory": json.loads(
                subprocess.check_output(
                    [str(launcher), "recovery", "inspect", "--state-dir", str(state)],
                    text=True,
                )
            ),
        }
    if mode == "activate":
        with (state / "daemon.lock").open("r+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if hashes(root) != extra["files"]:
                raise RuntimeError("restored content differs from the snapshot")
            # Inspect acquires this same lock, so do it after releasing our lock.
        inventory = json.loads(
            subprocess.check_output(
                [str(launcher), "recovery", "inspect", "--state-dir", str(state)],
                text=True,
            )
        )
        if not inventory["quiescent"] or not inventory["fenced"]:
            raise RuntimeError("restored worker ownership is not quiescent")
        installation = None
        if installed:
            archive = root / "release.tar.gz"
            with archive.open("rb") as stream:
                archive_sha = hashlib.file_digest(stream, "sha256").hexdigest()
            install = [
                "python3",
                str(root / "node/libexec/install.py"),
                "--archive",
                str(archive),
                "--sha256",
                archive_sha,
                "--prefix",
                str(prefix),
                "--state-dir",
                str(state),
                "--socket",
                str(state / "api.sock"),
                "--unit",
                unit,
                "--user",
                "--runtime",
                "--diagnostic-unjailed",
            ]
            staged = subprocess.run(
                [*install, "--stage-only"],
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            if staged.returncode:
                raise RuntimeError(
                    "fresh target staging failed: " + staged.stderr[-8192:]
                )
        with (state / "daemon.lock").open("r+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if hashes(root) != extra["files"]:
                raise RuntimeError(
                    "restored content changed during ownership inspection"
                )
            (state / "recovery.json").unlink()
            flush_tree(state)
        if installed:
            activated = subprocess.run(
                install, capture_output=True, text=True, timeout=60, check=False
            )
            if activated.returncode:
                raise RuntimeError(
                    "fresh installed target activation failed: "
                    + activated.stderr[-8192:]
                )
            installation = json.loads(activated.stdout)
            launcher = prefix / "bin/cell-node"
            cli = [str(launcher), "--socket", str(state / "api.sock")]
        else:
            subprocess.run(
                [
                    "systemd-run",
                    "--user",
                    "--unit",
                    unit,
                    "--collect",
                    "--service-type=exec",
                    "--property=KillMode=process",
                    f"--property=StandardOutput=append:{control / 'daemon.log'}",
                    f"--property=StandardError=append:{control / 'daemon.log'}",
                    *cli,
                    "daemon",
                    "--state-dir",
                    str(state),
                    "--diagnostic-unjailed",
                ],
                check=True,
                capture_output=True,
                timeout=30,
            )
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            pid = int(
                manager(
                    "show", unit, "--property=MainPID", "--value", check=False
                ).stdout.strip()
                or 0
            )
            if not pid:
                raise RuntimeError(
                    "restored daemon exited: "
                    + (control / "daemon.log").read_text()[-16384:]
                )
            connection = http.client.HTTPConnection("cell", timeout=1)
            try:
                connection.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                connection.sock.settimeout(1)
                connection.sock.connect(str(state / "api.sock"))
                connection.request("GET", "/v1/health")
                response = connection.getresponse()
                if (
                    response.status == 200
                    and json.loads(response.read())["api_version"] == 1
                ):
                    remember()
                    result = {"activated": True, "controller": identity(pid)}
                    if installation is not None:
                        result["installation"] = installation
                        result["executable"] = str(
                            Path(f"/proc/{pid}/exe").resolve(strict=True)
                        )
                    return result
            except (OSError, http.client.HTTPException):
                pass
            finally:
                connection.close()
            time.sleep(0.05)
        raise TimeoutError("restored daemon did not become healthy")
    if mode == "observe":
        return remember()
    if mode == "receipts":
        import sqlite3

        with sqlite3.connect(
            (state / "controller.db").as_uri() + "?mode=ro", uri=True
        ) as database:
            return [
                json.loads(
                    database.execute(
                        "SELECT record FROM operations WHERE request=?", (request,)
                    ).fetchone()[0]
                )
                for request in extra["requests"]
            ]
    if mode == "cleanup":
        if int(
            manager(
                "show", unit, "--property=MainPID", "--value", check=False
            ).stdout.strip()
            or 0
        ):
            for action in [
                ["stop", "database"],
                ["rm", "database"],
                ["volume", "rm", "database"],
                ["image", "prune"],
            ]:
                subprocess.run(
                    [*cli, *action], check=True, capture_output=True, timeout=60
                )
        records = remember()
        manager("stop", unit, check=False)
        if installed:
            manager("disable", "--runtime", unit, check=False)
            manager("reset-failed", unit, check=False)
            manager("daemon-reload")
        deadline = time.monotonic() + 15
        while any(live(record) for record in records) and time.monotonic() < deadline:
            time.sleep(0.05)
        if any(live(record) for record in records):
            raise RuntimeError("restored node processes are not terminated")
        shutil.rmtree(root)
        return {
            "processes": records,
            "removed": not root.exists(),
            "all_processes_ended": True,
        }
    raise ValueError("unknown restore operation")


if __name__ == "__main__":
    print(json.dumps(main()))
