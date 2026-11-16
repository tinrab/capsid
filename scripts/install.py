#!/usr/bin/env python3
"""Install a verified native archive and reconcile its systemd runtime service."""

import argparse
import fcntl
import http.client
import ipaddress
import json
import os
import re
import shutil
import socket
import sqlite3
import stat
import struct
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import closing
from pathlib import Path

# Running the installed helper must not add files to its immutable release.
sys.dont_write_bytecode = True

from release_bundle import digest, unpack, verify  # noqa: E402 - suppress bytecode before importing bundled helpers

IDENTITY = re.compile(r"[0-9a-f]{64}")
HOST_PATH = "/run/current-system/sw/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
WORKER_OPTIONS = {"labels", "ingress_endpoint"}


def worker_options(labels, endpoint):
    result = {}
    parsed = {}
    for assignment in labels:
        key, separator, value = assignment.partition("=")
        if (
            not separator
            or not re.fullmatch(r"[A-Za-z0-9._/-]{1,63}", key)
            or not value
            or len(value.encode()) > 127
            or any(ord(c) < 32 or 127 <= ord(c) <= 159 for c in value)
        ):
            raise ValueError(
                "worker labels require nonempty KEY=VALUE with bounded keys and values and no controls"
            )
        if key in parsed:
            raise ValueError(f"duplicate worker label: {key}")
        parsed[key] = value
    if len(parsed) > 32:
        raise ValueError("worker labels require at most 32 KEY=VALUE pairs")
    if parsed:
        result["labels"] = dict(sorted(parsed.items()))
    if endpoint is not None:
        match = re.fullmatch(
            r"(?:\[([0-9a-fA-F:.]+)\]|([0-9.]+)):([0-9]{1,5})", endpoint
        )
        if not match:
            raise ValueError(
                "worker ingress requires a literal private IP and nonzero port"
            )
        address = ipaddress.ip_address(match[1] or match[2])
        private = (
            address.is_loopback
            or (
                address.version == 4
                and any(
                    address in ipaddress.ip_network(net)
                    for net in ["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"]
                )
            )
            or (address.version == 6 and address in ipaddress.ip_network("fc00::/7"))
        )
        port = int(match[3])
        if (
            not private
            or not 0 < port <= 65535
            or bool(match[1]) != (address.version == 6)
        ):
            raise ValueError(
                "worker ingress requires a literal private IP and nonzero port"
            )
        result["ingress_endpoint"] = (
            f"[{address}]:{port}" if address.version == 6 else f"{address}:{port}"
        )
    return result


def path_value(value):
    path = Path(value)
    if not path.is_absolute() or any(ord(c) < 32 for c in str(path)):
        raise ValueError(
            "installation paths must be absolute and contain no control characters"
        )
    if path.is_symlink():
        raise ValueError(f"installation path must not be a symlink: {path}")
    return path.resolve()


def quote(value, *, command=False):
    value = str(value).replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%")
    if command:
        value = value.replace("$", "$$")
    return '"' + value + '"'


def secret_key_path(value, state, prefix):
    """Validate external key metadata without reading or copying key bytes."""
    path = path_value(value)
    if path.is_relative_to(state) or path.is_relative_to(prefix):
        raise ValueError(
            "managed secret key must be outside state and installation directories"
        )
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent = os.fstat(directory)
        if parent.st_uid != os.geteuid() or parent.st_mode & 0o022:
            raise ValueError(
                "managed secret key directory must be owned and not writable by others"
            )
        descriptor = os.open(
            path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
        )
        try:
            metadata = os.fstat(descriptor)
            if (
                not stat.S_ISREG(metadata.st_mode)
                or metadata.st_uid != os.geteuid()
                or metadata.st_mode & 0o077
                or metadata.st_nlink != 1
                or metadata.st_size != 32
            ):
                raise ValueError(
                    "managed secret key must be an owned private 32-byte regular file with one link"
                )
        finally:
            os.close(descriptor)
    finally:
        os.close(directory)
    return str(path)


def service_command(executable, config):
    command = (
        [executable, "worker", "--state-dir", config["state_dir"]]
        if config.get("role") == "worker"
        else [
            executable,
            "--socket",
            config["socket"],
            "daemon",
            "--state-dir",
            config["state_dir"],
        ]
    )
    if config["diagnostic_unjailed"]:
        command.append("--diagnostic-unjailed")
    if config.get("role") == "worker":
        for key, value in sorted(config.get("labels", {}).items()):
            command.extend(["--label", f"{key}={value}"])
        if config.get("ingress_endpoint"):
            command.extend(["--ingress-endpoint", config["ingress_endpoint"]])
    elif config.get("secret_key_file"):
        command.extend(["--secret-key-file", config["secret_key_file"]])
    return command


def check_secret_service(config, manifest):
    if (
        config.get("secret_key_file")
        and manifest.get("managed_secret_service_version", 0) != 1
    ):
        raise ValueError(
            "selected release does not support managed secret service configuration"
        )


def unit_text(prefix, config, release):
    command = service_command(prefix / "releases" / release / "bin/cell-node", config)
    # Diagnostic supervisors remain worker-owned; jailed VMs use separate services.
    kill_mode = "process" if config["diagnostic_unjailed"] else "control-group"
    description = (
        "Cell enrolled worker"
        if config.get("role") == "worker"
        else "Cell application runtime"
    )
    text = (
        f"# Managed by Cell at {prefix}\n[Unit]\nDescription={description}\nAfter=local-fs.target\n\n"
        "[Service]\nType=exec\n"
        f"ExecStart={' '.join(quote(arg, command=True) for arg in command)}\n"
        f"Environment={quote('PATH=' + config['host_path'])}\n"
        "Restart=on-failure\nRestartSec=2\nTimeoutStopSec=15\n"
        f"KillMode={kill_mode}\nNoNewPrivileges=yes\n"
        "RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6 AF_NETLINK AF_VSOCK\n"
    )
    target = "default.target" if config["user"] else "multi-user.target"
    return text + f"\n[Install]\nWantedBy={target}\n"


def sync_directory(path):
    descriptor = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def replace(path, data, mode=0o600):
    descriptor, temporary = tempfile.mkstemp(prefix=".cell-write-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as output:
            output.write(data)
            output.flush()
            os.fchmod(output.fileno(), mode)
            os.fsync(output.fileno())
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        Path(temporary).unlink(missing_ok=True)


def link(path, target):
    if path.is_symlink() and os.readlink(path) == target:
        return
    temporary = path.parent / (".cell-link-" + uuid.uuid4().hex)
    try:
        temporary.symlink_to(target)
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def owned_directory(path, mode):
    path.mkdir(parents=True, mode=mode, exist_ok=True)
    metadata = path.lstat()
    if (
        not path.is_dir()
        or path.is_symlink()
        or metadata.st_uid != os.geteuid()
        or metadata.st_mode & 0o022
    ):
        raise ValueError(
            f"directory must be owned and not writable by other identities: {path}"
        )


def private_directory(path):
    owned_directory(path, 0o700)
    if path.stat().st_mode & 0o077:
        raise ValueError(f"daemon directory must already be private: {path}")


def systemctl(config, *arguments, check=True):
    command = ["systemctl", *(["--user"] if config["user"] else []), *arguments]
    result = subprocess.run(
        command, capture_output=True, text=True, timeout=30, check=False
    )
    if check and result.returncode:
        raise RuntimeError(
            result.stderr.strip() or f"systemctl exited {result.returncode}"
        )
    return result


def service(config):
    result = systemctl(
        config,
        "show",
        "--property=LoadState",
        "--property=FragmentPath",
        "--property=MainPID",
        "--property=DropInPaths",
        "--property=InvocationID",
        config["unit"],
        check=False,
    )
    fields = dict(
        line.split("=", 1) for line in result.stdout.splitlines() if "=" in line
    )
    if "LoadState" not in fields:
        raise RuntimeError(
            result.stderr.strip() or "systemd service manager is unavailable"
        )
    return fields


def check_unit(prefix, config, fields, known, prior_config=None):
    unit = prefix / "units" / config["unit"]
    fragment = fields.get("FragmentPath")
    if fields.get("DropInPaths"):
        raise ValueError("service has unmanaged drop-in configuration")
    if fragment and (not known or Path(fragment).resolve() != unit):
        raise ValueError("service name belongs to another installation")
    if unit.exists() or unit.is_symlink():
        if not known or unit.is_symlink() or not unit.is_file():
            raise ValueError("existing service file is not owned by this installation")
        text = unit.read_text()
        executable_prefix = quote(prefix / "releases", command=True)[:-1] + "/"
        candidates = re.findall(
            r"^ExecStart="
            + re.escape(executable_prefix)
            + r"([0-9a-f]{64})"
            + re.escape('/bin/cell-node"')
            + r"(?: |\n)",
            text,
            re.MULTILINE,
        )
        configs = [config] + ([prior_config] if prior_config is not None else [])
        if len(candidates) != 1 or text not in {
            unit_text(prefix, candidate, candidates[0]) for candidate in configs
        }:
            raise ValueError(
                "installed service configuration was modified outside the installer"
            )
        verify(prefix / "releases" / candidates[0])


class UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("cell", timeout=1)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(1)
        self.sock.connect(self.path)


def controller_ready(config, expected, pid):
    try:
        if not pid:
            return False
        # Reading exe can be restricted across user namespaces. The command
        # line remains readable; bind it to systemd's PID and the socket peer.
        with Path(f"/proc/{pid}/cmdline").open("rb") as source:
            if source.read(16384).split(b"\0", 1)[0] != os.fsencode(expected):
                return False
        connection = UnixHTTP(config["socket"])
        try:
            connection.connect()
            peer, uid, _ = struct.unpack(
                "3i",
                connection.sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12),
            )
            if peer != pid or uid != os.geteuid():
                return False
            connection.request("GET", "/v1/health")
            response = connection.getresponse()
            if response.status != 200:
                return False
            health = json.loads(response.read(65537))
            return health["api_version"] == 1 and (
                not config.get("secret_key_file")
                or health.get("managed_secret_key_configured") is True
            )
        finally:
            connection.close()
    except (OSError, http.client.HTTPException):
        return False


def worker_ready(config, expected, pid):
    """Bind saved agent state to systemd's actual process and this kernel boot."""
    try:
        if not pid:
            return False
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
        if fields[0] == "Z":
            return False
        if Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")[:-1] != [
            os.fsencode(arg) for arg in service_command(expected, config)
        ]:
            return False
        record = json.loads(
            (Path(config["state_dir"]) / "agent-status.json").read_bytes()
        )
        return (
            record["process"] == {"pid": pid, "start_ticks": int(fields[19])}
            and record["host_boot_id"]
            == Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            and record["state"]["kind"] in {"connected", "disconnected"}
        )
    except (OSError, ValueError, KeyError, TypeError, IndexError):
        return False


def service_ready(config, expected, pid):
    return (
        worker_ready(config, expected, pid)
        if config.get("role") == "worker"
        else controller_ready(config, expected, pid)
    )


def check_worker_state(state):
    """Require an existing worker enrollment without printing its credentials."""
    if (state / "controller.db").exists() or (state / "controller.db").is_symlink():
        raise ValueError("worker installation requires separate enrolled worker state")
    member = state / "membership.json"
    metadata = member.lstat()
    if (
        not member.is_file()
        or member.is_symlink()
        or metadata.st_uid != os.geteuid()
        or metadata.st_mode & 0o077
        or metadata.st_size > 1024 * 1024
    ):
        raise ValueError("worker membership must be an owned private regular file")
    membership = json.loads(member.read_bytes())
    try:
        role = membership["certificate"]["member"]["role"]
    except (KeyError, TypeError):
        raise ValueError(
            "worker membership does not contain an enrollment role"
        ) from None
    if role != "worker":
        raise ValueError("worker installation requires worker-role enrollment")
    if not (state / "worker.db").is_file():
        raise ValueError(
            "worker installation requires an existing enrolled worker journal"
        )


def checkpoint(directory, name):
    if directory is not None and (directory / name).exists():
        replace(directory / (name + ".reached"), b"reached\n")
        while (directory / name).exists():
            time.sleep(0.05)


def check_state_versions(state, supported):
    """Inspect committed SQLite versions, including a live controller's WAL."""
    for component in ("controller", "worker"):
        path = state / f"{component}.db"
        if not path.exists() and not path.is_symlink():
            continue
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"node {component} database is not a regular file")
        if supported is None:
            raise ValueError(
                "selected release does not declare supported state formats; "
                "use a current release for an existing node"
            )
        try:
            with closing(
                sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
            ) as connection:
                actual = connection.execute("PRAGMA user_version").fetchone()[0]
        except sqlite3.Error as error:
            raise ValueError(
                f"cannot inspect node {component} state version: {error}"
            ) from error
        # Zero is Cell's resumable database initialization state.
        if not 0 <= actual <= supported[component]:
            raise ValueError(
                f"node {component} state version {actual} is incompatible with "
                f"selected release version {supported[component]}; "
                "current installation was not changed"
            )


def install(args, prefix, config):
    owned_directory(prefix, 0o755)
    lock = os.open(
        prefix / "install.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600
    )
    with os.fdopen(lock, "rb") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        record_path = prefix / "installation.json"
        previous = (
            json.loads(record_path.read_bytes()) if record_path.exists() else None
        )
        if previous is not None:
            prior = previous.get("config")
            changed = prior != config
            allowed_change = (
                args.reconfigure
                and config.get("role") == "worker"
                and isinstance(prior, dict)
                and prior.get("role") == "worker"
                and {k: v for k, v in prior.items() if k not in WORKER_OPTIONS}
                == {k: v for k, v in config.items() if k not in WORKER_OPTIONS}
            )
            if previous.get("schema_version") != 1 or (changed and not allowed_change):
                raise ValueError(
                    "installation service configuration differs; use the original configuration or explicit worker --reconfigure"
                )
            if (
                changed
                and previous.get("prior_config")
                and config != previous["prior_config"]
            ):
                raise ValueError(
                    "finish the interrupted worker reconfiguration with its recorded target settings or explicitly restore the previous configuration"
                )
        elif args.reconfigure:
            raise ValueError("worker reconfiguration requires an existing installation")
        fields = service(config) if not args.stage_only else {"LoadState": "not-found"}
        check_unit(
            prefix,
            previous["config"] if previous else config,
            fields,
            previous is not None,
            previous.get("prior_config") if previous else None,
        )
        current = prefix / "current"
        if (current.exists() or current.is_symlink()) and (
            previous is None
            or not current.is_symlink()
            or not re.fullmatch(r"releases/[0-9a-f]{64}", os.readlink(current))
        ):
            raise ValueError("current release path is not owned by this installation")
        for name in ("cell", "cell-node"):
            executable = prefix / "bin" / name
            if (executable.exists() or executable.is_symlink()) and (
                not executable.is_symlink()
                or os.readlink(executable) != f"../current/bin/{name}"
            ):
                raise ValueError(
                    f"refusing to replace unmanaged executable: {executable}"
                )
        for name in ("releases", "bin", "units"):
            owned_directory(prefix / name, 0o755)
        # Staged paths can never be selected by current, units, or VMs.
        for stale in prefix.glob(".cell-stage-*"):
            if (
                stale.is_dir()
                and not stale.is_symlink()
                and stale.stat().st_uid == os.geteuid()
            ):
                shutil.rmtree(stale)
        release = prefix / "releases" / args.sha256
        with tempfile.TemporaryDirectory(
            prefix=".cell-stage-", dir=prefix
        ) as temporary:
            staging = Path(temporary)
            archive = staging / "archive.tar.gz"
            with args.archive.open("rb") as source, archive.open("xb") as destination:
                shutil.copyfileobj(source, destination)
            if digest(archive) != args.sha256:
                raise ValueError("archive SHA-256 does not match the selected release")
            checkpoint(args.fault_dir, "archive_staged")
            if release.exists() or release.is_symlink():
                if release.is_symlink():
                    raise ValueError("release directory must not be a symlink")
                manifest = verify(release)
            else:
                manifest = unpack(archive, staging / "release")
                for path in (staging / "release").rglob("*"):
                    if path.is_file():
                        with path.open("rb") as source:
                            os.fsync(source.fileno())
                for path in reversed(
                    [staging / "release", *(staging / "release").rglob("*")]
                ):
                    if path.is_dir():
                        sync_directory(path)
                os.rename(staging / "release", release)
                sync_directory(release.parent)
        if config.get("role") == "worker" and "worker" not in manifest.get(
            "service_roles", ["controller"]
        ):
            raise ValueError(
                "selected release does not support worker service installation"
            )
        if (
            config.get("role") == "worker"
            and any(config.get(key) for key in WORKER_OPTIONS)
            and manifest.get("worker_service_options_version", 0) != 1
        ):
            raise ValueError(
                "selected release does not support configured worker service installation"
            )
        check_secret_service(config, manifest)
        same_service = (
            previous is not None
            and previous["release"] == args.sha256
            and current.is_symlink()
            and os.readlink(current) == f"releases/{args.sha256}"
            and service_ready(
                config, release / "bin/cell", int(fields.get("MainPID", "0"))
            )
        )
        if not same_service:
            check_state_versions(
                Path(config["state_dir"]), manifest.get("state_versions")
            )
        checkpoint(args.fault_dir, "release_published")
        private_directory(Path(config["state_dir"]))
        if config.get("role") != "worker":
            private_directory(Path(config["socket"]).parent)
        selected = {"schema_version": 1, "config": config, "release": args.sha256}
        if previous is not None:
            if previous["config"] != config:
                selected["prior_config"] = previous["config"]
            elif previous.get("prior_config"):
                selected["prior_config"] = previous["prior_config"]
        if previous is not None and previous.get("active"):
            selected["active"] = previous["active"]
        replace(
            record_path,
            (json.dumps(selected, sort_keys=True, indent=2) + "\n").encode(),
        )
        checkpoint(args.fault_dir, "intent_committed")
        link(current, f"releases/{args.sha256}")
        for name in ("cell", "cell-node"):
            link(prefix / "bin" / name, f"../current/bin/{name}")
        replace(
            prefix / "units" / config["unit"],
            unit_text(prefix, config, args.sha256).encode(),
            0o644,
        )
        checkpoint(args.fault_dir, "links_committed")
        pid = 0
        if not args.stage_only:
            runtime = ["--runtime"] if config["runtime"] else []
            systemctl(
                config, "enable", *runtime, str(prefix / "units" / config["unit"])
            )
            systemctl(config, "daemon-reload")
            checkpoint(args.fault_dir, "unit_enabled")
            fields = service(config)
            pid = int(fields.get("MainPID", "0"))
            expected = release / "bin/cell"
            if not service_ready(config, expected, pid):
                systemctl(config, "reset-failed", config["unit"])
                systemctl(config, "restart" if pid else "start", config["unit"])
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                fields = service(config)
                pid = int(fields.get("MainPID", "0"))
                if service_ready(config, expected, pid):
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError(
                    "installed service did not become ready; inspect the service journal"
                )
            checkpoint(args.fault_dir, "controller_ready")
            selected["active"] = {
                "release": args.sha256,
                "invocation": fields["InvocationID"],
            }
            selected.pop("prior_config", None)
            replace(
                record_path,
                (json.dumps(selected, sort_keys=True, indent=2) + "\n").encode(),
            )
        return {
            **selected,
            "prefix": str(prefix),
            "activated": not args.stage_only,
            "worker_pid" if config.get("role") == "worker" else "controller_pid": pid,
            "retained_releases": sorted(
                path.name for path in (prefix / "releases").iterdir()
            ),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--prefix", type=Path)
    parser.add_argument("--user", action="store_true")
    parser.add_argument(
        "--runtime",
        action="store_true",
        help="link the service only until the manager exits",
    )
    parser.add_argument(
        "--role", choices=["controller", "worker"], default="controller"
    )
    parser.add_argument("--unit")
    parser.add_argument("--state-dir", type=Path)
    parser.add_argument("--socket", type=Path)
    parser.add_argument(
        "--label",
        action="append",
        default=[],
        help="worker placement KEY=VALUE; repeat for multiple labels",
    )
    parser.add_argument(
        "--ingress-endpoint", help="worker direct ingress on a literal private IP:port"
    )
    parser.add_argument(
        "--reconfigure",
        action="store_true",
        help="explicitly change installed worker labels or ingress",
    )
    parser.add_argument("--host-path", default=HOST_PATH)
    parser.add_argument(
        "--secret-key-file",
        type=Path,
        help="existing protected external controller encryption key; never copied into the installation",
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument(
        "--stage-only",
        action="store_true",
        help="install files and render the unit without changing systemd",
    )
    parser.add_argument("--print-unit", action="store_true")
    parser.add_argument("--fault-dir", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.unit = args.unit or (
        "cell-worker.service" if args.role == "worker" else "cell.service"
    )
    try:
        if args.role != "worker" and (
            args.label or args.ingress_endpoint is not None or args.reconfigure
        ):
            raise ValueError(
                "labels, ingress, and reconfiguration require --role worker"
            )
        options = worker_options(args.label, args.ingress_endpoint)
        if not IDENTITY.fullmatch(args.sha256) or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_.-]{0,100}\.service", args.unit
        ):
            raise ValueError("invalid archive SHA-256 or service name")
        if args.user and not args.diagnostic_unjailed:
            raise ValueError(
                "user installation requires explicit --diagnostic-unjailed; hostile-code containment is not qualified"
            )
        if not args.user and os.geteuid() != 0 and not args.print_unit:
            raise ValueError(
                "system installation requires root; this installer never elevates privileges"
            )
        home = Path.home()
        worker = args.role == "worker"
        user_prefix = home / ".local/lib" / ("cell-worker" if worker else "cell")
        user_state = home / (".cell-worker" if worker else ".cell")
        prefix = path_value(args.prefix or (user_prefix if args.user else "/opt/cell"))
        state = path_value(
            args.state_dir or (user_state if args.user else "/var/lib/cell")
        )
        if args.role == "worker" and args.secret_key_file is not None:
            raise ValueError("managed secret keys belong only to controller services")
        selected_key = (
            secret_key_path(args.secret_key_file, state, prefix)
            if args.secret_key_file is not None
            else None
        )
        if args.role == "worker" and args.socket:
            raise ValueError("worker services do not expose a controller API socket")
        if args.role == "worker" and not args.print_unit:
            check_worker_state(state)
        endpoint = path_value(
            args.socket or (state / "api.sock" if args.user else "/run/cell/api.sock")
        )
        if (
            len(os.fsencode(state / "preparations" / ("0" * 36) / "vm/vsock.sock"))
            >= 104
            or len(os.fsencode(endpoint)) >= 104
        ):
            raise ValueError(
                "state or API socket path exceeds the supported Unix socket length"
            )
        host_paths = args.host_path.split(":")
        if any(
            not path or not Path(path).is_absolute() or any(ord(c) < 32 for c in path)
            for path in host_paths
        ):
            raise ValueError(
                "host PATH must contain only nonempty absolute directories"
            )
        if not args.user and not args.print_unit:
            for path in host_paths:
                if Path(path).exists():
                    metadata = Path(path).stat()
                    if metadata.st_uid != 0 or metadata.st_mode & 0o022:
                        raise ValueError(
                            f"system service tool directory must be root-owned and not writable by others: {path}"
                        )
        config = {
            "user": args.user,
            "runtime": args.runtime,
            "unit": args.unit,
            "state_dir": str(state),
            "socket": str(endpoint),
            "diagnostic_unjailed": args.diagnostic_unjailed,
            "host_path": args.host_path,
        }
        if args.role == "worker":
            config.pop("socket")
            config["role"] = "worker"
            config.update(options)
        elif selected_key is not None:
            config["secret_key_file"] = selected_key
        if args.print_unit:
            if digest(args.archive) != args.sha256:
                raise ValueError("archive SHA-256 does not match the selected release")
            print(unit_text(prefix, config, args.sha256), end="")
        else:
            print(json.dumps(install(args, prefix, config), sort_keys=True))
    except (OSError, ValueError, RuntimeError, KeyError) as error:
        print(f"cell install: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
