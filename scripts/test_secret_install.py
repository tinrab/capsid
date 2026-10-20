#!/usr/bin/env python3
"""Check external key installation and the generated service with RAM-backed state."""

import argparse
import json
import os
import shutil
import subprocess
import time
import uuid
from pathlib import Path

import scratch
from install import (
    check_secret_service,
    controller_ready,
    secret_key_path,
    service_command,
    unit_text,
)
from release_bundle import secret_service_version


def refused(call):
    try:
        call()
    except (OSError, ValueError):
        return
    raise AssertionError("unsafe secret service configuration was accepted")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--cell",
        type=Path,
        help="current source executable; enables real user-service checks",
    )
    parser.add_argument(
        "--tools", type=Path, help="directory containing Firecracker and jailer"
    )
    args = parser.parse_args()
    checks = []
    processes = []
    unreadable_process_fields = []

    def checked(name):
        checks.append(name)

    with scratch.TemporaryDirectory(prefix="cs-", dir="/dev/shm") as temporary:
        root = Path(temporary)
        state, prefix = root / "s", root / "p"
        keys = root / 'keys "$%'
        keys.mkdir(mode=0o700)
        key = keys / "host.key"
        key.write_bytes(os.urandom(32))
        key.chmod(0o600)
        original = key.read_bytes()
        assert secret_key_path(key, state, prefix) == str(key)
        for owned in [state, prefix]:
            owned.mkdir(mode=0o700)
            internal = owned / "key"
            internal.write_bytes(original)
            internal.chmod(0o600)
            refused(lambda internal=internal: secret_key_path(internal, state, prefix))
            internal.unlink()
        checked("protected_key_is_external_to_state_and_release_files")
        for mode in [0o644, 0o640, 0o604, 0o666]:
            key.chmod(mode)
            refused(lambda: secret_key_path(key, state, prefix))
        key.chmod(0o600)
        keys.chmod(0o777)
        refused(lambda: secret_key_path(key, state, prefix))
        keys.chmod(0o700)
        checked("shared_keys_and_writable_key_directories_are_refused")
        for size in [0, 31, 33, 65536]:
            key.write_bytes(b"x" * size)
            refused(lambda: secret_key_path(key, state, prefix))
        key.write_bytes(original)
        link = keys / "alias"
        link.symlink_to(key)
        refused(lambda: secret_key_path(link, state, prefix))
        link.unlink()
        os.link(key, link)
        refused(lambda: secret_key_path(key, state, prefix))
        link.unlink()
        fifo = keys / "fifo"
        os.mkfifo(fifo, 0o600)
        refused(lambda: secret_key_path(fifo, state, prefix))
        refused(lambda: secret_key_path(keys / "missing", state, prefix))
        checked(
            "wrong_sizes_links_missing_keys_and_fifo_are_refused_without_reading_or_waiting"
        )
        for version in [None, True, False, "1", -1, 2]:
            refused(lambda version=version: secret_service_version(version))
        assert secret_service_version(0) == 0 and secret_service_version(1) == 1
        checked("manifest_capabilities_reject_unknown_versions_and_boolean_values")
        config = {
            "user": True,
            "runtime": True,
            "unit": "cell-key-" + uuid.uuid4().hex + ".service",
            "state_dir": str(state),
            "socket": str(state / "api.sock"),
            "diagnostic_unjailed": True,
            "host_path": os.environ["PATH"],
            "secret_key_file": str(key),
        }
        for manifest in [
            {},
            {"managed_secret_service_version": 0},
            {"managed_secret_service_version": 2},
        ]:
            refused(lambda manifest=manifest: check_secret_service(config, manifest))
        check_secret_service(config, {"managed_secret_service_version": 1})
        check_secret_service(
            {key: value for key, value in config.items() if key != "secret_key_file"},
            {},
        )
        checked(
            "legacy_releases_are_refused_for_key_configuration_and_plain_installs_remain_compatible"
        )
        release = "a" * 64
        text = unit_text(prefix, config, release)
        assert (
            '"--secret-key-file"' in text
            and "$$" in text
            and "%%" in text
            and '\\"' in text
        )
        command = service_command(
            prefix / "releases" / release / "bin/cell-node", config
        )
        assert command[-2:] == ["--secret-key-file", str(key)]
        assert (
            original not in text.encode()
            and original not in json.dumps(config).encode()
        )
        checked("unit_and_installation_metadata_retain_only_the_escaped_key_path")

        if args.cell is not None:
            assert args.tools is not None
            source = args.cell.resolve(strict=True)
            capability = json.loads(
                subprocess.check_output([str(source), "version", "--json"])
            )
            assert capability["managed_secret_service_version"] == 1
            binary_dir = prefix / "releases" / release / "bin"
            binary_dir.mkdir(parents=True)
            binary = binary_dir / "cell"
            shutil.copyfile(source, binary)
            binary.chmod(0o700)
            launcher = binary_dir / "cell-node"
            launcher.write_text('#!/bin/sh\nexec "${0%/*}/cell" "$@"\n')
            launcher.chmod(0o700)
            config["host_path"] = (
                str(args.tools.resolve(strict=True)) + os.pathsep + os.environ["PATH"]
            )
            unit = root / config["unit"]
            log = root / "service.log"
            unit.write_text(
                unit_text(prefix, config, release).replace(
                    "[Install]",
                    f"[Service]\nStandardOutput=append:{log}\nStandardError=append:{log}\n\n[Install]",
                )
            )

            def control(*arguments, check=True):
                return subprocess.run(
                    ["systemctl", "--user", *arguments],
                    capture_output=True,
                    text=True,
                    check=check,
                    timeout=20,
                )

            def pid():
                return int(
                    control(
                        "show",
                        "--property=MainPID",
                        "--value",
                        config["unit"],
                        check=False,
                    ).stdout.strip()
                    or "0"
                )

            def wait_ready():
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline:
                    current = pid()
                    if controller_ready(config, binary, current):
                        fields = (
                            Path(f"/proc/{current}/stat")
                            .read_text()
                            .rsplit(") ", 1)[1]
                            .split()
                        )
                        processes.append(
                            {"pid": current, "start_ticks": int(fields[19])}
                        )
                        return current
                    time.sleep(0.05)
                raise AssertionError("generated key service did not become ready")

            marker = ("private-secret-service-" + uuid.uuid4().hex).encode()

            def cli(arguments, data=b"", success=True):
                result = subprocess.run(
                    [str(binary), "--socket", config["socket"], *arguments],
                    input=data,
                    capture_output=True,
                    timeout=15,
                    check=False,
                )
                assert (
                    marker not in result.stdout + result.stderr
                    and original not in result.stdout + result.stderr
                )
                assert (result.returncode == 0) is success
                return result.stdout

            try:
                control("enable", "--runtime", str(unit))
                control("daemon-reload")
                control("start", config["unit"])
                first_pid = wait_ready()
                with Path(f"/proc/{first_pid}/cmdline").open("rb") as stream:
                    actual = stream.read().split(b"\0")[:-1]
                expected = [os.fsencode(arg) for arg in service_command(binary, config)]
                assert actual == expected
                request = str(uuid.uuid4())
                put = [
                    "secret",
                    "put",
                    "service-test",
                    "--request-id",
                    request,
                    "--json",
                ]
                before = json.loads(cli(put, marker))
                checked(
                    "real_systemd_service_receives_exact_key_path_including_quotes_dollar_and_percent"
                )
                control("restart", config["unit"])
                second_pid = wait_ready()
                assert second_pid != first_pid
                assert json.loads(cli(put, marker)) == before
                cli(put, b"different value", success=False)
                assert json.loads(cli(["secret", "inspect", "service-test"])) == before
                checked(
                    "service_restart_reloads_the_external_key_and_decrypts_the_original_accepted_revision"
                )
                for path in [p for p in state.rglob("*") if p.is_file()] + [unit, log]:
                    data = path.read_bytes()
                    assert marker not in data and original not in data
                for field in ["cmdline", "environ"]:
                    try:
                        data = Path(f"/proc/{second_pid}/{field}").read_bytes()
                    except PermissionError:
                        unreadable_process_fields.append(field)
                        continue
                    assert marker not in data and original not in data
                configuration = control(
                    "show",
                    "--property=Environment",
                    "--property=ExecStart",
                    config["unit"],
                ).stdout.encode()
                assert marker not in configuration and original not in configuration
                assert key.read_bytes() == original
                checked(
                    "service_files_logs_readable_process_metadata_manager_environment_and_state_exclude_plaintext_and_key_bytes"
                )
            finally:
                control("stop", config["unit"], check=False)
                control("disable", "--runtime", config["unit"], check=False)
                control("reset-failed", config["unit"], check=False)
                control("daemon-reload")
                assert pid() == 0
                for identity in processes:
                    proc = Path(f"/proc/{identity['pid']}/stat")
                    if proc.exists():
                        fields = proc.read_text().rsplit(") ", 1)[1].split()
                        assert (
                            int(fields[19]) != identity["start_ticks"]
                            or fields[0] == "Z"
                        )
                checked(
                    "both_real_service_processes_end_and_the_temporary_manager_unit_is_removed"
                )
        assert key.read_bytes() == original
    assert not root.exists()
    print(
        json.dumps(
            {
                "result": "pass",
                "checks": checks,
                "processes_ended": processes,
                "unreadable_process_fields": unreadable_process_fields,
                "scratch_removed": True,
                "scope": "RAM-only metadata and generated user service; fixture launcher and source CLI; not a portable archive or installed-upgrade qualification",
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
