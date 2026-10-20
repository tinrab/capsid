#!/usr/bin/env python3
"""Exercise installation compatibility against real read-only SQLite state."""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import scratch
from cli_session import UnixHTTP
from install import check_state_versions
from release_bundle import digest, state_versions, unpack


def packaged_checks(archive):
    checks = []
    processes = []
    with scratch.TemporaryDirectory(prefix="cf-", default_dir="/var/tmp") as temporary:
        root = Path(temporary)
        bootstrap, state, prefix = root / "b", root / "s", root / "p"
        manifest = unpack(archive, bootstrap)
        formats = manifest["state_versions"]
        state.mkdir(mode=0o700)
        command = [
            sys.executable,
            str(bootstrap / "libexec/install.py"),
            "--archive",
            str(archive),
            "--sha256",
            digest(archive),
            "--user",
            "--stage-only",
            "--diagnostic-unjailed",
            "--prefix",
            str(prefix),
            "--state-dir",
            str(state),
            "--socket",
            str(state / "api.sock"),
            "--unit",
            "cell-formats.service",
        ]
        for component, version in formats.items():
            with sqlite3.connect(state / f"{component}.db") as connection:
                connection.execute(f"PRAGMA user_version={version}")
            connection.close()
        result = subprocess.run(command, capture_output=True, text=True, check=True)
        assert json.loads(result.stdout)["activated"] is False
        watched = [prefix / "installation.json", prefix / "units/cell-formats.service"]
        before = [
            (path.read_bytes(), path.stat().st_ino, path.stat().st_mtime_ns)
            for path in watched
        ]
        link_before = (
            os.readlink(prefix / "current"),
            (prefix / "current").lstat().st_ino,
        )
        for component, version in formats.items():
            path = state / f"{component}.db"
            connection = sqlite3.connect(path)
            try:
                connection.execute("PRAGMA journal_mode=WAL")
                connection.execute("PRAGMA wal_autocheckpoint=0")
                connection.execute(f"PRAGMA user_version={version + 1}")
                connection.commit()
                db_before = path.read_bytes()
                wal = path.with_name(path.name + "-wal")
                wal_before = wal.read_bytes()
                rejected_install = subprocess.run(
                    command, capture_output=True, text=True, check=False
                )
                assert rejected_install.returncode == 1
                assert (
                    f"{component} state version {version + 1}"
                    in rejected_install.stderr
                )
                assert [
                    (path.read_bytes(), path.stat().st_ino, path.stat().st_mtime_ns)
                    for path in watched
                ] == before
                assert (
                    os.readlink(prefix / "current"),
                    (prefix / "current").lstat().st_ino,
                ) == link_before
                assert path.read_bytes() == db_before and wal.read_bytes() == wal_before
                checks.append(
                    f"packaged_installer_rejects_future_{component}_wal_before_selection_or_unit_mutation"
                )
                connection.execute(f"PRAGMA user_version={version}")
                connection.commit()
            finally:
                connection.close()
        for component in formats:
            with sqlite3.connect(state / f"{component}.db") as connection:
                connection.execute("PRAGMA user_version=0")
            connection.close()
        result = subprocess.run(command, capture_output=True, text=True, check=True)
        assert json.loads(result.stdout)["activated"] is False
        for component in formats:
            with sqlite3.connect(state / f"{component}.db") as connection:
                assert connection.execute("PRAGMA user_version").fetchone()[0] == 0
                assert (
                    connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                    == []
                )
            connection.close()
        checks.append(
            "packaged_installer_replays_uninitialized_state_without_initializing_node_tables"
        )
        # Exercise the public installed entry point with no host VM tools in
        # PATH. Its symlink must resolve the immutable release, not the prefix.
        environment = dict(
            os.environ,
            PATH=str(prefix / "bin"),
            CELL_EGRESS="none",
            CELL_CONFIG_DIR=str(root / "config"),
        )
        daemon = subprocess.Popen(
            [
                str(prefix / "bin/cell-node"),
                "--socket",
                str(state / "api.sock"),
                "daemon",
                "--state-dir",
                str(state),
                "--diagnostic-unjailed",
            ],
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            deadline = time.monotonic() + 10
            while True:
                assert daemon.poll() is None, daemon.communicate()
                connection = UnixHTTP(state / "api.sock")
                try:
                    connection.request("GET", "/v1/health")
                    response = connection.getresponse()
                    if (
                        response.status == 200
                        and json.loads(response.read())["api_version"] == 1
                    ):
                        break
                except OSError:
                    pass
                finally:
                    connection.close()
                assert time.monotonic() < deadline, (
                    "installed launcher did not become ready"
                )
                time.sleep(0.05)
            fields = (
                Path(f"/proc/{daemon.pid}/stat").read_text().rsplit(")", 1)[1].split()
            )
            processes.append({"pid": daemon.pid, "start_ticks": int(fields[19])})
            actual = dict(
                item.split(b"=", 1)
                for item in Path(f"/proc/{daemon.pid}/environ")
                .read_bytes()
                .split(b"\0")
                if b"=" in item
            )
            release = (prefix / "current").resolve()
            assert actual[b"CELL_GUEST_ASSETS"] == os.fsencode(
                release / "share/cell/guests/builder.json"
            )
            assert actual[b"PATH"].split(b":", 1)[0] == os.fsencode(release / "bin")
        finally:
            if daemon.poll() is None:
                daemon.terminate()
            daemon.communicate(timeout=15)
        assert daemon.returncode == 0, daemon.returncode
        checks.append(
            "installed_launcher_resolves_release_tools_and_assets_and_initializes_an_idle_controller"
        )
        if "worker" in manifest.get("service_roles", []):
            worker_state, worker_prefix = root / "w", root / "wp"
            worker_state.mkdir(mode=0o700)
            membership = worker_state / "membership.json"
            membership.write_text(
                json.dumps({"certificate": {"member": {"role": "proxy"}}})
            )
            membership.chmod(0o600)
            (worker_state / "worker.db").touch(mode=0o600)
            worker_command = [
                sys.executable,
                str(bootstrap / "libexec/install.py"),
                "--archive",
                str(archive),
                "--sha256",
                digest(archive),
                "--user",
                "--role",
                "worker",
                "--diagnostic-unjailed",
                "--stage-only",
                "--prefix",
                str(worker_prefix),
                "--state-dir",
                str(worker_state),
            ]
            result = subprocess.run(
                worker_command, capture_output=True, text=True, check=False
            )
            assert (
                result.returncode == 1
                and "requires worker-role enrollment" in result.stderr
            )
            assert not worker_prefix.exists()
            checks.append(
                "packaged_worker_installer_rejects_proxy_role_before_creating_an_installation"
            )
            membership.write_text(
                json.dumps({"certificate": {"member": {"role": "worker"}}})
            )
            (worker_state / "controller.db").touch(mode=0o600)
            result = subprocess.run(
                worker_command, capture_output=True, text=True, check=False
            )
            assert (
                result.returncode == 1
                and "requires separate enrolled worker state" in result.stderr
            )
            assert not worker_prefix.exists()
            checks.append(
                "packaged_worker_installer_rejects_controller_state_before_creating_an_installation"
            )
            result = subprocess.run(
                [*worker_command, "--print-unit"],
                capture_output=True,
                text=True,
                check=True,
            )
            assert (
                '"worker"' in result.stdout
                and '"daemon"' not in result.stdout
                and '"--socket"' not in result.stdout
            )
            assert "Description=Cell enrolled worker" in result.stdout
            assert not worker_prefix.exists()
            checks.append(
                "packaged_worker_unit_preview_has_no_controller_socket_and_does_not_mutate_installation"
            )
            if manifest.get("worker_service_options_version") == 1:
                preview = [*worker_command, "--print-unit"]
                invalid_labels = [
                    ["k=a", "k=b"],
                    ["=v"],
                    ["k="],
                    ["missing-equals"],
                    ["bad key=x"],
                    ["k" * 64 + "=v"],
                    ["k=" + "é" * 64],
                    ["k=bad\nvalue"],
                    ["k=bad\x7fvalue"],
                    ["k=bad\x85value"],
                    [f"k{i}=v" for i in range(33)],
                ]
                for values in invalid_labels:
                    options = [arg for value in values for arg in ["--label", value]]
                    rejected_profile = subprocess.run(
                        [*preview, *options],
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    assert (
                        rejected_profile.returncode == 1 and not worker_prefix.exists()
                    )
                checks.append(
                    "packaged_worker_label_limits_duplicates_and_controls_fail_before_installation_mutation"
                )
                for endpoint in [
                    "localhost:80",
                    "8.8.8.8:80",
                    "0.0.0.0:80",
                    "169.254.169.254:80",
                    "127.0.0.1:0",
                    "127.0.0.1:65536",
                    "[::]:80",
                    "[fe80::1]:80",
                    "[127.0.0.1]:80",
                    "[::1]:٨٠",
                ]:
                    rejected_profile = subprocess.run(
                        [*preview, "--ingress-endpoint", endpoint],
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    assert (
                        rejected_profile.returncode == 1 and not worker_prefix.exists()
                    )
                checks.append(
                    "packaged_worker_ingress_rejects_public_unspecified_link_local_named_and_invalid_endpoints"
                )
                rejected_profile = subprocess.run(
                    [*preview, "--role", "controller", "--label", "pool=compute"],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                assert (
                    rejected_profile.returncode == 1
                    and "require --role worker" in rejected_profile.stderr
                    and not worker_prefix.exists()
                )
                checks.append(
                    "controller_installation_cannot_accept_worker_profile_flags"
                )
                valid = subprocess.run(
                    [
                        *preview,
                        "--label",
                        'z=value with $dollar %percent "quote" \\slash',
                        "--label",
                        "a=é",
                        "--ingress-endpoint",
                        "[FD00:0:0:0:0:0:0:1]:9443",
                    ],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                assert (
                    "[fd00::1]:9443" in valid.stdout
                    and "$$dollar" in valid.stdout
                    and "%%percent" in valid.stdout
                )
                assert (
                    valid.stdout.index('"a=') < valid.stdout.index('"z=')
                    and not worker_prefix.exists()
                )
                checks.append(
                    "worker_profile_preview_canonicalizes_ipv6_sorts_labels_and_quotes_systemd_substitutions"
                )
    return checks, processes, manifest["files"]["bin/cell"]["sha256"]


def rejected(call, expected):
    try:
        call()
    except ValueError as error:
        assert expected in str(error), error
    else:
        raise AssertionError("incompatible state was accepted")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path)
    args = parser.parse_args()
    checks = []
    with scratch.TemporaryDirectory(prefix="cell-formats-") as temporary:
        root = Path(temporary).resolve() / "state % ?"
        root.mkdir()
        supported = {"controller": 22, "worker": 9}
        check_state_versions(root, None)
        checks.append("legacy_release_can_install_into_empty_state")

        # Keep the writer open so the committed format lives in WAL, rather
        # than assuming that reading the database's main header is sufficient.
        path = root / "controller.db"
        with sqlite3.connect(path) as writer:
            assert writer.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("CREATE TABLE witness(value TEXT)")
            writer.commit()
            writer.execute("PRAGMA user_version=22")
            writer.commit()
            assert int.from_bytes(path.read_bytes()[60:64], "big") != 22
            before = path.read_bytes()
            wal = path.with_name(path.name + "-wal")
            before_wal = wal.read_bytes()
            check_state_versions(root, supported)
            rejected(
                lambda: check_state_versions(root, {"controller": 21, "worker": 9}),
                "controller state version 22",
            )
            assert path.read_bytes() == before and wal.read_bytes() == before_wal
            checks.append("live_wal_format_is_checked_without_database_or_wal_mutation")
            rejected(lambda: check_state_versions(root, None), "does not declare")
            checks.append("legacy_release_cannot_select_existing_database_state")
        writer.close()

        worker = root / "worker.db"
        with sqlite3.connect(worker) as connection:
            connection.execute("PRAGMA user_version=10")
        connection.close()
        rejected(
            lambda: check_state_versions(root, supported), "worker state version 10"
        )
        checks.append("future_worker_format_is_rejected_independently")
        worker.unlink()
        worker.write_bytes(b"not a SQLite database")
        rejected(
            lambda: check_state_versions(root, supported), "cannot inspect node worker"
        )
        checks.append("unreadable_database_fails_closed")
        worker.unlink()
        with sqlite3.connect(worker) as connection:
            check_state_versions(root, supported)
            assert connection.execute("PRAGMA user_version").fetchone()[0] == 0
            checks.append("uninitialized_database_is_left_for_the_controller_to_resume")
            connection.execute("PRAGMA user_version=-1")
        connection.close()
        rejected(
            lambda: check_state_versions(root, supported), "worker state version -1"
        )
        checks.append("negative_database_versions_are_rejected")
        worker.unlink()
        worker.symlink_to(root / "missing")
        rejected(lambda: check_state_versions(root, supported), "not a regular file")
        checks.append("database_symlinks_are_rejected_before_open")

        for value in (
            None,
            {},
            {"controller": True, "worker": 9},
            {"controller": 22, "worker": 0},
            {"controller": 22, "worker": 9, "extra": 1},
        ):
            rejected(
                lambda value=value: state_versions(value),
                "invalid release state versions",
            )
        checks.append(
            "manifest_formats_require_bounded_integer_versions_and_exact_components"
        )
    if args.archive:
        packaged, processes, binary = packaged_checks(args.archive.resolve(strict=True))
        checks.extend(packaged)
    report = {
        "result": "pass",
        "checks": checks,
        "driver_sha256": digest(Path(__file__)),
    }
    if args.archive:
        report["archive_sha256"] = digest(args.archive)
        report["cell_sha256"] = binary
        report["observed_processes"] = processes
        report["state_root"] = None
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
