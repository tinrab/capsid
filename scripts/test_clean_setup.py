#!/usr/bin/env python3
"""Build a fresh source snapshot and run an existing OCI image without local VM fixtures."""

import argparse
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import traceback
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from test_exec_sessions import Terminal
from test_volume_database import PYTHON

REPO = Path(__file__).resolve().parent.parent


def source_snapshot(destination):
    listed = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
        cwd=REPO,
        check=True,
        capture_output=True,
    ).stdout.split(b"\0")
    include = {
        "cell",
        "cell-agent",
        "cell-builder",
        "cell-cli",
        "cell-files",
        "cell-image",
        "cell-protocol",
        "cell-registry",
        "guest",
        "network",
        "scripts",
        "docs",
        ".cargo",
    }
    inventory = {}
    for value in listed:
        if not value:
            continue
        relative = Path(os.fsdecode(value))
        if len(relative.parts) > 1 and relative.parts[0] not in include:
            continue
        source, target = REPO / relative, destination / relative
        if not source.is_file():
            continue
        target.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
        shutil.copy2(source, target)
        assert digest(source) == digest(target)
        inventory[str(relative)] = {
            "sha256": digest(target),
            "size": target.stat().st_size,
        }
    assert not (destination / "target").exists()
    assert not (destination / "fixtures").exists()
    return inventory


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--reference", default=PYTHON)
    args = parser.parse_args()
    if "@sha256:" not in args.reference:
        parser.error("select the existing Python image by immutable SHA-256 digest")
    args.report_dir = args.report_dir.resolve()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    work = Path(scratch.mkdtemp(prefix="cell-clean-", default_dir="/var/tmp"))
    source = work / "source"
    source.mkdir(mode=0o700)
    state = Path(scratch.mkdtemp(prefix="cell-cs-", default_dir="/var/tmp"))
    checks, timings, identities = [], {}, []
    session, terminal, clean = None, None, False
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "timings_seconds": timings,
        "reference": args.reference,
        "driver_sha256": digest(Path(__file__)),
        "host_kernel": os.uname().release,
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    try:
        inventory = source_snapshot(source)
        (args.report_dir / "source-manifest.json").write_text(
            json.dumps(inventory, indent=2) + "\n"
        )
        report["source_manifest_sha256"] = digest(
            args.report_dir / "source-manifest.json"
        )
        report["flake_lock_sha256"] = digest(source / "flake.lock")
        checked(
            "fresh_source_snapshot_contains_no_target_outputs_or_prepared_guest_or_oci_fixtures"
        )

        cargo_home = work / "cargo-home"
        cargo_home.mkdir(mode=0o700)
        original_cargo = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo"))
        # Reuse only verified public crate downloads and their index. Never copy
        # compiled outputs, Cargo configuration, or registry credentials.
        for category in ("cache", "index"):
            for cached in (original_cargo / "registry" / category).glob(
                "index.crates.io-*"
            ):
                shutil.copytree(
                    cached, cargo_home / "registry" / category / cached.name
                )
        keys = {
            "PATH",
            "HOME",
            "RUSTUP_HOME",
            "RUSTUP_TOOLCHAIN",
            "CC",
            "CXX",
            "AR",
            "NIX_CC",
            "NIX_CFLAGS_COMPILE",
            "NIX_LDFLAGS",
            "LIBRARY_PATH",
            "LD_LIBRARY_PATH",
            "PKG_CONFIG_PATH",
            "SSL_CERT_FILE",
            "NIX_SSL_CERT_FILE",
            "LIBCLANG_PATH",
            "TMPDIR",
            "RUSTFLAGS",
            "CARGO_ENCODED_RUSTFLAGS",
        }
        environment = {
            key: value
            for key, value in os.environ.items()
            if key in keys
            or key.startswith("CELL_GUEST_")
            or (key.startswith("CARGO_TARGET_") and key.endswith("_LINKER"))
        }
        environment.update(
            CARGO_HOME=str(cargo_home),
            CARGO_TARGET_DIR=str(source / "target"),
            CARGO_INCREMENTAL="0",
            CARGO_BUILD_JOBS="2",
        )
        report["rustc"] = subprocess.run(
            ["rustc", "--version"], check=True, capture_output=True, text=True
        ).stdout.strip()
        report["formatter_sha256"] = digest(Path(shutil.which("mkfs.ext4")).resolve())
        report["firecracker_sha256"] = digest(
            Path(shutil.which("firecracker")).resolve()
        )

        def build(label, arguments):
            started = time.monotonic()
            with (args.report_dir / f"{label}.log").open("wb") as log:
                subprocess.run(
                    arguments,
                    cwd=source,
                    env=environment,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    check=True,
                    timeout=900,
                )
            timings[label] = time.monotonic() - started

        build(
            "host-build",
            ["cargo", "build", "--locked", "-p", "cell-cli", "--jobs", "2"],
        )
        build(
            "guest-build",
            [
                sys.executable,
                str(source / "scripts/build_builder.py"),
                "--output",
                str(work / "assets"),
            ],
        )
        assets = work / "assets/builder.json"
        report["guest_assets"] = json.loads(assets.read_bytes())
        checked(
            "host_rust_toolchain_builds_cli_and_trusted_bundle_in_fresh_targets_and_cargo_home"
        )
        assert list(state.iterdir()) == []
        session = CliSession(
            source / "target/debug/cell", state, args.report_dir, True, assets
        )
        session.start()
        assert json.loads(session.command("image", "ls", "--json")) == []
        report["cell_sha256"] = digest(session.cell)

        def execute(*arguments, timeout=300, expected=0):
            result = subprocess.run(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    *map(str, arguments),
                ],
                check=False,
                capture_output=True,
                text=True,
                timeout=timeout,
                env=session.environment,
            )
            assert result.returncode == expected, (
                result.returncode,
                result.stdout,
                result.stderr,
            )
            return result.stdout

        def batch(name, *options):
            return [
                "run",
                "--rm",
                "--name",
                name,
                "--memory-mib",
                "256",
                "--writable-mib",
                "64",
                "--egress",
                "none",
                "--entrypoint",
                "python3",
                *options,
                args.reference,
                "--",
                "-c",
                "print(6 * 7)",
            ]

        started = time.monotonic()
        assert execute(*batch("cold")) == "42\n"
        timings["cold_run"] = time.monotonic() - started
        image = json.loads(session.command("image", "inspect", args.reference))
        prepared = image["preparation"]["state"]["image"]
        report["prepared_image"] = prepared
        checked(
            "one_normal_cli_run_acquires_prepares_and_executes_existing_image_without_prepared_input"
        )
        for index in range(3):
            started = time.monotonic()
            assert execute(*batch(f"warm-{index}", "--pull", "never")) == "42\n"
            timings[f"warm_run_{index}"] = time.monotonic() - started
        checked(
            "three_warm_runs_reuse_the_prepared_image_with_registry_acquisition_disabled"
        )

        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        execute(
            "run",
            "-d",
            "--name",
            "web",
            "--memory-mib",
            256,
            "--writable-mib",
            64,
            "--egress",
            "none",
            "--pull",
            "never",
            "-p",
            f"{port}:8080",
            "--entrypoint",
            "python3",
            args.reference,
            "--",
            "-u",
            "-m",
            "http.server",
            "8080",
            "--bind",
            "127.0.0.1",
            "--directory",
            "/tmp",
        )

        def remember():
            instance = session.inspect("web")
            snapshot = json.loads(
                (state / "attempts" / instance["attempt"] / "status.json").read_bytes()
            )
            identities.extend([snapshot["supervisor"], snapshot["vmm"]["process"]])
            return instance

        first = remember()
        payload = args.report_dir / "payload"
        payload.write_bytes(b"clean-setup-persistent-file\n")
        session.command("cp", payload, "web:/tmp/proof")

        def fetch():
            client = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            try:
                client.request("GET", "/proof")
                response = client.getresponse()
                return (
                    response.status == 200 and response.read() == payload.read_bytes()
                )
            finally:
                client.close()

        session.wait(fetch)
        assert (
            execute("exec", "web", "--", "python3", "-c", "print('guest-exec')")
            == "guest-exec\n"
        )
        downloaded = args.report_dir / "downloaded"
        session.command("cp", "web:/tmp/proof", downloaded)
        assert downloaded.read_bytes() == payload.read_bytes()
        assert "GET /proof" in session.command("logs", "web")
        checked(
            "existing_image_serves_http_and_supports_logs_exec_and_bidirectional_copy"
        )

        terminal = Terminal(session, "web", "--", "/bin/sh")
        terminal.write(b"printf '%s%s\\n' clean- terminal\n")
        terminal.until(b"clean-terminal\r\n")
        terminal.write(b"exit 23\n")
        terminal.finish(23)
        terminal.close()
        terminal = None
        checked(
            "interactive_guest_shell_uses_a_real_pty_and_returns_its_actual_exit_status"
        )

        session.command("stop", "web")
        session.command("start", "web")
        restarted = remember()
        assert (
            restarted["id"] == first["id"] and restarted["attempt"] != first["attempt"]
        )
        session.wait(fetch)
        session.crash_daemon()
        session.start()
        assert session.inspect("web")["attempt"] == restarted["attempt"]
        session.wait(fetch)
        session.command("stop", "web")
        session.command("rm", "web")
        checked(
            "private_files_and_http_survive_stop_start_and_controller_loss_before_owned_cleanup"
        )

        session.command("volume", "create", "database", "--size", "64MiB")
        for name, program, mode in [
            (
                "write-db",
                "import sqlite3; db=sqlite3.connect('/data/db'); db.execute('CREATE TABLE records(value TEXT)'); db.execute(\"INSERT INTO records VALUES ('retained')\"); db.commit(); print('committed')",
                "rw",
            ),
            (
                "read-db",
                "import sqlite3; db=sqlite3.connect('file:/data/db?mode=ro',uri=True); print(db.execute('SELECT value FROM records').fetchone()[0])",
                "ro",
            ),
        ]:
            result = execute(
                "run",
                "--rm",
                "--name",
                name,
                "--memory-mib",
                256,
                "--writable-mib",
                64,
                "--egress",
                "none",
                "--pull",
                "never",
                "--mount",
                f"volume=database,target=/data,mode={mode}",
                "--entrypoint",
                "python3",
                args.reference,
                "--",
                "-c",
                program,
            )
            assert result == ("committed\n" if mode == "rw" else "retained\n")
        session.command("volume", "rm", "database")
        checked(
            "database_commits_survive_instance_removal_and_are_read_by_another_instance"
        )
        declaration = work / "service.toml"
        declaration.write_text(
            'name = "declared"\nkind = "service"\n'
            f"image = {json.dumps(args.reference)}\n"
            'pull = "never"\negress = "none"\nentrypoint = "python3"\n'
            'command = ["-c", "print(42)"]\n'
            '[resources]\nmemory = "256MiB"\nwritable = "64MiB"\n'
        )
        deployed = json.loads(execute("deploy", declaration, "--json"))
        declared_instance = deployed["instance"]["id"]
        session.wait(lambda: session.command("logs", declared_instance) == "42\n")
        repeated = json.loads(execute("deploy", declaration, "--json"))
        assert repeated["instance"]["id"] == declared_instance
        assert repeated["revision"] == deployed["revision"]
        session.command("workload", "rm", deployed["workload"]["id"])
        checked(
            "fresh_build_deploys_a_declarative_service_idempotently_and_removes_its_owned_instance"
        )
        session.command("image", "prune", "--all", "--json")
        usage = json.loads(session.command("image", "usage", "--json"))
        assert usage["used_bytes"] == 0
        assert json.loads(session.command("ps", "--json")) == []
        assert all(not process(identity) for identity in identities)
        report["cache_usage_after_prune"] = usage
        checked(
            "all_owned_instances_volumes_and_unreferenced_image_cache_are_collected"
        )
        clean = True
    finally:
        if terminal is not None:
            terminal.close()
        if session is not None:
            try:
                if session.daemon is not None and session.daemon.poll() is None:
                    for workload in json.loads(
                        session.command("workload", "ls", "--json")
                    ):
                        session.command("workload", "rm", workload["id"])
                    for instance in json.loads(session.command("ps", "--json")):
                        session.command("stop", instance["id"])
                        if instance["spec"].get("auto_remove", False):
                            session.wait(
                                lambda instance_id=instance["id"]: (
                                    session.inspect(instance_id)["observed"]["kind"]
                                    == "removed"
                                )
                            )
                        else:
                            session.command("rm", instance["id"])
            except Exception:  # noqa: BLE001 - preserve state after any cleanup failure.
                clean = False
                traceback.print_exc()
            finally:
                session.stop_daemon()
        if any(process(identity) for identity in identities):
            clean = False
        report["result"] = "diagnostic_pass" if clean else "failed"
        report["work_directory"] = str(work)
        report["state_directory"] = None if clean else str(state)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(state)
        else:
            print(
                f"State retained at {state}; build snapshot retained at {work}",
                file=sys.stderr,
            )
    print(f"PASS: {len(checks)} clean setup checks through fresh builds and real KVM")
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
