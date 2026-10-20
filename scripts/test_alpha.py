#!/usr/bin/env python3
"""Exercise a real alpha archive, installed user service, and ordinary OCI apps."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_alpha_ssh import exercise as exercise_ssh
from acceptance_http import available, fetch_ready, unused_port
from acceptance_process import identity, process
from node_observer import NodeObserver
from release_bundle import digest, unpack
from test_exec_sessions import Terminal

REPO = Path(__file__).resolve().parent.parent
ALPINE = "docker.io/library/alpine@sha256:5291449c3df73caf6ed85e649dec1b9e818b39a5d8c871e97afc13e9cd5e8fa8"


def wait(probe, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = probe()
        if result:
            return result
        time.sleep(0.1)
    raise TimeoutError("expected alpha state was not observed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--scratch-root", type=Path, default=Path("/var/tmp"))
    parser.add_argument(
        "--defer-persistent-storage",
        action="store_true",
        help="omit persistent named-volume acceptance and report partial qualification",
    )
    args = parser.parse_args()
    archive = args.archive.resolve(strict=True)
    if digest(archive) != args.sha256:
        parser.error("archive SHA-256 differs from the selected identity")
    args.report_dir = args.report_dir.resolve()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="ca-", root=args.scratch_root))
    home, bootstrap = root / "h", root / "b"
    home.mkdir(mode=0o700)
    prefix, state = home / ".local/lib/cell", home / ".cell"
    cell = prefix / "bin/cell"
    unit = "cell-alpha-" + uuid.uuid4().hex[:16] + ".service"
    environment = dict(os.environ, HOME=str(home), CELL_CONFIG_DIR=str(root / "client"))
    for name in ("CELL_GUEST_ASSETS", "CELL_EGRESS", "MKE2FS_CONFIG", "PYTHONPATH"):
        environment.pop(name, None)
    report = {
        "schema_version": 1,
        "result": "failed",
        "archive_sha256": args.sha256,
        "driver_sha256": digest(Path(__file__)),
        "host_kernel": os.uname().release,
        "actual_separate_machine": False,
        "scope": "diagnostic user service on one host",
        "scratch_root": str(root),
        "storage": "caller-selected scratch; no physical durability claim",
        "checks": [],
        "deferred_checks": ["named_volume_persistence"]
        if args.defer_persistent_storage
        else [],
        "commands": [],
    }
    observer = NodeObserver(SimpleNamespace(root=state, daemon=None))
    controllers = []
    clean = False

    def command(argv, *, expected=0, data=None, timeout=480, env=environment):
        started = time.monotonic()
        result = subprocess.run(
            list(map(str, argv)),
            input=data,
            capture_output=True,
            timeout=timeout,
            env=env,
            cwd=home,
        )
        report["commands"].append(
            {
                "argv": list(map(str, argv)),
                "exit": result.returncode,
                "seconds": time.monotonic() - started,
                "stdout": result.stdout.decode(errors="replace")[-131072:],
                "stderr": result.stderr.decode(errors="replace")[-131072:],
            }
        )
        (args.report_dir / "progress.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if expected is not None and result.returncode != expected:
            raise AssertionError(
                f"{argv} exited {result.returncode}:\n{result.stdout.decode(errors='replace')}\n{result.stderr.decode(errors='replace')}"
            )
        return result

    def cli(*argv, **kwargs):
        return command([cell, *argv], **kwargs)

    def value(*argv, **kwargs):
        return json.loads(cli(*argv, **kwargs).stdout)

    def control(*argv, **kwargs):
        return command(["systemctl", "--user", *argv], timeout=30, **kwargs)

    def pid():
        return int(
            control("show", "--property=MainPID", "--value", unit).stdout.strip() or "0"
        )

    def remember_controller():
        record = identity(pid())
        controllers.append(record)
        return record

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def inspect(name):
        return value("inspect", name)

    def remove_instances():
        for instance in value("ps", "--json"):
            if instance["observed"]["kind"] == "removed":
                continue
            if instance["observed"]["kind"] not in ("stopped", "failed"):
                cli("stop", instance["id"])
            cli("rm", instance["id"])

    try:
        manifest = unpack(archive, bootstrap)
        report["release"] = manifest
        report["cell_sha256"] = digest(bootstrap / "bin/cell")
        report["version"] = json.loads(
            command([bootstrap / "bin/cell", "version", "--json"]).stdout
        )
        assert report["version"]["state_versions"] == manifest["state_versions"]
        help_result = command(
            [sys.executable, bootstrap / "libexec/install.py", "--help"]
        )
        assert b"--diagnostic-unjailed" in help_result.stdout
        assert not list(bootstrap.rglob("__pycache__"))
        checked(
            "archive_verified_and_portable_installer_runs_outside_checkout_without_bytecode_writes"
        )

        install = [
            sys.executable,
            bootstrap / "libexec/install.py",
            "--archive",
            archive,
            "--sha256",
            args.sha256,
            "--user",
            "--runtime",
            "--diagnostic-unjailed",
            "--unit",
            unit,
        ]
        preview = command([*install, "--print-unit"]).stdout
        assert (
            os.fsencode(prefix) in preview
            and os.fsencode(state / "api.sock") in preview
        )
        installed = json.loads(command(install).stdout)
        assert installed["config"]["socket"] == str(state / "api.sock")
        first = remember_controller()
        assert value("context", "inspect", "local")["endpoint"]["socket"] == str(
            state / "api.sock"
        )
        cli("up")
        assert remember_controller() == first
        command(install)
        assert remember_controller() == first
        checked(
            "real_installation_uses_user_defaults_and_repeat_install_and_up_preserve_healthy_controller"
        )

        control("stop", unit)
        cli("context", "add", "unreachable", "--endpoint", "ssh://unreachable.invalid")
        cli("context", "use", "unreachable")
        cli("up")
        second = remember_controller()
        assert second != first
        cli("context", "use", "local")
        checked(
            "up_starts_inactive_installed_user_service_with_prerequisites_and_ignores_remote_context"
        )
        decoy_state = root / "decoy"
        decoy_socket = decoy_state / "api.sock"
        with (args.report_dir / "decoy.log").open("wb") as log:
            decoy = subprocess.Popen(
                [
                    str(cell),
                    "--socket",
                    str(decoy_socket),
                    "daemon",
                    "--state-dir",
                    str(decoy_state),
                    "--diagnostic-unjailed",
                ],
                env=environment,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        try:
            wait(lambda: decoy_socket.exists())
            controllers.append(identity(decoy.pid))
            refused = cli("--socket", decoy_socket, "up", expected=1)
            assert b"not selected service process" in refused.stderr
            assert pid() == second["pid"] and decoy.poll() is None
        finally:
            if decoy.poll() is None:
                decoy.terminate()
            decoy.wait(timeout=15)
        checked(
            "up_refuses_another_real_daemons_socket_without_restarting_either_process"
        )

        receipt = prefix / "installation.json"
        saved_receipt = prefix / "installation.saved"
        receipt.rename(saved_receipt)
        try:
            os.mkfifo(receipt, 0o600)
            refused = cli("context", "inspect", "local", expected=1, timeout=3)
            assert b"expected a regular file" in refused.stderr
        finally:
            receipt.unlink(missing_ok=True)
            saved_receipt.rename(receipt)
        assert pid() == second["pid"]
        checked(
            "fifo_installation_receipt_is_rejected_without_blocking_or_disturbing_the_service"
        )

        receipt.rename(saved_receipt)
        try:
            changed = json.loads(saved_receipt.read_bytes())
            changed["config"]["diagnostic_unjailed"] = False
            receipt.write_text(json.dumps(changed))
            receipt.chmod(0o600)
            refused = cli("up", expected=1)
            assert b"execution mode different" in refused.stderr
        finally:
            receipt.unlink(missing_ok=True)
            saved_receipt.rename(receipt)
        assert pid() == second["pid"]
        checked(
            "up_refuses_an_execution_mode_mismatch_and_keeps_the_selected_service_alive"
        )

        started = time.monotonic()
        cold = cli(
            "run",
            "--name",
            "cold",
            "--rm",
            "--egress",
            "none",
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
            ALPINE,
            "--",
            "/bin/echo",
            "alpha-cold",
        )
        report["cold_run_seconds"] = time.monotonic() - started
        assert cold.stdout == b"alpha-cold\n", cold.stdout
        assert b"resolving" in cold.stderr
        started = time.monotonic()
        warm = cli(
            "run",
            "--name",
            "warm",
            "--rm",
            "--pull",
            "never",
            "--egress",
            "none",
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
            ALPINE,
            "--",
            "/bin/echo",
            "alpha-warm",
        )
        report["warm_run_seconds"] = time.monotonic() - started
        assert warm.stdout == b"alpha-warm\n", warm.stdout
        checked(
            "cold_public_oci_acquisition_and_warm_cached_run_keep_progress_separate_from_application_stdout"
        )

        overridden = cli(
            "run",
            "--rm",
            "--pull",
            "never",
            "--egress",
            "none",
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
            "--entrypoint",
            "/bin/sh",
            "--env",
            "ALPHA_LABEL=overridden",
            "--workdir",
            "/tmp",
            "--user",
            "65534:65534",
            ALPINE,
            "--",
            "-c",
            'printf \'%s:%s:%s\\n\' "$ALPHA_LABEL" "$(id -u)" "$PWD"; exit 7',
            expected=7,
        )
        assert overridden.stdout == b"overridden:65534:/tmp\n", overridden.stdout
        checked(
            "entrypoint_command_environment_workdir_and_nonroot_user_overrides_preserve_exit_status"
        )

        cli(
            "run",
            "-d",
            "--name",
            "retained",
            "--egress",
            "none",
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
            ALPINE,
            "--",
            "/bin/sh",
            "-c",
            "echo alpha-start; exec sleep 600",
        )
        before = inspect("retained")
        cli("exec", "retained", "--", "/bin/sh", "-c", "printf retained > /tmp/proof")
        assert b"alpha-start" in cli("logs", "retained").stdout
        assert (
            cli(
                "exec", "-i", "retained", "--", "/bin/cat", data=b"streamed-input\n"
            ).stdout
            == b"streamed-input\n"
        )
        terminal = Terminal(
            SimpleNamespace(
                cell=cell, socket_path=state / "api.sock", environment=environment
            ),
            "retained",
            "--",
            "/bin/sh",
        )
        try:
            terminal.write(b"printf 'alpha-terminal\\n'\n")
            terminal.until(b"alpha-terminal\r\n")
            terminal.write(b"exit 0\n")
            terminal.finish(0)
        finally:
            terminal.close()
        checked(
            "interactive_guest_shell_uses_a_real_pty_and_restores_client_terminal_settings"
        )
        upload = home / "upload"
        upload.write_bytes(b"copied-data\x00\xff")
        cli("cp", upload, "retained:/tmp/upload")
        downloaded = home / "download"
        cli("cp", "retained:/tmp/upload", downloaded)
        assert downloaded.read_bytes() == upload.read_bytes()
        control("restart", unit)
        cli("up")
        remember_controller()
        assert inspect("retained")["attempt"] == before["attempt"]
        assert (
            cli("exec", "retained", "--", "/bin/cat", "/tmp/proof").stdout
            == b"retained"
        )
        cli("stop", "retained")
        cli("start", "retained")
        wait(lambda: inspect("retained")["observed"]["kind"] == "running", timeout=60)
        assert inspect("retained")["attempt"] != before["attempt"]
        assert (
            cli("exec", "retained", "--", "/bin/cat", "/tmp/proof").stdout
            == b"retained"
        )
        cli("stop", "retained")
        cli("rm", "retained")
        checked(
            "real_vm_logs_streamed_exec_binary_copy_and_files_survive_daemon_restart_and_cold_start"
        )

        if args.defer_persistent_storage:
            report["deferred_reason"] = (
                "Persistent storage qualification is deferred; this run uses RAM-backed state."
            )
            print("DEFERRED: persistent named-volume acceptance", flush=True)
        else:
            cli("volume", "create", "data", "--size", "32MiB")
            mount = "volume=data,target=/data,mode=rw"
            base = [
                "run",
                "--rm",
                "--pull",
                "never",
                "--egress",
                "none",
                "--memory-mib",
                "128",
                "--writable-mib",
                "32",
                "--mount",
                mount,
                ALPINE,
                "--",
            ]
            cli(*base, "/bin/sh", "-c", "printf volume-proof > /data/proof; sync")
            assert (
                value("volume", "inspect", "data")["volume"]["state"]["kind"] == "ready"
            )
            assert cli(*base, "/bin/cat", "/data/proof").stdout == b"volume-proof"
            cli("volume", "rm", "data")
            checked("named_volume_survives_auto_removed_writer_and_is_read_by_a_new_vm")

        port = unused_port()
        web = home / "web.toml"
        definition = (
            (REPO / "examples/alpha/web.toml")
            .read_text()
            .replace('"8080:80"', f'"{port}:80"')
        )
        web.write_text(definition)
        cli("deploy", web)
        body = wait(lambda: fetch_ready(port, "/"))
        assert b"nginx" in body.lower()
        cli("scale", "web", "--replicas", "2")
        healthy = value("workload", "inspect", "web")
        serving = [replica["instance"]["id"] for replica in healthy["replicas"]]
        assert len(serving) == 2
        web.write_text(
            definition.replace("replicas = 1", "replicas = 2").replace(
                'path = "/"', 'path = "/alpha-missing"'
            )
            + "\n[update]\nready_timeout_ms = 5000\ndrain_timeout_ms = 0\n"
        )
        failed_update = cli("deploy", web, expected=1)
        assert b"readiness check returned HTTP 404" in failed_update.stderr
        assert fetch_ready(port, "/") == body
        failed = value("workload", "inspect", "web")
        assert [replica["instance"]["id"] for replica in failed["replicas"]] == serving
        cli("workload", "rm", "web")
        available(port)
        checked(
            "pinned_nginx_service_is_ready_scales_and_preserves_healthy_capacity_after_failed_update"
        )

        job = home / "job.toml"
        job.write_text((REPO / "examples/alpha/job.toml").read_text())
        completed = value("deploy", job, "--json")
        again = value("deploy", job, "--json")
        assert again["job_submission"] == completed["job_submission"]
        assert completed["job_submission"]["attempts"] == 1
        cli("workload", "rm", "hello-job")
        checked(
            "pinned_finite_job_finishes_and_equivalent_reapply_does_not_repeat_work"
        )

        exercise_ssh(
            SimpleNamespace(
                root=root,
                cell=cell,
                state=state,
                environment=environment,
                command=command,
                checked=checked,
                control=control,
                unit=unit,
                wait=wait,
                report=report,
                local_ready=lambda: cli("up", expected=None).returncode == 0,
            ),
            (REPO / "examples/alpha/web.toml").read_text(),
            (REPO / "examples/alpha/job.toml").read_text(),
        )
        remember_controller()

        report["cache_usage"] = value("image", "usage", "--json")
        cli("image", "prune", "--all", "--json")
        remove_instances()
        checked(
            "application_and_service_removal_releases_ports_and_cache_pruning_completes"
        )
        report["result"] = (
            "diagnostic_partial" if report["deferred_checks"] else "diagnostic_pass"
        )
    except Exception:  # noqa: BLE001 - preserve failed acceptance and owned state
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr, flush=True)
    finally:
        cleanup_errors = []
        if cell.exists() and (state / "api.sock").exists():
            try:
                cli("context", "use", "local")
                for workload in value("workload", "ls", "--json"):
                    if workload["state"]["kind"] != "removed":
                        cli("workload", "rm", workload["id"])
                remove_instances()
                for volume in value("volume", "ls", "--json"):
                    if volume["state"]["kind"] != "removed":
                        cli("volume", "rm", volume["id"])
            except Exception:
                cleanup_errors.append(traceback.format_exc())
        for arguments in (
            ("stop", unit),
            ("disable", "--runtime", unit),
            ("daemon-reload",),
        ):
            try:
                control(*arguments, expected=None)
            except Exception:
                cleanup_errors.append(traceback.format_exc())
        try:
            observed = observer.stop() + controllers
            report["observed_processes"] = observed
            wait(lambda: not any(process(record) for record in observed), timeout=15)
        except Exception:
            cleanup_errors.append(traceback.format_exc())
        if cleanup_errors:
            report["cleanup_errors"] = cleanup_errors
            report["result"] = "failed"
        else:
            clean = True
            report["cleanup_verified"] = True
        if clean:
            shutil.rmtree(root)
            report["scratch_removed"] = True
        else:
            report["retained_state"] = str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    return 0 if report["result"] in ("diagnostic_pass", "diagnostic_partial") else 1


if __name__ == "__main__":
    raise SystemExit(main())
