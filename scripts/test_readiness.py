#!/usr/bin/env python3
"""Exercise guest readiness, publication gating, management, and controller recovery."""

import argparse
import http.client
import json
import shutil
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
PROGRAM = """mkdir -p /tmp/www/cgi-bin
echo served > /tmp/www/data
printf '#!/bin/sh\nsleep 3\necho Content-Type: text/plain\necho\necho slow\n' > /tmp/www/cgi-bin/slow
printf '#!/bin/sh\necho Content-Type: text/plain\necho\nwhile :; do echo tick; sleep 1; done\n' > /tmp/www/cgi-bin/stream
/bin/busybox chmod +x /tmp/www/cgi-bin/slow /tmp/www/cgi-bin/stream
exec /bin/busybox httpd -f -p 8080 -h /tmp/www
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--older", type=Path)
    parser.add_argument("--legacy-prepared", type=Path)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-health-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    checks, identities, children = [], {}, []
    clean, held = False, None
    report = {
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "prepared": json.loads(args.prepared.read_bytes()),
        "guest_assets": json.loads(args.assets.read_bytes()),
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def api(method, path, body=None, expected=200):
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request(
                method,
                path,
                None if body is None else json.dumps(body),
                {} if body is None else {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            value = json.loads(response.read())
            assert response.status == expected, (response.status, value)
            return value
        finally:
            connection.close()

    def remember():
        for path in (root / "attempts").glob("*/status.json"):
            try:
                snapshot = json.loads(path.read_bytes())
            except FileNotFoundError:
                continue
            records = [snapshot["supervisor"]]
            if snapshot["vmm"]["kind"] == "running":
                records.append(snapshot["vmm"]["process"])
            for record in records:
                identities[(record["pid"], record["start_ticks"])] = record

    def state(name):
        remember()
        return session.inspect(name)

    def ready(name, expected):
        value = state(name)
        return (
            value
            if value["observed"]["kind"] == "running"
            and value["observed"]["application_ready"] == expected
            else None
        )

    def run(name, port, *, probe="8080:/health", source=None, options=()):
        return session.command(
            "run",
            "-d",
            "--name",
            name,
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--readiness-http",
            probe,
            "-p",
            f"{port}:8080",
            *options,
            "--prepared",
            args.prepared if source is None else source,
            "--",
            "/bin/sh",
            "-c",
            PROGRAM,
        )

    def shell(name, command):
        return session.command("exec", name, "--", "/bin/sh", "-c", command)

    def remove(name):
        session.command("stop", name)
        session.command("rm", name)

    try:
        session.start()
        for value in ("0:/health", "8080:http://other/", "8080:/a\r\nX: value"):
            failed = session.execute(
                "run",
                "--readiness-http",
                value,
                "--prepared",
                args.prepared,
                expected=1,
            )
            assert "readiness" in failed.stderr, failed.stderr
        assert json.loads(session.command("ps", "--json")) == []
        assert not list((root / "images").iterdir())
        checked(
            "invalid_probe_input_fails_before_artifact_transfer_or_instance_creation"
        )

        port = unused_port()
        run("web", port, options=("--restart", "on-failure"))
        initial = session.wait(lambda: ready("web", False))
        assert (
            shell("web", "/bin/busybox wget -qO- http://127.0.0.1:8080/data")
            == "served\n"
        )
        assert fetch(port) is None
        marker = root / "marker"
        marker.write_text("debugging while unready\n")
        session.command("cp", marker, "web:/tmp/marker")
        assert shell("web", "cat /tmp/marker") == marker.read_text()
        assert session.command("logs", "web") == ""
        checked(
            "listening_application_stays_unpublished_until_probe_success_while_exec_copy_and_logs_work"
        )
        shell("web", "echo ok > /tmp/www/health")
        good = session.wait(lambda: ready("web", True))
        assert good["observed"]["readiness"]["last_result"] == {"kind": "success"}
        session.wait(lambda: fetch(port) == b"served\n")
        checked(
            "successful_http_check_opens_publication_and_reports_ready_separately_from_running"
        )

        held = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        held.request("GET", "/cgi-bin/stream")
        stream = held.getresponse()
        assert stream.status == 200 and stream.read(5) == b"tick\n"
        shell("web", "/bin/busybox rm /tmp/www/health")
        bad = session.wait(lambda: ready("web", False), timeout=10)
        assert bad["observed"]["readiness"]["failures"] == 3
        assert bad["observed"]["readiness"]["last_result"] == {
            "kind": "http_status",
            "code": 404,
        }
        assert fetch(port) is None
        assert (
            shell("web", "/bin/busybox wget -qO- http://127.0.0.1:8080/data")
            == "served\n"
        )
        # Read beyond the ticks that could have buffered before withdrawal.
        for _ in range(5):
            assert stream.read(5) == b"tick\n"
        held.close()
        held = None
        assert state("web")["attempt"] == initial["attempt"]
        shell("web", "echo recovered > /tmp/www/health")
        session.wait(lambda: ready("web", True))
        session.wait(lambda: fetch(port) == b"served\n")
        checked(
            "readiness_loss_withdraws_new_connections_preserves_existing_streams_and_recovers_in_the_same_vm"
        )

        response = api(
            "POST",
            f"/v1/instances/{initial['id']}/exec",
            {
                "request_id": str(uuid.uuid4()),
                "argv": [
                    "/bin/sh",
                    "-c",
                    "sleep 1; /bin/busybox rm /tmp/www/health; sleep 5; echo restored > /tmp/www/health",
                ],
            },
        )
        assert response["kind"] == "exec"
        session.crash_daemon()
        deadline = time.monotonic() + 10
        while fetch(port) is not None:
            assert time.monotonic() < deadline, (
                "publication did not withdraw during controller outage"
            )
            time.sleep(0.05)
        while fetch(port) != b"served\n":
            assert time.monotonic() < deadline, (
                "publication did not recover during controller outage"
            )
            time.sleep(0.05)
        session.start()
        assert state("web")["attempt"] == initial["attempt"]
        session.wait(lambda: ready("web", True))
        checked(
            "readiness_and_publication_continue_during_controller_loss_without_restarting_the_vm"
        )
        session.command("stop", "web")
        session.command("start", "web")
        restarted = session.wait(lambda: ready("web", True))
        assert restarted["attempt"] != initial["attempt"]
        assert (
            restarted["spec"]["process"]["readiness"]
            == initial["spec"]["process"]["readiness"]
        )
        remove("web")
        checked(
            "retained_start_preserves_the_probe_and_private_data_and_resets_monitor_state"
        )
        port = unused_port()
        session.command(
            "run",
            "-d",
            "--name",
            "file",
            "--readiness-file",
            "/tmp/ready",
            "-p",
            f"{port}:8080",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--prepared",
            args.prepared,
            "--",
            "/bin/sh",
            "-c",
            PROGRAM,
        )
        session.wait(lambda: ready("file", False))
        assert (
            shell("file", "/bin/busybox wget -qO- http://127.0.0.1:8080/data")
            == "served\n"
        )
        assert fetch(port) is None
        session.command("cp", marker, "file:/tmp/ready")
        session.wait(lambda: ready("file", True))
        session.wait(lambda: fetch(port) == b"served\n")
        shell("file", "/bin/busybox rm /tmp/ready; mkdir /tmp/ready")
        session.wait(lambda: ready("file", False))
        assert fetch(port) is None
        remove("file")
        checked(
            "file_readiness_requires_a_regular_guest_file_and_controls_publication_without_blocking_copy"
        )

        # Convert ordinary OCI input using the new runtime and exercise TOML
        # configuration plus a default deploy client waiting for actual readiness.
        session.command(
            "image", "import", REPO / "fixtures/oci/hello.oci.tar", "--name", "app"
        )
        port = unused_port()
        definition = root / "slow.toml"
        definition.write_text(
            f'name="slow"\nkind="service"\nimage="app"\nentrypoint="/bin/sh"\ncommand=["-c",{json.dumps(PROGRAM)}]\npublish=["{port}:8080"]\negress="none"\n[resources]\ncpu=1\nmemory="128MiB"\nwritable="32MiB"\n[readiness]\nkind="http"\nport=8080\npath="/cgi-bin/slow"\ninterval_ms=200\ntimeout_ms=100\nsuccess_threshold=2\nfailure_threshold=2\n'
        )
        child = subprocess.Popen(
            [
                str(session.cell),
                "--socket",
                str(session.socket_path),
                "deploy",
                str(definition),
                "--json",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=session.environment,
        )
        children.append(child)

        def bound():
            if not any(
                value["name"] == "slow"
                for value in json.loads(session.command("workload", "ls", "--json"))
            ):
                return None
            value = json.loads(session.command("workload", "inspect", "slow"))
            instance = value.get("instance")
            return (
                instance
                if instance and instance["observed"]["kind"] == "running"
                else None
            )

        instance = session.wait(bound, timeout=30)
        name = instance["id"]
        session.wait(
            lambda: (
                state(name)["observed"].get("readiness", {}).get("last_result")
                == {"kind": "timeout"}
            )
        )
        assert child.poll() is None and fetch(port) is None
        start = time.monotonic()
        assert shell(name, "echo responsive") == "responsive\n"
        assert time.monotonic() - start < 2
        assert (
            shell(name, "/bin/busybox wget -qO- http://127.0.0.1:8080/data")
            == "served\n"
        )
        checked(
            "slow_http_checks_time_out_without_blocking_management_or_completing_synchronous_deploy"
        )
        shell(
            name,
            "printf '#!/bin/sh\\necho Content-Type: text/plain\\necho\\necho recovered\\n' > /tmp/www/cgi-bin/slow",
        )
        output, error = child.communicate(timeout=15)
        assert child.returncode == 0, (output, error)
        deployed = json.loads(output)
        assert deployed["instance"]["observed"]["application_ready"]
        equivalent = json.loads(session.command("deploy", definition, "--json"))
        assert equivalent["workload"]["revision"] == deployed["workload"]["revision"]
        assert equivalent["instance"]["attempt"] == deployed["instance"]["attempt"]
        shell(
            name,
            "printf '#!/bin/sh\\nsleep 3\\necho Content-Type: text/plain\\necho\\necho slow\\n' > /tmp/www/cgi-bin/slow",
        )
        session.wait(lambda: ready(name, False))
        start = time.monotonic()
        session.command("workload", "rm", "slow")
        assert time.monotonic() - start < 8
        checked(
            "declarative_readiness_thresholds_reapply_and_stop_work_without_health_driven_restarts"
        )

        if args.legacy_prepared is not None:
            count = len(list((root / "attempts").iterdir()))
            failed = session.execute(
                "run",
                "-d",
                "--readiness-http",
                "8080:/health",
                "--prepared",
                args.legacy_prepared,
                expected=1,
            )
            assert "runtime does not support" in failed.stderr
            assert len(list((root / "attempts").iterdir())) == count
            checked(
                "legacy_guest_artifacts_cannot_accept_a_monitored_probe_or_start_a_vm"
            )
            legacy = json.loads(args.legacy_prepared.read_bytes())
            forged_dir = root / "forged-artifacts"
            forged_dir.mkdir(mode=0o700)
            for key in ("kernel", "runtime", "application"):
                source = (args.legacy_prepared.parent / legacy[key]["path"]).resolve()
                target = forged_dir / source.name
                shutil.copyfile(source, target)
                legacy[key]["path"] = target.name
            legacy["readiness_version"] = 1
            forged = forged_dir / "prepared.json"
            forged.write_text(json.dumps(legacy))
            failed = session.execute(
                "run",
                "--name",
                "forged",
                "--readiness-http",
                "8080:/health",
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                "--prepared",
                forged,
                expected=1,
            )
            assert "guest does not support monitored readiness" in failed.stderr
            assert state("forged")["observed"]["stage"] == "application"
            remove("forged")
            checked(
                "actual_guest_capability_negotiation_rejects_a_forged_manifest_before_application_launch"
            )
        if args.older is not None:
            session.stop_daemon()
            latest = session.cell
            session.cell = args.older.resolve()
            rejected = subprocess.run(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "daemon",
                    "--state-dir",
                    str(root),
                    "--diagnostic-unjailed",
                ],
                capture_output=True,
                check=False,
                text=True,
                timeout=15,
                env=session.environment,
            )
            assert (
                rejected.returncode == 1
                and "unsupported database schema 13" in rejected.stderr
            )
            session.cell = latest
            session.start()
            report["older_cell_sha256"] = digest(args.older)
            checked(
                "actual_previous_controller_refuses_state_containing_readiness_intent"
            )
            legacy_root = Path(
                scratch.mkdtemp(prefix="cell-health-legacy-", default_dir="/var/tmp")
            )
            legacy_report = args.report_dir / "legacy"
            legacy_report.mkdir(mode=0o700)
            legacy = CliSession(
                args.older, legacy_root, legacy_report, args.diagnostic_unjailed
            )
            try:
                legacy.start()
                rejected = subprocess.run(
                    [
                        str(latest),
                        "--socket",
                        str(legacy.socket_path),
                        "run",
                        "--readiness-http",
                        "8080:/health",
                        "--prepared",
                        "/cell-no-such-input",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=15,
                    check=False,
                )
                assert (
                    rejected.returncode == 1
                    and "daemon does not support readiness" in rejected.stderr
                ), rejected.stderr
                assert json.loads(legacy.command("ps", "--json")) == []
                assert not list((legacy_root / "images").iterdir())
            finally:
                legacy.stop_daemon()
            assert not list((legacy_root / "attempts").iterdir())
            shutil.rmtree(legacy_root)
            checked(
                "actual_older_daemon_is_rejected_before_reading_or_transferring_input"
            )
        assert json.loads(session.command("ps", "--json")) == []
        clean = True
    except Exception:  # noqa: BLE001 - retain failed runtime evidence.
        report["error"] = traceback.format_exc()
        traceback.print_exc()
    finally:
        if held is not None:
            held.close()
        for child in children:
            if child.poll() is None:
                child.terminate()
            child.communicate(timeout=10)
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                remember()
                for workload in json.loads(session.command("workload", "ls", "--json")):
                    session.command("workload", "rm", workload["id"])
                for instance in json.loads(session.command("ps", "--json")):
                    remove(instance["id"])
        except Exception:  # noqa: BLE001 - preserve state when cleanup is unproven.
            clean = False
            traceback.print_exc()
        finally:
            session.stop_daemon()
        if any(process(record) for record in identities.values()):
            clean = False
        report["processes"] = list(identities.values())
        report["state_root"] = None if clean else str(root)
        report["result"] = (
            ("diagnostic_pass" if args.diagnostic_unjailed else "pass")
            if clean
            else "failed"
        )
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(f"State retained at {root}", file=sys.stderr)
    print(
        f"{'PASS' if clean else 'FAIL'}: {len(checks)} readiness checks through real CLI and KVM"
    )
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
