#!/usr/bin/env python3
"""Exercise guest readiness, publication gating, management, and controller recovery."""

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
from acceptance_arguments import HELLO, suite_parser
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process, remember, wait_until
from acceptance_report import Report
from cli_session import CliSession
from host_prerequisites import block, prerequisites
from service_programs import PROGRAM

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "diagnostic-unjailed", prepared=HELLO
    )
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="capsid-health-", default_dir="/var/tmp"))
    session = CliSession(
        args.capsid, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    identities, children = {}, []
    clean, held = False, None
    report = Report(
        args.report_dir,
        capsid=session.capsid,
        prepared=json.loads(args.prepared.read_bytes()),
        guest_assets=json.loads(args.assets.read_bytes()),
    )
    checks = report.checks

    def state(name):
        remember(root, identities, ("attempts",))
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
        assert session.json("ps") == []
        assert not list((root / "images").iterdir())
        report.check(
            "invalid_probe_input_fails_before_artifact_transfer_or_instance_creation"
        )

        port = unused_port()
        run("web", port, options=("--restart", "on_failure"))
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
        report.check(
            "listening_application_stays_unpublished_until_probe_success_while_exec_copy_and_logs_work"
        )
        shell("web", "echo ok > /tmp/www/health")
        good = session.wait(lambda: ready("web", True))
        assert good["observed"]["readiness"]["last_result"] == {"kind": "success"}
        session.wait(lambda: fetch(port) == b"served\n")
        report.check(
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
        report.check(
            "readiness_loss_withdraws_new_connections_preserves_existing_streams_and_recovers_in_the_same_vm"
        )

        response = session.request(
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
        # Both phases share one bound: the daemon is down, so session.wait cannot run.
        deadline = time.monotonic() + 10
        wait_until(
            lambda: fetch(port) is None,
            deadline - time.monotonic(),
            description="publication withdrawal during controller outage",
        )
        wait_until(
            lambda: fetch(port) == b"served\n",
            deadline - time.monotonic(),
            description="publication recovery during controller outage",
        )
        session.start()
        assert state("web")["attempt"] == initial["attempt"]
        session.wait(lambda: ready("web", True))
        report.check(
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
        report.check(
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
        report.check(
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
            f'name="slow"\nkind="service"\nimage="app"\nentrypoint="/bin/sh"\nargv=["-c",{json.dumps(PROGRAM)}]\npublished_ports=["{port}:8080"]\negress="none"\n[resources]\nvcpus=1\nmemory_mib=128\nwritable_mib=32\n[readiness]\nkind="http"\nport=8080\npath="/cgi-bin/slow"\ninterval_ms=200\ntimeout_ms=100\nsuccess_threshold=2\nfailure_threshold=2\n'
        )
        child = subprocess.Popen(
            [
                str(session.capsid),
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
                value["name"] == "slow" for value in session.json("workload", "ls")
            ):
                return None
            value = session.json("workload", "inspect", "slow")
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
        report.check(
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
        equivalent = session.json("deploy", definition)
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
        report.check(
            "declarative_readiness_thresholds_reapply_and_stop_work_without_health_driven_restarts"
        )

        assert session.json("ps") == []
        clean = True
    except Exception:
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
                remember(root, identities, ("attempts",))
                for workload in session.json("workload", "ls"):
                    session.command("workload", "rm", workload["id"])
                for instance in session.json("ps"):
                    remove(instance["id"])
        except Exception:
            clean = False
            traceback.print_exc()
        finally:
            session.stop_daemon()
        if any(process(record) for record in identities.values()):
            clean = False
        report["processes"] = list(identities.values())
        report["state_root"] = None if clean else str(root)
        if clean:
            report.succeed(diagnostic=args.diagnostic_unjailed)
        report.save()
        if clean:
            shutil.rmtree(root)
        else:
            print(f"State retained at {root}", file=sys.stderr)
    print(
        f"{'PASS' if clean else 'FAIL'}: {len(checks)} readiness checks through real CLI and KVM"
    )
    return 0 if clean else 1


if __name__ == "__main__":
    raise SystemExit(main())
