#!/usr/bin/env python3
"""Verify OCI user, directory, environment, exec, and stop semantics in real VMs."""

import argparse
import json
import os
import shutil
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from cli_session import CliSession
from guest_images import PROTOCOL_VERSION, digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument(
        "--identity", type=Path, default=REPO / "fixtures/oci/identity.oci.tar"
    )
    parser.add_argument(
        "--nonroot", type=Path, default=REPO / "fixtures/oci/nonroot.oci.tar"
    )
    parser.add_argument(
        "--shellless", type=Path, default=REPO / "fixtures/oci/shellless.oci.tar"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-process-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    checks, evidence = [], []
    clean = False
    os.environ["CELL_MUST_NOT_LEAK"] = "host-only-value"

    def run(name, image, *options, expected=0):
        return session.execute(
            "run",
            "--name",
            name,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            *options,
            image,
            expected=expected,
        )

    def failed_launch(name, *options):
        result = run(name, "identity", *options, expected=1)
        instance = session.inspect(name)
        assert instance["observed"]["kind"] == "failed", (result.stderr, instance)
        assert instance["observed"]["stage"] == "application", instance
        assert session.command("logs", name) == ""
        evidence.append(instance)
        session.command("rm", name)
        return instance["observed"]["reason"]

    try:
        session.start()
        session.command("image", "import", args.nonroot, "--name", "nonroot")
        session.command("image", "import", args.identity, "--name", "identity")
        assert run("numeric", "nonroot").stdout == "1001\n1002\n/workspace\n"
        template = session.inspect("numeric")["spec"]
        assert (
            template["process"]["user"] == "1001:1002"
            and template["process"]["stop_signal"] == 10
        )
        session.command("rm", "numeric")
        checks.append("numeric_nonroot_user_workdir_and_writable_files")

        run(
            "named",
            "identity",
            "-d",
            "--env",
            "VALUE=cli",
            "--env",
            "EMPTY=",
            "--env",
            "DUPLICATE=override",
            "--env",
            "DUPLICATE=final",
        )
        session.wait(lambda: "IDENTITY_STARTED" in session.command("logs", "named"))
        named = session.inspect("named")
        assert named["observed"] == {"kind": "running", "application_ready": False}
        assert (
            session.command("exec", "named", "--", "cat", "/ready")
            == "image-owned-readiness-file\n"
        )
        result = session.command(
            "exec",
            "named",
            "--",
            "/bin/sh",
            "-c",
            'id -u; id -g; id -G; pwd; echo "$VALUE|$EMPTY|$DUPLICATE|${CELL_MUST_NOT_LEAK-unset}"',
        ).splitlines()
        assert result[:2] == ["1001", "1002"] and set(map(int, result[2].split())) == {
            1002,
            1003,
        }, result
        assert result[3:] == ["/workspace", "cli||final|unset"], result
        assert (
            session.command("exec", "named", "--", "cat", "/extra-only")
            == "supplementary-access\n"
        )
        checks += [
            "named_user_absolute_passwd_symlink_and_supplementary_groups",
            "exec_inherits_identity_environment_and_workdir",
            "image_environment_merge_empty_values_duplicates_and_no_host_inheritance",
            "ordinary_image_keeps_ready_file_without_claiming_readiness",
        ]

        result = session.command(
            "exec",
            "named",
            "--user",
            "alice:app",
            "--workdir",
            "/",
            "--env",
            "VALUE=exec",
            "--",
            "/bin/sh",
            "-c",
            'id -G; pwd; echo "$VALUE"',
        ).splitlines()
        assert set(map(int, result[0].split())) == {1002} and result[1:] == [
            "/",
            "exec",
        ], result
        denied = session.execute(
            "exec",
            "named",
            "--user",
            "alice:app",
            "--",
            "cat",
            "/extra-only",
            expected=1,
        )
        assert "Permission denied" in denied.stderr, denied
        assert (
            session.command("exec", "named", "--", "/bin/sh", "-c", 'echo "$VALUE"')
            == "cli\n"
        )
        checks.append("exec_overrides_are_explicit_and_do_not_change_instance_defaults")
        request = str(uuid.uuid4())
        command = ["/bin/sh", "-c", "echo once >> events; id -u"]
        for _ in range(2):
            assert (
                session.command(
                    "exec", "named", "--request-id", request, "--", *command
                )
                == "1001\n"
            )
        changed = session.execute(
            "exec",
            "named",
            "--request-id",
            request,
            "--user",
            "0:0",
            "--",
            *command,
            expected=1,
        )
        assert "different arguments or process overrides" in changed.stderr, changed
        assert session.command("exec", "named", "--", "cat", "events") == "once\n"
        checks.append("exec_idempotency_includes_process_overrides")

        # An inherited exec uses the original resolution even if the app's account database changes.
        session.command(
            "exec",
            "named",
            "--user",
            "0:0",
            "--",
            "/bin/sh",
            "-c",
            "echo 'alice:x:2001:2002::/workspace:/bin/sh' > /accounts",
        )
        assert session.command("exec", "named", "--", "id", "-u") == "1001\n"
        assert (
            session.command("exec", "named", "--user", "alice", "--", "id", "-u")
            == "2001\n"
        )
        session.command(
            "exec",
            "named",
            "--user",
            "0:0",
            "--",
            "/bin/sh",
            "-c",
            "echo 'alice:x:1001:1002::/workspace:/bin/sh' > /accounts",
        )
        session.stop_daemon()
        session.start()
        assert session.inspect("named")["attempt"] == named["attempt"]
        assert session.command("exec", "named", "--", "id", "-u") == "1001\n"
        checks.append(
            "resolved_exec_identity_survives_account_changes_and_daemon_restart"
        )
        started = time.monotonic()
        session.command("stop", "named")
        stopped = session.inspect("named")
        assert stopped["observed"]["outcome"] == {"kind": "code", "value": 23}, stopped
        assert "CUSTOM_STOP" in session.command("logs", "named")
        evidence.append(
            {"stop_seconds": time.monotonic() - started, "instance": stopped}
        )
        session.command("rm", "named")
        checks.append("custom_image_stop_signal_is_delivered_to_application")

        assert "image user was not found" in failed_launch(
            "missing-user", "--user", "missing"
        )
        assert "image group was not found" in failed_launch(
            "missing-group", "--user", "alice:missing"
        )
        assert "No such file or directory" in failed_launch(
            "missing-dir", "--workdir", "/missing"
        )
        assert "Permission denied" in failed_launch(
            "private-dir", "--workdir", "/private-root"
        )
        assert "No such file or directory" in failed_launch(
            "missing-exec", "--entrypoint", "/missing"
        )
        checks.append("user_group_directory_and_executable_failures_are_launch_errors")

        # CLI overrides replace image settings and are retained by instance inspection.
        result = session.command(
            "run",
            "--name",
            "overrides",
            "--user",
            "1234:5678",
            "--workdir",
            "/",
            "--entrypoint",
            "/bin/sh",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "nonroot",
            "--",
            "-c",
            "id -u; id -g; pwd",
        )
        assert result == "1234\n5678\n/\n", result
        session.command("rm", "overrides")
        checks.append("run_user_and_workdir_overrides_work_without_account_files")
        assert (
            session.command(
                "run",
                "--name",
                "cleared",
                "--entrypoint",
                "",
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "identity",
                "--",
                "/bin/echo",
                "cleared",
            )
            == "cleared\n"
        )
        session.command("rm", "cleared")
        missing = session.execute(
            "run", "--name", "empty-command", "--entrypoint", "", "identity", expected=1
        )
        assert "invalid application arguments" in missing.stderr, missing
        checks.append(
            "explicit_empty_entrypoint_clears_defaults_and_requires_executable"
        )

        session.command("image", "import", args.shellless, "--name", "shellless")
        assert run("shellless", "shellless").stdout == "works\n"
        session.command("rm", "shellless")
        checks.append("image_runs_without_shell_or_cell_management_files")

        # A custom stop signal cannot disable the existing bounded shutdown path.
        session.command(
            "run",
            "-d",
            "--name",
            "ignore",
            "--stop-signal",
            "USR2",
            "--entrypoint",
            "/bin/sh",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "identity",
            "--",
            "-c",
            "trap '' USR2; echo IGNORING; while :; do sleep 1; done",
        )
        session.wait(lambda: "IGNORING" in session.command("logs", "ignore"))
        started = time.monotonic()
        session.command("stop", "ignore")
        assert time.monotonic() - started < 6
        assert session.inspect("ignore")["observed"]["outcome"] == {
            "kind": "signal",
            "value": 9,
        }
        session.command("rm", "ignore")
        checks.append("ignored_custom_signal_still_forces_bounded_shutdown")

        for process in [
            dict(template["process"], user="4294967295:1"),
            dict(template["process"], working_directory="relative"),
            dict(template["process"], stop_signal=0),
        ]:
            connection = session.send(
                "/v1/instances",
                {
                    "request_id": str(uuid.uuid4()),
                    "spec": dict(template, name="invalid", process=process),
                },
            )
            try:
                response = connection.getresponse()
                assert response.status == 422, response.read()
            finally:
                connection.close()
        stale = json.loads(args.prepared.read_text())
        stale["guest_protocol_version"] = PROTOCOL_VERSION - 1
        path = root / "stale.json"
        path.write_text(json.dumps(stale))
        rejected = session.execute(
            "run", "--name", "stale", "--prepared", path, expected=1
        )
        assert "unsupported manifest" in rejected.stderr, rejected
        assert json.loads(session.command("ps", "--json")) == []
        assert not list((root / "attempts").iterdir()) and not list(
            (root / "instances").iterdir()
        )
        checks += [
            "invalid_settings_rejected_before_creation",
            "incompatible_guest_protocol_rejected_before_boot",
            "owned_resource_cleanup",
        ]
        clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "evidence": evidence,
            "guest_protocol_version": PROTOCOL_VERSION,
            "host_kernel": os.uname().release,
            "cell_sha256": digest(session.cell),
            "identity_archive_sha256": digest(args.identity),
            "nonroot_archive_sha256": digest(args.nonroot),
            "shellless_archive_sha256": digest(args.shellless),
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm all helpers and VMMs stopped before removal",
                file=sys.stderr,
            )
    print(
        "PASS: OCI process settings, inherited exec identity, custom signals, and cleanup"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
