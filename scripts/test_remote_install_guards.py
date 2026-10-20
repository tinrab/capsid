#!/usr/bin/env python3
"""Exercise installed-node host rejection and owned cleanup over real SSH."""

import argparse
import json
import os
import shlex
import shutil
import subprocess
import sys
import tarfile
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from acceptance_remote import own_ssh
from release_bundle import digest
from remote_node_probe import layout
from ssh_fixture import SshFixture

SCRIPTS = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    args.archive = args.archive.resolve(strict=True)
    args.report_dir = args.report_dir.absolute()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    checks, records, controls = [], {}, set()
    report = {
        "result": "failed",
        "checks": checks,
        "archive_sha256": digest(args.archive),
        "driver_sha256": digest(Path(__file__)),
        "cleanup_driver_sha256": digest(SCRIPTS / "cleanup_remote_acceptance.py"),
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())
    (args.report_dir / "cleanup.py").write_bytes(
        (SCRIPTS / "cleanup_remote_acceptance.py").read_bytes()
    )
    root = Path(scratch.mkdtemp(prefix="cell-ra-guards-", default_dir="/var/tmp"))
    token = uuid.uuid4().hex
    remote_root, prefix, state, _ = layout(token)
    fixture, prepared = None, False

    def checked(name):
        checks.append(name)
        print("PASS:", name, flush=True)

    def run(command, *, expected=0, env=None):
        child = subprocess.Popen(
            list(map(str, command)),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        deadline = time.monotonic() + 240
        while True:
            try:
                stdout, stderr = child.communicate(timeout=0.1)
                break
            except subprocess.TimeoutExpired:
                if time.monotonic() >= deadline:
                    os.killpg(child.pid, 15)
                    child.communicate(timeout=10)
                    raise TimeoutError("SSH acceptance guard command timed out")
                for record in own_ssh(fixture.client_config, controls):
                    records[(record["pid"], record["start_ticks"])] = record
        assert child.returncode == expected, (
            command[:3],
            child.returncode,
            stdout,
            stderr,
        )
        return stdout

    try:
        fixture = SshFixture(root / "ssh")
        server_path = ":".join(
            dict.fromkeys(
                str(Path(shutil.which(name)).resolve().parent)
                for name in ("python3", "systemctl", "loginctl")
            )
        )
        with fixture.server_config.open("a") as stream:
            stream.write(
                f"SetEnv PATH={server_path}:/run/current-system/sw/bin:/usr/bin:/bin XDG_RUNTIME_DIR=/run/user/{os.getuid()}\n"
            )
        fixture.start()
        blocked_dir = args.report_dir / "same-host"
        run(
            [
                sys.executable,
                SCRIPTS / "test_remote_install.py",
                "--archive",
                args.archive,
                "--endpoint",
                "ssh://cell-test",
                "--ssh-config",
                fixture.client_config,
                "--preflight-only",
                "--report-dir",
                blocked_dir,
            ],
            expected=77,
        )
        blocked = json.loads((blocked_dir / "report.json").read_bytes())
        assert (
            blocked["result"] == "blocked"
            and blocked["node_mutations_started"] is False
        )
        assert not layout(blocked["token"])[0].exists()
        checked("same_host_production_run_is_rejected_before_node_mutations")

        (root / "client-bin").mkdir(mode=0o700)
        client = root / "client-bin/cell"
        with tarfile.open(args.archive, "r:gz") as archive, client.open("xb") as output:
            shutil.copyfileobj(archive.extractfile("bin/cell"), output)
        client.chmod(0o700)
        report["cell_sha256"] = digest(client)
        (root / "client-bin/ssh").symlink_to(shutil.which("ssh"))
        environment = dict(
            os.environ,
            PATH=str(root / "client-bin"),
            CELL_CONFIG_DIR=str(root / "config"),
        )
        run(
            [
                client,
                "context",
                "add",
                "server",
                "--endpoint",
                "ssh://cell-test",
                "--ssh-config",
                fixture.client_config,
                "--remote-cell",
                prefix / "bin/cell",
                "--remote-socket",
                state / "api.sock",
            ],
            env=environment,
        )
        probe = SCRIPTS / "remote_node_probe.py"
        report["node_probe_sha256"] = digest(probe)
        (args.report_dir / "probe.py").write_bytes(probe.read_bytes())

        def node(mode):
            command = shlex.join(
                [
                    "python3",
                    "-c",
                    probe.read_text(),
                    mode,
                    token,
                    report["archive_sha256"],
                    "{}",
                ]
            )
            return json.loads(
                run(
                    [client, "--context", "server", "ssh", "--", command],
                    env=environment,
                )
            )

        node("prepare")
        prepared = True
        cleanup_report = args.report_dir / "retained.json"
        retained = {
            "state_root": str(root),
            "cell_sha256": digest(client),
            "node_probe_sha256": digest(probe),
            "token": token,
            "archive_sha256": report["archive_sha256"],
            "node_mutations_started": True,
        }

        def cleanup(expected=0):
            return json.loads(
                run(
                    [
                        sys.executable,
                        SCRIPTS / "cleanup_remote_acceptance.py",
                        "--report",
                        cleanup_report,
                    ],
                    expected=expected,
                )
                or "{}"
            )

        retained["node_probe_sha256"] = "0" * 64
        cleanup_report.write_text(json.dumps(retained))
        cleanup(expected=1)
        assert remote_root.exists()
        checked("cleanup_refuses_a_modified_probe_before_server_mutation")
        retained["node_probe_sha256"] = digest(probe)
        retained["archive_sha256"] = "0" * 64
        cleanup_report.write_text(json.dumps(retained))
        cleanup(expected=1)
        assert remote_root.exists()
        checked("server_refuses_cleanup_with_a_different_archive_owner")
        retained["archive_sha256"] = report["archive_sha256"]
        cleanup_report.write_text(json.dumps(retained))
        cleanup()
        assert not remote_root.exists()
        prepared = False
        receipt = json.loads(cleanup_report.with_suffix(".cleanup.json").read_bytes())
        assert receipt["removed"] and receipt["all_processes_ended"]
        assert receipt["report_sha256"] == digest(cleanup_report)
        checked("cleanup_removes_only_the_owned_staging_root_and_records_termination")
        fixture.stop()
        assert cleanup()["already_confirmed"]
        checked("cleanup_retry_uses_its_bound_receipt_without_reconnecting")
        cleanup_report.with_suffix(".cleanup.json").unlink()
        retained.pop("node_mutations_started")
        cleanup_report.write_text(json.dumps(retained))
        cleanup(expected=1)
        checked("cleanup_refuses_a_report_without_explicit_node_ownership")
        report["result"] = "pass"
    except Exception:
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        if prepared:
            try:
                node("cleanup")
            except Exception:
                report["cleanup_error"] = traceback.format_exc()
                report["result"] = "failed"
        if fixture:
            for record in own_ssh(fixture.client_config, controls):
                records[(record["pid"], record["start_ticks"])] = record
            fixture.stop()
        deadline = time.monotonic() + 12
        while (
            any(process(record) for record in records.values())
            and time.monotonic() < deadline
        ):
            time.sleep(0.1)
        report["observed_processes"] = list(records.values())
        if any(process(record) for record in records.values()):
            report["result"] = "failed"
            report["cleanup_error"] = "owned SSH processes remain live"
        if report["result"] == "pass":
            shutil.rmtree(root)
        report["state_root"] = None if report["result"] == "pass" else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    return 0 if report["result"] == "pass" else 1


if __name__ == "__main__":
    sys.exit(main())
