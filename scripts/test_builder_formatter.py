#!/usr/bin/env python3
"""Freeze a host scratch formatter and verify its deadline and durable ownership."""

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
from acceptance_process import identity, process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument(
        "--probe", type=Path, default=REPO / "target/debug/examples/disk_lease"
    )
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument(
        "--archive", type=Path, default=REPO / "fixtures/oci/hello.oci.tar"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument(
        "--baseline",
        action="store_true",
        help="reproduce the untracked formatter on the preceding executable",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED:", reason, file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-formatter-", default_dir="/var/tmp"))
    original_path = os.environ["PATH"]
    native = shutil.which("mkfs.ext4")
    assert native is not None
    tools = root / "formatter-tools"
    tools.mkdir(mode=0o700)
    arm, reached = root / "freeze-formatter", root / "formatter.pid"
    wrapper = tools / "mkfs.ext4"
    wrapper.write_text(
        '#!/bin/sh\nset -eu\nfor target in "$@"; do :; done\n'
        'case "$target" in\n*/input.ext4)\n'
        f" if [ -f {shlex.quote(str(arm))} ]; then\n"
        f"  printf '%s\\n' \"$$\" > {shlex.quote(str(reached))}\n"
        '  kill -STOP "$$"\n fi\n;;\nesac\n'
        f'exec {shlex.quote(native)} "$@"\n'
    )
    wrapper.chmod(0o700)
    os.environ["PATH"] = str(tools) + os.pathsep + original_path
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    probe = root / "test-bin/disk-lease"
    shutil.copyfile(args.probe, probe)
    probe.chmod(0o700)
    observer = NodeObserver(session)
    checks, evidence, extra, clients = [], {}, [], []
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "evidence": evidence,
        "cell_sha256": digest(session.cell),
        "probe_sha256": digest(probe),
        "driver_sha256": digest(Path(__file__)),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "assets_sha256": digest(args.assets),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "prepared_sha256": digest(args.prepared),
        "archive_sha256": digest(args.archive),
        "formatter_sha256": digest(Path(native).resolve()),
        "wrapper_sha256": digest(wrapper),
        "host_kernel": os.uname().release,
        "baseline": args.baseline,
    }
    for source, name in [
        (Path(__file__), "driver.py"),
        (REPO / "scripts/node_observer.py", "observer.py"),
        (wrapper, "formatter-wrapper.sh"),
    ]:
        (args.report_dir / name).write_bytes(source.read_bytes())

    def checked(label):
        checks.append(label)
        print("PASS:", label, flush=True)

    def kill(record):
        subprocess.run(
            [str(probe), "kill", str(record["pid"]), str(record["start_ticks"])],
            check=True,
            capture_output=True,
            timeout=5,
        )

    def image(name):
        return json.loads(session.command("image", "inspect", name))["preparation"]

    def snapshot(job):
        return json.loads(
            (root / "preparations" / job["id"] / "status.json").read_bytes()
        )

    def variant(name, offset):
        output = root / (name + ".tar")
        with (
            tarfile.open(args.archive) as source,
            tarfile.open(output, "w", format=tarfile.USTAR_FORMAT) as target,
        ):
            for member in source:
                member.mtime += offset
                target.addfile(
                    member, source.extractfile(member) if member.isfile() else None
                )
        return output

    def begin(name, source):
        reached.unlink(missing_ok=True)
        arm.touch(mode=0o600)
        request = str(uuid.uuid4())
        stdout = (args.report_dir / (name + ".stdout")).open("wb")
        stderr = (args.report_dir / (name + ".stderr")).open("wb")
        try:
            child = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "image",
                    "import",
                    str(source),
                    "--name",
                    name,
                    "--request-id",
                    request,
                ],
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                env=session.environment,
            )
        finally:
            stdout.close()
            stderr.close()
        clients.append(child)
        session.wait(reached.exists, timeout=30)
        record = identity(int(reached.read_text()))
        extra.append(record)
        session.wait(
            lambda: (
                Path(f"/proc/{record['pid']}/stat")
                .read_text()
                .rsplit(")", 1)[1]
                .split()[0]
                in ("T", "t")
            )
        )
        arm.unlink()
        job = image(name)
        before = snapshot(job)
        assert before["vmm"]["kind"] == "not_started", before
        if args.baseline:
            assert "formatter" not in before, before
        else:
            session.wait(
                lambda: snapshot(job).get("formatter", {}).get("kind") == "running"
            )
            before = snapshot(job)
            assert before["formatter"]["process"] == record, before
        evidence[name] = {
            "original": job,
            "before": before,
            "formatter": record,
            "request": request,
            "source_sha256": digest(source),
        }
        return request, job, before, record

    def failed(name):
        return session.wait(
            lambda: (
                value
                if (value := image(name))["state"]["kind"] == "failed"
                and value["cleanup"] == "resources_removed"
                else None
            ),
            timeout=90,
        )

    def replay(name, source, request, original, category):
        response = session.execute(
            "image",
            "import",
            source,
            "--name",
            name,
            "--request-id",
            request,
            expected=1,
        )
        assert f"[{category}]" in response.stderr, response.stderr
        current = image(name)
        assert (current["id"], current["attempt"]) == (
            original["id"],
            original["attempt"],
        ), current

    def recover(name, source, previous):
        session.command(
            "image", "import", source, "--name", name, "--request-id", str(uuid.uuid4())
        )
        current = image(name)
        assert (
            current["id"] != previous["id"]
            and current["attempt"] != previous["attempt"]
        ), current
        target = name + "-run"
        assert (
            session.command(
                "run", "--name", target, "--memory-mib", 128, "--writable-mib", 64, name
            )
            == "works\n"
        )
        session.command("rm", target)
        evidence[name]["recovered"] = current

    try:
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "other",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
        )
        source = variant("deadline", 1)
        started = time.monotonic()
        request, original, before, formatter = begin("deadline", source)
        checked("actual_host_formatter_is_stopped_before_any_vmm_is_spawned")
        if args.baseline:
            session.crash_daemon()
            kill(before["supervisor"])
            time.sleep(0.1)
            session.start()
            uncertain = session.wait(
                lambda: (
                    value
                    if (value := image("deadline"))["state"]["kind"] == "unknown"
                    else None
                )
            )
            assert process(formatter) and uncertain["cleanup"] != "resources_removed", (
                uncertain
            )
            evidence["baseline"] = {"uncertain": uncertain, "orphan_live": True}
            checked(
                "preceding_binary_leaves_a_live_untracked_formatter_after_supervisor_loss"
            )
            kill(formatter)
            session.wait(lambda: not process(formatter))
            report["result"] = "reproduced"
        else:
            session.crash_daemon()
            session.start()
            adopted = image("deadline")
            assert (adopted["id"], adopted["attempt"]) == (
                original["id"],
                original["attempt"],
            )
            assert process(formatter) and process(before["supervisor"])
            checked("controller_restart_adopts_the_same_formatter_and_supervisor")
            responsive = time.monotonic()
            session.command("ps", "--json")
            session.command("exec", "other", "--", "/bin/echo", "responsive")
            session.command("stop", "other")
            report["responsiveness_seconds"] = time.monotonic() - responsive
            assert report["responsiveness_seconds"] < 5, report
            checked(
                "management_and_unrelated_application_remain_responsive_during_host_formatting"
            )
            result = failed("deadline")
            elapsed = time.monotonic() - started
            evidence["deadline"]["elapsed_seconds"] = elapsed
            evidence["deadline"]["failed"] = result
            assert result["state"]["category"] == "deadline_exceeded", result
            assert (
                "scratch filesystem formatting deadline expired"
                in result["state"]["reason"]
            ), result
            assert 55 <= elapsed <= 90, elapsed
            assert not process(formatter) and not process(before["supervisor"])
            checked(
                "unchanged_sixty_second_host_formatter_deadline_kills_and_reaps_the_stopped_child"
            )
            replay("deadline", source, request, original, "deadline_exceeded")
            checked("deadline_replay_preserves_the_original_failed_attempt")
            recover("deadline", source, original)
            checked(
                "a_fresh_import_and_real_application_vm_succeed_after_formatter_timeout"
            )

            source = variant("owner-loss", 2)
            request, original, before, formatter = begin("owner-loss", source)
            session.crash_daemon()
            kill(before["supervisor"])
            session.start()
            result = failed("owner-loss")
            assert result["state"]["category"] == "interrupted", result
            assert not process(formatter) and not process(before["supervisor"])
            evidence["owner-loss"]["failed"] = result
            checked(
                "recovery_terminates_the_recorded_formatter_before_collecting_disks_after_supervisor_loss"
            )
            replay("owner-loss", source, request, original, "interrupted")
            recover("owner-loss", source, original)
            checked(
                "interrupted_formatter_replay_is_stable_and_explicit_retry_recovers"
            )
            report["result"] = "diagnostic_pass"
    except Exception:  # noqa: BLE001 - retain the failed qualification
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        arm.unlink(missing_ok=True)
        for record in extra:
            kill(record)
        for child in clients:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        except Exception:  # noqa: BLE001 - retain cleanup failure evidence
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        try:
            records = {
                (item["pid"], item["start_ticks"]): item
                for item in [*observer.stop(), *extra]
            }
            report["observed_processes"] = list(records.values())
            if any(process(record) for record in records.values()):
                raise RuntimeError("recorded formatter acceptance process remains live")
        except Exception:  # noqa: BLE001 - retain observer failure evidence
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        clean = report["result"] in ("diagnostic_pass", "reproduced")
        report["state_root"] = None if clean else str(root)
        report["fixture_removed_uncertain_baseline_after_confirming_process_death"] = (
            args.baseline and clean
        )
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        os.environ["PATH"] = original_path
    return 0 if report["result"] in ("diagnostic_pass", "reproduced") else 1


if __name__ == "__main__":
    sys.exit(main())
