#!/usr/bin/env python3
"""Freeze an application formatter and qualify its lifetime and disk ownership."""

import argparse
import json
import os
import shlex
import shutil
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import identity, journal, process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--baseline", action="store_true")
    mode.add_argument("--faults", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED:", reason, file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-af-", default_dir="/var/tmp"))
    original_path = os.environ["PATH"]
    native = shutil.which("mkfs.ext4")
    assert native is not None
    tools = root / "tools"
    tools.mkdir(mode=0o700)
    arm, reached = root / "freeze", root / "formatter.pid"
    fail, starts = root / "fail-formatter", root / "formatter-starts"
    wrapper = tools / "mkfs.ext4"
    wrapper.write_text(
        '#!/bin/sh\nset -eu\nfor target in "$@"; do :; done\n'
        'case "$target" in\n*/private-*.ext4.tmp)\n'
        f" printf '%s\\n' \"$$\" >> {shlex.quote(str(starts))}\n"
        f" if [ -f {shlex.quote(str(fail))} ]; then exit 42; fi\n"
        f" if [ -f {shlex.quote(str(arm))} ]; then\n"
        '  exec 3<> "$target"\n'
        f"  printf '%s\\n' \"$$\" > {shlex.quote(str(reached))}\n"
        '  kill -STOP "$$"\n fi\n;;\nesac\n'
        f'exec {shlex.quote(native)} "$@"\n'
    )
    wrapper.chmod(0o700)
    os.environ["PATH"] = str(tools) + os.pathsep + original_path
    session = CliSession(args.cell, root, args.report_dir, True, args.assets)
    probe = root / "test-bin/disk-lease"
    shutil.copyfile(args.probe, probe)
    probe.chmod(0o700)
    observer = NodeObserver(session)
    checks, evidence, extra, clients = [], {}, [], []
    quarantined = set()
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
        "prepared_sha256": digest(args.prepared),
        "formatter_sha256": digest(Path(native).resolve()),
        "wrapper_sha256": digest(wrapper),
        "baseline": args.baseline,
        "faults": args.faults,
        "host_kernel": os.uname().release,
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

    def argv(name, request):
        return [
            "run",
            "-d",
            "--name",
            name,
            "--request-id",
            request,
            "--prepared",
            str(args.prepared),
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
        ]

    def launch(name):
        request = str(uuid.uuid4())
        with (
            (args.report_dir / (name + ".stdout")).open("wb") as stdout,
            (args.report_dir / (name + ".stderr")).open("wb") as stderr,
        ):
            child = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    *argv(name, request),
                ],
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                env=session.environment,
            )
        clients.append(child)
        return request, child

    def state(instance):
        return json.loads(
            (root / "attempts" / instance["attempt"] / "status.json").read_bytes()
        )

    def ownership(instance):
        receipts = list(
            (root / "disk-leases/owners").glob(instance["attempt"] + "-*.json")
        )
        assert len(receipts) == 1, receipts
        return receipts[0]

    def begin(name):
        reached.unlink(missing_ok=True)
        arm.touch()
        started = time.monotonic()
        request, child = launch(name)
        session.wait(reached.exists, timeout=30)
        frozen_at = time.monotonic()
        formatter = identity(int(reached.read_text()))
        extra.append(formatter)
        session.wait(
            lambda: (
                Path(f"/proc/{formatter['pid']}/stat")
                .read_text()
                .rsplit(")", 1)[1]
                .split()[0]
                in ("T", "t")
            )
        )
        arm.unlink()
        instance = session.inspect(name)
        snapshot = state(instance)
        assert snapshot["vmm"]["kind"] == "not_started", snapshot
        backing = Path(f"/proc/{formatter['pid']}/fd/3").stat()
        assert backing.st_size == 32 * 1024 * 1024
        receipt = ownership(instance)
        evidence[name] = {
            "request_id": request,
            "pre_freeze_seconds": frozen_at - started,
            "instance": instance,
            "snapshot": snapshot,
            "formatter": formatter,
            "group": json.loads(receipt.read_bytes()),
            "backing": {
                "device": backing.st_dev,
                "inode": backing.st_ino,
                "size_bytes": backing.st_size,
            },
        }
        return instance, snapshot, formatter, receipt, child, frozen_at

    def claim(instance, expected=0):
        result = subprocess.run(
            [str(probe), "claim", str(root), instance["id"]],
            check=False,
            capture_output=True,
            text=True,
            timeout=5,
        )
        assert result.returncode == expected, result
        return result.stderr

    def terminal(name, kind):
        return session.wait(
            lambda: (
                value
                if (value := session.inspect(name))["observed"]["kind"] == kind
                else None
            ),
            timeout=75,
        )

    def remove(name):
        session.command("stop", name)
        session.command("rm", name)

    def no_boot(instance):
        snapshot = state(instance)
        assert snapshot["vmm"]["kind"] in ("not_started", "exited"), snapshot
        assert not (root / "instances" / instance["id"] / "private.ext4").exists()
        return snapshot

    def successful(name):
        session.command(*argv(name, str(uuid.uuid4())))
        instance = session.inspect(name)
        snapshot = state(instance)
        assert snapshot["schema_version"] == 3 and snapshot["disk_claims"] == "claimed"
        assert snapshot["vmm"]["kind"] == "running", snapshot
        extra.extend([snapshot["supervisor"], snapshot["vmm"]["process"]])
        assert session.command("exec", name, "--", "/bin/echo", "works") == "works\n"
        evidence[name + "-successful"] = {
            "instance": instance,
            "snapshot": snapshot,
            "group": json.loads(ownership(instance).read_bytes()),
        }
        return instance

    try:
        session.start()
        instance, snapshot, formatter, receipt, _client, _ = begin("owner-loss")
        session.crash_daemon()
        kill(snapshot["supervisor"])
        session.start()
        session.wait(lambda: not process(snapshot["supervisor"]))
        if args.baseline:
            assert process(formatter)
            assert evidence["owner-loss"]["group"]["phase"]["kind"] == "reserved"
            session.command("stop", "owner-loss")
            session.command("rm", "owner-loss")
            assert process(formatter)
            link = os.readlink(f"/proc/{formatter['pid']}/fd/3")
            assert link.endswith(" (deleted)"), link
            evidence["owner-loss"]["deleted_backing_fd"] = link
            evidence["owner-loss"]["after"] = (
                json.loads(receipt.read_bytes()) if receipt.exists() else None
            )
            checked(
                "baseline_removes_application_while_untracked_formatter_still_holds_its_deleted_backing"
            )
            report["result"] = "reproduced"
        else:
            session.wait(lambda: not process(formatter))
            session.command("stop", "owner-loss")
            session.command("rm", "owner-loss")
            checked(
                "recovery_terminates_recorded_formatter_before_releasing_application_storage"
            )
            no_pending = journal(root, instance["attempt"])
            assert no_pending["cleanup"] == "resources_removed", no_pending
            evidence["owner-loss"]["journal_after_removal"] = no_pending
            if args.faults:
                faults = root / "faults"
                faults.mkdir(mode=0o700, exist_ok=True)
                for point in ("authorized", "spawned", "recorded"):
                    name = "fault-" + point
                    checkpoint = faults / ("application_formatter_" + point)
                    marker = checkpoint.with_suffix(".reached")
                    checkpoint.touch(mode=0o600)
                    reached.unlink(missing_ok=True)
                    request, pending = launch(name)
                    session.wait(marker.exists, timeout=30)
                    current = session.inspect(name)
                    before = state(current)
                    extra.append(before["supervisor"])
                    receipt = ownership(current)
                    group = json.loads(receipt.read_bytes())
                    helper = None
                    if point != "authorized":
                        children = (
                            Path(
                                f"/proc/{before['supervisor']['pid']}/task/{before['supervisor']['pid']}/children"
                            )
                            .read_text()
                            .split()
                        )
                        assert len(children) == 1, children
                        helper = identity(int(children[0]))
                        extra.append(helper)
                        assert process(helper)
                    assert not reached.exists(), (
                        "native formatting ran before the durable start gate"
                    )
                    assert group["phase"]["kind"] == (
                        "formatting" if point == "recorded" else "formatting_starting"
                    ), group
                    if helper is not None and point == "recorded":
                        assert group["phase"]["process"] == helper
                    evidence[name] = {
                        "request_id": request,
                        "instance": current,
                        "snapshot": before,
                        "group": group,
                        "helper": helper,
                    }
                    session.crash_daemon()
                    kill(before["supervisor"])
                    checkpoint.unlink()
                    session.start()
                    if helper is not None:
                        session.wait(lambda helper=helper: not process(helper))
                    terminal(name, "unknown")
                    assert not reached.exists()
                    no_boot(current)
                    if point == "recorded":
                        remove(name)
                        assert not (root / "instances" / current["id"]).exists()
                        checked(
                            "recorded_helper_dies_before_authorization_and_allows_safe_collection"
                        )
                    else:
                        quarantined.add(current["id"])
                        assert "writable disk" in claim(current, expected=1)
                        connection = session.send(
                            f"/v1/instances/{current['id']}/stop",
                            {"request_id": str(uuid.uuid4())},
                        )
                        response = connection.getresponse()
                        body = response.read()
                        connection.close()
                        assert response.status == 200, body
                        session.wait(
                            lambda current=current: (
                                session.inspect(current["id"])["desired"] == "stopped"
                            )
                        )
                        connection = session.send(
                            f"/v1/instances/{current['id']}/remove",
                            {"request_id": str(uuid.uuid4())},
                        )
                        response = connection.getresponse()
                        body = response.read()
                        connection.close()
                        assert (
                            response.status == 409 and b"confirm termination" in body
                        ), body
                        evidence[name]["remove_refusal"] = json.loads(body)
                        # Let more than two reconciliation intervals pass, then
                        # inspect the physical resources and sole-writer receipt.
                        until = time.monotonic() + 1.1
                        while time.monotonic() < until:
                            assert session.health()
                            time.sleep(0.05)
                        after = journal(root, current["attempt"])
                        assert after["cleanup"] == "pending", after
                        assert (root / "instances" / current["id"]).exists()
                        assert json.loads(receipt.read_bytes()) == group
                        evidence[name]["retained"] = {
                            "journal": after,
                            "files": [
                                str(path.relative_to(root))
                                for path in (
                                    root / "instances" / current["id"]
                                ).iterdir()
                            ],
                            "group": json.loads(receipt.read_bytes()),
                        }
                        checked(
                            point
                            + "_spawn_ambiguity_retains_storage_and_blocks_another_writer"
                        )
            else:
                successful("other")
                instance, snapshot, formatter, receipt, pending, started = begin(
                    "timeout"
                )
                assert "writable disk" in claim(instance, expected=1)
                assert json.loads(receipt.read_bytes())["phase"]["process"] == formatter
                assert (
                    session.command("exec", "other", "--", "/bin/echo", "responsive")
                    == "responsive\n"
                )
                session.command("ps", "--json")
                session.command("stop", "other")
                session.command("rm", "other")
                checked(
                    "frozen_formatter_keeps_disk_exclusive_and_unrelated_control_responsive"
                )
                while time.monotonic() - started < 30:
                    assert process(formatter) and session.health()
                    time.sleep(0.1)
                evidence["timeout"]["restart_after_seconds"] = (
                    time.monotonic() - started
                )
                session.crash_daemon()
                session.start()
                assert state(instance)["supervisor"] == snapshot["supervisor"]
                assert process(formatter)
                assert json.loads(receipt.read_bytes())["phase"]["process"] == formatter
                checked("daemon_restart_adopts_the_original_formatter_and_supervisor")
                failure = terminal("timeout", "failed")
                elapsed = time.monotonic() - started
                assert 55 <= elapsed <= 75, elapsed
                assert (
                    "private disk formatting deadline expired"
                    in failure["observed"]["reason"]
                ), failure
                session.wait(
                    lambda: (
                        not process(formatter) and not process(snapshot["supervisor"])
                    )
                )
                assert pending.wait(timeout=10) == 1
                no_boot(instance)
                claim(instance)
                evidence["timeout"].update(
                    {
                        "failed": failure,
                        "elapsed_seconds": elapsed,
                        "final_group": json.loads(receipt.read_bytes()),
                        "final_snapshot": state(instance),
                    }
                )
                checked(
                    "production_sixty_second_deadline_terminates_formatter_before_disk_release"
                )
                original_starts = starts.read_bytes()
                replay = session.execute(
                    *argv("timeout", evidence["timeout"]["request_id"]), expected=1
                )
                assert "private disk formatting deadline expired" in replay.stderr
                assert session.inspect("timeout")["attempt"] == instance["attempt"]
                assert starts.read_bytes() == original_starts
                checked("failed_request_replay_preserves_identity_without_reformatting")
                remove("timeout")
                fresh = successful("timeout")
                assert (
                    fresh["id"] != instance["id"]
                    and fresh["attempt"] != instance["attempt"]
                )
                remove("timeout")
                checked("fresh_request_and_reused_name_boot_a_new_fully_formatted_disk")

                instance, snapshot, formatter, receipt, pending, _ = begin("cancel")
                start = time.monotonic()
                session.command("stop", "cancel")
                stopped = terminal("cancel", "stopped")
                elapsed = time.monotonic() - start
                assert elapsed < 5, elapsed
                assert stopped["observed"]["outcome"] is None, stopped
                session.wait(
                    lambda: (
                        not process(formatter) and not process(snapshot["supervisor"])
                    )
                )
                no_boot(instance)
                claim(instance)
                evidence["cancel"].update({"stopped": stopped, "stop_seconds": elapsed})
                session.command("rm", "cancel")
                checked("stop_cancels_native_formatting_without_inventing_a_guest_exit")

                fail.touch(mode=0o600)
                request, pending = launch("native-error")
                session.wait(
                    lambda: any(
                        item["spec"]["name"] == "native-error"
                        for item in json.loads(session.command("ps", "--json"))
                    ),
                    timeout=30,
                )
                failure = terminal("native-error", "failed")
                assert (
                    "private disk formatter exited with exit status: 42"
                    in failure["observed"]["reason"]
                ), failure
                assert pending.wait(timeout=10) == 1
                extra.append(state(failure)["supervisor"])
                no_boot(failure)
                fail.unlink()
                evidence["native-error"] = {"failed": failure, "request_id": request}
                remove("native-error")
                successful("native-error")
                remove("native-error")
                checked(
                    "native_failure_reports_exit_status_and_does_not_publish_a_partial_disk"
                )
            report["result"] = "diagnostic_pass"
    except Exception:  # noqa: BLE001 - preserve failures and owned-resource cleanup evidence
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        arm.unlink(missing_ok=True)
        fail.unlink(missing_ok=True)
        for path in (root / "faults").glob("application_formatter_*"):
            path.unlink(missing_ok=True)
        for record in extra:
            kill(record)
        for child in clients:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)
        try:
            for instance in json.loads(session.command("ps", "--json")):
                if instance["id"] in quarantined:
                    continue
                session.command("stop", instance["id"])
                session.command("rm", instance["id"])
        except Exception:  # noqa: BLE001 - preserve failures and owned-resource cleanup evidence
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        try:
            records = {
                (item["pid"], item["start_ticks"]): item
                for item in [*observer.stop(), *extra]
            }
            report["observed_processes"] = list(records.values())
            until = time.monotonic() + 10
            while (
                any(process(record) for record in records.values())
                and time.monotonic() < until
            ):
                time.sleep(0.05)
            if any(process(record) for record in records.values()):
                raise RuntimeError(
                    "application formatter acceptance process remains live"
                )
        except Exception:  # noqa: BLE001 - preserve failures and owned-resource cleanup evidence
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        if quarantined:
            report["quarantined_instances"] = sorted(quarantined)
            report["fixture_cleanup"] = (
                "externally remove owned fixture after all recorded processes end; product cleanup remained blocked"
            )
        clean = report["result"] in ("diagnostic_pass", "reproduced")
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        os.environ["PATH"] = original_path
    return 0 if report["result"] in ("diagnostic_pass", "reproduced") else 1


if __name__ == "__main__":
    sys.exit(main())
