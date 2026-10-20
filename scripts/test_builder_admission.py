#!/usr/bin/env python3
"""Qualify shared builder/application admission in an owned mount namespace.

The fixture gives its nodes a bounded tmpfs and a private /proc/meminfo view.
Oversized application candidates stop before allocation even on the baseline.
Host mounts and memory counters remain unchanged. Large candidate disks are
never allocated; the small fixture and reports use owned temporary paths.
"""

import argparse
import json
import os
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
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
MIB = 1024 * 1024


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument(
        "--archive", type=Path, default=REPO / "fixtures/oci/hello.oci.tar"
    )
    parser.add_argument("--baseline", action="store_true")
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--namespace-root", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED:", reason, file=sys.stderr)
        return 77
    if args.namespace_root is None:
        available = int(
            next(
                line.split()[1]
                for line in Path("/proc/meminfo").read_text().splitlines()
                if line.startswith("MemAvailable:")
            )
        )
        if available < 3 * 1024 * 1024:
            print(
                "BLOCKED: this KVM/tmpfs fixture requires at least 3 GiB available host RAM",
                file=sys.stderr,
            )
            return 77
        namespace = Path(scratch.mkdtemp(prefix="c-ad-", default_dir="/var/tmp"))
        identities = {
            name: os.readlink(f"/proc/self/ns/{name}") for name in ("mnt", "user")
        }
        result = subprocess.run(
            [
                "unshare",
                "--user",
                "--map-root-user",
                "--mount",
                "--fork",
                sys.executable,
                str(Path(__file__).resolve()),
                *sys.argv[1:],
                "--namespace-root",
                str(namespace),
            ],
            check=False,
            env=dict(
                os.environ, CELL_ADMISSION_OUTER_NAMESPACES=json.dumps(identities)
            ),
        )
        if result.returncode == 0:
            shutil.rmtree(namespace)
        return result.returncode
    outer = json.loads(os.environ.pop("CELL_ADMISSION_OUTER_NAMESPACES"))
    inner = {name: os.readlink(f"/proc/self/ns/{name}") for name in ("mnt", "user")}
    if os.geteuid() != 0 or any(inner[name] == outer[name] for name in ("mnt", "user")):
        raise RuntimeError(
            "admission fixture requires its own user and mount namespaces before any mount operation"
        )
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    subprocess.run(["mount", "--make-rprivate", "/"], check=True)
    storage = args.namespace_root / "storage"
    storage.mkdir(mode=0o700)
    subprocess.run(
        ["mount", "-t", "tmpfs", "-o", "size=5120m,mode=700", "tmpfs", str(storage)],
        check=True,
    )
    counters = args.namespace_root / "meminfo"
    original_meminfo = Path("/proc/meminfo").read_text()
    counters.write_text("MemTotal: 8388608 kB\nMemAvailable: 8388608 kB\n")
    subprocess.run(["mount", "--bind", str(counters), "/proc/meminfo"], check=True)
    root = storage / "node"
    root.mkdir(mode=0o700)
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    session = CliSession(args.cell, root, args.report_dir, True, args.assets)
    observer = NodeObserver(session)
    checks, evidence, clients, barrier_processes = [], {}, [], []
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "evidence": evidence,
        "cell_sha256": digest(session.cell),
        "probe_sha256": digest(args.probe),
        "assets_sha256": digest(args.assets),
        "prepared_sha256": digest(args.prepared),
        "archive_sha256": digest(args.archive),
        "driver_sha256": digest(Path(__file__)),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "baseline": args.baseline,
        "host_meminfo": original_meminfo,
        "namespace_meminfo": Path("/proc/meminfo").read_text(),
        "namespaces": {"outer": outer, "inner": inner},
    }
    for source, name in [
        (Path(__file__), "driver.py"),
        (REPO / "scripts/node_observer.py", "observer.py"),
    ]:
        (args.report_dir / name).write_bytes(source.read_bytes())

    def checked(label):
        checks.append(label)
        print("PASS:", label, flush=True)

    def post(path, body):
        connection = session.send(path, body)
        try:
            response = connection.getresponse()
            data = response.read()
            assert response.status == 200, (response.status, data)
            return json.loads(data)
        finally:
            connection.close()

    def reject_upload(length, expected):
        transfer = str(uuid.uuid4())
        connection = UnixHTTP(session.socket_path)
        try:
            connection.putrequest("PUT", "/v1/artifacts/" + "2" * 64)
            connection.putheader("Content-Length", str(length))
            connection.putheader("X-Cell-Transfer", transfer)
            connection.endheaders()
            response = connection.getresponse()
            body = response.read()
            assert response.status == expected, (response.status, body)
            for path in (root / "cache/leases").glob("*/record.json"):
                assert json.loads(path.read_bytes())["transfer"] != transfer
            return {
                "status": response.status,
                "body": json.loads(body),
                "bytes": length,
            }
        finally:
            connection.close()

    def kill(record):
        subprocess.run(
            [str(args.probe), "kill", str(record["pid"]), str(record["start_ticks"])],
            check=True,
            capture_output=True,
            timeout=5,
        )

    def marker(name):
        return json.loads((faults / (name + ".reached")).read_bytes())

    def arm(name):
        (faults / (name + ".reached")).unlink(missing_ok=True)
        (faults / name).touch()

    def memory(mib):
        with counters.open("w") as stream:
            stream.write(f"MemTotal: {mib * 1024} kB\nMemAvailable: {mib * 1024} kB\n")
            stream.flush()
            os.fsync(stream.fileno())

    def image(name):
        return next(
            (
                entry["preparation"]
                for entry in json.loads(session.command("image", "ls", "--json"))
                if entry["name"] == name
            ),
            None,
        )

    def ready(name):
        return session.wait(
            lambda: (
                value
                if (value := image(name)) is not None
                and value["state"]["kind"] == "ready"
                and value["cleanup"] == "resources_removed"
                else None
            ),
            timeout=40,
        )

    def create(name, writable=64):
        candidate = dict(
            spec, name=name, resources=dict(spec["resources"], writable_mib=writable)
        )
        return post(
            "/v1/instances", {"request_id": str(uuid.uuid4()), "spec": candidate}
        )

    def rejected(name, writable, cause):
        create(name, writable)
        value = session.wait(
            lambda: (
                value
                if (value := session.inspect(name))["observed"]["kind"] == "failed"
                else None
            )
        )
        assert (
            value["observed"]["stage"] == "admission"
            and cause in value["observed"]["reason"]
        ), value
        assert not (root / "instances" / value["id"] / "private.ext4").exists()
        return value

    def begin_variant(name, offset):
        source = root / (name + ".tar")
        with tarfile.open(args.archive) as old, tarfile.open(source, "w") as new:
            for member in old:
                member.mtime += offset
                new.addfile(
                    member, old.extractfile(member) if member.isfile() else None
                )
        request = str(uuid.uuid4())
        arm("builder_preparation")
        with (
            (args.report_dir / (name + ".stdout")).open("wb") as stdout,
            (args.report_dir / (name + ".stderr")).open("wb") as stderr,
        ):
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
        clients.append(child)
        return session.wait(lambda: image(name)), request, source

    def held_application(name, writable=64):
        arm("supervisor_preparation")
        create(name, writable)
        session.wait(lambda: (faults / "supervisor_preparation.reached").exists())
        identity = marker("supervisor_preparation")["process"]
        barrier_processes.append(identity)
        value = session.inspect(name)
        assert not (root / "instances" / value["id"] / "private.ext4").exists()
        return identity, value

    def release_application(name, identity):
        kill(identity)
        session.wait(lambda: not process(identity))
        (faults / "supervisor_preparation").unlink(missing_ok=True)
        session.command("stop", name)
        session.command("rm", name)

    def queued_with_restart(name, original, application):
        for _ in range(4):
            value = image(name)
            assert value["state"]["kind"] == "queued", value
            assert not (root / "preparations" / value["id"] / "guard.json").exists()
            time.sleep(0.1)
        session.crash_daemon()
        session.start()
        value = image(name)
        assert (value["id"], value["attempt"]) == (original["id"], original["attempt"])
        assert value["state"]["kind"] == "queued" and process(application), value
        return value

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
        spec = session.inspect("other")["spec"]
        (faults / "builder_preparation").touch()
        with (
            (args.report_dir / "import.stdout").open("wb") as stdout,
            (args.report_dir / "import.stderr").open("wb") as stderr,
        ):
            client = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "image",
                    "import",
                    str(args.archive),
                    "--name",
                    "paused",
                ],
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                env=session.environment,
            )
        clients.append(client)
        session.wait(
            lambda: (faults / "builder_preparation.reached").exists(), timeout=30
        )
        worker = marker("builder_preparation")["process"]
        barrier_processes.append(worker)
        job = json.loads(session.command("image", "inspect", "paused"))["preparation"]
        directory = root / "preparations" / job["id"]
        before = json.loads((directory / "status.json").read_bytes())
        assert (
            before["vmm"]["kind"] == "not_started"
            and before["formatter"]["kind"] == "not_started"
        )
        config = json.loads((directory / "config.json").read_bytes())
        assets = config["assets"]
        size = args.archive.stat().st_size
        reservation = (
            2048 * MIB
            + size
            + max((size + MIB - 1) // MIB + 16, 32) * MIB
            + 2 * assets["kernel"]["size_bytes"]
            + assets["builder"]["size_bytes"]
            + assets["runtime"]["size_bytes"]
        )
        disk = os.statvfs(root)
        free = disk.f_bavail * disk.f_frsize
        writable = free // MIB - 512 - 16
        assert writable > 0 and (writable + 512) * MIB <= free
        assert (writable + 512) * MIB + reservation > free
        evidence.update(
            builder=job,
            builder_before=before,
            builder_reservation_bytes=reservation,
            free_bytes=free,
            candidate_writable_mib=writable,
        )
        (faults / "supervisor_preparation").touch()
        candidate = dict(
            spec,
            name="candidate",
            resources=dict(spec["resources"], writable_mib=writable),
        )
        created = post(
            "/v1/instances", {"request_id": str(uuid.uuid4()), "spec": candidate}
        )

        def outcome():
            value = session.inspect("candidate")
            if (
                value["observed"]["kind"] == "failed"
                or (faults / "supervisor_preparation.reached").exists()
            ):
                return value

        result = session.wait(outcome, timeout=15)
        evidence.update(candidate=created, candidate_outcome=result)
        if args.baseline:
            observed = marker("supervisor_preparation")["process"]
            barrier_processes.append(observed)
            assert not (root / "instances" / result["id"] / "private.ext4").exists()
            native = json.loads(
                (root / "attempts" / result["attempt"] / "status.json").read_bytes()
            )
            assert (
                native["supervisor"] == observed
                and native["vmm"]["kind"] == "not_started"
            ), native
            evidence["candidate_supervisor"] = native
            evidence["candidate_backing_absent"] = True
            kill(observed)
            session.wait(lambda: not process(observed))
            checked(
                "baseline_admits_disk_already_promised_to_builder_before_any_large_allocation"
            )
            report["result"] = "reproduced"
        else:
            assert result["observed"]["stage"] == "admission", result
            assert "writable disk capacity" in result["observed"]["reason"], result
            assert not (faults / "supervisor_preparation.reached").exists()
            checked(
                "application_admission_protects_the_active_builders_unallocated_disk_reservation"
            )
            memory(1407)
            evidence["memory_rejection"] = rejected(
                "memory-candidate", 64, "host memory"
            )
            checked(
                "application_memory_admission_counts_builder_and_existing_application_budgets"
            )
            session.crash_daemon()
            session.start()
            evidence["memory_after_restart"] = rejected(
                "memory-restart", 64, "host memory"
            )
            assert process(worker) and image("paused")["id"] == job["id"]
            memory(8192)
            evidence["disk_after_restart"] = rejected(
                "disk-restart", writable, "writable disk capacity"
            )
            checked(
                "controller_restart_preserves_shared_memory_and_disk_promises_without_relaunching_builder"
            )
            (faults / "supervisor_preparation").unlink()
            (faults / "builder_preparation").unlink()
            evidence["first_ready"] = ready("paused")
            assert (
                session.command(
                    "run",
                    "--name",
                    "completed",
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    64,
                    "paused",
                )
                == "works\n"
            )
            session.command("rm", "completed")
            checked(
                "original_builder_finishes_and_imported_application_runs_after_rejected_candidates"
            )

            free = os.statvfs(root).f_bavail * os.statvfs(root).f_frsize
            held, value = held_application("disk-holder", free // MIB - 512 - 16)
            waiting, _, _ = begin_variant("disk-waiter", 1)
            evidence["disk_waiter"] = {
                "held": value,
                "queued": queued_with_restart("disk-waiter", waiting, held),
            }
            checked(
                "pending_application_disk_blocks_builder_admission_and_survives_controller_restart"
            )
            release_application("disk-holder", held)
            session.wait(lambda: (faults / "builder_preparation.reached").exists())
            barrier_processes.append(marker("builder_preparation")["process"])
            (faults / "builder_preparation").unlink()
            evidence["disk_waiter"]["ready"] = ready("disk-waiter")
            checked(
                "termination_of_unallocated_application_releases_disk_for_same_queued_builder"
            )

            memory(1407)
            held, value = held_application("memory-holder")
            waiting, _, _ = begin_variant("memory-waiter", 2)
            evidence["memory_waiter"] = {
                "held": value,
                "queued": queued_with_restart("memory-waiter", waiting, held),
            }
            checked(
                "pending_application_memory_blocks_builder_admission_and_survives_controller_restart"
            )
            release_application("memory-holder", held)
            session.wait(lambda: (faults / "builder_preparation.reached").exists())
            barrier_processes.append(marker("builder_preparation")["process"])
            (faults / "builder_preparation").unlink()
            evidence["memory_waiter"]["ready"] = ready("memory-waiter")
            checked("termination_releases_application_memory_for_same_queued_builder")
            memory(8192)

            uncertain, request, source = begin_variant("uncertain", 3)
            session.wait(lambda: (faults / "builder_preparation.reached").exists())
            path = root / "preparations" / uncertain["id"]
            guard = json.loads((path / "guard.json").read_bytes())
            barrier_processes.append(guard["worker"])
            session.crash_daemon()
            kill(guard["owner"])
            (faults / "builder_preparation").unlink()
            session.start()
            unknown = session.wait(
                lambda: (
                    value
                    if (value := image("uncertain"))["state"]["kind"] == "unknown"
                    else None
                )
            )
            free = os.statvfs(root).f_bavail * os.statvfs(root).f_frsize
            disk_failure = rejected(
                "unknown-disk", free // MIB - 512 - 16, "writable disk capacity"
            )
            memory(1407)
            memory_failure = rejected("unknown-memory", 64, "host memory")
            memory(8192)
            evidence["uncertain"] = {
                "guard": guard,
                "unknown": unknown,
                "disk_failure": disk_failure,
                "memory_failure": memory_failure,
            }
            checked(
                "lost_guard_retains_both_memory_and_disk_promises_for_unknown_builder"
            )
            replay = session.execute(
                "image",
                "import",
                source,
                "--name",
                "uncertain",
                "--request-id",
                request,
                expected=1,
            )
            assert "preparation lifetime guard disappeared" in replay.stderr, (
                replay.stderr
            )
            assert image("uncertain")["id"] == uncertain["id"]
            checked("unknown_request_replay_does_not_discard_its_resource_ownership")

            # An unknown builder must also retain its promise against artifact
            # writers outside the ordinary application-creation path.
            disk = os.statvfs(root)
            used = (disk.f_blocks - disk.f_bfree) * disk.f_frsize
            target_free = ((reservation + MIB - 1) // MIB + 896) * MIB
            subprocess.run(
                [
                    "mount",
                    "-t",
                    "tmpfs",
                    "-o",
                    f"remount,size={used + target_free}",
                    "tmpfs",
                    str(storage),
                ],
                check=True,
            )
            try:
                free = os.statvfs(root).f_bavail * os.statvfs(root).f_frsize
                assert 1024 * MIB <= free < reservation + 1024 * MIB
                result = reject_upload(512 * MIB, 507)
                assert "disk capacity" in result["body"]["error"]
                evidence["uncertain"]["upload_rejection"] = dict(
                    result, free_bytes=free, builder_reserved_bytes=reservation
                )
                checked(
                    "unknown_builder_disk_promise_blocks_artifact_upload_before_staging"
                )
            finally:
                subprocess.run(
                    [
                        "mount",
                        "-t",
                        "tmpfs",
                        "-o",
                        "remount,size=5120m",
                        "tmpfs",
                        str(storage),
                    ],
                    check=True,
                )

            config_path, saved = path / "config.json", path / "config.saved"
            config_path.rename(saved)
            try:
                request_body = {
                    "request_id": str(uuid.uuid4()),
                    "spec": dict(spec, name="unreadable-budget"),
                }
                created = post("/v1/instances", request_body)
                value = session.wait(
                    lambda: (
                        value
                        if (value := session.inspect("unreadable-budget"))["observed"][
                            "kind"
                        ]
                        == "failed"
                        else None
                    )
                )
                assert (
                    value["observed"]["stage"] == "admission"
                    and "reservations are unavailable" in value["observed"]["reason"]
                ), value
                assert not (root / "instances" / value["id"] / "private.ext4").exists()
                repeated = post("/v1/instances", request_body)
                assert (
                    repeated["instance"]["id"],
                    repeated["instance"]["attempt"],
                    repeated["operation"]["id"],
                ) == (
                    created["instance"]["id"],
                    created["instance"]["attempt"],
                    created["operation"]["id"],
                ), (created, repeated)
                assert repeated["instance"]["observed"]["kind"] == "failed"
                evidence["unreadable_budget"] = {
                    "creation": created,
                    "failed": value,
                    "repeated": repeated,
                }
                result = reject_upload(MIB, 503)
                assert "reservations are unavailable" in result["body"]["error"], result
                evidence["unreadable_budget"]["upload_rejection"] = result
                checked(
                    "unreadable_builder_owner_blocks_uploads_without_creating_a_cache_writer"
                )
                replay = session.execute(
                    "image",
                    "import",
                    source,
                    "--name",
                    "uncertain",
                    "--request-id",
                    request,
                    expected=1,
                )
                assert "preparation lifetime guard disappeared" in replay.stderr, (
                    replay.stderr
                )
                assert image("uncertain")["id"] == uncertain["id"]
                evidence["unreadable_budget"]["cached_source_replay"] = replay.stderr
                checked(
                    "cached_source_request_replay_remains_available_with_unreadable_resource_ownership"
                )
                assert (
                    session.command("exec", "other", "--", "/bin/echo", "responsive")
                    == "responsive\n"
                )
                session.command("stop", "other")
            finally:
                saved.rename(config_path)
            checked(
                "unreadable_resource_owner_blocks_new_admission_but_allows_existing_exec_and_stop"
            )
            session.command("start", "other")
            assert (
                session.command("exec", "other", "--", "/bin/echo", "restored")
                == "restored\n"
            )
            checked(
                "restoring_owner_metadata_allows_retained_instance_start_with_reservations_intact"
            )
            report["fixture_removed_after_confirming_recorded_process_death"] = True
            report["product_collected_unknown_operation"] = False
            report["result"] = "diagnostic_pass"
    except Exception:  # noqa: BLE001 - retain acceptance and cleanup failure evidence
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        # Every large candidate is stopped at the pre-allocation barrier first.
        for record in barrier_processes:
            kill(record)
        for flag in faults.iterdir():
            if flag.suffix != ".reached":
                flag.unlink()
        for client in clients:
            if client.poll() is None:
                client.kill()
            client.wait(timeout=10)
        try:
            for instance in json.loads(session.command("ps", "--json")):
                session.command("stop", instance["id"])
                session.command("rm", instance["id"])
        except Exception:  # noqa: BLE001 - retain acceptance and cleanup failure evidence
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        try:
            records = observer.stop()
            report["observed_processes"] = records
            until = time.monotonic() + 10
            while (
                any(process(record) for record in records) and time.monotonic() < until
            ):
                time.sleep(0.05)
            if any(process(record) for record in records):
                raise RuntimeError("admission fixture process remains live")
        except Exception:  # noqa: BLE001 - retain acceptance and cleanup failure evidence
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        clean = report["result"] in ("diagnostic_pass", "reproduced")
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
    return 0 if report["result"] in ("diagnostic_pass", "reproduced") else 1


if __name__ == "__main__":
    sys.exit(main())
