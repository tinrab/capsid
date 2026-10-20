#!/usr/bin/env python3
"""Qualify artifact staging against VM promises in an owned mount namespace."""

import argparse
import hashlib
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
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
    parser.add_argument("--baseline", action="store_true")
    parser.add_argument("--allocation-timeout", action="store_true")
    parser.add_argument(
        "--archive", type=Path, default=REPO / "fixtures/oci/hello.oci.tar"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--namespace-root", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if reason := prerequisites(True):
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
        if available < 2 * 1024 * 1024:
            print("BLOCKED: fixture requires 2 GiB available host RAM", file=sys.stderr)
            return 77
        namespace = Path(scratch.mkdtemp(prefix="c-up-", default_dir="/var/tmp"))
        outer = {name: os.readlink(f"/proc/self/ns/{name}") for name in ("mnt", "user")}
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
            env=dict(os.environ, CELL_UPLOAD_OUTER_NAMESPACES=json.dumps(outer)),
        )
        if result.returncode == 0:
            shutil.rmtree(namespace)
        return result.returncode
    outer = json.loads(os.environ.pop("CELL_UPLOAD_OUTER_NAMESPACES"))
    inner = {name: os.readlink(f"/proc/self/ns/{name}") for name in ("mnt", "user")}
    if os.geteuid() != 0 or any(inner[name] == outer[name] for name in ("mnt", "user")):
        raise RuntimeError(
            "private user and mount namespaces are required before mounting"
        )
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    subprocess.run(["mount", "--make-rprivate", "/"], check=True)
    storage = args.namespace_root / "storage"
    storage.mkdir(mode=0o700)
    subprocess.run(
        ["mount", "-t", "tmpfs", "-o", "size=4096m,mode=700", "tmpfs", str(storage)],
        check=True,
    )
    root = storage / "node"
    root.mkdir(mode=0o700)
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    session = CliSession(args.cell, root, args.report_dir, True, args.assets)
    observer = NodeObserver(session)
    checks, evidence, extra, sockets, clients = [], {}, [], [], []
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "evidence": evidence,
        "cell_sha256": digest(session.cell),
        "probe_sha256": digest(args.probe),
        "assets_sha256": digest(args.assets),
        "prepared_sha256": digest(args.prepared),
        "driver_sha256": digest(Path(__file__)),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "archive_sha256": digest(args.archive),
        "allocation_timeout": args.allocation_timeout,
        "baseline": args.baseline,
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

    def kill(record):
        subprocess.run(
            [str(args.probe), "kill", str(record["pid"]), str(record["start_ticks"])],
            check=True,
            capture_output=True,
            timeout=5,
        )

    def capacity(free_mib):
        status = os.statvfs(root)
        used = (status.f_blocks - status.f_bfree) * status.f_frsize
        subprocess.run(
            [
                "mount",
                "-t",
                "tmpfs",
                "-o",
                f"remount,size={used + free_mib * MIB}",
                "tmpfs",
                str(storage),
            ],
            check=True,
        )
        status = os.statvfs(root)
        return status.f_bavail * status.f_frsize

    def post(path, body):
        connection = session.send(path, body)
        try:
            response = connection.getresponse()
            body = response.read()
            assert response.status == 200, (response.status, body)
            return json.loads(body)
        finally:
            connection.close()

    def held(name, writable=256):
        flag = faults / "supervisor_preparation"
        flag.with_suffix(".reached").unlink(missing_ok=True)
        flag.touch(mode=0o600)
        candidate = dict(
            spec, name=name, resources=dict(spec["resources"], writable_mib=writable)
        )
        current = post(
            "/v1/instances", {"request_id": str(uuid.uuid4()), "spec": candidate}
        )["instance"]
        session.wait(flag.with_suffix(".reached").exists)
        owner = json.loads(flag.with_suffix(".reached").read_bytes())["process"]
        extra.append(owner)
        assert not (root / "instances" / current["id"] / "private.ext4").exists()
        return current, owner

    def release(name, owner):
        kill(owner)
        session.wait(lambda: not process(owner))
        (faults / "supervisor_preparation").unlink(missing_ok=True)
        session.command("stop", name)
        session.command("rm", name)

    def upload(length=512 * MIB, content_id="1" * 64):
        transfer = str(uuid.uuid4())
        stream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stream.settimeout(5)
        stream.connect(str(session.socket_path))
        stream.sendall(
            (
                f"PUT /v1/artifacts/{content_id} HTTP/1.1\r\nHost: cell\r\n"
                f"Content-Length: {length}\r\nx-cell-transfer: {transfer}\r\nConnection: close\r\n\r\n"
            ).encode()
            + b"x"
        )
        sockets.append(stream)
        return stream, transfer

    def lease(transfer):
        for path in (root / "cache/leases").glob("*/record.json"):
            value = json.loads(path.read_bytes())
            if value["transfer"] == transfer:
                staged = list(path.parent.glob("*.tmp"))
                return {
                    "record": value,
                    "directory": str(path.parent.relative_to(root)),
                    "staging": [
                        {
                            "path": str(item.relative_to(root)),
                            "bytes": item.stat().st_size,
                            "allocated_bytes": item.stat().st_blocks * 512,
                        }
                        for item in staged
                    ],
                }
        return None

    def response(stream, status):
        reply = http.client.HTTPResponse(stream)
        reply.begin()
        body = reply.read()
        assert reply.status == status, (reply.status, body)
        return json.loads(body)

    def rejected(name, writable=256):
        candidate = dict(
            spec, name=name, resources=dict(spec["resources"], writable_mib=writable)
        )
        post("/v1/instances", {"request_id": str(uuid.uuid4()), "spec": candidate})
        value = session.wait(
            lambda: (
                current
                if (current := session.inspect(name))["observed"]["kind"] == "failed"
                else None
            )
        )
        assert (
            value["observed"]["stage"] == "admission"
            and "disk capacity" in value["observed"]["reason"]
        ), value
        assert not (root / "instances" / value["id"] / "private.ext4").exists()
        session.command("rm", name)
        return value

    def started(name, writable=32, upload_stream=None):
        candidate = dict(
            spec, name=name, resources=dict(spec["resources"], writable_mib=writable)
        )
        post("/v1/instances", {"request_id": str(uuid.uuid4()), "spec": candidate})
        last_poke = time.monotonic()

        def running():
            nonlocal last_poke
            if upload_stream is not None and time.monotonic() - last_poke > 2:
                upload_stream.sendall(b"x")
                last_poke = time.monotonic()
            current = session.inspect(name)
            assert current["observed"]["kind"] != "failed", current
            return current if current["observed"]["kind"] == "running" else None

        value = session.wait(running, timeout=25)
        assert session.command("exec", name, "--", "/bin/echo", "works") == "works\n"
        session.command("stop", name)
        session.command("rm", name)
        return value

    def refused_upload():
        stream, transfer = upload()
        result = response(stream, 507)
        assert "disk capacity" in result["error"], result
        assert lease(transfer) is None
        stream.close()
        return result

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
            32,
        )
        other = session.inspect("other")
        spec = other["spec"]
        current, owner = held("pending")
        free = capacity(1100)
        assert (512 + 512) * MIB <= free < (512 + 512 + 256) * MIB
        stream, transfer = upload()
        if args.baseline:
            staged = session.wait(
                lambda: (
                    value if (value := lease(transfer)) and value["staging"] else None
                )
            )
            assert process(owner)
            evidence["overlap"] = {
                "free_bytes": free,
                "upload_bytes": 512 * MIB,
                "application_pending_bytes": 256 * MIB,
                "instance": current,
                "owner": owner,
                "upload": staged,
            }
            checked(
                "baseline_admits_upload_into_capacity_already_promised_to_a_pending_application"
            )
            report["result"] = "reproduced"
        else:
            refusal = response(stream, 507)
            assert "disk capacity" in refusal["error"], refusal
            assert lease(transfer) is None
            evidence["overlap"] = {
                "free_bytes": free,
                "upload_bytes": 512 * MIB,
                "application_pending_bytes": 256 * MIB,
                "instance": current,
                "owner": owner,
                "response_status": 507,
                "response": refusal,
            }
            checked("pending_application_disk_promise_rejects_upload_before_staging")
            report["result"] = "diagnostic_pass"
        stream.close()
        session.wait(lambda: lease(transfer) is None)
        release("pending", owner)
        if not args.baseline:
            # A paused independent builder has its own full future disk budget.
            capacity(3584)
            flag = faults / "builder_preparation"
            flag.touch(mode=0o600)
            with (
                (args.report_dir / "builder.stdout").open("wb") as stdout,
                (args.report_dir / "builder.stderr").open("wb") as stderr,
            ):
                child = subprocess.Popen(
                    [
                        str(session.cell),
                        "--socket",
                        str(session.socket_path),
                        "image",
                        "import",
                        str(args.archive),
                        "--name",
                        "paused-builder",
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=stdout,
                    stderr=stderr,
                    env=session.environment,
                )
            clients.append(child)
            session.wait(flag.with_suffix(".reached").exists, timeout=30)
            owner = json.loads(flag.with_suffix(".reached").read_bytes())["process"]
            extra.append(owner)
            job = json.loads(session.command("image", "inspect", "paused-builder"))[
                "preparation"
            ]
            config = json.loads(
                (root / "preparations" / job["id"] / "config.json").read_bytes()
            )
            assets = config["assets"]
            size = args.archive.stat().st_size
            promised = (
                2048 * MIB
                + size
                + max((size + MIB - 1) // MIB + 16, 32) * MIB
                + 2 * assets["kernel"]["size_bytes"]
                + assets["builder"]["size_bytes"]
                + assets["runtime"]["size_bytes"]
            )
            free = capacity((promised + MIB - 1) // MIB + 896)
            assert 1024 * MIB <= free < promised + 1024 * MIB
            result = refused_upload()
            evidence["builder"] = {
                "job": job,
                "promised_bytes": promised,
                "free_bytes": free,
                "response": result,
            }
            checked("builder_disk_promise_rejects_an_upload_that_individually_fits")
            kill(owner)
            flag.unlink()
            session.wait(
                lambda: (
                    json.loads(session.command("image", "inspect", "paused-builder"))[
                        "preparation"
                    ]["cleanup"]
                    == "resources_removed"
                ),
                timeout=30,
            )
            child.wait(timeout=10)

            capacity(1100)
            flag = faults / "upload_reserved"
            flag.with_suffix(".reached").unlink(missing_ok=True)
            flag.touch(mode=0o600)
            began = time.monotonic()
            stream, transfer = upload()
            session.wait(flag.with_suffix(".reached").exists)
            marker = json.loads(flag.with_suffix(".reached").read_bytes())
            assert marker["transfer"] == transfer
            pending = lease(transfer)
            assert pending is not None and pending["staging"] == [], pending
            evidence["pending_upload"] = {
                "transfer": transfer,
                "marker": marker,
                "lease": pending,
                "free_bytes": os.statvfs(root).f_bavail * os.statvfs(root).f_frsize,
            }
            evidence["pending_upload"]["rejected_app"] = rejected("during-upload")
            checked("unallocated_upload_promise_blocks_application_admission")
            evidence["pending_upload"]["second_upload"] = refused_upload()
            checked("simultaneous_uploads_cannot_each_spend_the_same_headroom")
            assert (
                session.command("exec", "other", "--", "/bin/echo", "responsive")
                == "responsive\n"
            )
            session.command("ps", "--json")
            checked(
                "control_and_existing_vm_remain_responsive_while_allocation_is_paused"
            )

            if args.allocation_timeout:
                stream.settimeout(130)
                timeout = response(stream, 408)
                elapsed = time.monotonic() - began
                assert (
                    119 <= elapsed <= 130 and "deadline expired" in timeout["error"]
                ), (elapsed, timeout)
                assert flag.exists() and lease(transfer) is not None
                evidence["allocation_timeout"] = {
                    "elapsed_seconds": elapsed,
                    "response": timeout,
                    "retained_lease": lease(transfer),
                }
                checked("production_120_second_deadline_includes_blocked_allocation")
                evidence["allocation_timeout"]["rejected_app"] = rejected(
                    "after-upload-timeout"
                )
                evidence["allocation_timeout"]["second_upload"] = refused_upload()
                checked(
                    "timed_out_http_handler_retains_its_still_running_allocation_promise"
                )

            stream.close()
            session.daemon.terminate()
            time.sleep(0.2)
            assert session.daemon.poll() is None, (
                "daemon released the state while allocation still ran"
            )
            competing = subprocess.run(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "daemon",
                    "--state-dir",
                    str(root),
                    "--diagnostic-unjailed",
                ],
                check=False,
                capture_output=True,
                text=True,
                timeout=10,
                env=session.environment,
            )
            assert (
                competing.returncode == 1 and "another daemon owns" in competing.stderr
            ), competing
            evidence["shutdown"] = {
                "old_daemon_pid": session.daemon.pid,
                "competing_stderr": competing.stderr,
                "lease_while_draining": lease(transfer),
            }
            checked("shutdown_keeps_node_lock_until_blocking_allocation_ends")
            flag.unlink()
            session.daemon.wait(timeout=15)
            session.start()
            session.command("image", "prune", "--all", "--json")
            session.wait(lambda: lease(transfer) is None)
            assert session.inspect("other")["attempt"] == other["attempt"]
            capacity(1100)
            evidence["after_shutdown"] = started("after-shutdown")
            checked(
                "replacement_daemon_reclaims_dead_transfer_and_admits_fresh_execution"
            )

            # Physical blocks replace, rather than add to, the future promise.
            capacity(1100)
            stream, transfer = upload()
            allocated = session.wait(
                lambda: (
                    value
                    if (value := lease(transfer))
                    and value["staging"]
                    and value["staging"][0]["allocated_bytes"] >= 512 * MIB
                    else None
                )
            )
            assert allocated["staging"][0]["bytes"] == 512 * MIB
            free = os.statvfs(root).f_bavail * os.statvfs(root).f_frsize
            assert 544 * MIB < free < 768 * MIB, free
            evidence["allocated_upload"] = {
                "lease": allocated,
                "free_bytes": free,
                "rejected_app": rejected("physically-full"),
            }
            checked(
                "preallocated_upload_blocks_are_charged_to_actual_filesystem_free_space"
            )
            evidence["allocated_upload"]["small_app"] = started(
                "still-fits", upload_stream=stream
            )
            assert lease(transfer) is not None
            checked(
                "completed_preallocation_does_not_leave_a_duplicate_future_disk_charge"
            )
            stream.close()
            session.wait(lambda: lease(transfer) is None)

            payload = b"x" * MIB
            content_id = hashlib.sha256(payload).hexdigest()
            stream, transfer = upload(MIB, content_id)
            stream.sendall(payload[1:])
            receipt = response(stream, 200)
            assert (
                receipt["artifact"] == content_id and receipt["transfer"] == transfer
            ), receipt
            stream.close()
            artifact = root / "artifacts" / content_id
            original_inode = artifact.stat().st_ino
            assert (
                artifact.stat().st_size == MIB
                and artifact.stat().st_blocks * 512 >= MIB
            )
            assert digest(artifact) == content_id
            evidence["complete_upload"] = {
                "receipt": receipt,
                "size_bytes": artifact.stat().st_size,
                "allocated_bytes": artifact.stat().st_blocks * 512,
            }
            checked(
                "fully_received_artifact_is_checksum_verified_and_atomically_published"
            )
            post(f"/v1/transfers/{transfer}/release", {})

            free = capacity(512)
            assert free < 513 * MIB
            stream, duplicate = upload(MIB, content_id)
            pinned = session.wait(lambda: lease(duplicate))
            assert pinned["staging"] == [], pinned
            stream.sendall(payload[1:])
            duplicate_receipt = response(stream, 200)
            stream.close()
            assert (
                artifact.stat().st_ino == original_inode
                and digest(artifact) == content_id
            )
            evidence["duplicate"] = {
                "pin": pinned,
                "free_bytes": free,
                "receipt": duplicate_receipt,
            }
            post(f"/v1/transfers/{duplicate}/release", {})
            checked(
                "cached_content_is_verified_without_staging_even_when_another_copy_would_not_fit"
            )

            stream, changed = upload(MIB, content_id)
            stream.sendall(b"y" * (MIB - 1))
            invalid = response(stream, 422)
            assert "checksum mismatch" in invalid["error"], invalid
            stream.close()
            session.wait(lambda: lease(changed) is None)
            assert (
                artifact.stat().st_ino == original_inode
                and digest(artifact) == content_id
            )
            evidence["changed_duplicate"] = invalid
            checked(
                "cached_content_still_rejects_incoming_bytes_with_the_wrong_checksum"
            )
            capacity(1100)

            stream, failed_transfer = upload(MIB, "0" * 64)
            stream.sendall(payload[1:])
            invalid = response(stream, 422)
            assert "checksum mismatch" in invalid["error"], invalid
            stream.close()
            session.wait(lambda: lease(failed_transfer) is None)
            assert not (root / "artifacts" / ("0" * 64)).exists()
            evidence["checksum_failure"] = invalid
            checked(
                "checksum_failure_collects_staging_and_never_publishes_partial_content"
            )

            # Losing the controller kills its allocation task too. Startup may
            # release a future promise only after actual process termination.
            flag.with_suffix(".reached").unlink(missing_ok=True)
            flag.touch(mode=0o600)
            capacity(1100)
            stream, transfer = upload()
            session.wait(flag.with_suffix(".reached").exists)
            evidence["crash"] = {
                "lease": lease(transfer),
                "daemon_pid": session.daemon.pid,
            }
            session.crash_daemon()
            flag.unlink()
            stream.close()
            session.start()
            session.command("image", "prune", "--all", "--json")
            session.wait(lambda: lease(transfer) is None)
            evidence["crash"]["fresh"] = started("after-crash")
            checked(
                "confirmed_daemon_death_releases_unallocated_upload_promises_on_restart"
            )
        assert (
            session.command("exec", "other", "--", "/bin/echo", "responsive")
            == "responsive\n"
        )
        session.command("stop", "other")
        session.command("rm", "other")
    except Exception:  # noqa: BLE001 - retain acceptance failure evidence
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
        report["result"] = "failed"
    finally:
        for stream in sockets:
            stream.close()
        for child in clients:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)
        for flag in faults.glob("*"):
            flag.unlink(missing_ok=True)
        for record in extra:
            kill(record)
        try:
            if session.daemon is None or session.daemon.poll() is not None:
                session.start()
            for current in json.loads(session.command("ps", "--json")):
                session.command("stop", current["id"])
                session.command("rm", current["id"])
        except Exception:  # noqa: BLE001 - record cleanup errors
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        try:
            records = {
                (item["pid"], item["start_ticks"]): item
                for item in [*observer.stop(), *extra]
            }
            report["observed_processes"] = list(records.values())
            if any(process(item) for item in records.values()):
                raise RuntimeError("recorded node process remains live")
        except Exception:  # noqa: BLE001 - record observer errors
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        clean = report["result"] in ("diagnostic_pass", "reproduced")
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
            subprocess.run(["umount", str(storage)], check=True)
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
