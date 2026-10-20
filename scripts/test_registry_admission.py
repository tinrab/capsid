#!/usr/bin/env python3
"""Qualify registry acquisition against managed VM budgets in a private namespace."""

import argparse
import gzip
import hashlib
import io
import json
import os
import shutil
import socket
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
from registry_fixture import RegistryFixture, encode
from registry_fixture import identity as blob_identity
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
        if available < 3 * 1024 * 1024:
            print(
                "BLOCKED: registry fixture needs 3 GiB available host RAM",
                file=sys.stderr,
            )
            return 77
        namespace = Path(scratch.mkdtemp(prefix="c-reg-", default_dir="/var/tmp"))
        outer = {kind: os.readlink(f"/proc/self/ns/{kind}") for kind in ("mnt", "user")}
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
            env=dict(os.environ, CELL_REGISTRY_OUTER_NAMESPACES=json.dumps(outer)),
        )
        if result.returncode == 0:
            shutil.rmtree(namespace)
        return result.returncode
    outer = json.loads(os.environ.pop("CELL_REGISTRY_OUTER_NAMESPACES"))
    inner = {kind: os.readlink(f"/proc/self/ns/{kind}") for kind in ("mnt", "user")}
    if os.geteuid() != 0 or any(outer[kind] == inner[kind] for kind in ("mnt", "user")):
        raise RuntimeError(
            "private user and mount namespaces required before mount operations"
        )
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    subprocess.run(["mount", "--make-rprivate", "/"], check=True)
    storage = args.namespace_root / "storage"
    storage.mkdir(mode=0o700)
    subprocess.run(
        ["mount", "-t", "tmpfs", "-o", "size=5120m,mode=700", "tmpfs", str(storage)],
        check=True,
    )
    root = storage / "node"
    root.mkdir(mode=0o700)
    fixture = RegistryFixture(
        REPO / "fixtures/oci/hello", REPO / "fixtures/oci/nonroot"
    )
    session = CliSession(
        args.cell,
        root,
        args.report_dir,
        True,
        args.assets,
        daemon_args=("--registry-http-loopback", fixture.authority),
    )
    observer = NodeObserver(session)
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    checks, evidence, extra, clients = [], {}, [], []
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
        "fixture_sha256": digest(REPO / "scripts/registry_fixture.py"),
        "baseline": args.baseline,
        "namespaces": {"outer": outer, "inner": inner},
    }
    for source, name in [
        (Path(__file__), "driver.py"),
        (REPO / "scripts/node_observer.py", "observer.py"),
        (REPO / "scripts/registry_fixture.py", "registry_fixture.py"),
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

    def post(path, body):
        connection = session.send(path, body)
        try:
            response = connection.getresponse()
            data = response.read()
            assert response.status == 200, (response.status, data)
            return json.loads(data)
        finally:
            connection.close()

    def pull(identity):
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request("GET", f"/v1/image-pulls/{identity}")
            response = connection.getresponse()
            body = response.read()
            assert response.status == 200, (response.status, body)
            return json.loads(body)
        finally:
            connection.close()

    def capacity(free_mib):
        disk = os.statvfs(root)
        used = (disk.f_blocks - disk.f_bfree) * disk.f_frsize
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
        disk = os.statvfs(root)
        return disk.f_bavail * disk.f_frsize

    def memory(mib):
        with counters.open("w") as stream:
            stream.write(f"MemTotal: {mib * 1024} kB\nMemAvailable: {mib * 1024} kB\n")
            stream.flush()
            os.fsync(stream.fileno())

    def candidate(name, writable=32):
        return post(
            "/v1/instances",
            {
                "request_id": str(uuid.uuid4()),
                "spec": dict(
                    spec,
                    name=name,
                    resources=dict(spec["resources"], writable_mib=writable),
                ),
            },
        )["instance"]

    def rejected(name, writable, cause):
        candidate(name, writable)
        value = session.wait(
            lambda: (
                current
                if (current := session.inspect(name))["observed"]["kind"] == "failed"
                else None
            )
        )
        assert (
            value["observed"]["stage"] == "admission"
            and cause in value["observed"]["reason"]
        ), value
        assert not (root / "instances" / value["id"] / "private.ext4").exists()
        session.command("rm", name)
        return value

    def upload_rejected():
        transfer = str(uuid.uuid4())
        connection = UnixHTTP(session.socket_path)
        try:
            connection.putrequest("PUT", "/v1/artifacts/" + "4" * 64)
            connection.putheader("Content-Length", str(512 * MIB))
            connection.putheader("X-Cell-Transfer", transfer)
            connection.endheaders()
            response = connection.getresponse()
            data = response.read()
            assert response.status == 507 and b"disk capacity" in data, (
                response.status,
                data,
            )
            for path in (root / "cache/leases").glob("*/record.json"):
                assert json.loads(path.read_bytes())["transfer"] != transfer
            return {"status": response.status, "body": json.loads(data)}
        finally:
            connection.close()

    def active_threads():
        result = []
        for path in Path(f"/proc/{session.daemon.pid}/task").glob("*/comm"):
            try:
                if path.read_text().strip() == "cell-registry":
                    fields = (
                        (path.parent / "stat").read_text().rsplit(")", 1)[1].split()
                    )
                    result.append(
                        {
                            "tid": int(path.parent.name),
                            "start_ticks": int(fields[19]),
                            "owner_pid": session.daemon.pid,
                        }
                    )
            except FileNotFoundError:
                pass
        return result

    def source_marker(identity, name="pull_resolved"):
        return faults / f"{name}-{identity}"

    def wait_marker(marker):
        session.wait(marker.with_suffix(".reached").exists, timeout=25)
        return json.loads(marker.with_suffix(".reached").read_bytes())

    def ready(identity):
        def state():
            value = pull(identity)
            assert value["state"]["kind"] != "failed", value
            return value if value["state"]["kind"] == "ready" else None

        return session.wait(state, timeout=75)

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
        flag = faults / "supervisor_preparation"
        flag.touch(mode=0o600)
        disk = os.statvfs(root)
        free = disk.f_bavail * disk.f_frsize
        writable = free // MIB - 512 - 64
        assert writable > 2048 and (writable + 512) * MIB <= free
        current = post(
            "/v1/instances",
            {
                "request_id": str(uuid.uuid4()),
                "spec": dict(
                    spec,
                    name="pending",
                    resources=dict(spec["resources"], writable_mib=writable),
                ),
            },
        )["instance"]
        session.wait(flag.with_suffix(".reached").exists)
        marker = json.loads(flag.with_suffix(".reached").read_bytes())
        extra.append(marker["process"])
        assert not (root / "instances" / current["id"] / "private.ext4").exists()
        identity = str(uuid.uuid4())
        flag = source_marker(identity)
        flag.touch(mode=0o600)
        reference = fixture.authority + "/test/app:latest"
        initial = post(
            "/v1/image-pulls", {"request_id": identity, "reference": reference}
        )
        evidence["overlap"] = {
            "instance": current,
            "supervisor": marker,
            "free_bytes": free,
            "application_pending_bytes": writable * MIB,
            "acquisition_bytes": 2048 * MIB,
            "pull": initial,
        }
        if args.baseline:

            def resolved():
                value = pull(identity)
                assert value["state"]["kind"] != "failed", value
                return flag.with_suffix(".reached").exists()

            session.wait(resolved, timeout=25)
            observed = pull(identity)
            assert (
                observed["state"]["kind"] == "transferring"
                and observed["selection"] is not None
            ), observed
            evidence["overlap"]["admitted"] = observed
            evidence["overlap"]["registry_paths"] = [
                item["path"] for item in fixture.records
            ]
            assert fixture.records
            checked(
                "baseline_starts_registry_acquisition_in_space_already_promised_to_an_application"
            )
            report["result"] = "reproduced"
        else:
            until = time.monotonic() + 1
            while time.monotonic() < until:
                observed = pull(identity)
                assert (
                    observed["state"]["kind"] == "queued"
                    and observed["selection"] is None
                ), observed
                time.sleep(0.05)
            assert not fixture.records and not flag.with_suffix(".reached").exists()
            evidence["overlap"]["queued"] = observed
            checked(
                "pending_application_disk_keeps_registry_acquisition_queued_before_network_io"
            )
            session.crash_daemon()
            session.start()
            observed = pull(identity)
            assert (
                observed["state"]["kind"] == "queued" and observed["selection"] is None
            )
            assert not fixture.records and process(marker["process"])
            checked(
                "queued_pull_retains_request_and_application_budget_across_controller_restart"
            )
            kill(marker["process"])
            (faults / "supervisor_preparation").unlink()
            session.command("stop", "pending")
            session.command("rm", "pending")
            wait_marker(flag)
            selected = pull(identity)
            assert selected["state"]["kind"] == "transferring"
            assert str(selected["selection"]["manifest"]) == fixture.primary, selected
            evidence["admitted"] = selected
            threads = active_threads()
            assert len(threads) == 1, threads
            evidence["admitted_threads"] = threads
            checked("released_application_capacity_admits_the_same_registry_request")

            disk = os.statvfs(root)
            free = disk.f_bavail * disk.f_frsize
            rejected_app = rejected(
                "acquisition-disk", free // MIB - 512 - 64, "writable disk capacity"
            )
            evidence["acquisition_rejects_app"] = {
                "free_bytes": free,
                "instance": rejected_app,
            }
            checked("active_acquisition_disk_promise_blocks_a_competing_application")
            free = capacity(2816)
            evidence["acquisition_rejects_upload"] = dict(
                upload_rejected(), free_bytes=free
            )
            checked("artifact_upload_cannot_consume_an_active_registry_promise")

            second = str(uuid.uuid4())
            second_flag = source_marker(second)
            second_flag.touch(mode=0o600)
            post(
                "/v1/image-pulls",
                {
                    "request_id": second,
                    "reference": fixture.authority + "/test/app:index",
                },
            )
            paths_before = len(fixture.records)
            until = time.monotonic() + 0.5
            while time.monotonic() < until:
                assert pull(second)["state"]["kind"] == "queued"
                assert len(fixture.records) == paths_before
                time.sleep(0.05)
            evidence["second_waiter"] = pull(second)
            checked("registry_acquisitions_share_disk_promises_with_each_other")

            # Give the local builder a different transport identity so it
            # cannot accidentally protect the registry archive in the pin test.
            builder_source = root / "builder-source.tar"
            with (
                tarfile.open(REPO / "fixtures/oci/hello.oci.tar") as source,
                tarfile.open(
                    builder_source, "w", format=tarfile.USTAR_FORMAT
                ) as target,
            ):
                for member in source:
                    member.mtime += 123
                    target.addfile(
                        member, source.extractfile(member) if member.isfile() else None
                    )
            evidence["builder_source_sha256"] = digest(builder_source)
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
                        str(builder_source),
                        "--name",
                        "builder-wait",
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=stdout,
                    stderr=stderr,
                    env=session.environment,
                )
            clients.append(child)

            def builder():
                return next(
                    (
                        item["preparation"]
                        for item in json.loads(session.command("image", "ls", "--json"))
                        if item["name"] == "builder-wait"
                    ),
                    None,
                )

            builder_job = session.wait(builder, timeout=25)
            assert builder_job["state"]["kind"] == "queued", builder_job
            assert not (
                root / "preparations" / builder_job["id"] / "guard.json"
            ).exists()
            evidence["builder_waiter"] = builder_job
            checked("image_builder_admission_counts_active_registry_disk_reservations")

            counters = args.namespace_root / "meminfo"
            counters.write_text("MemTotal: 8388608 kB\nMemAvailable: 8388608 kB\n")
            subprocess.run(
                ["mount", "--bind", str(counters), "/proc/meminfo"], check=True
            )
            memory(1279)
            evidence["memory_failure"] = rejected(
                "acquisition-memory", 32, "host memory"
            )
            memory(1280)
            candidate("memory-edge")
            value = session.wait(
                lambda: (
                    value
                    if (value := session.inspect("memory-edge"))["observed"]["kind"]
                    == "running"
                    else None
                ),
                timeout=25,
            )
            assert (
                session.command("exec", "memory-edge", "--", "/bin/echo", "works")
                == "works\n"
            )
            evidence["memory_edge"] = value
            session.command("stop", "memory-edge")
            session.command("rm", "memory-edge")
            checked(
                "acquisition_memory_participates_in_the_inclusive_application_admission_boundary"
            )
            memory(1279)
            free = capacity(4672)
            until = time.monotonic() + 0.5
            while time.monotonic() < until:
                assert pull(second)["state"]["kind"] == "queued"
                assert len(fixture.records) == paths_before
                time.sleep(0.05)
            evidence["second_memory_waiter"] = {
                "pull": pull(second),
                "free_bytes": free,
                "mem_total_mib": 1279,
            }
            memory(1280)
            wait_marker(second_flag)
            assert len(active_threads()) == 2
            evidence["two_threads"] = active_threads()
            checked(
                "second_acquisition_waits_for_memory_then_uses_the_exact_capacity_boundary"
            )
            memory(8192)
            assert (
                session.command("exec", "other", "--", "/bin/echo", "responsive")
                == "responsive\n"
            )
            checked("existing_vm_and_control_stay_responsive_during_registry_waits")

            finishing = source_marker(identity, "pull_worker_finishing")
            finishing.touch(mode=0o600)
            flag.unlink()
            wait_marker(finishing)
            value = pull(identity)
            assert (
                value["state"]["kind"] == "transferring"
                and value["archive"] is None
                and value["preparation"] is None
            ), value
            assert len(active_threads()) == 2
            evidence["finishing"] = {"pull": value, "threads": active_threads()}
            assert builder()["state"]["kind"] == "queued"
            checked(
                "acquired_event_does_not_release_registry_ownership_before_actual_thread_end"
            )

            selected_objects = {
                item["digest"]
                for job in (selected, pull(second))
                for item in job["selection"]["objects"]
            }
            selected_objects.update(
                job["selection"]["plan"]["digest"] for job in (selected, pull(second))
            )
            archives = []
            for record in (root / "cache/leases").glob("*/record.json"):
                data = json.loads(record.read_bytes())
                if (
                    data["state"]["kind"] == "writing"
                    and data["state"]["writer"] == "preparation"
                ):
                    archives.extend(
                        item
                        for item in data["objects"]
                        if item["digest"] not in selected_objects
                    )
            assert len(archives) == 1, archives
            assert archives[0]["digest"] != builder_job["request"]["archive"], (
                "archive pin test has another durable root"
            )
            archive = root / "artifacts" / archives[0]["digest"].split(":", 1)[1]
            assert archive.exists()
            session.command("image", "prune", "--all", "--json")
            assert archive.exists()
            evidence["finishing"]["archive_pin"] = archives[0]
            checked(
                "uncommitted_registry_archive_retains_cache_protection_until_handoff"
            )

            committed = {key: pull(key)["selection"] for key in (identity, second)}
            fixture.selected = fixture.other
            before_restart = len(
                [item for item in fixture.records if "/manifests/" in item["path"]]
            )
            session.daemon.terminate()
            time.sleep(0.2)
            assert session.daemon.poll() is None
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
                "competing_stderr": competing.stderr,
                "threads": active_threads(),
            }
            finishing.unlink()
            second_flag.unlink()
            session.daemon.wait(timeout=20)
            session.start()
            checked(
                "graceful_controller_shutdown_keeps_exclusive_state_until_registry_threads_end"
            )
            first_ready = ready(identity)
            second_ready = ready(second)
            assert (
                first_ready["selection"] == committed[identity]
                and second_ready["selection"] == committed[second]
            )
            assert (
                len([item for item in fixture.records if "/manifests/" in item["path"]])
                == before_restart
            )
            evidence["resumed"] = {
                "first": first_ready,
                "second": second_ready,
                "manifest_requests": before_restart,
            }
            checked(
                "restart_reuses_committed_registry_selections_without_resolving_a_moved_tag"
            )
            child.wait(timeout=15)
            assert builder()["state"]["kind"] == "ready"
            checked(
                "completed_registry_threads_release_capacity_for_the_original_queued_builder"
            )
            assert (
                session.command(
                    "run",
                    "--name",
                    "pulled-app",
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    32,
                    reference,
                )
                == "works\n"
            )
            session.command("rm", "pulled-app")
            assert (
                session.command("exec", "other", "--", "/bin/echo", "survived")
                == "survived\n"
            )
            assert not active_threads()
            checked(
                "resumed_registry_content_runs_in_a_real_vm_and_leaves_no_acquisition_threads"
            )

            # Exercise cancellation during an actual pending network read,
            # including a partial layer that must not become a CAS object.
            # Both standard layouts share their layer bytes. Append a valid,
            # unique layer instead of relying on a configuration-only variant.
            layer_stream = io.BytesIO()
            with tarfile.open(fileobj=layer_stream, mode="w") as archive:
                data = b"registry cancellation recovery witness\n"
                member = tarfile.TarInfo("cancelled-transfer-proof")
                member.size, member.mode = len(data), 0o644
                archive.addfile(member, io.BytesIO(data))
            raw_layer = layer_stream.getvalue()
            layer_bytes = gzip.compress(raw_layer, mtime=0)
            fixture.layer = blob_identity(layer_bytes)
            fixture.blobs[fixture.layer] = layer_bytes
            manifest = json.loads(fixture.blobs[fixture.primary])
            config = json.loads(fixture.blobs[manifest["config"]["digest"]])
            config["rootfs"]["diff_ids"].append(blob_identity(raw_layer))
            config_bytes = encode(config)
            config_id = blob_identity(config_bytes)
            fixture.blobs[config_id] = config_bytes
            manifest["config"].update(digest=config_id, size=len(config_bytes))
            manifest["layers"].append(
                {
                    "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                    "digest": fixture.layer,
                    "size": len(layer_bytes),
                }
            )
            cancelled_manifest = fixture.add_manifest(manifest)
            fixture.selected = cancelled_manifest
            layer_id = fixture.layer.split(":", 1)[1]
            assert not (root / "artifacts" / layer_id).exists()
            evidence["partial_fixture"] = {
                "manifest": cancelled_manifest,
                "layer": fixture.layer,
                "raw_layer_sha256": hashlib.sha256(raw_layer).hexdigest(),
                "compressed_bytes": len(layer_bytes),
            }

            # A zero-replica service retains a real publisher without adding
            # another VM reservation. It must participate in pull admission.
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]
            definition = root / "publisher.toml"
            definition.write_text(
                'name = "source-budget-publisher"\nkind = "service"\n'
                'image = "builder-wait"\nreplicas = 0\negress = "none"\n'
                f'publish = ["127.0.0.1:{port}:8080"]\n'
                '[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n'
            )
            session.command("deploy", definition)
            memory(1055)
            fixture.mode = "stall"
            third = str(uuid.uuid4())
            paths_before = len(fixture.records)
            post("/v1/image-pulls", {"request_id": third, "reference": reference})
            until = time.monotonic() + 0.5
            while time.monotonic() < until:
                assert pull(third)["state"]["kind"] == "queued"
                assert len(fixture.records) == paths_before
                time.sleep(0.05)
            evidence["publisher_memory_waiter"] = {
                "pull": pull(third),
                "mem_total_mib": 1055,
                "publisher_mib": 32,
                "workload": json.loads(
                    session.command("workload", "inspect", "source-budget-publisher")
                ),
            }
            memory(1056)

            def partial_layer():
                value = pull(third)
                assert value["state"]["kind"] != "failed", value
                for path in (root / "cache/leases").glob(f"*/{layer_id}.tmp"):
                    if path.stat().st_size == 1:
                        return {
                            "pull": value,
                            "path": str(path.relative_to(root)),
                            "size_bytes": 1,
                        }
                return None

            partial = session.wait(partial_layer, timeout=25)
            assert partial["pull"]["selection"]["manifest"] == cancelled_manifest
            evidence["publisher_memory_waiter"]["admitted"] = partial["pull"]
            checked(
                "registry_admission_counts_service_publication_memory_at_the_exact_boundary"
            )
            began = time.monotonic()
            session.daemon.terminate()
            session.daemon.wait(timeout=5)
            elapsed = time.monotonic() - began
            assert elapsed < 1.5, elapsed
            assert not (root / "artifacts" / layer_id).exists()
            evidence["cancelled_network_read"] = {
                "partial": partial,
                "shutdown_seconds": elapsed,
            }
            checked(
                "shutdown_cancels_pending_network_io_and_never_publishes_a_partial_layer"
            )
            fixture.mode = "normal"
            fixture.selected = fixture.primary
            memory(8192)
            session.start()
            third_ready = ready(third)
            assert third_ready["selection"] == partial["pull"]["selection"]
            assert third_ready["selection"]["manifest"] == cancelled_manifest
            assert (root / "artifacts" / layer_id).exists()
            assert (
                session.command(
                    "run",
                    "--name",
                    "partial-recovery",
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    32,
                    reference,
                )
                == "works\n"
            )
            session.command("rm", "partial-recovery")
            session.command("workload", "rm", "source-budget-publisher")
            evidence["cancelled_network_read"]["ready"] = third_ready
            checked(
                "partial_download_recovery_preserves_selection_across_another_tag_change"
            )
            report["result"] = "diagnostic_pass"
    except Exception:  # noqa: BLE001 - preserve acceptance failure evidence
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        # This fixture can retain pending acquisitions. Teardown is external,
        # after actual controller death, and does not claim product collection.
        if session.daemon is not None and session.daemon.poll() is None:
            session.crash_daemon()
        for child in clients:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)
        records = observer.stop()
        records = {
            (item["pid"], item["start_ticks"]): item for item in [*records, *extra]
        }
        for record in records.values():
            kill(record)
        fixture.close()
        report["observed_processes"] = list(records.values())
        if any(process(item) for item in records.values()):
            report["cleanup_error"] = "recorded node process remains live"
            report["result"] = "failed"
        report["fixture_cleanup"] = (
            "external owned-fixture removal after recorded processes end; not product acquisition cleanup"
        )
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
