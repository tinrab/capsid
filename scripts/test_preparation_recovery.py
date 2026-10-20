#!/usr/bin/env python3
"""Interrupt actual transfer, layer application, and partial builder cleanup."""

import argparse
import gzip
import hashlib
import io
import json
import os
import re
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
from smoke import prerequisites
from test_image_inputs import MANIFEST, blob, encode, regular
from test_image_inputs import archive as transport

REPO = Path(__file__).resolve().parent.parent


def partial_source(root):
    files = {
        str(path.relative_to(REPO / "fixtures/oci/hello")): path.read_bytes()
        for path in (REPO / "fixtures/oci/hello").rglob("*")
        if path.is_file()
    }
    index = json.loads(files["index.json"])
    descriptor = index["manifests"][0]

    def document(value):
        return json.loads(files["blobs/sha256/" + value["digest"].split(":")[1]])

    manifest = document(descriptor)
    configuration = document(manifest["config"])
    expanded, payload_hash = hashlib.sha256(), hashlib.sha256()

    class Payload:
        remaining = 128 * 1024 * 1024

        def read(self, size):
            count = min(size, self.remaining)
            self.remaining -= count
            data = b"x" * count
            payload_hash.update(data)
            return data

    compressed = io.BytesIO()
    with gzip.GzipFile(
        filename="", fileobj=compressed, mode="wb", mtime=0, compresslevel=1
    ) as output:

        class Sink:
            def write(self, data):
                expanded.update(data)
                return output.write(data)

        with tarfile.open(
            fileobj=Sink(), mode="w|", format=tarfile.USTAR_FORMAT
        ) as layer:
            header, data = regular(
                "recovery-marker", b"actual layer application has started\n"
            )
            layer.addfile(header, io.BytesIO(data))
            header = tarfile.TarInfo("large-recovery-file")
            header.mode, header.size = 0o644, Payload.remaining
            layer.addfile(header, Payload())
    data = compressed.getvalue()
    identity = hashlib.sha256(data).hexdigest()
    files["blobs/sha256/" + identity] = data
    configuration["rootfs"]["diff_ids"].append("sha256:" + expanded.hexdigest())
    manifest["config"] = blob(
        files, configuration, "application/vnd.oci.image.config.v1+json"
    )
    manifest["layers"].append(
        {
            "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
            "digest": "sha256:" + identity,
            "size": len(data),
        }
    )
    index["manifests"] = [dict(descriptor, **blob(files, manifest, MANIFEST))]
    files["index.json"] = encode(index)
    archive = root / "partial.oci.tar"
    archive.write_bytes(
        transport([regular(name, data) for name, data in sorted(files.items())])
    )
    return archive, payload_hash.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument(
        "--archive", type=Path, default=REPO / "fixtures/oci/hello.oci.tar"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(True):
        print("BLOCKED:", reason, file=sys.stderr)
        return 77
    if os.geteuid() == 0:
        print(
            "BLOCKED: cleanup permission injection requires an unprivileged host identity",
            file=sys.stderr,
        )
        return 77
    assets = json.loads(args.assets.read_bytes())
    assert assets["inputs"]["umoci_wrapper"] == digest(REPO / "guest/umoci-progress")
    args.report_dir = args.report_dir.absolute()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="c-pr-", default_dir="/var/tmp"))
    tools, faults = root / "tools", root / "faults"
    tools.mkdir(mode=0o700)
    faults.mkdir(mode=0o700)
    limiter = root / "limit-enabled"
    native = shutil.which("firecracker")
    assert native is not None
    wrapper = tools / "firecracker"
    wrapper.write_text(
        f"#!{sys.executable}\nimport json, os, sys\nfrom pathlib import Path\n"
        f"if Path({str(limiter)!r}).exists() and '--config-file' in sys.argv:\n"
        " index = sys.argv.index('--config-file') + 1; p = Path(sys.argv[index]); config = json.loads(p.read_bytes())\n"
        " for drive in config['drives']:\n"
        "  if drive['drive_id'] == 'work':\n"
        "   drive['rate_limiter'] = {'bandwidth': {'size': 1048576, 'one_time_burst': 67108864, 'refill_time': 1000}}\n"
        " limited = p.with_name('recovery-config.json'); limited.write_text(json.dumps(config)); sys.argv[index] = str(limited)\n"
        f"os.execv({native!r}, [{native!r}, *sys.argv[1:]])\n"
    )
    wrapper.chmod(0o700)
    original_path = os.environ["PATH"]
    os.environ["PATH"] = str(tools) + os.pathsep + original_path
    session = CliSession(args.cell, root, args.report_dir, True, args.assets)
    observer = NodeObserver(session)
    clients, streams, protected = [], [], []
    checks, evidence = [], {}
    report = {
        "result": "failed",
        "checks": checks,
        "evidence": evidence,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "probe_sha256": digest(args.probe),
        "assets_sha256": digest(args.assets),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "unpacker_wrapper_sha256": digest(REPO / "guest/umoci-progress"),
        "archive_sha256": digest(args.archive),
        "guest_assets": assets,
    }
    for source, name in (
        (Path(__file__), "driver.py"),
        (wrapper, "firecracker-wrapper.py"),
        (REPO / "guest/umoci-progress", "umoci-progress"),
    ):
        (args.report_dir / name).write_bytes(source.read_bytes())

    def checked(label):
        checks.append(label)
        print("PASS:", label, flush=True)

    def image(name):
        return json.loads(session.command("image", "inspect", name))["preparation"]

    def finished(name, state):
        return session.wait(
            lambda: (
                job
                if (job := image(name))["state"]["kind"] == state
                and job["cleanup"] == "resources_removed"
                else None
            ),
            timeout=60,
        )

    def collect():
        session.command("image", "prune", "--all", "--json")
        usage = json.loads(session.command("image", "usage", "--json"))
        assert (usage["used_bytes"], usage["reserved_bytes"], usage["leases"]) == (
            0,
            0,
            0,
        ), usage

    def start_import(name, archive):
        request = str(uuid.uuid4())
        with (
            (args.report_dir / f"{name}.stdout").open("wb") as stdout,
            (args.report_dir / f"{name}.stderr").open("wb") as stderr,
        ):
            child = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "image",
                    "import",
                    str(archive),
                    "--name",
                    name,
                    "--request-id",
                    request,
                ],
                stdout=stdout,
                stderr=stderr,
                env=session.environment,
            )
        clients.append(child)

        def accepted():
            connection = UnixHTTP(session.socket_path)
            try:
                connection.request("GET", f"/v1/image-catalog/{name}")
                response = connection.getresponse()
                data = response.read()
                if response.status == 404:
                    return None
                assert response.status == 200, (response.status, data)
                return json.loads(data)["preparation"]
            finally:
                connection.close()

        evidence[f"{name}_accepted"] = session.wait(accepted)
        return request, child

    def kill(identity):
        subprocess.run(
            [
                str(args.probe),
                "kill",
                str(identity["pid"]),
                str(identity["start_ticks"]),
            ],
            check=True,
            capture_output=True,
            timeout=5,
        )

    try:
        session.start()
        content = args.archive.read_bytes()
        transfer = str(uuid.uuid4())
        stream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stream.settimeout(5)
        streams.append(stream)
        stream.connect(str(session.socket_path))
        stream.sendall(
            (
                f"PUT /v1/artifacts/{report['archive_sha256']} HTTP/1.1\r\nHost: cell\r\nContent-Length: {len(content)}\r\nx-cell-transfer: {transfer}\r\nConnection: close\r\n\r\n"
            ).encode()
            + content[:4096]
        )

        def staged():
            for path in (root / "cache/leases").glob("*/record.json"):
                lease = json.loads(path.read_bytes())
                if lease["transfer"] == transfer:
                    for temporary in path.parent.glob("*.tmp"):
                        with temporary.open("rb") as source:
                            if source.read(4096) == content[:4096]:
                                return {
                                    "record": lease,
                                    "path": str(temporary.relative_to(root)),
                                }
            return None

        evidence["partial_upload"] = session.wait(staged)
        assert not (root / "artifacts" / report["archive_sha256"]).exists()
        checked("incomplete_upload_has_actual_staged_bytes_but_no_published_object")
        session.crash_daemon()
        stream.close()
        session.start()
        assert not (root / "artifacts" / report["archive_sha256"]).exists()
        checked("controller_loss_does_not_publish_the_incomplete_upload")
        session.command("image", "import", args.archive, "--name", "upload-retry")
        finished("upload-retry", "ready")
        assert not (root / evidence["partial_upload"]["path"]).exists()
        assert (
            digest(root / "artifacts" / report["archive_sha256"])
            == report["archive_sha256"]
        )
        assert (
            session.command(
                "run",
                "--name",
                "upload-run",
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                "upload-retry",
            )
            == "works\n"
        )
        session.command("rm", "upload-run")
        collect()
        checked(
            "complete_transfer_retry_reaps_dead_staging_then_converts_and_runs_verified_content"
        )

        source, payload_hash = partial_source(root)
        evidence["partial_source_sha256"] = digest(source)
        limiter.touch(mode=0o600)
        request, child = start_import("unpacking", source)

        def unpacking():
            job = image("unpacking")
            assert job["state"]["kind"] in ("queued", "preparing"), job
            directory = root / "preparations" / job["id"]
            serial = bytes(
                json.loads((directory / "serial.json").read_bytes())["bytes"]
            )
            marker = re.search(rb"CELL_UNPACKER_WRITES_CONFIRMED:(\d+)", serial)
            if marker:
                snapshot = json.loads((directory / "status.json").read_bytes())
                assert snapshot["vmm"]["kind"] == "running"
                return {
                    "job": job,
                    "snapshot": snapshot,
                    "guest_umoci_pid": int(marker[1]),
                }
            return None

        active = session.wait(unpacking, timeout=40)
        evidence["unpacking"] = active
        checked("actual_umoci_process_has_written_a_layer_file_before_interruption")
        session.crash_daemon()
        session.start()
        current = image("unpacking")
        snapshot = json.loads(
            (root / "preparations" / current["id"] / "status.json").read_bytes()
        )
        assert (current["id"], current["attempt"]) == (
            active["job"]["id"],
            active["job"]["attempt"],
        )
        assert snapshot["supervisor"] == active["snapshot"]["supervisor"]
        assert snapshot["vmm"] == active["snapshot"]["vmm"] and process(
            snapshot["vmm"]["process"]
        )
        checked(
            "controller_restart_during_layer_application_adopts_the_same_worker_and_vmm"
        )
        kill(snapshot["vmm"]["process"])
        failed = finished("unpacking", "failed")
        assert child.wait(timeout=10) == 1
        assert not list((root / "images").iterdir())
        assert not (root / "preparations" / failed["id"] / "vm").exists()
        evidence["unpacking_failed"] = failed
        checked(
            "vmm_death_during_actual_unpacking_discards_partial_output_after_termination"
        )
        session.execute(
            "image",
            "import",
            source,
            "--name",
            "unpacking",
            "--request-id",
            request,
            expected=1,
        )
        assert (image("unpacking")["id"], image("unpacking")["attempt"]) == (
            failed["id"],
            failed["attempt"],
        )
        checked(
            "replaying_the_interrupted_import_preserves_its_original_failed_attempt"
        )
        limiter.unlink()
        session.command("image", "import", source, "--name", "unpacking")
        fresh = finished("unpacking", "ready")
        assert (
            fresh["attempt"] != failed["attempt"]
            and fresh["state"]["cache_hit"] is False
        )
        result = session.command(
            "run",
            "--name",
            "verified",
            "--entrypoint",
            "/bin/busybox",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "unpacking",
            "--",
            "sha256sum",
            "/large-recovery-file",
        )
        assert result.split()[0] == payload_hash
        session.command("rm", "verified")
        collect()
        checked("a_fresh_attempt_rebuilds_complete_layers_and_runs_the_checksum_probe")

        flag = faults / "builder_ready"
        flag.touch(mode=0o600)
        request, child = start_import("cleanup", args.archive)
        session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=40)
        original = image("cleanup")
        directory = root / "preparations" / original["id"]
        blocked = directory / "input"
        assert list(blocked.iterdir())
        protected.append(blocked)
        blocked.chmod(0o500)
        flag.unlink()
        session.wait(
            lambda: (
                image("cleanup")["cleanup"] == "termination_confirmed"
                and not (directory / "vm").exists()
                and "image reconciliation: Permission denied"
                in session.daemon_logs[-1].read_text()
            )
        )
        committed = image("cleanup")
        assert committed["state"]["kind"] == "ready" and blocked.exists()
        evidence["partial_cleanup"] = committed
        checked(
            "actual_cleanup_removes_vm_files_then_retains_input_and_receipt_on_unlink_failure"
        )
        session.crash_daemon()
        blocked.chmod(0o700)
        session.start()
        recovered = finished("cleanup", "ready")
        assert (recovered["id"], recovered["attempt"]) == (
            original["id"],
            original["attempt"],
        )
        assert recovered["state"]["image"]["id"] == committed["state"]["image"]["id"]
        assert not blocked.exists() and not (directory / "vm").exists()
        session.command(
            "image",
            "import",
            args.archive,
            "--name",
            "cleanup",
            "--request-id",
            request,
        )
        evidence["cleanup_client_exit"] = child.wait(timeout=10)
        assert evidence["cleanup_client_exit"] in (0, 1)
        checked("restart_resumes_partial_cleanup_and_replays_the_same_committed_result")
        collect()
        checked(
            "repeated_collection_releases_all_cache_reservations_and_transfer_leases"
        )
        report["result"] = "diagnostic_pass"
    except Exception:  # noqa: BLE001 - retain the complete failed recovery fixture
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        limiter.unlink(missing_ok=True)
        for flag in faults.iterdir():
            if flag.suffix != ".reached":
                flag.unlink(missing_ok=True)
        for directory in protected:
            if directory.exists():
                directory.chmod(0o700)
        for stream in streams:
            stream.close()
        for child in clients:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)
        session.stop_daemon()
        try:
            records = observer.stop()
            stopped_by = time.monotonic() + 10
            while (
                any(process(record) for record in records)
                and time.monotonic() < stopped_by
            ):
                time.sleep(0.05)
            assert not any(process(record) for record in records)
            report["observed_processes"] = records
        except Exception:  # noqa: BLE001 - retain physical cleanup uncertainty
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        os.environ["PATH"] = original_path
        clean = report["result"] == "diagnostic_pass"
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
    return 0 if clean else 1


if __name__ == "__main__":
    raise SystemExit(main())
