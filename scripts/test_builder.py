#!/usr/bin/env python3
"""Convert OCI layers in a real builder VM, then run the result through Cell."""

import argparse
import json
import os
import select
import shutil
import signal
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from builder_control import BuilderControl
from cli_session import CliSession
from guest_images import digest, make_disk
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def builder_vm(root, assets, archive, log_path, expected_error=None):
    root.mkdir(mode=0o700)
    manifest = json.loads(assets.read_text())
    for artifact in manifest["artifacts"].values():
        assert digest(assets.parent / artifact["path"]) == artifact["sha256"]
    inputs = root / "input"
    inputs.mkdir()
    shutil.copyfile(archive, inputs / "image.tar")
    input_size = (archive.stat().st_size + 1024 * 1024 - 1) // (1024 * 1024) + 16
    make_disk(root / "input.ext4", inputs, size_mib=max(32, input_size))
    make_disk(root / "work.ext4", size_mib=128)
    output = root / "application.ext4"
    with output.open("xb") as target:
        os.posix_fallocate(target.fileno(), 0, 64 * 1024 * 1024)
    attempt = str(uuid.uuid4())
    kernel = assets.parent / manifest["artifacts"]["vmlinux"]["path"]
    runtime = assets.parent / manifest["artifacts"]["builder.ext4"]["path"]
    runtime_before = digest(runtime)
    config = {
        "boot-source": {
            "kernel_image_path": str(kernel),
            "boot_args": f"console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro init=/init cell.builder={attempt}",
        },
        "machine-config": {"vcpu_count": 1, "mem_size_mib": 256},
        "vsock": {"guest_cid": 3, "uds_path": str(root / "vsock.sock")},
        "drives": [
            {
                "drive_id": "runtime",
                "path_on_host": str(runtime),
                "is_root_device": True,
                "is_read_only": True,
            },
            {
                "drive_id": "input",
                "path_on_host": str(root / "input.ext4"),
                "is_root_device": False,
                "is_read_only": True,
            },
            {
                "drive_id": "work",
                "path_on_host": str(root / "work.ext4"),
                "is_root_device": False,
                "is_read_only": False,
                "cache_type": "Writeback",
            },
            {
                "drive_id": "output",
                "path_on_host": str(output),
                "is_root_device": False,
                "is_read_only": False,
                "cache_type": "Writeback",
            },
        ],
    }
    config_path = root / "config.json"
    config_path.write_text(json.dumps(config))
    process, data, control = None, bytearray(), None
    started = time.monotonic()
    try:
        process = subprocess.Popen(
            [
                shutil.which("firecracker"),
                "--no-api",
                "--config-file",
                str(config_path),
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        control = BuilderControl(process, root / "vsock.sock", attempt)
        os.set_blocking(process.stdout.fileno(), False)
        deadline = time.monotonic() + 60
        while True:
            if time.monotonic() >= deadline:
                raise TimeoutError("builder VM exceeded its 60 second deadline")
            if select.select([process.stdout], [], [], 0.1)[0]:
                chunk = os.read(process.stdout.fileno(), 4096)
                if not chunk:
                    break
                data.extend(chunk)
                if len(data) > 4 * 1024 * 1024:
                    raise RuntimeError("builder serial output exceeded 4 MiB")
            elif process.poll() is not None:
                chunk = os.read(process.stdout.fileno(), 4096)
                if not chunk:
                    break
                data.extend(chunk)
        assert process.wait(timeout=5) == 0
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        log_path.write_bytes(data)
        if control is not None:
            control.close()
    serial = data.decode(errors="replace")
    assert digest(runtime) == runtime_before, "builder changed its immutable runtime"
    if expected_error is not None:
        assert "Kernel panic" not in serial
        assert "CELL_BUILDER_FAILED" in serial and expected_error in serial
        assert (
            "CELL_BUILDER_RESULT:" not in serial
            and "CELL_BUILDER_COMMITTED" not in serial
        )
        return None, None
    assert "CELL_BUILDER_COMMITTED" in serial and "Kernel panic" not in serial, serial[
        -8192:
    ]
    results = [
        json.loads(line.removeprefix("CELL_BUILDER_RESULT:"))
        for line in serial.splitlines()
        if line.startswith("CELL_BUILDER_RESULT:")
    ]
    assert len(results) == 1, results
    result = results[0]
    assert result["resolution"] == control.resolution
    assert result["outcome"]["kind"] == "materialized"
    output_bytes = result["outcome"]["output_bytes"]
    assert 32 * 1024 * 1024 <= output_bytes <= output.stat().st_size
    assert output_bytes % 4096 == 0
    with output.open("r+b") as target:
        target.truncate(output_bytes)
        os.fsync(target.fileno())
    assert output.stat().st_size == 32 * 1024 * 1024, (
        "small fixture should produce a compact filesystem"
    )
    result.update(
        seconds=time.monotonic() - started,
        builder_sha256=runtime_before,
        output_sha256=digest(output),
    )
    output.chmod(0o444)
    return result, output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--builder", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument(
        "--archive", type=Path, default=REPO / "fixtures/oci/hello.oci.tar"
    )
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if not args.diagnostic_unjailed:
        parser.error(
            "this initial builder test requires explicit --diagnostic-unjailed; it makes no jailed containment claim"
        )
    if reason := prerequisites(True):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-build-", default_dir="/var/tmp"))
    session, result, clean = None, None, False
    checks = []
    try:
        result, application = builder_vm(
            root / "builder",
            args.builder,
            args.archive,
            args.report_dir / "builder.log",
        )
        defaults = result["resolution"]["defaults"]
        assert defaults["working_directory"] == "/" and defaults["user"] == "0"
        checks += [
            "isolated_oci_unpack",
            "verified_builder_termination",
            "immutable_builder_runtime",
        ]
        prepared = root / "prepared"
        prepared.mkdir(mode=0o700)
        original = json.loads(args.prepared.read_text())
        for name in ("kernel", "runtime"):
            artifact = original[name]
            shutil.copyfile(
                args.prepared.parent / artifact["path"], prepared / artifact["path"]
            )
            (prepared / artifact["path"]).chmod(0o444)
        os.link(application, prepared / "application.ext4")
        original.update(
            application={
                "path": "application.ext4",
                "size_bytes": application.stat().st_size,
                "sha256": result["output_sha256"],
            },
            argv=defaults["entrypoint"] + defaults["command"],
            env=defaults["environment"],
        )
        path = prepared / "prepared.json"
        path.write_text(json.dumps(original))
        state = root / "node"
        state.mkdir(mode=0o700)
        session = CliSession(args.cell, state, args.report_dir, True)
        session.start()
        assert (
            session.command(
                "run",
                "--name",
                "converted-once",
                "--prepared",
                path,
                "--memory-mib",
                128,
                "--writable-mib",
                64,
            )
            == "works\n"
        )
        session.command("rm", "converted-once")
        checks.append("converted_image_actual_output_and_exit")
        for name in ("converted-a", "converted-b"):
            session.command(
                "run",
                "-d",
                "--name",
                name,
                "--prepared",
                path,
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "--",
                "/app/hello",
                "long",
            )
            session.wait(
                lambda: session.inspect(name)["observed"].get("application_ready")
            )
        assert (
            session.command("exec", "converted-a", "--", "cat", "/state/opaque/new")
            == "visible\n"
        )
        assert (
            session.command(
                "exec",
                "converted-a",
                "--",
                "/bin/sh",
                "-c",
                "test ! -e /state/deleted && test ! -e /state/opaque/old",
            )
            == ""
        )
        assert (
            session.command(
                "exec",
                "converted-a",
                "--",
                "/bin/busybox",
                "readlink",
                "/state/symlink",
            )
            == "hard-source\n"
        )
        inode = session.command(
            "exec",
            "converted-a",
            "--",
            "/bin/busybox",
            "stat",
            "-c",
            "%i",
            "/state/hard-source",
            "/state/hard-copy",
        ).splitlines()
        assert len(inode) == 2 and inode[0] == inode[1], inode
        assert (
            session.command(
                "exec",
                "converted-a",
                "--",
                "/bin/busybox",
                "stat",
                "-c",
                "%u:%g:%a",
                "/state/opaque/new",
            )
            == "1001:1002:640\n"
        )
        checks += [
            "layer_whiteouts",
            "opaque_directories",
            "symbolic_links",
            "hard_links",
            "file_ownership_and_modes",
        ]
        session.command(
            "exec",
            "converted-a",
            "--",
            "/bin/sh",
            "-c",
            "echo private > /state/instance-only",
        )
        assert (
            session.command(
                "exec",
                "converted-b",
                "--",
                "/bin/sh",
                "-c",
                "test ! -e /state/instance-only",
            )
            == ""
        )
        assert digest(application) == result["output_sha256"]
        checks += ["independent_writable_instances", "immutable_prepared_application"]
        for name in ("converted-a", "converted-b"):
            session.command("stop", name)
            session.command("rm", name)
        assert json.loads(session.command("ps", "--json")) == []
        assert not list((state / "attempts").iterdir())
        assert not list((state / "instances").iterdir())
        checks.append("owned_resource_cleanup")
        damaged = bytearray(args.archive.read_bytes())
        compressed_layer = damaged.find(b"\x1f\x8b\x08")
        assert compressed_layer >= 0, "test fixture must contain a gzip layer"
        damaged[compressed_layer + 20] ^= 1
        corrupt = root / "corrupt.oci.tar"
        corrupt.write_bytes(damaged)
        failed, unpublished = builder_vm(
            root / "bad-builder",
            args.builder,
            corrupt,
            args.report_dir / "bad-builder.log",
            expected_error="blob size or digest mismatch",
        )
        assert failed is None and unpublished is None
        checks.append("corrupt_layer_rejected_without_publication")
        clean = True
    finally:
        try:
            if (
                session is not None
                and session.daemon is not None
                and session.daemon.poll() is None
            ):
                for instance in json.loads(session.command("ps", "--json")):
                    try:
                        session.command("stop", instance["id"])
                        session.command("rm", instance["id"])
                    except Exception as error:
                        clean = False
                        print(
                            f"cleanup pending for {instance['id']}: {error}",
                            file=sys.stderr,
                        )
        finally:
            if session is not None:
                session.stop_daemon()
        report = {
            "schema_version": 1,
            "result": "diagnostic_pass" if clean else "failed",
            "checks": checks,
            "conversion": result,
            "host_kernel": os.uname().release,
            "archive_sha256": digest(args.archive),
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm termination before removal",
                file=sys.stderr,
            )
    print(
        "PASS DIAGNOSTIC ONLY: OCI conversion in builder VM and application execution in fresh VMs"
    )
    return 0


if __name__ == "__main__":

    def interrupted(signum, _frame):
        raise KeyboardInterrupt(f"signal {signum}")

    signal.signal(signal.SIGTERM, interrupted)
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt) as error:
        traceback.print_exc()
        print(f"FAIL: {error}", file=sys.stderr)
        sys.exit(1)
