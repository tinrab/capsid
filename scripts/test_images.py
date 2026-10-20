#!/usr/bin/env python3
"""Drive public OCI import and image-based execution through the real daemon."""

import argparse
import json
import os
import shutil
import signal
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument(
        "--archive", type=Path, default=REPO / "fixtures/oci/hello.oci.tar"
    )
    parser.add_argument("--layout", type=Path, default=REPO / "fixtures/oci/hello")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-images-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    checks = []
    clean = False
    first = None
    timings = {}
    artifacts = None
    cache_bytes = None

    def timed(label, *argv):
        started = time.monotonic()
        result = session.command(*argv)
        timings[label] = time.monotonic() - started
        return result

    def inspect(name):
        return json.loads(session.command("image", "inspect", name))

    try:
        session.start()
        request = str(uuid.uuid4())
        assert (
            timed(
                "cold_archive_import",
                "image",
                "import",
                args.archive,
                "--name",
                "hello",
                "--request-id",
                request,
            )
            == "hello\n"
        )
        first = inspect("hello")
        assert first["preparation"]["state"]["kind"] == "ready", first
        assert first["preparation"]["state"]["cache_hit"] is False
        assert (
            first["preparation"]["resolution"]["manifest"]
            == first["preparation"]["state"]["image"]["manifest"]
        )
        prepared_id = first["preparation"]["state"]["image"]["id"]
        manifest = json.loads(
            (root / "images" / prepared_id / "prepared.json").read_text()
        )
        artifacts = {
            name: {key: value[key] for key in ("sha256", "size_bytes")}
            for name in ("kernel", "runtime", "application")
            for value in [manifest[name]]
        }
        assert artifacts["application"]["size_bytes"] == 32 * 1024 * 1024
        session.wait(
            lambda: inspect("hello")["preparation"]["cleanup"] == "resources_removed"
        )
        checks.append("public_oci_import_without_prepared_manifest")
        assert (
            session.command(
                "image",
                "import",
                args.archive,
                "--name",
                "hello",
                "--request-id",
                request,
            )
            == "hello\n"
        )
        assert inspect("hello")["preparation"]["id"] == first["preparation"]["id"]
        assert (
            timed(
                "cached_archive_import",
                "image",
                "import",
                args.archive,
                "--name",
                "alias",
            )
            == "alias\n"
        )
        assert (
            inspect("alias")["preparation"]["attempt"]
            == first["preparation"]["attempt"]
        )
        checks += ["idempotent_image_import", "shared_conversion_for_two_aliases"]
        assert len(json.loads(session.command("image", "ls", "--json"))) == 2
        assert (
            session.command("image", "import", args.layout, "--name", "layout")
            == "layout\n"
        )
        layout = inspect("layout")
        assert (
            layout["preparation"]["state"]["image"]["manifest"]
            == first["preparation"]["state"]["image"]["manifest"]
        )
        assert (
            layout["preparation"]["request"]["archive"]
            != first["preparation"]["request"]["archive"]
        )
        assert layout["preparation"]["state"]["cache_hit"] is True
        assert (
            layout["preparation"]["resolution"]["conversion"]
            == first["preparation"]["resolution"]["conversion"]
        )
        assert layout["preparation"]["state"]["image"]["id"] == prepared_id
        layout_id = layout["preparation"]["id"]
        assert (
            session.command("image", "import", args.layout, "--name", "layout")
            == "layout\n"
        )
        assert inspect("layout")["preparation"]["id"] == layout_id
        checks += [
            "local_layout_directory_import",
            "stable_layout_transport_identity",
            "canonical_conversion_reuse_across_archive_encodings",
        ]
        run_request = str(uuid.uuid4())
        assert (
            timed(
                "first_prepared_run",
                "run",
                "--name",
                "first",
                "--request-id",
                run_request,
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "hello",
            )
            == "works\n"
        )
        original = session.inspect("first")
        session.command("rm", "first")
        assert (
            session.command(
                "run",
                "--name",
                "arguments",
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "hello",
                "--",
                "literal;not-a-shell",
            )
            == "literal;not-a-shell\n"
        )
        session.command("rm", "arguments")
        assert (
            session.command(
                "run",
                "--name",
                "override",
                "--entrypoint",
                "/bin/sh",
                "--env",
                "CHECK=from-cli",
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "hello",
                "--",
                "-c",
                "echo $CHECK",
            )
            == "from-cli\n"
        )
        session.command("rm", "override")
        checks += [
            "image_default_command",
            "command_array_override",
            "entrypoint_and_environment_overrides",
        ]
        session.stop_daemon()
        session.start()
        assert inspect("hello")["preparation"]["id"] == first["preparation"]["id"]
        assert (
            timed(
                "cached_run_after_daemon_restart",
                "run",
                "--name",
                "recovered",
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "alias",
            )
            == "works\n"
        )
        session.command("rm", "recovered")
        checks.append("catalog_and_cache_survive_daemon_restart")
        assert not list((root / "attempts").iterdir())
        assert not list((root / "instances").iterdir())
        for directory in (root / "preparations").iterdir():
            assert not (directory / "vm").exists()
            assert not (directory / "input").exists()
            serial = bytes(
                json.loads((directory / "serial.json").read_text())["bytes"]
            ).decode(errors="replace")
            if directory.name == layout_id:
                assert "CELL_BUILDER_MATERIALIZING" not in serial
                messages = [
                    json.loads(line.removeprefix("CELL_BUILDER_RESULT:"))
                    for line in serial.splitlines()
                    if line.startswith("CELL_BUILDER_RESULT:")
                ]
                assert (
                    len(messages) == 1 and messages[0]["outcome"]["kind"] == "reused"
                ), messages
            else:
                assert serial.count("CELL_BUILDER_MATERIALIZING") == 1
        assert inspect("hello")["preparation"]["state"]["kind"] == "ready"
        checks += [
            "builder_and_instance_resource_cleanup",
            "removal_preserves_cached_image",
        ]
        cache_bytes = sum(
            path.stat().st_size for path in (root / "artifacts").iterdir()
        )
        # Creation tombstones remain authoritative after content is unavailable.
        image_directory = root / "images" / prepared_id
        parked = image_directory.with_name(".parked-" + prepared_id)
        image_directory.rename(parked)
        try:
            connection = session.send(
                "/v1/runs",
                {"request_id": run_request, "run": original["creation_input"]["run"]},
            )
            try:
                response = connection.getresponse()
                body = response.read()
                assert response.status == 200, body
                retry = json.loads(body)
                assert (
                    retry["instance"]["id"] == original["id"]
                    and retry["instance"]["observed"]["kind"] == "removed"
                ), retry
                assert retry["operation"]["id"] == original["operation"]
            finally:
                connection.close()
            connection = session.send(
                "/v1/runs",
                {
                    "request_id": str(uuid.uuid4()),
                    "run": original["creation_input"]["run"],
                },
            )
            try:
                response = connection.getresponse()
                assert response.status == 422, response.read()
            finally:
                connection.close()
            assert json.loads(session.command("ps", "--json")) == []
        finally:
            parked.rename(image_directory)
        checks.append(
            "creation_retry_preserves_tombstone_when_image_content_is_unavailable"
        )
        # Ordinary collection retains local names while reclaiming transport archives.
        collection = json.loads(session.command("image", "prune", "--json"))
        assert collection["state"]["kind"] == "complete", collection
        assert (
            image_directory.is_dir()
            and inspect("hello")["preparation"]["availability"] == "available"
        )
        checks.append("default_prune_preserves_named_images")
        session.command(
            "run",
            "--name",
            "pinned",
            "--entrypoint",
            "/bin/sh",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "-d",
            "hello",
            "--",
            "-c",
            "echo ready; sleep 60",
        )
        session.wait(lambda: session.inspect("pinned")["observed"]["kind"] == "running")
        collection = json.loads(session.command("image", "prune", "--all", "--json"))
        assert collection["state"]["images"] == 0 and image_directory.is_dir(), (
            collection
        )
        assert (
            session.command("exec", "pinned", "--", "/bin/echo", "alive") == "alive\n"
        )
        session.command("stop", "pinned")
        session.command("image", "prune", "--all", "--json")
        assert image_directory.is_dir()
        checks += [
            "prune_preserves_running_instance_and_exec",
            "prune_preserves_stopped_instance_artifacts",
        ]
        session.command("rm", "pinned")
        collection = json.loads(session.command("image", "prune", "--all", "--json"))
        assert collection["state"]["images"] == 1 and not image_directory.exists(), (
            collection
        )
        assert json.loads(session.command("image", "ls", "--json")) == []
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        connection = UnixHTTP(session.socket_path)
        connection.request(
            "GET", f"/v1/image-preparations/{first['preparation']['id']}"
        )
        response = connection.getresponse()
        history = json.loads(response.read())
        connection.close()
        assert (
            history["availability"] == "evicted" and history["state"]["kind"] == "ready"
        ), history
        failed = session.execute(
            "image",
            "import",
            args.archive,
            "--name",
            "hello",
            "--request-id",
            request,
            expected=1,
        )
        assert "cache was evicted" in failed.stderr, failed.stderr
        assert json.loads(session.command("image", "ls", "--json")) == []
        checks += [
            "all_prune_reclaims_unused_images_and_aliases",
            "eviction_preserves_historical_import_result",
        ]
        session.command("image", "import", args.archive, "--name", "hello")
        assert inspect("hello")["preparation"]["id"] != first["preparation"]["id"]
        assert inspect("hello")["preparation"]["availability"] == "available"
        assert (
            session.command(
                "run",
                "--name",
                "rebuilt",
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "hello",
            )
            == "works\n"
        )
        session.command("rm", "rebuilt")
        session.command("image", "prune", "--all", "--json")
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        checks.append("fresh_import_and_real_vm_run_after_eviction")
        clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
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
            for directory in (root / "preparations").glob("*"):
                destination = args.report_dir / directory.name
                destination.mkdir(mode=0o700, exist_ok=True)
                for name in ("status.json", "serial.json"):
                    if (directory / name).exists():
                        shutil.copyfile(directory / name, destination / name)
        finally:
            session.stop_daemon()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "image": first,
            "timings_seconds": timings,
            "prepared_artifacts": artifacts,
            "cache_logical_bytes": cache_bytes,
            "host_kernel": os.uname().release,
            "archive_sha256": digest(args.archive),
            "cell_sha256": digest(session.cell),
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm builders and VMMs have stopped before removal",
                file=sys.stderr,
            )
    print(
        "PASS "
        + ("DIAGNOSTIC ONLY" if args.diagnostic_unjailed else "JAILED")
        + ": public image import, cached run, overrides, restart, and cleanup"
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
