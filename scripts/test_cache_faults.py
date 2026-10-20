#!/usr/bin/env python3
"""Crash the actual daemon at cache collection boundaries, without starting VMs.

Requires a host executable built with the explicit fault-injection feature.
"""

import argparse
import hashlib
import json
import shutil
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from cli_session import CliSession, UnixHTTP
from guest_images import PROTOCOL_VERSION, digest

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/faults/debug/cell")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-cache-fault-", default_dir="/var/tmp"))
    session = CliSession(args.cell, root, args.report_dir, True, cache_limit_mib=1)
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    clean, checks, timings = False, [], {}

    def request(method, path, body=None, status=200, headers=None):
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request(method, path, body, headers or {})
            response = connection.getresponse()
            data = response.read()
            assert response.status == status, (response.status, data)
            return json.loads(data)
        finally:
            connection.close()

    def release(transfer):
        request(
            "POST",
            f"/v1/transfers/{transfer}/release",
            "{}",
            headers={"Content-Type": "application/json"},
        )

    def upload(data):
        identity = hashlib.sha256(data).hexdigest()
        response = request("PUT", f"/v1/artifacts/{identity}", data)
        return identity, response["transfer"]

    def image():
        identity, transfer = upload(b"opaque test kernel/runtime/application")
        artifact = {
            "path": identity,
            "sha256": identity,
            "size_bytes": len(b"opaque test kernel/runtime/application"),
        }
        manifest = {
            "schema_version": 2,
            "guest_protocol_version": PROTOCOL_VERSION,
            "architecture": "x86_64",
            "firecracker_version": "1.17.0",
            "kernel": artifact,
            "runtime": artifact,
            "application": artifact,
            "argv": ["/app"],
            "env": {},
            "process": {
                "user": "0",
                "working_directory": "/",
                "stop_signal": 15,
                "readiness": None,
            },
        }
        data = json.dumps(manifest).encode()
        prepared = hashlib.sha256(data).hexdigest()
        metadata = request(
            "POST",
            f"/v1/images/{prepared}",
            data,
            headers={"Content-Type": "application/json"},
        )
        release(transfer)
        release(metadata["transfer"])
        return prepared

    def arm(name):
        (faults / f"{name}.reached").unlink(missing_ok=True)
        (faults / name).touch(mode=0o600)

    def reached(name):
        return session.wait(
            lambda: json.loads((faults / f"{name}.reached").read_text()), timeout=10
        )

    def start_prune():
        identifier = str(uuid.uuid4())
        operation = request(
            "POST",
            "/v1/cache/prunes",
            json.dumps({"request_id": identifier, "all": True}),
            headers={"Content-Type": "application/json"},
        )
        assert operation["state"]["kind"] == "running", operation
        return identifier

    try:
        session.start()
        prepared = image()
        arm("prune_planned")
        identifier = start_prune()
        details = reached("prune_planned")
        assert (
            details["request_id"] == identifier
            and details["process"]["pid"] == session.daemon.pid
        )
        started = time.monotonic()
        assert session.health()
        assert json.loads(session.command("ps", "--json")) == []
        assert (
            request("GET", f"/v1/cache/prunes/{identifier}")["state"]["kind"]
            == "running"
        )
        timings["lifecycle_reads_during_prune_seconds"] = time.monotonic() - started
        assert timings["lifecycle_reads_during_prune_seconds"] < 2
        spec = {
            "name": "racing",
            "image": prepared,
            "argv": ["/app"],
            "env": {},
            "process": {
                "user": "0",
                "working_directory": "/",
                "stop_signal": 15,
                "readiness": None,
            },
            "resources": {"memory_mib": 128, "writable_mib": 64, "vcpus": 1},
        }
        rejected = request(
            "POST",
            "/v1/instances",
            json.dumps({"request_id": str(uuid.uuid4()), "spec": spec}),
            status=503,
            headers={"Content-Type": "application/json"},
        )
        assert "cache accounting is busy" in rejected["error"], rejected
        named = {
            "name": "racing-name",
            "image": "missing-name",
            "argv": [],
            "entrypoint": None,
            "environment": {},
            "working_directory": None,
            "user": None,
            "stop_signal": None,
            "resources": spec["resources"],
        }
        rejected = request(
            "POST",
            "/v1/runs",
            json.dumps({"request_id": str(uuid.uuid4()), "run": named}),
            status=503,
            headers={"Content-Type": "application/json"},
        )
        assert "cache accounting is busy" in rejected["error"], rejected
        checks.append("concurrent_named_creation_cannot_race_reference_collection")
        assert json.loads(session.command("ps", "--json")) == []
        checks += [
            "controller_reads_remain_responsive_during_collection",
            "concurrent_creation_cannot_race_reference_collection",
        ]
        session.crash_daemon()
        (faults / "prune_planned").unlink()
        session.start()
        operation = request("GET", f"/v1/cache/prunes/{identifier}")
        assert operation["state"]["kind"] == "complete", operation
        assert (
            operation["state"]["images"] == 1 and operation["state"]["artifacts"] == 1
        ), operation
        assert not (root / "images" / prepared).exists()
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        assert (
            json.loads(
                session.command(
                    "image", "prune", "--all", "--request-id", identifier, "--json"
                )
            )
            == operation
        )
        checks += [
            "durable_prune_plan_resumes_after_daemon_loss",
            "prune_retry_preserves_operation_identity_after_restart",
        ]

        image()
        arm("prune_deleted")
        identifier = start_prune()
        reached("prune_deleted")
        newer, transfer = upload(b"new data published after the original deletion")
        session.crash_daemon()
        (faults / "prune_deleted").unlink()
        session.start()
        operation = request("GET", f"/v1/cache/prunes/{identifier}")
        assert operation["state"]["kind"] == "complete", operation
        assert (
            operation["state"]["images"] == 1 and operation["state"]["artifacts"] == 1
        ), operation
        assert (
            root / "artifacts" / newer
        ).read_bytes() == b"new data published after the original deletion"
        release(transfer)
        session.command("image", "prune", "--all", "--json")
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        checks += [
            "restart_after_unlinks_finishes_original_operation",
            "recovery_does_not_sweep_newly_published_content",
        ]
        assert list((root / "instances").iterdir()) == []
        assert list((root / "attempts").iterdir()) == []
        clean = True
    finally:
        session.stop_daemon()
        report = {
            "schema_version": 1,
            "result": "pass" if clean else "failed",
            "checks": checks,
            "timings": timings,
            "cell_sha256": digest(session.cell),
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(f"cache state retained at {root}", file=sys.stderr)
    print(
        "PASS: durable pruning, concurrent creation, controller responsiveness, and crash recovery"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
