#!/usr/bin/env python3
"""Exercise quota admission and transfer recovery through the actual Unix API."""

import argparse
import hashlib
import json
import os
import shutil
import sys
import traceback
import uuid
from pathlib import Path

import scratch
from cli_session import CliSession, UnixHTTP
from guest_images import digest

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-cache-", default_dir="/var/tmp"))
    session = CliSession(args.cell, root, args.report_dir, True, cache_limit_mib=1)
    checks, evidence, open_uploads, receipts = [], [], [], []
    clean = False

    def usage():
        return json.loads(session.command("image", "usage", "--json"))

    def begin(data, transfer=None):
        identity = hashlib.sha256(data).hexdigest()
        connection = UnixHTTP(session.socket_path)
        connection.putrequest("PUT", f"/v1/artifacts/{identity}")
        connection.putheader("Content-Length", str(len(data)))
        connection.putheader("X-Cell-Transfer", transfer or str(uuid.uuid4()))
        connection.endheaders()
        open_uploads.append(connection)
        return connection, identity

    def completed(data, transfer=None):
        connection, identity = begin(data, transfer)
        connection.send(data)
        response = connection.getresponse()
        body = response.read()
        assert response.status == 200, body
        connection.close()
        open_uploads.remove(connection)
        receipt = json.loads(body)
        receipts.append(receipt)
        return identity, receipt

    def rejected(data):
        connection, _ = begin(data)
        response = connection.getresponse()
        body = response.read()
        assert response.status == 507 and b"quota" in body, (response.status, body)
        connection.close()
        open_uploads.remove(connection)

    try:
        session.start()
        assert usage()["limit_bytes"] == 1024 * 1024
        data = b"a" * (700 * 1024)
        first, receipt = completed(data)
        target = root / "artifacts" / first
        inode = target.stat().st_ino
        assert usage()["used_bytes"] == len(data) and usage()["reserved_bytes"] == 0
        rejected(b"c" * (400 * 1024))
        checks.append("quota_rejects_before_accepting_upload_body")

        slow = b"b" * (200 * 1024)
        connection, _ = begin(slow)
        session.wait(lambda: usage()["reserved_bytes"] == len(slow))
        rejected(b"d" * (200 * 1024))
        connection.close()
        open_uploads.remove(connection)
        session.wait(lambda: usage()["reserved_bytes"] == 0)
        checks += [
            "concurrent_upload_reservations_cannot_overcommit",
            "disconnected_upload_releases_reservation",
        ]

        again, _ = completed(data)
        assert again == first and target.stat().st_ino == inode
        assert usage()["used_bytes"] == len(data)
        checks.append("duplicate_upload_preserves_inode_and_usage")

        connection, _ = begin(slow)
        session.wait(lambda: usage()["reserved_bytes"] == len(slow))
        session.crash_daemon()
        connection.close()
        open_uploads.remove(connection)
        session.cache_limit_mib = None
        session.start()
        assert usage()["limit_bytes"] == 1024 * 1024 and usage()["reserved_bytes"] == 0
        completed(b"e" * (16 * 1024))
        assert usage()["used_bytes"] == len(data) + 16 * 1024
        checks += [
            "quota_configuration_survives_restart",
            "dead_upload_owner_does_not_keep_reservation",
        ]

        connection = session.send(f"/v1/transfers/{receipt['transfer']}/release", {})
        response = connection.getresponse()
        assert response.status == 200, response.read()
        connection.close()
        evidence.append(usage())
        checks.append("explicit_transfer_release_is_available")
        # Release successful transfers, then collect while another writer is active.
        for value in receipts:
            connection = session.send(f"/v1/transfers/{value['transfer']}/release", {})
            response = connection.getresponse()
            assert response.status == 200, response.read()
            connection.close()
        connection, identity = begin(slow)
        session.wait(lambda: usage()["reserved_bytes"] == len(slow))
        plan = json.loads(session.command("image", "prune", "--json"))
        assert plan["state"]["kind"] == "complete", plan
        assert usage()["used_bytes"] == 0 and usage()["reserved_bytes"] == len(slow)
        connection.send(slow)
        response = connection.getresponse()
        body = response.read()
        assert response.status == 200, body
        ready = json.loads(body)
        connection.close()
        open_uploads.remove(connection)
        assert (root / "artifacts" / identity).read_bytes() == slow
        session.command("image", "prune", "--all", "--json")
        assert (root / "artifacts" / identity).is_file()
        connection = session.send(f"/v1/transfers/{ready['transfer']}/release", {})
        response = connection.getresponse()
        assert response.status == 200, response.read()
        connection.close()
        repeated = json.loads(
            session.command(
                "image",
                "prune",
                "--request-id",
                plan["request"]["request_id"],
                "--json",
            )
        )
        assert repeated == plan
        assert (root / "artifacts" / identity).is_file()
        session.execute(
            "image",
            "prune",
            "--all",
            "--request-id",
            plan["request"]["request_id"],
            expected=1,
        )
        final = json.loads(session.command("image", "prune", "--all", "--json"))
        assert final["state"]["reclaimed_bytes"] == len(slow), final
        assert usage()["used_bytes"] == 0 and usage()["reserved_bytes"] == 0
        checks += [
            "prune_preserves_active_upload_staging",
            "ready_receipt_protects_publication",
            "prune_request_retries_do_not_start_new_sweeps",
            "changed_prune_policy_is_rejected",
            "explicit_pruning_reclaims_unreferenced_bytes",
        ]
        evidence.append(usage())
        clean = True
    finally:
        for connection in open_uploads:
            connection.close()
        session.stop_daemon()
        report = {
            "schema_version": 1,
            "result": "pass" if clean else "failed",
            "checks": checks,
            "evidence": evidence,
            "cell_sha256": digest(session.cell),
            "host_kernel": os.uname().release,
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(f"cache state retained at {root}", file=sys.stderr)
    print(
        "PASS: cache quota, immutable publication, upload cancellation, pruning, and restart recovery"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
