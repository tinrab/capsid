#!/usr/bin/env python3
"""Prove metadata rejection before unpacking, and binary PAX compatibility, in real VMs."""

import argparse
import gzip
import hashlib
import io
import json
import os
import shutil
import sys
import tarfile
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites
from test_image_inputs import archive, encode, layout, regular

REPO = Path(__file__).resolve().parent.parent


def pax_layer(records):
    member = tarfile.TarInfo("policy")
    member.mode, member.size = 0o644, 5
    member.pax_headers = records
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w", format=tarfile.PAX_FORMAT) as output:
        output.addfile(member, io.BytesIO(b"works"))
    return stream.getvalue()


def positive_layer():
    member = tarfile.TarInfo("policy")
    member.mode, member.size = 0o644, 5
    member.pax_headers = {
        "SCHILY.xattr.user.binary": "\0\n\udcff=value\n",
        "uid": "1001",
        "gid": "1002",
        "size": "5",
        "mtime": "-0.5",
    }
    headers = member.tobuf(format=tarfile.PAX_FORMAT, errors="surrogateescape")
    # PAX size overrides the base header. Place it after the binary record to
    # expose parsers that split at embedded newlines and miss later records.
    raw = bytearray(headers[-512:])
    raw[124:136] = b"00000000000\0"
    raw[148:156] = b" " * 8
    raw[148:156] = f"{sum(raw):06o}\0 ".encode()
    negative = tarfile.TarInfo("gnu-negative")
    negative.mode, negative.size, negative.mtime = 0o644, 5, -1
    return (
        headers[:-512]
        + raw
        + b"works"
        + b"\0" * 507
        + negative.tobuf(format=tarfile.GNU_FORMAT)
        + b"works"
        + b"\0" * (507 + 1024)
    )


def sparse_layer():
    """A GNU sparse header must be rejected before any sparse data is read."""
    header = tarfile.TarInfo("sparse")
    header.type = tarfile.GNUTYPE_SPARSE
    return header.tobuf(format=tarfile.GNU_FORMAT) + b"\0" * 1024


def cases():
    for label, key, value in [
        ("file-flags", "SCHILY.fflags", "uchg"),
        ("text-acl", "SCHILY.acl.access", "user::rw-,group::r--,other::---"),
        ("alternate-xattr", "LIBARCHIVE.xattr.user.test", "dmFsdWU="),
        ("selinux", "SCHILY.xattr.security.selinux", "system_u:object_r:bin_t:s0"),
        ("trusted-overlay", "SCHILY.xattr.trusted.overlay.opaque", "y"),
        ("unknown-system-xattr", "SCHILY.xattr.system.unsupported", "required"),
        ("unknown-vendor", "VENDOR.required", "yes"),
        ("birth-time", "LIBARCHIVE.creationtime", "1500000000"),
        ("windows", "MSWINDOWS.fileattr", "1"),
    ]:
        yield label, pax_layer({key: value}), key
    for label, value, expected in [
        ("too-early", "-2147483648.000000001", "timestamp range"),
        ("too-late", "9223372036.854775808", "timestamp range"),
        ("excess-precision", "1.0000000001", "timestamp precision"),
    ]:
        yield label, pax_layer({"mtime": value}), expected
    yield "overflow-owner", pax_layer({"uid": "4294967295"}), "UID/GID range"
    yield "bad-number", pax_layer({"gid": "not-a-number"}), "numeric OCI PAX"
    yield (
        "capability-v3",
        pax_layer({"SCHILY.xattr.security.capability": "\1\0\0\3" + "\0" * 20}),
        "capability encoding",
    )
    yield "gnu-sparse", sparse_layer(), "entry type"
    for label, kind in [("global-pax", tarfile.XGLTYPE), ("socket", b"s")]:
        header = tarfile.TarInfo("unsupported")
        header.type = kind
        yield label, archive([(header, b"")]), "entry type"
    for label, kind in [
        ("large-pax", tarfile.XHDTYPE),
        ("large-gnu-name", tarfile.GNUTYPE_LONGNAME),
    ]:
        header = tarfile.TarInfo("oversized")
        header.type, header.size = kind, 1024 * 1024 + 1
        yield (
            label,
            header.tobuf(format=tarfile.GNU_FORMAT) + b"\0" * 1024,
            "metadata byte limit",
        )
    # Valid lengths but repeated keys must not select different values in the
    # Rust verifier and Go unpacker.
    payload = b"8 uid=1\n8 uid=2\n"
    header = tarfile.TarInfo("pax")
    header.type, header.size = tarfile.XHDTYPE, len(payload)
    yield (
        "duplicate-key",
        archive([(header, payload), regular("policy", b"works")]),
        "duplicate OCI PAX",
    )
    payload = b"999 SCHILY.xattr.security.selinux=required\n"
    header.size = len(payload)
    yield (
        "malformed-pax",
        archive([(header, payload), regular("policy", b"works")]),
        "malformed pax",
    )

    # Valid checksums isolate framing failures from fixed-header validation.
    member = regular("policy", b"works")
    complete = archive([member])
    for label, end in [
        ("short-header", 511),
        ("short-body", 514),
        ("short-padding", 1023),
    ]:
        yield label, complete[:end], "[invalid_input]"
    orphan = tarfile.TarInfo("orphan")
    orphan.type = tarfile.XHDTYPE
    payload = b"14 path=namex\n"
    orphan.size = len(payload)
    yield "orphan-pax", archive([(orphan, payload)]), "following member"
    yield (
        "repeated-pax",
        archive([(orphan, payload), (orphan, payload), member]),
        "duplicate tar extension",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED:", reason, file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-metadata-policy-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    observer = NodeObserver(session)
    checks, evidence = [], {}
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "evidence": evidence,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "input_driver_sha256": digest(REPO / "scripts/test_image_inputs.py"),
        "sparse_fixture_sha256": hashlib.sha256(sparse_layer()).hexdigest(),
        "assets_sha256": digest(args.assets),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "fixture_sha256": digest(args.fixture / "fixture.json"),
        "host_kernel": os.uname().release,
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())

    def checked(name):
        checks.append(name)
        print("PASS:", name, flush=True)

    def preparation(name):
        return json.loads(session.command("image", "inspect", name))["preparation"]

    try:
        session.start()
        for name, raw, expected in cases():
            files = layout(layer=raw)
            source = args.report_dir / (name + ".oci.tar")
            source.write_bytes(
                archive([regular(key, value) for key, value in sorted(files.items())])
            )
            request = str(uuid.uuid4())
            result = session.execute(
                "image",
                "import",
                source,
                "--name",
                name,
                "--request-id",
                request,
                expected=1,
            )
            assert "[invalid_input]" in result.stderr and expected in result.stderr, (
                result.stderr
            )
            job = session.wait(
                lambda: (
                    value
                    if (value := preparation(name))["cleanup"] == "resources_removed"
                    else None
                ),
                timeout=40,
            )
            assert (
                job["state"]["kind"] == "failed"
                and job["state"]["category"] == "invalid_input"
            ), job
            assert job["resolution"] is None, job
            serial = bytes(
                json.loads(
                    (root / "preparations" / job["id"] / "serial.json").read_bytes()
                )["bytes"]
            )
            assert b"CELL_BUILDER_MATERIALIZING" not in serial, serial
            (args.report_dir / (name + ".serial.txt")).write_bytes(serial)
            assert json.loads(session.command("ps", "--json")) == []
            assert not list((root / "images").iterdir())
            evidence[name] = {
                "preparation": job,
                "input_sha256": digest(source),
                "layer_sha256": hashlib.sha256(raw).hexdigest(),
            }
            checked(name + "_fails_before_unpacking_and_publishes_no_prepared_image")
            if name == "file-flags":
                replay = session.execute(
                    "image",
                    "import",
                    source,
                    "--name",
                    name,
                    "--request-id",
                    request,
                    expected=1,
                )
                assert "[invalid_input]" in replay.stderr
                assert preparation(name) == job
                checked("failed_import_replay_retains_the_original_attempt_and_failure")

        positive = root / "positive"
        shutil.copytree(args.fixture / "layout", positive)
        index = json.loads((positive / "index.json").read_bytes())
        descriptor = index["manifests"][0]
        manifest = json.loads(
            (
                positive / "blobs/sha256" / descriptor["digest"].split(":")[1]
            ).read_bytes()
        )
        config = json.loads(
            (
                positive / "blobs/sha256" / manifest["config"]["digest"].split(":")[1]
            ).read_bytes()
        )

        def put(data):
            checksum = hashlib.sha256(data).hexdigest()
            (positive / "blobs/sha256" / checksum).write_bytes(data)
            return "sha256:" + checksum, len(data)

        raw = positive_layer()
        checksum, length = put(gzip.compress(raw, mtime=0))
        manifest["layers"].append(
            {
                "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                "digest": checksum,
                "size": length,
            }
        )
        config["rootfs"]["diff_ids"].append("sha256:" + hashlib.sha256(raw).hexdigest())
        manifest["config"]["digest"], manifest["config"]["size"] = put(encode(config))
        descriptor["digest"], descriptor["size"] = put(encode(manifest))
        (positive / "index.json").write_bytes(encode(index))
        evidence["positive_manifest"] = descriptor["digest"]
        session.command("image", "import", positive, "--name", "positive")
        session.command(
            "run",
            "-d",
            "--name",
            "positive",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "positive",
        )
        assert (
            session.command("exec", "positive", "--", "/meta/probe", "read", "/policy")
            == "works"
        )
        value = json.loads(
            session.command("exec", "positive", "--", "/meta/probe", "stat", "/policy")
        )
        assert (
            value["uid"],
            value["gid"],
            value["mtime_sec"],
            value["mtime_nsec"],
        ) == (1001, 1002, -1, 500000000), value
        assert (
            session.command(
                "exec",
                "positive",
                "--",
                "/meta/probe",
                "xattr",
                "/policy",
                "user.binary",
            )
            == "000aff3d76616c75650a\n"
        )
        evidence["positive_stat"] = value
        checked(
            "binary_pax_record_preserves_following_size_owner_and_fractional_time_overrides"
        )
        value = json.loads(
            session.command(
                "exec", "positive", "--", "/meta/probe", "stat", "/gnu-negative"
            )
        )
        assert (value["mtime_sec"], value["mtime_nsec"]) == (-1, 0), value
        evidence["gnu_negative_stat"] = value
        checked("signed_gnu_header_timestamp_is_preserved")
        report["result"] = "diagnostic_pass"
    except Exception:
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                session.wait(
                    lambda: all(
                        item["preparation"]["cleanup"] == "resources_removed"
                        for item in json.loads(session.command("image", "ls", "--json"))
                    ),
                    timeout=40,
                )
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        except Exception:
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        try:
            report["observed_processes"] = observer.stop()
            if any(process(record) for record in report["observed_processes"]):
                raise RuntimeError("recorded metadata-policy process remains live")
        except Exception:
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        report["state_root"] = (
            None if report["result"] == "diagnostic_pass" else str(root)
        )
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if report["state_root"] is None:
            shutil.rmtree(root)
    return 0 if report["result"] == "diagnostic_pass" else 1


if __name__ == "__main__":
    sys.exit(main())
