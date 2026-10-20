#!/usr/bin/env python3
"""Verify application-layer link confinement with in-guest unpacker witnesses.

Build the dedicated trusted builder using --unpacker-wrapper guest/umoci-check.
The wrapper measures writable staging sentinels, source metadata, input, and
runtime outside the image root, including inode link counts, around umoci.
"""

import argparse
import gzip
import hashlib
import json
import os
import shutil
import subprocess
import sys
import traceback
from pathlib import Path

import scratch
from build_oci_fixture import layer
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites
from test_image_inputs import LAYER, MANIFEST, archive, blob, encode, regular

REPO = Path(__file__).resolve().parent.parent


def fixture(base, entries, target):
    files = {name: (base / name).read_bytes() for name in ("oci-layout", "index.json")}
    files.update(
        {
            "blobs/sha256/" + path.name: path.read_bytes()
            for path in (base / "blobs/sha256").iterdir()
        }
    )
    index = json.loads(files["index.json"])
    original = index["manifests"][0]
    manifest = json.loads(files["blobs/sha256/" + original["digest"].split(":")[1]])
    config = json.loads(
        files["blobs/sha256/" + manifest["config"]["digest"].split(":")[1]]
    )
    raw = layer(entries)
    compressed = gzip.compress(raw, mtime=0)
    checksum = hashlib.sha256(compressed).hexdigest()
    files["blobs/sha256/" + checksum] = compressed
    manifest["layers"].append(
        {"digest": "sha256:" + checksum, "size": len(compressed), "mediaType": LAYER}
    )
    config["rootfs"]["diff_ids"].append("sha256:" + hashlib.sha256(raw).hexdigest())
    config["config"]["Entrypoint"] = ["/bin/sh"]
    config["config"]["Cmd"] = [
        "-c",
        f'test "$(/bin/busybox cat {target})" = IMAGE_DATA || exit 42; echo LINK_CONFINED',
    ]
    manifest["config"] = blob(files, config, "application/vnd.oci.image.config.v1+json")
    selected = blob(files, manifest, MANIFEST)
    selected["platform"] = {"os": "linux", "architecture": "amd64"}
    index["manifests"] = [selected]
    files["index.json"] = encode(index)
    return archive(
        [regular(name, data) for name, data in sorted(files.items())]
    ), selected["digest"]


def cases():
    def entry(name, kind, data=b"", mode=0o755):
        return name, kind, data, mode, 0, 0

    yield (
        "absolute-symlink",
        [
            entry("work", "directory"),
            entry("absolute", "symlink", "/work"),
            entry("absolute/escape-sentinel", "file", b"IMAGE_DATA\n"),
        ],
        "/work/escape-sentinel",
        "ready",
    )
    yield (
        "parent-symlink",
        [
            entry("sub", "directory"),
            entry("sub/relative", "symlink", "../../"),
            entry("sub/relative/escape-sentinel", "file", b"IMAGE_DATA\n"),
        ],
        "/escape-sentinel",
        "ready",
    )
    yield (
        "symlink-chain",
        [
            entry("work", "directory"),
            entry("first", "symlink", "second"),
            entry("second", "symlink", "/work"),
            entry("first/escape-sentinel", "file", b"IMAGE_DATA\n"),
        ],
        "/work/escape-sentinel",
        "ready",
    )
    yield (
        "parent-hardlink",
        [entry("leaked", "hardlink", "../escape-sentinel")],
        "/leaked",
        "failed",
    )
    yield (
        "absolute-hardlink",
        [entry("leaked", "hardlink", "/work/escape-sentinel")],
        "/leaked",
        "failed",
    )
    yield (
        "parent-member",
        [entry("../escape-sentinel", "file", b"IMAGE_DATA\n")],
        "/escape-sentinel",
        "confined_or_rejected",
    )
    yield (
        "absolute-member",
        [entry("/work/escape-sentinel", "file", b"IMAGE_DATA\n")],
        "/work/escape-sentinel",
        "confined_or_rejected",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder-links/builder.json"
    )
    parser.add_argument("--base", type=Path, default=REPO / "fixtures/oci/hello")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    assets = json.loads(args.assets.read_bytes())
    assert assets["inputs"]["umoci_wrapper"] == digest(REPO / "guest/umoci-check"), (
        "build the instrumented trusted guest first"
    )
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-ll-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    report = {
        "schema_version": 1,
        "result": "failed",
        "cases": [],
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "guest_assets": assets,
        "host_kernel": os.uname().release,
    }
    clean = False
    try:
        session.start()
        for name, entries, target, expected in cases():
            data, selected = fixture(args.base, entries, target)
            source = root / (name + ".tar")
            source.write_bytes(data)
            # A rejected layer is an acceptable confinement result only where
            # the case explicitly allows it; ordinary in-image symlinks must work.
            result = subprocess.run(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "image",
                    "import",
                    str(source),
                    "--name",
                    name,
                ],
                capture_output=True,
                text=True,
                timeout=60,
                env=session.environment,
            )
            allowed = (
                (0, 1)
                if expected == "confined_or_rejected"
                else (0,)
                if expected == "ready"
                else (1,)
            )
            assert result.returncode in allowed, result.stderr

            def finished():
                record = json.loads(session.command("image", "inspect", name))[
                    "preparation"
                ]
                return record if record["cleanup"] == "resources_removed" else None

            preparation = session.wait(finished)
            directory = root / "preparations" / preparation["id"]
            serial = bytes(
                json.loads((directory / "serial.json").read_bytes())["bytes"]
            ).decode(errors="replace")
            assert (
                "CELL_UNPACK_SENTINELS_PRESERVED" in serial
                and "CELL_UNPACK_SENTINELS_CHANGED" not in serial
            ), serial[-8192:]
            if result.returncode == 0:
                assert (
                    preparation["state"]["kind"] == "ready"
                    and preparation["state"]["image"]["manifest"] == selected
                )
                assert (
                    session.command(
                        "run",
                        "--name",
                        "probe",
                        "--memory-mib",
                        128,
                        "--writable-mib",
                        64,
                        name,
                    )
                    == "LINK_CONFINED\n"
                )
                session.command("rm", "probe")
            else:
                assert preparation["state"]["kind"] == "failed"
                assert (
                    "CELL_BUILDER_RESULT:" not in serial
                    and "CELL_BUILDER_COMMITTED" not in serial
                )
            assert session.command("ps", "--json").strip() == "[]"
            report["cases"].append(
                {
                    "case": name,
                    "archive_sha256": digest(source),
                    "manifest": selected,
                    "preparation": preparation,
                    "serial_tail": serial[-8192:],
                    "cli_stderr": result.stderr,
                }
            )
            session.command("image", "prune", "--all", "--json")
            assert (
                json.loads(session.command("image", "usage", "--json"))["used_bytes"]
                == 0
            )
            print(
                f"PASS: {name}: {preparation['state']['kind']}, builder sentinels preserved",
                flush=True,
            )
        for artifact in assets["artifacts"].values():
            assert digest(args.assets.parent / artifact["path"]) == artifact["sha256"]
        clean = True
        report["result"] = (
            "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
        )
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
            report["state_root"] = str(root) if not clean else None
            (args.report_dir / "report.json").write_text(
                json.dumps(report, indent=2) + "\n"
            )
            if clean:
                shutil.rmtree(root)
            else:
                print(
                    f"state retained at {root}; confirm builder termination before removal",
                    file=sys.stderr,
                )
    print(f"PASS: {len(report['cases'])} application-layer link confinement checks")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
