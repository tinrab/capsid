#!/usr/bin/env python3
"""Reject malformed OCI inputs through the public CLI and real builder VMs.

Each case must fail before application creation, publish no prepared image,
release its builder resources, and leave an unrelated host sentinel unchanged.
"""

import argparse
import gzip
import hashlib
import io
import json
import os
import shutil
import sys
import tarfile
import time
import traceback
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
INDEX = "application/vnd.oci.image.index.v1+json"
LAYER = "application/vnd.oci.image.layer.v1.tar+gzip"


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def archive(entries):
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w", format=tarfile.USTAR_FORMAT) as output:
        for header, data in entries:
            output.addfile(header, io.BytesIO(data) if data is not None else None)
    return stream.getvalue()


def regular(name, data):
    header = tarfile.TarInfo(name)
    header.size, header.mode = len(data), 0o644
    return header, data


def blob(files, document, media):
    data = encode(document)
    identity = hashlib.sha256(data).hexdigest()
    files["blobs/sha256/" + identity] = data
    return {"digest": "sha256:" + identity, "size": len(data), "mediaType": media}


def layout(
    *,
    config_changes=None,
    layer=None,
    encoded_layer=None,
    media=LAYER,
    diff_id=None,
    layers=1,
    manifest_changes=None,
):
    if encoded_layer is None:
        raw = (
            archive([regular("ordinary-file", b"content\n")])
            if layer is None
            else layer
        )
        compressed, checksum = (
            gzip.compress(raw, mtime=0),
            "sha256:" + hashlib.sha256(raw).hexdigest(),
        )
    else:
        compressed, checksum = encoded_layer
    identity = hashlib.sha256(compressed).hexdigest()
    files = {
        "oci-layout": encode({"imageLayoutVersion": "1.0.0"}),
        "blobs/sha256/" + identity: compressed,
    }
    configuration = {
        "architecture": "amd64",
        "os": "linux",
        "rootfs": {"type": "layers", "diff_ids": [diff_id or checksum] * layers},
        "config": {"Cmd": ["/bin/echo", "must-not-run"]},
    }
    configuration.update(config_changes or {})
    config = blob(files, configuration, "application/vnd.oci.image.config.v1+json")
    manifest = {
        "schemaVersion": 2,
        "mediaType": MANIFEST,
        "config": config,
        "layers": [
            {
                "digest": "sha256:" + identity,
                "size": len(compressed),
                "mediaType": media,
            }
        ]
        * layers,
    }
    manifest.update(manifest_changes or {})
    descriptor = blob(files, manifest, MANIFEST)
    descriptor["platform"] = {"os": "linux", "architecture": "amd64"}
    files["index.json"] = encode({"schemaVersion": 2, "manifests": [descriptor]})
    return files


def compressed_zeros(size, filename=None):
    """Generate bounded-memory compressed test data and its complete DiffID."""
    stream, checksum = io.BytesIO(), hashlib.sha256()
    with gzip.GzipFile(
        filename="", fileobj=stream, mode="wb", compresslevel=1, mtime=0
    ) as output:

        def emit(data):
            checksum.update(data)
            output.write(data)

        if filename:
            header = tarfile.TarInfo(filename)
            header.size = size
            emit(header.tobuf())
        chunk = b"\0" * (1024 * 1024)
        remaining = size
        while remaining:
            count = min(remaining, len(chunk))
            emit(chunk[:count])
            remaining -= count
        if filename:
            emit(b"\0" * ((-size) % 512 + 1024))
    return stream.getvalue(), "sha256:" + checksum.hexdigest()


def rewrite_manifest(files, change):
    index = json.loads(files["index.json"])
    descriptor = index["manifests"][0]
    manifest = json.loads(files["blobs/sha256/" + descriptor["digest"].split(":")[1]])
    change(manifest)
    replacement = blob(files, manifest, MANIFEST)
    replacement["platform"] = descriptor["platform"]
    index["manifests"] = [replacement]
    files["index.json"] = encode(index)


def cases(sentinel):
    for label, name in (
        ("transport-relative-traversal", "../sentinel"),
        ("transport-absolute-path", str(sentinel)),
    ):
        yield (
            label,
            archive([regular(name, b"overwritten")]),
            "transport path escapes its layout",
        )
    for label, kind in (
        ("symlink", tarfile.SYMTYPE),
        ("hardlink", tarfile.LNKTYPE),
        ("fifo", tarfile.FIFOTYPE),
    ):
        header = tarfile.TarInfo("index.json")
        header.type = kind
        if kind != tarfile.FIFOTYPE:
            header.linkname = str(sentinel)
        yield (
            "transport-" + label,
            archive([(header, None)]),
            "transport links and special files are unsupported",
        )
    yield (
        "transport-duplicate",
        archive([regular("oci-layout", b"{}"), regular("oci-layout", b"{}")]),
        "File exists",
    )
    yield (
        "docker-save",
        archive([regular("manifest.json", b"[]")]),
        "Docker-save archives are unsupported",
    )
    yield (
        "transport-unexpected-file",
        archive([regular("unexpected", b"data")]),
        "unexpected OCI transport path",
    )

    def packed(files):
        return archive([regular(name, data) for name, data in sorted(files.items())])

    files = layout()
    files["oci-layout"] = encode({"imageLayoutVersion": "99.0.0"})
    yield "layout-version", packed(files), "expected OCI layout version 1.0.0"
    files = layout()
    index = json.loads(files["index.json"])
    index["manifests"] *= 2
    files["index.json"] = encode(index)
    yield "ambiguous-selection", packed(files), "ambiguous image selection"
    files = layout()
    rewrite_manifest(
        files, lambda value: value["config"].update(digest="sha256:" + "0" * 64)
    )
    yield "missing-config-blob", packed(files), "No such file or directory"
    files = layout()
    rewrite_manifest(
        files, lambda value: value["layers"][0].update(digest="sha256:" + "0" * 64)
    )
    yield "missing-layer-blob", packed(files), "No such file or directory"
    files = layout()
    rewrite_manifest(
        files, lambda value: value["config"].update(digest="sha512:" + "0" * 128)
    )
    yield "unsupported-digest", packed(files), "only sha256 digests are supported"
    files = layout()
    rewrite_manifest(
        files,
        lambda value: value["layers"][0].update(size=value["layers"][0]["size"] + 1),
    )
    yield "descriptor-size-mismatch", packed(files), "blob size or digest mismatch"
    files = layout()
    descriptor = json.loads(files["index.json"])["manifests"][0]
    manifest = json.loads(files["blobs/sha256/" + descriptor["digest"].split(":")[1]])
    layer_path = "blobs/sha256/" + manifest["layers"][0]["digest"].split(":")[1]
    content = files[layer_path]
    files[layer_path] = bytes([content[0] ^ 1]) + content[1:]
    yield "descriptor-digest-mismatch", packed(files), "blob size or digest mismatch"
    yield (
        "unsupported-platform",
        packed(layout(config_changes={"architecture": "arm64"})),
        "no matching Linux amd64 image",
    )
    yield (
        "unsupported-os-feature",
        packed(layout(config_changes={"os.features": ["unsupported-feature"]})),
        "no matching Linux amd64 image",
    )
    yield (
        "unsupported-cpu-variant",
        packed(layout(config_changes={"variant": "v3"})),
        "no matching Linux amd64 image",
    )
    for name, fields in (
        ("unsupported-descriptor-feature", {"os.features": ["required"]}),
        ("unsupported-descriptor-variant", {"variant": "v3"}),
    ):
        files = layout()
        index = json.loads(files["index.json"])
        index["manifests"][0]["platform"].update(fields)
        files["index.json"] = encode(index)
        yield name, packed(files), "no matching Linux amd64 image"
    yield (
        "unsupported-compression",
        packed(layout(media="application/vnd.oci.image.layer.v1.tar+zstd")),
        "unsupported layer media type",
    )
    yield (
        "layer-diffid-mismatch",
        packed(layout(diff_id="sha256:" + "0" * 64)),
        "uncompressed layer DiffID mismatch",
    )
    malformed = bytearray(tarfile.TarInfo("bad-checksum").tobuf() + b"\0" * 1024)
    malformed[0] ^= 1
    yield (
        "malformed-layer",
        packed(layout(layer=bytes(malformed))),
        "archive header checksum mismatch",
    )
    yield "too-many-layers", packed(layout(layers=129)), "too many layers"
    yield (
        "invalid-process-environment",
        packed(layout(config_changes={"config": {"Env": ["NO_ASSIGNMENT"]}})),
        "environment entry has no",
    )
    files = layout()
    index = json.loads(files["index.json"])
    index["padding"] = "x" * (1024 * 1024)
    files["index.json"] = encode(index)
    yield "json-size-limit", packed(files), "OCI JSON document exceeds 1 MiB"
    files = layout()
    index = json.loads(files["index.json"])
    descriptor = index["manifests"][0]
    for _ in range(6):
        descriptor = blob(
            files,
            {"schemaVersion": 2, "mediaType": INDEX, "manifests": [descriptor]},
            INDEX,
        )
    index["manifests"] = [descriptor]
    files["index.json"] = encode(index)
    yield (
        "index-depth-limit",
        packed(files),
        "image index nesting or descriptor limit exceeded",
    )
    header = tarfile.TarInfo("claimed-large-file")
    header.size = 1024 * 1024 * 1024 + 1
    yield (
        "declared-expansion-limit",
        packed(layout(layer=header.tobuf() + b"\0" * 1024)),
        "layer file count or expanded size limit exceeded",
    )
    raw = (
        b"".join(tarfile.TarInfo(f"empty-{index}").tobuf() for index in range(100_001))
        + b"\0" * 1024
    )
    yield (
        "layer-entry-count-limit",
        packed(layout(layer=raw)),
        "layer file count or expanded size limit exceeded",
    )
    yield (
        "actual-stream-expansion-limit",
        packed(layout(encoded_layer=compressed_zeros(1024 * 1024 * 1024 + 4096))),
        "expanded layer byte limit exceeded",
    )
    yield (
        "builder-output-disk-limit",
        packed(
            layout(
                encoded_layer=compressed_zeros(
                    400 * 1024 * 1024, "too-large-for-output-disk"
                )
            )
        ),
        "materialized filesystem exceeds output disk limit",
    )
    yield (
        "builder-work-disk-full",
        packed(
            layout(
                encoded_layer=compressed_zeros(
                    600 * 1024 * 1024, "too-large-for-work-disk"
                )
            )
        ),
        "no space left on device",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--case-prefix", help="run only cases with this prefix")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-ii-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    observer = NodeObserver(session)
    driver_sha256 = digest(Path(__file__))
    observer_sha256 = digest(REPO / "scripts/node_observer.py")
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())
    (args.report_dir / "observer.py").write_bytes(
        (REPO / "scripts/node_observer.py").read_bytes()
    )
    guest_assets = json.loads(args.assets.read_bytes())
    results, clean = [], False
    control = None
    try:
        with scratch.TemporaryDirectory(
            prefix="cell-input-sentinel-", default_dir="/var/tmp"
        ) as outside:
            sentinel = Path(outside) / "sentinel"
            sentinel.write_bytes(b"unrelated host file must remain unchanged\n")
            before = (digest(sentinel), sentinel.stat().st_ino)
            sources = root / "test-inputs"
            sources.mkdir(mode=0o700)
            session.start()
            source = sources / "valid-control.tar"
            control_files = layout(config_changes={"variant": "v1"})
            supported = json.loads(control_files["index.json"])["manifests"][0]
            supported["platform"]["variant"] = "v1"
            children = [supported]
            for changes in ({"variant": "v3"}, {"os.features": ["required"]}):
                unsupported = layout(config_changes=changes)
                children.extend(json.loads(unsupported["index.json"])["manifests"])
                control_files.update(
                    {
                        key: value
                        for key, value in unsupported.items()
                        if key.startswith("blobs/")
                    }
                )
            children.append(
                {
                    **supported,
                    "platform": {
                        "os": "linux",
                        "architecture": "amd64",
                        "os.features": ["required"],
                    },
                }
            )
            nested = blob(
                control_files, {"schemaVersion": 2, "manifests": children}, INDEX
            )
            control_files["index.json"] = encode(
                {"schemaVersion": 2, "manifests": [nested]}
            )
            source.write_bytes(
                archive(
                    [
                        regular(name, data)
                        for name, data in sorted(control_files.items())
                    ]
                )
            )
            session.command("image", "import", source, "--name", "valid-control")
            control = json.loads(session.command("image", "inspect", "valid-control"))
            assert control["preparation"]["state"]["kind"] == "ready", control
            assert (
                control["preparation"]["resolution"]["manifest"] == supported["digest"]
            ), control
            session.command("image", "prune", "--all", "--json")
            assert (
                json.loads(session.command("image", "usage", "--json"))["used_bytes"]
                == 0
            )
            print(
                "PASS: nested mixed-profile index selects and converts baseline v1",
                flush=True,
            )
            known = {path.name for path in (root / "preparations").iterdir()}
            oversized = sources / "oversized.tar"
            with oversized.open("wb") as stream:
                stream.truncate(512 * 1024 * 1024 + 1)
            started = time.monotonic()
            failure = session.execute(
                "image", "import", oversized, "--name", "oversized", expected=1
            )
            assert "between 1 byte and 512 MiB" in failure.stderr, failure.stderr
            assert {path.name for path in (root / "preparations").iterdir()} == known
            assert json.loads(session.command("image", "ls", "--json")) == []
            results.append(
                {
                    "case": "client-source-byte-limit",
                    "seconds": time.monotonic() - started,
                    "archive_bytes": oversized.stat().st_size,
                    "cli_stderr": failure.stderr,
                    "rejected_before_preparation": True,
                }
            )
            print("PASS: client-source-byte-limit", flush=True)
            connection = UnixHTTP(session.socket_path)
            started = time.monotonic()
            try:
                connection.request(
                    "PUT",
                    "/v1/artifacts/" + "0" * 64,
                    body=b"",
                    headers={"Content-Length": str(oversized.stat().st_size)},
                )
                response = connection.getresponse()
                detail = response.read().decode()
                assert (
                    response.status == 413
                    and "artifact must contain 1 to 512 MiB" in detail
                ), (response.status, detail)
            finally:
                connection.close()
            assert {path.name for path in (root / "preparations").iterdir()} == known
            assert not list((root / "artifacts").iterdir())
            results.append(
                {
                    "case": "daemon-source-byte-limit",
                    "seconds": time.monotonic() - started,
                    "archive_bytes": oversized.stat().st_size,
                    "http_status": 413,
                    "rejected_before_preparation": True,
                }
            )
            print("PASS: daemon-source-byte-limit", flush=True)
            source_digests = set()
            for name, data, expected in cases(sentinel):
                if args.case_prefix and not name.startswith(args.case_prefix):
                    continue
                source = sources / (name + ".tar")
                source.write_bytes(data)
                source_digests.add(digest(source))
                started = time.monotonic()
                failure = session.execute(
                    "image", "import", source, "--name", name, expected=1
                )
                assert expected in failure.stderr, failure.stderr

                def finished(name=name):
                    entry = json.loads(session.command("image", "inspect", name))
                    return (
                        entry
                        if entry["preparation"]["cleanup"] == "resources_removed"
                        else None
                    )

                entry = session.wait(finished)
                preparation = entry["preparation"]
                assert preparation["state"]["kind"] == "failed", entry
                directory = root / "preparations" / preparation["id"]
                serial = bytes(
                    json.loads((directory / "serial.json").read_bytes())["bytes"]
                ).decode(errors="replace")
                assert expected in serial and "CELL_BUILDER_FAILED" in serial, serial[
                    -4096:
                ]
                if (
                    name.startswith("unsupported-")
                    and name != "unsupported-compression"
                ):
                    assert "CELL_BUILDER_MATERIALIZING" not in serial, serial[-4096:]
                assert (
                    "CELL_BUILDER_RESULT:" not in serial
                    and "CELL_BUILDER_COMMITTED" not in serial
                )
                assert (
                    not (directory / "vm").exists()
                    and not (directory / "input").exists()
                )
                assert not list((root / "images").iterdir())
                # Failed inputs may retain verified transport archives until GC.
                for artifact in (root / "artifacts").iterdir():
                    assert (
                        artifact.name in source_digests
                        and digest(artifact) == artifact.name
                    )
                assert session.command("ps", "--json").strip() == "[]"
                assert (digest(sentinel), sentinel.stat().st_ino) == before
                assert sorted(path.name for path in Path(outside).iterdir()) == [
                    "sentinel"
                ]
                results.append(
                    {
                        "case": name,
                        "seconds": time.monotonic() - started,
                        "archive_sha256": digest(source),
                        "archive_bytes": len(data),
                        "expected_diagnostic": expected,
                        "preparation": preparation,
                        "cli_stderr": failure.stderr,
                        "serial_tail": serial[-4096:],
                    }
                )
                print(f"PASS: {name}", flush=True)
            session.command("image", "prune", "--all", "--json")
            usage = json.loads(session.command("image", "usage", "--json"))
            assert (
                usage["used_bytes"] == 0
                and usage["reserved_bytes"] == 0
                and usage["leases"] == 0
            ), usage
            clean = True
    finally:
        session.stop_daemon()
        observed, cleanup_error = [], None
        try:
            observed = observer.stop()
            if any(process(record) for record in observed):
                raise RuntimeError("recorded input-validation process remains live")
        except Exception:  # noqa: BLE001 - retain cleanup failure evidence
            clean = False
            cleanup_error = traceback.format_exc()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "cases": results,
            "checks": [item["case"] for item in results],
            "observed_processes": observed,
            "cleanup_error": cleanup_error,
            "observer_sha256": observer_sha256,
            "valid_control": control,
            "cell_sha256": digest(session.cell),
            "driver_sha256": driver_sha256,
            "guest_assets": guest_assets,
            "host_kernel": os.uname().release,
            "state_root": str(root) if not clean else None,
        }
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
    print(
        f"PASS: {len(results)} image rejection cases, no publication or application launch"
    )
    return 0 if clean else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - report acceptance failure
        traceback.print_exc()
        sys.exit(1)
