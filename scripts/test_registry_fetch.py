#!/usr/bin/env python3
"""Drive the native registry acquisition example against deterministic HTTP/TLS fixtures."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
from pathlib import Path

import scratch
from guest_images import digest
from registry_fixture import TOKEN, RegistryFixture

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--reader", type=Path, default=REPO / "target/debug/examples/fetch"
    )
    parser.add_argument("--layout", type=Path, default=REPO / "fixtures/oci/hello")
    parser.add_argument(
        "--other-layout", type=Path, default=REPO / "fixtures/oci/nonroot"
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-registry-", default_dir="/var/tmp"))
    fixtures, checks = [], []
    outputs = []
    clean = False
    reader = root / "fetch"
    shutil.copyfile(args.reader, reader)
    reader.chmod(0o700)

    def drive(server, name, *options, expected=0, allow=True, reference=None):
        command = [
            str(reader),
            reference or f"{server.authority}/test/app:{name}",
            *map(str, options),
        ]
        if allow and not server.tls:
            command += ["--insecure-registry", server.authority]
        environment = dict(
            os.environ,
            HTTPS_PROXY="http://127.0.0.1:1",
            HTTP_PROXY="http://127.0.0.1:1",
        )
        result = subprocess.run(
            command, capture_output=True, text=True, timeout=20, env=environment
        )
        outputs.extend([result.stdout, result.stderr])
        assert result.returncode == expected, (command, result.stdout, result.stderr)
        assert (
            TOKEN not in result.stdout + result.stderr
            and "fixture-secret-url" not in result.stderr
        )
        return result

    try:
        registry = RegistryFixture(args.layout, args.other_layout)
        cdn = RegistryFixture(args.layout)
        fixtures += [registry, cdn]
        plan = root / "resolution.json"
        first = json.loads(drive(registry, "latest", "--plan-out", plan).stdout)
        assert first["manifest"]["digest"] == registry.primary
        assert not any(
            record["path"].endswith(registry.layer) for record in registry.records
        )
        assert TOKEN.encode() not in plan.read_bytes()
        registry.selected = registry.other
        layout = root / "pinned-layout"
        second = json.loads(
            drive(registry, "latest", "--plan-in", plan, "--layout", layout).stdout
        )
        assert second["manifest"]["digest"] == registry.primary
        assert (
            layout / "blobs/sha256" / registry.layer.split(":")[1]
        ).read_bytes() == registry.blobs[registry.layer]
        assert (
            json.loads((layout / "index.json").read_text())["manifests"][0]["digest"]
            == registry.primary
        )
        checks += [
            "resolve_does_not_download_layers_or_persist_tokens",
            "saved_resolution_fetches_original_digest_after_tag_moves",
            "ambient_proxy_settings_are_not_used",
        ]
        index = json.loads(drive(registry, "index").stdout)
        assert (
            index["root"]["digest"] == registry.index
            and index["manifest"]["digest"] == registry.primary
        )
        assert not any(
            record["path"].endswith("sha256:" + "0" * 64) for record in registry.records
        )
        checks.append(
            "multi_platform_index_selects_linux_amd64_without_fetching_other_architectures"
        )
        docker = json.loads(
            drive(registry, "docker", "--layout", root / "docker-layout").stdout
        )
        assert docker["manifest"]["digest"] == registry.docker
        checks.append("docker_schema_two_bytes_and_digest_are_preserved")
        assert "ambiguous" in drive(registry, "ambiguous", expected=1).stderr
        checks.append("ambiguous_platform_selection_is_rejected")
        missing = drive(registry, "index", allow=False, expected=1)
        assert "transport" in missing.stderr
        checks.append("http_is_not_implicitly_enabled_for_loopback")
        for mode, expected in (
            ("too-large", "limit"),
            ("chunked-large", "limit"),
            ("bad-header", "mismatch"),
            ("large-token", "limit"),
        ):
            registry.mode = mode
            result = drive(registry, "latest", expected=1)
            assert expected in result.stderr, result.stderr
            checks.append(mode.replace("-", "_") + "_is_rejected")
        registry.mode = "loop"
        start = len(registry.records)
        assert "five redirects" in drive(registry, "latest", expected=1).stderr
        assert len(registry.records) - start == 6
        checks.append("redirect_loops_are_bounded_to_five_hops")
        registry.mode = "retry"
        start = len(registry.records)
        assert "HTTP 503" in drive(registry, "latest", expected=1).stderr
        assert len(registry.records) - start == 3
        checks.append("transient_status_retries_stop_after_two_retries")
        registry.selected = registry.primary
        registry.mode = "corrupt"
        partial = root / "corrupt-layout"
        assert (
            "mismatch"
            in drive(registry, "latest", "--layout", partial, expected=1).stderr
        )
        assert not (partial / "index.json").exists()
        assert not (partial / "blobs/sha256" / registry.layer.split(":")[1]).exists()
        checks.append("corrupt_blob_never_publishes_layout_or_leaves_partial_blob")
        registry.mode = "stall"
        partial = root / "stalled-layout"
        started = time.monotonic()
        assert (
            "deadline"
            in drive(
                registry, "latest", "--layout", partial, "--idle-ms", 200, expected=1
            ).stderr
        )
        assert time.monotonic() - started < 3
        assert not (partial / "blobs/sha256" / registry.layer.split(":")[1]).exists()
        checks.append("stalled_body_has_bounded_idle_time_and_partial_file_cleanup")
        registry.mode = "redirect"
        registry.cdn = cdn.origin
        drive(
            registry,
            "latest",
            "--layout",
            root / "redirect-layout",
            "--insecure-registry",
            cdn.authority,
        )
        assert [record for record in cdn.records if record["path"] == "/cdn"] and all(
            record["auth"] is None for record in cdn.records
        )
        assert all(
            record["query"].get("scope") == ["repository:test/app:pull"]
            for record in registry.records
            if record["path"] == "/token"
        )
        checks += [
            "cross_origin_redirects_do_not_receive_registry_authorization",
            "token_scope_is_repository_pull_instead_of_server_supplied_push_scope",
        ]
        altered = json.loads(plan.read_text())
        altered["metadata"][0]["bytes"][0] ^= 1
        changed = root / "tampered-plan.json"
        changed.write_text(json.dumps(altered))
        assert (
            "mismatch"
            in drive(registry, "latest", "--plan-in", changed, expected=1).stderr
        )
        checks.append("persisted_resolution_metadata_is_reverified_before_use")

        def openssl(*arguments):
            subprocess.run(
                ["openssl", *map(str, arguments)],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=20,
            )

        ca, ca_key, cert, key, csr = (
            root / name
            for name in ("ca.pem", "ca.key", "server.pem", "server.key", "server.csr")
        )
        openssl(
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            1,
            "-subj",
            "/CN=Cell registry fixture CA",
            "-keyout",
            ca_key,
            "-out",
            ca,
        )
        openssl(
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=127.0.0.1",
            "-keyout",
            key,
            "-out",
            csr,
        )
        extension = root / "extensions.conf"
        extension.write_text(
            "subjectAltName=IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\n"
        )
        openssl(
            "x509",
            "-req",
            "-in",
            csr,
            "-CA",
            ca,
            "-CAkey",
            ca_key,
            "-CAcreateserial",
            "-days",
            1,
            "-extfile",
            extension,
            "-out",
            cert,
        )
        secure = RegistryFixture(args.layout, tls=(cert, key))
        fixtures.append(secure)
        assert "transport" in drive(secure, "latest", expected=1).stderr
        assert (
            json.loads(drive(secure, "latest", "--ca", ca).stdout)["manifest"]["digest"]
            == secure.primary
        )
        checks += [
            "untrusted_tls_certificate_is_rejected",
            "explicit_root_certificate_allows_verified_tls",
        ]
        secure.mode = "downgrade"
        secure.cdn = cdn.origin
        before = len(cdn.records)
        assert (
            "downgrade"
            in drive(
                secure,
                "latest",
                "--ca",
                ca,
                "--insecure-registry",
                cdn.authority,
                "--layout",
                root / "downgrade-layout",
                expected=1,
            ).stderr
        )
        assert len(cdn.records) == before
        checks.append("https_redirect_cannot_downgrade_even_to_explicit_http_fixture")
        clean = True
    finally:
        for fixture in fixtures:
            fixture.close()
        report = {
            "schema_version": 1,
            "result": "pass" if clean else "failed",
            "checks": checks,
            "reader_sha256": digest(reader),
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(f"registry fixtures retained at {root}", file=sys.stderr)
    print(
        "PASS: registry metadata, pinned digest fetch, TLS, token scoping, redirects, bounds, and cleanup"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
