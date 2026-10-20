#!/usr/bin/env python3
"""Exercise daemon-owned registry pull, pinned retries, cached runs, and collection."""

import argparse
import copy
import json
import shutil
import sqlite3
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from registry_fixture import TOKEN, RegistryFixture, encode
from registry_fixture import identity as blob_identity
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--faults", action="store_true")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-pl-", default_dir="/var/tmp"))
    registry = RegistryFixture(
        REPO / "fixtures/oci/hello", REPO / "fixtures/oci/nonroot"
    )
    session = CliSession(
        args.cell,
        root,
        args.report_dir,
        args.diagnostic_unjailed,
        args.assets,
        daemon_args=("--registry-http-loopback", registry.authority),
    )
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    checks, timings = [], {}
    clean = False

    def request(method, path, body=None, status=200):
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request(
                method,
                path,
                None if body is None else json.dumps(body),
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            data = response.read()
            assert response.status in (
                status if isinstance(status, tuple) else (status,)
            ), (response.status, data)
            return json.loads(data)
        finally:
            connection.close()

    def start(reference, identity=None):
        identity = identity or str(uuid.uuid4())
        response = request(
            "POST", "/v1/image-pulls", {"request_id": identity, "reference": reference}
        )
        assert response["request"]["request_id"] == identity
        return identity

    def get(identity):
        return request("GET", f"/v1/image-pulls/{identity}")

    def done(identity):
        job = get(identity)
        if job["state"]["kind"] in ("ready", "failed"):
            assert job["state"]["kind"] == "ready", job
            return job
        return None

    def prune():
        identity = str(uuid.uuid4())
        deadline = time.monotonic() + 30
        while True:
            operation = request(
                "POST",
                "/v1/cache/prunes",
                {"request_id": identity, "all": True},
                status=(200, 503),
            )
            if "error" not in operation:
                break
            assert "cache accounting is busy" in operation["error"], operation
            assert time.monotonic() < deadline, operation
            time.sleep(0.05)
        while operation["state"]["kind"] == "running":
            assert time.monotonic() < deadline, operation
            time.sleep(0.05)
            operation = request("GET", f"/v1/cache/prunes/{identity}")
        assert operation["state"]["kind"] == "complete", operation
        return operation

    def arm(name):
        (faults / f"{name}.reached").unlink(missing_ok=True)
        (faults / name).touch(mode=0o600)

    def reached(name):
        return session.wait(
            lambda: json.loads((faults / f"{name}.reached").read_text()), timeout=15
        )

    def run(name, source):
        assert (
            session.command(
                "run", "--name", name, "--memory-mib", 128, "--writable-mib", 64, source
            )
            == "works\n"
        )
        instance = session.inspect(name)
        session.command("rm", name)
        return instance

    try:
        session.start()
        missing = session.execute("image", "inspect", "[::1]:5000/test/app", expected=1)
        assert "invalid registry reference" in missing.stderr, missing.stderr
        checks.append("unsupported_registry_authority_is_rejected_before_node_lookup")
        # Resolve unsupported profiles before any layer transfer or builder launch.
        original = json.loads(registry.blobs[registry.primary])
        descriptor = {
            "mediaType": original["mediaType"],
            "digest": registry.primary,
            "size": len(registry.blobs[registry.primary]),
        }
        layer_digests = {layer["digest"] for layer in original["layers"]}
        index_media = "application/vnd.oci.image.index.v1+json"
        variants = []
        for label, changes in (
            ("config-architecture", {"architecture": "arm64"}),
            ("config-variant", {"variant": "v3"}),
            ("config-features", {"os.features": ["required"]}),
        ):
            manifest = copy.deepcopy(original)
            config = json.loads(registry.blobs[manifest["config"]["digest"]])
            config.update(changes)
            raw = encode(config)
            checksum = blob_identity(raw)
            registry.blobs[checksum] = raw
            manifest["config"].update(digest=checksum, size=len(raw))
            checksum = registry.add_manifest(manifest)
            variants.append(
                (
                    label,
                    {
                        **descriptor,
                        "digest": checksum,
                        "size": len(registry.blobs[checksum]),
                    },
                )
            )
        for label, changes in (
            ("descriptor-variant", {"variant": "v3"}),
            ("descriptor-features", {"os.features": ["required"]}),
        ):
            variants.append(
                (
                    label,
                    {
                        **descriptor,
                        "platform": {"os": "linux", "architecture": "amd64", **changes},
                    },
                )
            )
        for label, child in variants:
            checksum = registry.add_manifest(
                {"schemaVersion": 2, "mediaType": index_media, "manifests": [child]}
            )
            before = len(registry.records)
            preparations = set((root / "preparations").iterdir())
            failed = session.execute(
                "pull", f"{registry.authority}/test/app@{checksum}", expected=1
            )
            assert "no matching Linux amd64 image" in failed.stderr, failed.stderr
            assert not any(
                record["path"].rsplit("/", 1)[-1] in layer_digests
                for record in registry.records[before:]
            )
            assert set((root / "preparations").iterdir()) == preparations
            assert json.loads(session.command("ps", "--json")) == []
            checks.append(f"{label}_rejected_before_layer_transfer_or_preparation")
        nested = registry.add_manifest(
            {
                "schemaVersion": 2,
                "mediaType": index_media,
                "manifests": [variants[1][1], variants[2][1], descriptor],
            }
        )
        nested = registry.add_manifest(
            {
                "schemaVersion": 2,
                "mediaType": index_media,
                "manifests": [
                    {
                        "mediaType": index_media,
                        "digest": nested,
                        "size": len(registry.blobs[nested]),
                    }
                ],
            }
        )
        mixed = run("mixed-profiles", f"{registry.authority}/test/app@{nested}")
        assert mixed["creation_input"]["manifest"] == registry.primary
        checks.append(
            "nested_index_skips_unsupported_config_profiles_and_runs_supported_image"
        )
        reference = f"{registry.authority}/test/app:index"
        identity = str(uuid.uuid4())
        started = time.monotonic()
        # Submit through the public CLI, with acquisition performed on the node.
        result = json.loads(
            session.command("pull", reference, "--request-id", identity, "--json")
        )
        timings["cold_pull_seconds"] = time.monotonic() - started
        assert result["state"]["kind"] == "ready"
        assert result["selection"]["root"] == registry.index
        assert result["selection"]["manifest"] == registry.primary
        checks.append("public_pull_resolves_index_and_prepares_selected_manifest")
        for item in result["selection"]["objects"]:
            file = root / "artifacts" / item["digest"].split(":", 1)[1]
            assert (
                file.stat().st_size == item["bytes"]
                and digest(file) == item["digest"].split(":", 1)[1]
            )
        checks.append("verified_source_blobs_are_stored_by_digest")
        before = len(registry.records)
        registry.selected = registry.other
        assert (
            json.loads(
                session.command("pull", reference, "--request-id", identity, "--json")
            )["preparation"]
            == result["preparation"]
        )
        assert len(registry.records) == before
        request(
            "POST",
            "/v1/image-pulls",
            {
                "request_id": identity,
                "reference": f"{registry.authority}/test/app:docker",
            },
            status=409,
        )
        checks.append(
            "pull_request_retries_keep_original_selection_and_reject_changed_input"
        )
        first = run("from-registry", reference)
        assert first["creation_input"]["manifest"] == registry.primary
        immutable = f"{registry.authority}/test/app@{registry.index}"
        assert (
            run("by-root-digest", immutable)["creation_input"]["manifest"]
            == registry.primary
        )
        checks.append("tag_and_immutable_index_reference_run_without_manual_import")
        session.stop_daemon()
        registry.mode = "retry"
        session.start()
        before = len(registry.records)
        assert (
            run("offline", reference)["creation_input"]["manifest"] == registry.primary
        )
        assert len(registry.records) == before
        checks.append(
            "prepared_registry_image_runs_after_daemon_restart_without_registry_access"
        )
        registry.mode = "normal"
        docker = f"{registry.authority}/test/app:docker"
        result2 = json.loads(session.command("pull", docker, "--json"))
        assert result2["selection"]["manifest"] == registry.docker
        assert (
            run("docker-schema-two", docker)["creation_input"]["manifest"]
            == registry.docker
        )
        checks.append(
            "public_pull_and_run_support_docker_schema_two_preserving_original_identity"
        )
        prune()
        old = get(identity)
        assert old["state"]["kind"] == "ready"
        evicted = request("GET", f"/v1/image-preparations/{old['preparation']}")
        assert evicted["availability"] == "evicted"
        assert (
            "evicted"
            in session.execute(
                "pull", reference, "--request-id", identity, expected=1
            ).stderr
        )
        checks.append("prune_evicts_artifacts_without_replaying_historical_pull")

        if args.faults:
            reference = f"{registry.authority}/test/app:latest"
            for checkpoint in ("pull_resolved", "pull_transferred", "pull_archived"):
                registry.selected = registry.primary
                arm(checkpoint)
                identity2 = str(uuid.uuid4())
                if checkpoint == "pull_resolved":
                    connection = session.send(
                        "/v1/image-pulls",
                        {"request_id": identity2, "reference": reference},
                    )
                    reached(checkpoint)
                    connection.close()
                    checks.append(
                        "accepted_pull_survives_client_disconnect_without_reading_mutation_response"
                    )
                else:
                    start(reference, identity2)
                details = reached(checkpoint)
                assert (
                    details["request_id"] == identity2
                    and details["process"]["pid"] == session.daemon.pid
                )
                pinned = get(identity2)
                assert pinned["selection"]["manifest"] == registry.primary
                started = time.monotonic()
                assert (
                    session.health()
                    and json.loads(session.command("ps", "--json")) == []
                )
                assert time.monotonic() - started < 2
                prune()
                assert (
                    root
                    / "artifacts"
                    / pinned["selection"]["plan"]["digest"].split(":", 1)[1]
                ).exists()
                session.crash_daemon()
                registry.selected = registry.other
                (faults / checkpoint).unlink()
                before = len(registry.records)
                session.start()
                completed = session.wait(
                    lambda identity2=identity2: done(identity2), timeout=60
                )
                assert completed["selection"]["manifest"] == registry.primary
                assert not any(
                    entry["path"].endswith("/manifests/latest")
                    for entry in registry.records[before:]
                )
                assert (
                    run(f"recovered-{checkpoint}", reference)["creation_input"][
                        "manifest"
                    ]
                    == registry.primary
                )
                checks.append(
                    f"{checkpoint}_restart_and_prune_preserve_committed_digest_without_tag_resolution"
                )
                prune()

            registry.selected = registry.primary
            older = str(uuid.uuid4())
            checkpoint = f"pull_resolved-{older}"
            arm(checkpoint)
            start(reference, older)
            reached(checkpoint)
            registry.selected = registry.other
            newer = start(reference)
            latest = session.wait(lambda: done(newer), timeout=60)
            assert latest["selection"]["manifest"] == registry.other
            session.crash_daemon()
            (faults / checkpoint).unlink()
            session.start()
            previous = session.wait(lambda: done(older), timeout=60)
            assert previous["selection"]["manifest"] == registry.primary
            catalog = json.loads(session.command("image", "inspect", reference))
            assert (
                catalog["preparation"]["state"]["image"]["manifest"] == registry.other
            )
            assert (
                session.command(
                    "run",
                    "--name",
                    "latest-generation",
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    64,
                    "--entrypoint",
                    "",
                    reference,
                    "--",
                    "/bin/echo",
                    "works",
                )
                == "works\n"
            )
            assert (
                session.inspect("latest-generation")["creation_input"]["manifest"]
                == registry.other
            )
            session.command("rm", "latest-generation")
            checks.append(
                "older_pull_finishing_after_restart_cannot_overwrite_newer_tag_generation"
            )
            prune()

            registry.selected = registry.primary
            damaged = str(uuid.uuid4())
            checkpoint = f"pull_resolved-{damaged}"
            arm(checkpoint)
            start(reference, damaged)
            reached(checkpoint)
            pinned = get(damaged)
            session.crash_daemon()
            path = (
                root
                / "artifacts"
                / pinned["selection"]["plan"]["digest"].split(":", 1)[1]
            )
            path.chmod(0o600)
            data = path.read_bytes()
            path.write_bytes(bytes([data[0] ^ 1]) + data[1:])
            (faults / checkpoint).unlink()
            registry.selected = registry.other
            before = len(registry.records)
            session.start()
            failed = session.wait(
                lambda: (
                    job if (job := get(damaged))["state"]["kind"] == "failed" else None
                )
            )
            assert "checksum mismatch" in failed["state"]["reason"], failed
            assert len(registry.records) == before
            assert json.loads(session.command("ps", "--json")) == []
            checks.append(
                "corrupt_committed_plan_fails_without_resolving_tag_or_launching_builder"
            )
            prune()

        for path in (root / "artifacts").iterdir():
            if path.is_file() and path.stat().st_size <= 40 * 1024 * 1024:
                assert TOKEN.encode() not in path.read_bytes()
        for db in ("pulls.db", "images.db", "controller.db"):
            connection = sqlite3.connect(root / db)
            try:
                assert TOKEN not in "\n".join(connection.iterdump())
            finally:
                connection.close()
        checks.append("transient_registry_token_is_absent_from_cas_and_durable_records")
        prune()
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        checks.append("completed_pull_sources_and_prepared_artifacts_can_be_collected")
        session.stop_daemon()
        session.cache_limit_mib = 1
        session.start()
        registry.selected = registry.primary
        limited = str(uuid.uuid4())
        rejected = session.execute(
            "pull",
            f"{registry.authority}/test/app:latest",
            "--request-id",
            limited,
            expected=1,
        )
        assert "cache quota exhausted" in rejected.stderr, rejected.stderr
        assert get(limited)["state"]["kind"] == "failed"
        assert session.health() and json.loads(session.command("ps", "--json")) == []
        prune()
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        checks.append(
            "registry_source_and_archive_publication_obey_cache_quota_before_builder_launch"
        )
        clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        except Exception:  # noqa: BLE001 - retain failed cleanup evidence
            clean = False
            traceback.print_exc()
        finally:
            session.stop_daemon()
            registry.close()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "timings_seconds": timings,
            "cell_sha256": digest(session.cell),
            "fault_injection": args.faults,
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm VM termination before removal",
                file=sys.stderr,
            )
    print(
        f"PASS: {len(checks)} public pull, registry retry, real VM, and collection checks"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - report acceptance failure
        traceback.print_exc()
        sys.exit(1)
