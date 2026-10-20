#!/usr/bin/env python3
"""Verify real musl, glibc, shellless, and non-root images in Firecracker.

Bases and probe provenance come from compatibility.json and fixture receipts.
No public registry access is needed after build_compat_fixtures.py --fetch.
"""

import argparse
import json
import os
import shutil
import sys
import time
import traceback
from pathlib import Path

import scratch
from build_compat_fixtures import verify_layout
from cli_session import CliSession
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
        "--fixtures", type=Path, default=REPO / "fixtures/oci/compatibility"
    )
    parser.add_argument("--lock", type=Path, default=REPO / "compatibility.json")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-cm-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    lock = json.loads(args.lock.read_bytes())
    driver_sha256 = digest(Path(__file__))
    guest_assets = json.loads(args.assets.read_bytes())
    checks, cases = [], []
    clean = False

    def timed(timings, key, *command):
        started = time.monotonic()
        result = session.command(*command)
        timings[key] = time.monotonic() - started
        return result

    def verify_probe(output, item):
        fields = dict(line.split("=", 1) for line in output.splitlines() if "=" in line)
        assert fields["libc"].startswith("glibc-"), output
        assert fields["uid"] == str(item["uid"]) and fields["gid"] == str(
            item["gid"]
        ), output
        assert fields["cwd"] == "/tmp" and fields["agent"] == "absent", output
        assert fields["shell"] == ("present" if item["shell"] else "absent"), output
        return fields

    def state(name, item, label):
        if item["probe"]:
            output = session.command("exec", name, "--", "/cell-probe", "read")
            fields = verify_probe(output, item)
            assert fields["state"] == label, output
        else:
            assert (
                session.command(
                    "exec", name, "--", "/bin/sh", "-c", "cat cell-compat-state"
                )
                == label + "\n"
            )
            assert (
                session.command(
                    "exec", name, "--", "/bin/sh", "-c", "pwd; id -u; id -g"
                )
                == "/tmp\n0\n0\n"
            )

    try:
        session.start()
        for item in lock["images"]:
            receipt = json.loads(
                (args.fixtures / (item["name"] + ".json")).read_bytes()
            )
            assert receipt["base"] == item
            verify_layout(args.fixtures / item["name"], receipt["manifest"])
            alias = "compat-" + item["name"]
            timings = {}
            case = {"fixture": receipt, "checks": [], "timings_seconds": timings}
            cases.append(case)
            timed(
                timings,
                "cold_import",
                "image",
                "import",
                args.fixtures / item["name"],
                "--name",
                alias,
            )
            catalog = json.loads(session.command("image", "inspect", alias))
            prepared = catalog["preparation"]["state"]["image"]
            assert prepared["manifest"] == receipt["manifest"]
            case["prepared"] = prepared
            case["checks"].append(
                "pinned_fixture_converts_with_original_manifest_identity"
            )
            name = item["name"] + "-finite"
            if item["probe"]:
                output = timed(
                    timings,
                    "finite_run",
                    "run",
                    "--name",
                    name,
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    64,
                    alias,
                )
                case["runtime"] = verify_probe(output, item)
                assert "COMPAT_WORKS\n" in output
            else:
                output = timed(
                    timings,
                    "finite_run",
                    "run",
                    "--name",
                    name,
                    "--entrypoint",
                    "/bin/sh",
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    64,
                    alias,
                    "--",
                    "-c",
                    "ldd /bin/busybox; id -u; id -g; echo MUSL_WORKS",
                )
                assert "ld-musl-x86_64.so.1" in output and output.endswith(
                    "0\n0\nMUSL_WORKS\n"
                ), output
                case["runtime"] = {"libc": "musl", "loader_output": output}
            assert session.inspect(name)["observed"]["outcome"] == {
                "kind": "code",
                "value": 0,
            }
            session.command("rm", name)
            case["checks"].append(
                "finite_application_runs_with_real_image_libc_and_identity"
            )
            if item["probe"]:
                metadata = item["name"] + "-metadata"
                output = session.command(
                    "run",
                    "--name",
                    metadata,
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    64,
                    alias,
                    "--",
                    "metadata",
                )
                verify_probe(output, item)
                assert output.endswith("METADATA_PRESERVED\n"), output
                session.command("rm", metadata)
                case["checks"].append(
                    "pax_user_xattr_ownership_mode_mtime_hardlink_and_symlink_survive_materialization"
                )
            manifest = json.loads(
                (root / "images" / prepared["id"] / "prepared.json").read_bytes()
            )
            case["artifacts"] = {
                key: manifest[key] for key in ("kernel", "runtime", "application")
            }
            application = (
                root / "images" / prepared["id"] / manifest["application"]["path"]
            )
            before_image = digest(application)
            assert before_image == manifest["application"]["sha256"]
            names = []
            snapshots = {}
            for label in ("first", "second"):
                name = item["name"] + "-" + label
                names.append(name)
                command = [
                    "run",
                    "-d",
                    "--name",
                    name,
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    64,
                    "--workdir",
                    "/tmp",
                    "--env",
                    f"CELL_COMPAT_LABEL={label}",
                ]
                if item["probe"]:
                    command += [alias, "--", "long"]
                else:
                    command += [
                        "--entrypoint",
                        "/bin/sh",
                        alias,
                        "--",
                        "-c",
                        "trap 'echo COMPAT_STOPPED; exit 23' TERM; printf '%s\\n' \"$CELL_COMPAT_LABEL\" > cell-compat-state; echo COMPAT_STARTED; while :; do sleep 1; done",
                    ]
                timed(timings, f"{label}_warm_launch", *command)
                session.wait(lambda: "COMPAT_STARTED" in session.command("logs", name))
                instance = session.inspect(name)
                assert instance["spec"]["image"] == prepared["id"]
                assert instance["observed"] == {
                    "kind": "running",
                    "application_ready": False,
                }
                snapshots[name] = {
                    "attempt": instance["attempt"],
                    "status": json.loads(
                        (
                            root / "attempts" / instance["attempt"] / "status.json"
                        ).read_bytes()
                    ),
                }
                state(name, item, label)
            case["checks"].append(
                "two_long_running_instances_share_prepared_image_with_independent_writes"
            )
            if not item["shell"]:
                error = session.execute(
                    "exec", names[0], "--", "/bin/sh", "-c", "true", expected=1
                )
                assert "No such file or directory" in error.stderr, error.stderr
                state(names[0], item, "first")
                case["checks"].append(
                    "distroless_exec_has_no_hidden_shell_or_management_files"
                )
            session.stop_daemon()
            session.start()
            for name, label in zip(names, ("first", "second"), strict=True):
                instance = session.inspect(name)
                status = json.loads(
                    (
                        root / "attempts" / instance["attempt"] / "status.json"
                    ).read_bytes()
                )
                assert instance["attempt"] == snapshots[name]["attempt"]
                assert status["supervisor"] == snapshots[name]["status"]["supervisor"]
                assert status["vmm"] == snapshots[name]["status"]["vmm"]
                state(name, item, label)
            case["checks"].append(
                "daemon_restart_preserves_vmm_identity_exec_and_private_state"
            )
            session.command("stop", names[0])
            assert session.inspect(names[0])["observed"]["outcome"] == {
                "kind": "code",
                "value": 23,
            }
            assert "COMPAT_STOPPED" in session.command("logs", names[0])
            session.command("rm", names[0])
            state(names[1], item, "second")
            session.command("stop", names[1])
            assert session.inspect(names[1])["observed"]["outcome"] == {
                "kind": "code",
                "value": 23,
            }
            session.command("rm", names[1])
            assert digest(application) == before_image
            assert (
                json.loads(session.command("image", "inspect", alias))["preparation"][
                    "state"
                ]["image"]["id"]
                == prepared["id"]
            )
            case["checks"].append(
                "graceful_signal_exit_and_instance_removal_preserve_immutable_reusable_image"
            )
            case["cache_usage"] = json.loads(
                session.command("image", "usage", "--json")
            )
            checks += [item["name"] + ":" + check for check in case["checks"]]
            print(
                f"PASS: {item['name']}, {len(case['checks'])} checks, import {timings['cold_import']:.3f}s, warm launches {timings['first_warm_launch']:.3f}s/{timings['second_warm_launch']:.3f}s",
                flush=True,
            )
        session.command("image", "prune", "--all", "--json")
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        checks.append(
            "all_compatibility_images_can_be_collected_after_instance_removal"
        )
        clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        except Exception:
            clean = False
            traceback.print_exc()
        finally:
            session.stop_daemon()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "cases": cases,
            "cell_sha256": digest(session.cell),
            "driver_sha256": driver_sha256,
            "host_kernel": os.uname().release,
            "lock_sha256": digest(args.lock),
            "guest_assets": guest_assets,
            "application_memory_mib": 128,
            "application_writable_mib": 64,
            "state_root": str(root) if not clean else None,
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
        f"PASS: {len(checks)} real-image compatibility, metadata, lifecycle, and private-write checks"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
