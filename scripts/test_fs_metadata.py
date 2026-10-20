#!/usr/bin/env python3
"""Verify OCI filesystem metadata and application-visible permissions through actual VMs."""

import argparse
import json
import os
import shutil
import stat
import sys
import traceback
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-fs-meta-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    observer = NodeObserver(session)
    fixture = json.loads((args.fixture / "fixture.json").read_bytes())
    checks, failures, evidence = [], {}, {}
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "failed_checks": failures,
        "evidence": evidence,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "assets_sha256": digest(args.assets),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "host_kernel": os.uname().release,
        "fixture_sha256": digest(args.fixture / "fixture.json"),
        "fixture": fixture,
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())

    def check(name, action):
        try:
            value = action()
            if value is not None:
                evidence[name] = value
            checks.append(name)
            print("PASS:", name, flush=True)
        except Exception:
            failures[name] = traceback.format_exc()
            print("FAIL:", name, failures[name], file=sys.stderr, flush=True)

    def execute(*argv, user=None, target="metadata", expected=0):
        options = ["--user", user] if user else []
        return session.execute("exec", target, *options, "--", *argv, expected=expected)

    def metadata(path):
        return json.loads(execute("/meta/probe", "stat", path).stdout)

    def expect(value, wanted):
        assert value == wanted, (value, wanted)

    def attributes():
        for name, attributes in fixture["attributes"].items():
            for attribute, value in attributes.items():
                expect(
                    execute("/meta/probe", "xattr", "/meta/" + name, attribute).stdout,
                    value + "\n",
                )

    try:
        session.start()
        result = session.execute(
            "image", "import", args.fixture / "layout", "--name", "metadata", expected=0
        )
        evidence["import_stderr"] = result.stderr
        selected = json.loads(session.command("image", "inspect", "metadata"))[
            "preparation"
        ]
        assert selected["resolution"]["manifest"] == fixture["manifest"]
        serial = bytes(
            json.loads(
                (root / "preparations" / selected["id"] / "serial.json").read_bytes()
            )["bytes"]
        )
        (args.report_dir / "builder-serial.txt").write_bytes(serial)
        evidence["source_mtime_trace"] = [
            line
            for line in serial.decode(errors="replace").splitlines()
            if line.startswith("CELL_METADATA_SOURCE_")
        ]
        prepared = root / "images" / selected["state"]["image"]["id"] / "prepared.json"
        manifest = json.loads(prepared.read_bytes())
        application = prepared.parent / manifest["application"]["path"]
        before = digest(application)
        session.command(
            "run",
            "-d",
            "--name",
            "metadata",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "metadata",
        )
        session.command(
            "run",
            "-d",
            "--name",
            "independent",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "metadata",
        )

        def ownership():
            value = metadata("/meta/text")
            assert (value["uid"], value["gid"], value["mode"]) == (
                1001,
                1002,
                stat.S_IFREG | 0o640,
            ), value
            return value

        check("numeric_ownership_and_permission_bits_survive_preparation", ownership)

        def timestamps():
            expected = fixture.get(
                "timestamps",
                {"text": [1500000000, 123456789], "symlink": [1500000000, 123456789]},
            )
            values = {name: metadata("/meta/" + name) for name in expected}
            assert all(
                [value["mtime_sec"], value["mtime_nsec"]] == expected[name]
                for name, value in values.items()
            ), values
            return values

        check("file_and_symlink_nanosecond_mtime_survive_preparation", timestamps)

        def links():
            source, linked, symbolic = [
                metadata(path)
                for path in ("/meta/text", "/meta/hard-copy", "/meta/symlink")
            ]
            assert (
                source["ino"] == linked["ino"]
                and source["nlink"] == linked["nlink"] == 2
            )
            assert (symbolic["uid"], symbolic["gid"], symbolic["mode"]) == (
                1001,
                1002,
                stat.S_IFLNK | 0o777,
            ), symbolic
            expect(
                execute("/bin/busybox", "readlink", "/meta/symlink").stdout, "text\n"
            )
            return [source, linked, symbolic]

        check("hardlinks_and_symlink_identity_survive_preparation", links)

        def whiteouts():
            for path in (
                "/state/deleted",
                "/state/opaque/old",
                "/state/.wh.deleted",
                "/state/opaque/.wh..wh..opq",
            ):
                execute("/meta/probe", "stat", path, expected=21)
            expect(
                execute("/meta/probe", "read", "/state/opaque/new").stdout,
                "visible\n",
            )

        check("whiteouts_and_opaque_directories_apply_across_layers", whiteouts)
        check(
            "text_binary_acl_default_acl_and_capability_xattrs_survive_exactly",
            attributes,
        )

        def access_acl():
            expect(
                execute(
                    "/meta/probe", "read", "/meta/acl-file", user="1001:1001"
                ).stdout,
                "acl-readable\n",
            )
            execute(
                "/meta/probe", "read", "/meta/acl-file", user="1002:1002", expected=23
            )

        check("posix_access_acl_grants_only_the_named_user", access_acl)

        def default_acl():
            execute("/bin/sh", "-c", "printf 'inherited\\n' > /meta/default/created")
            expect(
                execute(
                    "/meta/probe", "read", "/meta/default/created", user="1001:1001"
                ).stdout,
                "inherited\n",
            )
            execute(
                "/meta/probe",
                "read",
                "/meta/default/created",
                user="1002:1002",
                expected=23,
            )

        check("default_acl_is_inherited_after_overlay_directory_copyup", default_acl)

        def capability():
            expect(
                json.loads(execute("/meta/probe", "identity", user="1001:1001").stdout),
                {"uid": 1001, "euid": 1001, "gid": 1001, "egid": 1001},
            )
            execute(
                "/meta/probe", "read", "/meta/root-only", user="1001:1001", expected=23
            )
            expect(
                execute(
                    "/meta/cap-probe", "read", "/meta/root-only", user="1001:1001"
                ).stdout,
                "cap-readable\n",
            )

        check(
            "file_capability_changes_guest_access_without_changing_launch_user",
            capability,
        )

        def setid():
            expect(
                json.loads(
                    execute("/meta/suid-probe", "identity", user="1001:1001").stdout
                ),
                {"uid": 1001, "euid": 0, "gid": 1001, "egid": 1001},
            )
            expect(
                json.loads(
                    execute("/meta/sgid-probe", "identity", user="1001:1001").stdout
                ),
                {"uid": 1001, "euid": 1001, "gid": 1001, "egid": 0},
            )

        check("setuid_and_setgid_bits_work_inside_the_application_vm", setid)

        def special_files():
            fifo, zero, block = [
                metadata("/meta/" + name) for name in ("fifo", "zero", "block")
            ]
            assert fifo["mode"] == stat.S_IFIFO | 0o600, fifo
            assert (zero["mode"], zero["major"], zero["minor"]) == (
                stat.S_IFCHR | 0o666,
                1,
                5,
            ), zero
            assert (block["mode"], block["major"], block["minor"]) == (
                stat.S_IFBLK | 0o600,
                7,
                0,
            ), block
            expect(
                execute("/meta/probe", "read", "/meta/zero", user="1001:1001").stdout,
                "\0" * 64,
            )
            return [fifo, zero, block]

        check(
            "fifo_character_and_block_device_metadata_have_guest_kernel_semantics",
            special_files,
        )

        def hardlink_write():
            execute(
                "/bin/sh", "-c", "printf 'changed\\n' > /meta/text", user="1001:1001"
            )
            expect(
                execute("/meta/probe", "read", "/meta/hard-copy").stdout, "changed\n"
            )
            expect(
                execute(
                    "/meta/probe", "read", "/meta/text", target="independent"
                ).stdout,
                "payload\n",
            )

        check(
            "hardlink_writes_share_state_within_one_instance_and_keep_other_instances_unchanged",
            hardlink_write,
        )
        check(
            "xattrs_remain_after_application_file_copyup",
            lambda: expect(
                execute("/meta/probe", "xattr", "/meta/text", "user.binary").stdout,
                fixture["attributes"]["text"]["user.binary"] + "\n",
            ),
        )

        def restart():
            session.command("stop", "metadata")
            session.command("start", "metadata")
            attributes()
            capability()
            expect(
                execute(
                    "/meta/probe", "read", "/meta/default/created", user="1001:1001"
                ).stdout,
                "inherited\n",
            )
            expect(
                execute("/meta/probe", "read", "/meta/hard-copy").stdout, "changed\n"
            )

        check("retained_start_preserves_acl_capability_and_hardlink_state", restart)
        check(
            "shared_prepared_application_disk_is_unchanged",
            lambda: expect(digest(application), before),
        )
        if not failures:
            report["result"] = "diagnostic_pass"
    except Exception:
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                session.wait(
                    lambda: all(
                        entry["preparation"]["cleanup"] == "resources_removed"
                        for entry in json.loads(
                            session.command("image", "ls", "--json")
                        )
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
                raise RuntimeError("recorded metadata VM or supervisor remains live")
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
