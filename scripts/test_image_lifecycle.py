#!/usr/bin/env python3
"""Run the original guest, CLI, and fault suites against one real OCI conversion."""

import argparse
import concurrent.futures
import json
import shutil
import subprocess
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
    parser.add_argument("--fault-cell", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir = args.report_dir.absolute()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="c-lc-", default_dir="/var/tmp"))
    state = root / "state"
    state.mkdir(mode=0o700)
    setup = args.report_dir / "setup"
    setup.mkdir(mode=0o700)
    session = CliSession(args.cell, state, setup, args.diagnostic_unjailed, args.assets)
    observer = NodeObserver(session)
    fault_cell = root / "fault-cell"
    shutil.copyfile(args.fault_cell, fault_cell)
    fault_cell.chmod(0o700)
    prepared = root / "converted/prepared.json"
    report = {
        "result": "failed",
        "checks": [],
        "observed_processes": [],
        "cell_sha256": digest(session.cell),
        "fault_cell_sha256": digest(fault_cell),
        "driver_sha256": digest(Path(__file__)),
        "assets_sha256": digest(args.assets),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "actual_separate_machine": False,
        "fixture_readiness_file": "/ready",
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())
    try:
        with (setup / "fixture.log").open("wb") as log:
            subprocess.run(
                [
                    sys.executable,
                    str(REPO / "scripts/build_oci_fixture.py"),
                    "--mode",
                    "long",
                    "--output",
                    str(root / "oci"),
                ],
                stdout=log,
                stderr=subprocess.STDOUT,
                check=True,
            )
        archive = root / "oci.oci.tar"
        report["archive_sha256"] = digest(archive)
        session.start()
        session.command("image", "import", archive, "--name", "converted")
        image = session.wait(
            lambda: (
                value
                if (
                    value := json.loads(
                        session.command("image", "inspect", "converted")
                    )
                )["preparation"]["cleanup"]
                == "resources_removed"
                else None
            )
        )
        report["conversion"] = image
        source = state / "images" / image["preparation"]["state"]["image"]["id"]
        metadata = (source / "prepared.json").read_bytes()
        manifest = json.loads(metadata)
        prepared.parent.mkdir(mode=0o700)
        for name in ("kernel", "runtime", "application"):
            artifact = manifest[name]
            relative = Path(artifact["path"])
            assert artifact["path"] == relative.name and relative.name not in (
                "",
                ".",
                "..",
            )
            original = source / relative
            assert original.stat().st_size == artifact["size_bytes"]
            assert digest(original) == artifact["sha256"]
            exported = prepared.parent / relative
            shutil.copyfile(original, exported)
            exported.chmod(0o444)
            assert digest(exported) == artifact["sha256"]
        prepared.write_bytes(metadata)
        report["prepared_sha256"] = digest(prepared)
        report["prepared_manifest"] = manifest
        (setup / "prepared.json").write_bytes(metadata)
        session.command("image", "prune", "--all", "--json")
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        session.stop_daemon()
        observed = observer.stop()
        assert not any(process(record) for record in observed)
        report["observed_processes"].extend(observed)
        report["checks"].append(
            "public_oci_conversion_exports_checksum_identical_artifacts_for_all_original_suites"
        )

        def run_suite(name, driver, binary, expected):
            directory = args.report_dir / name
            command = [
                sys.executable,
                str(REPO / "scripts" / driver),
                "--prepared",
                str(prepared),
                "--report-dir",
                str(directory),
            ]
            if binary is not None:
                command.extend(("--cell", str(binary)))
                command.extend(("--readiness-file", "/ready"))
            if args.diagnostic_unjailed:
                command.append("--diagnostic-unjailed")
            with (args.report_dir / f"{name}.log").open("wb") as log:
                result = subprocess.run(
                    command, stdout=log, stderr=subprocess.STDOUT, check=False
                )
            child = json.loads((directory / "report.json").read_bytes())
            assert result.returncode == 0 and child["result"] in (
                "diagnostic_pass",
                "jailed_pass",
            ), (name, child)
            assert child["state_root"] is None and not child.get("cleanup_error")
            assert child["driver_sha256"] == digest(REPO / "scripts" / driver)
            assert child.get("prepared_sha256", child.get("manifest_sha256")) == digest(
                prepared
            )
            if binary is not None:
                assert child["cell_sha256"] == digest(binary)
            checks = child.get("checks", child.get("assertions"))
            assert len(checks) == expected and len(set(checks)) == expected
            assert child["observed_processes"] and not any(
                process(record) for record in child["observed_processes"]
            )
            (directory / "driver.py").write_bytes(
                (REPO / "scripts" / driver).read_bytes()
            )
            return name, child, checks

        suites = (
            ("guest", "test_guest.py", None, 13),
            ("cli", "test_cli.py", session.cell, 17),
            ("faults", "test_faults.py", fault_cell, 9),
        )
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            futures = [pool.submit(run_suite, *suite) for suite in suites]
            for future in futures:
                name, child, checks = future.result()
                report["observed_processes"].extend(child["observed_processes"])
                report["checks"].extend(f"{name}/{check}" for check in checks)
                print(
                    f"PASS: {name}, {len(checks)} checks against the converted image",
                    flush=True,
                )
        assert not any(process(record) for record in report["observed_processes"])
        report["result"] = (
            "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
        )
    except Exception:  # noqa: BLE001 - retain the complete failed qualification
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        try:
            session.stop_daemon()
            observed = observer.stop()
            if any(process(record) for record in observed):
                raise RuntimeError("recorded conversion process remains live")
        except Exception:  # noqa: BLE001 - persist cleanup failures before returning
            report["result"] = "failed"
            report["cleanup_error"] = traceback.format_exc()
        clean = report["result"] in ("diagnostic_pass", "jailed_pass")
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
    return 0 if clean else 1


if __name__ == "__main__":
    raise SystemExit(main())
