#!/usr/bin/env python3
"""Audit native application-formatting qualification and its reproduced defect."""

import argparse
import json
import sys
from pathlib import Path

from acceptance_process import process
from audit_scaling_reports import audit, digest


def require(condition, message):
    if not condition:
        raise ValueError(message)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--normal-dir", type=Path, required=True)
    parser.add_argument("--fault-dir", type=Path, required=True)
    parser.add_argument("--upgrade-dir", type=Path, required=True)
    parser.add_argument("--baseline-dir", type=Path, required=True)
    parser.add_argument("--baseline-cell", type=Path, required=True)
    parser.add_argument("--regression-dir", type=Path, action="append", default=[])
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_bytes())
    qualified = audit(manifest)
    directories = {Path(item["directory"]).resolve() for item in manifest["reports"]}
    for path in (args.normal_dir, args.fault_dir, args.upgrade_dir):
        require(
            path.resolve() in directories,
            "formatter report is absent from the provenance manifest",
        )
    normal, faults, upgrade, baseline = (
        json.loads((directory / "report.json").read_bytes())
        for directory in (
            args.normal_dir,
            args.fault_dir,
            args.upgrade_dir,
            args.baseline_dir,
        )
    )
    require(
        baseline.get("result") == "reproduced"
        and baseline.get("baseline") is True
        and baseline.get("state_root") is None
        and not baseline.get("error")
        and not baseline.get("cleanup_error"),
        "native formatter defect was not cleanly reproduced",
    )
    require(
        baseline["cell_sha256"] == digest(args.baseline_cell)
        and baseline["driver_sha256"] == digest(args.baseline_dir / "driver.py")
        and baseline["observer_sha256"] == digest(args.baseline_dir / "observer.py")
        and baseline["wrapper_sha256"]
        == digest(args.baseline_dir / "formatter-wrapper.sh"),
        "baseline executable or driver disagrees",
    )
    require(
        baseline["cell_sha256"] != normal["cell_sha256"],
        "baseline and corrected executable are identical",
    )
    prior = baseline["evidence"]["owner-loss"]
    require(
        prior["group"]["phase"]["kind"] == "reserved"
        and prior["backing"]["size_bytes"] == 32 * 1024 * 1024
        and prior["deleted_backing_fd"].endswith(" (deleted)"),
        "baseline does not demonstrate a formatter holding removed application storage",
    )
    recorded = baseline["observed_processes"]
    require(
        prior["formatter"] in recorded and all(not process(item) for item in recorded),
        "baseline recorded processes have not all ended",
    )
    require(
        upgrade["older_cell_sha256"] == baseline["cell_sha256"],
        "upgrade uses a different older executable",
    )
    require(
        upgrade["cell_sha256"] == normal["cell_sha256"],
        "upgrade and normal qualification disagree",
    )
    for value in (normal, faults):
        require(
            value.get("baseline") is False,
            "corrected qualification is marked as a baseline",
        )
        owned = value["evidence"]["owner-loss"]
        require(
            owned["group"]["version"] == 2
            and owned["group"]["phase"]["kind"] == "formatting"
            and owned["group"]["phase"]["process"] == owned["formatter"]
            and owned["formatter"] in value["observed_processes"]
            and owned["journal_after_removal"]["cleanup"] == "resources_removed",
            "recorded formatter ownership and termination-confirmed removal are not demonstrated",
        )
    timed = normal["evidence"]["timeout"]
    require(
        timed["restart_after_seconds"] >= 30 and 55 <= timed["elapsed_seconds"] <= 75,
        "timeout did not cross a mid-invocation controller restart within its original budget",
    )
    require(
        timed["failed"]["observed"]["kind"] == "failed"
        and timed["failed"]["observed"]["stage"] == "preparation"
        and "private disk formatting deadline expired"
        in timed["failed"]["observed"]["reason"]
        and timed["final_snapshot"]["vmm"]["kind"] == "exited",
        "native timeout failure or no-VMM result is missing",
    )
    stopped = normal["evidence"]["cancel"]
    require(
        stopped["stop_seconds"] < 5
        and stopped["stopped"]["observed"] == {"kind": "stopped", "outcome": None},
        "native cancellation did not preserve an unknown guest result",
    )
    require(
        "exit status: 42"
        in normal["evidence"]["native-error"]["failed"]["observed"]["reason"],
        "native nonzero exit is missing",
    )
    quarantined = set(faults["quarantined_instances"])
    for point in ("authorized", "spawned"):
        value = faults["evidence"]["fault-" + point]
        require(
            value["instance"]["id"] in quarantined
            and value["retained"]["journal"]["cleanup"] == "pending"
            and value["retained"]["group"]["phase"]["kind"] == "formatting_starting"
            and value["retained"]["files"]
            and "confirm termination" in value["remove_refusal"]["error"],
            "ambiguous native creation lost ownership or was treated as product cleanup",
        )
    require(
        len(quarantined) == 2
        and "externally remove owned fixture" in faults["fixture_cleanup"],
        "fault fixture teardown was confused with product collection",
    )
    migration = upgrade["evidence"]["migration"]
    require(
        all(
            migration["after_versions"][key] > migration["before_versions"][key]
            for key in ("worker", "controller")
        ),
        "upgrade did not fence both older databases",
    )
    require(
        "untracked formatter ownership"
        in upgrade["evidence"]["unsafe_upgrade"]["stderr"]
        and "unsupported database schema"
        in upgrade["evidence"]["unsafe_downgrade"]["stderr"],
        "upgrade or downgrade refusal is missing",
    )
    additional = []
    for directory in args.regression_dir:
        require(
            directory.resolve() not in directories, "regression report is counted twice"
        )
        directories.add(directory.resolve())
        path = directory / "report.json"
        value = json.loads(path.read_bytes())
        require(
            value.get("result") == "diagnostic_pass"
            and value.get("state_root") is None
            and not value.get("error")
            and not value.get("cleanup_error"),
            "additional regression failed or retained state",
        )
        require(
            value["cell_sha256"] in (normal["cell_sha256"], faults["cell_sha256"])
            and value["driver_sha256"] == digest(directory / "driver.py"),
            "additional regression executable or archived source disagrees",
        )
        if "probe_sha256" in value:
            require(
                value["probe_sha256"] == normal["probe_sha256"],
                "regression uses another lease probe",
            )
        if "copy_driver_sha256" in value:
            require(
                value["copy_driver_sha256"] == digest(directory / "copy_program.py"),
                "stopped-copy source disagrees",
            )
        require(
            value.get("checks") and len(set(value["checks"])) == len(value["checks"]),
            "additional regression has no distinct checks",
        )
        additional.append(
            {
                "directory": str(directory.resolve()),
                "checks": len(value["checks"]),
                "report_sha256": digest(path),
                "full_process_ledger_available": False,
            }
        )
    result = {
        "result": "pass",
        "qualification": qualified,
        "baseline_report_sha256": digest(args.baseline_dir / "report.json"),
        "baseline_ended_processes": len(recorded),
        "additional_regressions": additional,
        "acceptance_checks": qualified["checks"]
        + sum(item["checks"] for item in additional),
        "formatter_checks": sum(
            len(value["checks"]) for value in (normal, faults, upgrade)
        ),
        "fault_cleanup_scope": "two uncertain instances retained by Cell; fixture removed externally only after recorded process termination",
    }
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(
        f"PASS: native formatter defect, deadline, cancellation, durable ownership, upgrade, and {qualified['checks']} recorded checks"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, TypeError, KeyError) as error:
        print(f"application formatter audit: {error}", file=sys.stderr)
        sys.exit(1)
