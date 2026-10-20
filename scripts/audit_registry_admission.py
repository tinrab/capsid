#!/usr/bin/env python3
"""Audit registry capacity, thread lifetime, source pins, and restart evidence."""

import argparse
import json
from pathlib import Path

from acceptance_process import process
from audit_scaling_reports import audit, digest

MIB = 1024 * 1024


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(directory):
    return json.loads((directory / "report.json").read_bytes())


def validate(manifest, qualification_dir, baseline_dir, baseline_cell):
    result = audit(manifest)
    require(
        qualification_dir.resolve()
        in {Path(item["directory"]).resolve() for item in manifest["reports"]},
        "registry qualification is absent from provenance manifest",
    )
    current, baseline = read(qualification_dir), read(baseline_dir)
    require(
        baseline.get("result") == "reproduced"
        and baseline.get("baseline") is True
        and baseline.get("state_root") is None
        and not baseline.get("error")
        and not baseline.get("cleanup_error"),
        "baseline was not cleanly reproduced",
    )
    require(
        baseline["cell_sha256"] == digest(baseline_cell)
        and baseline["cell_sha256"] != current["cell_sha256"],
        "baseline executable identity is incorrect",
    )
    for field, name in (
        ("driver_sha256", "driver.py"),
        ("observer_sha256", "observer.py"),
        ("fixture_sha256", "registry_fixture.py"),
    ):
        require(
            baseline[field] == digest(baseline_dir / name),
            f"baseline source identity disagrees: {name}",
        )
    require(
        baseline["observed_processes"]
        and all(not process(item) for item in baseline["observed_processes"]),
        "baseline recorded processes have not ended",
    )
    for report in (baseline, current):
        namespace = report["namespaces"]
        require(
            all(
                namespace["outer"][kind] != namespace["inner"][kind]
                for kind in ("mnt", "user")
            ),
            "fixture lacks private user and mount namespaces",
        )
        overlap = report["evidence"]["overlap"]
        needed = overlap["acquisition_bytes"] + 512 * MIB
        require(
            needed
            <= overlap["free_bytes"]
            < needed + overlap["application_pending_bytes"],
            "registry and application promise overlap is not demonstrated",
        )
    require(
        baseline["evidence"]["overlap"]["admitted"]["selection"] is not None
        and baseline["evidence"]["overlap"]["registry_paths"],
        "preceding executable did not acquire while capacity was promised",
    )
    evidence = current["evidence"]
    require(
        evidence["overlap"]["queued"]["state"]["kind"] == "queued"
        and evidence["overlap"]["queued"]["selection"] is None,
        "corrected acquisition did not wait before resolution",
    )
    require(
        evidence["acquisition_rejects_app"]["instance"]["observed"]["stage"]
        == "admission"
        and evidence["acquisition_rejects_upload"]["status"] == 507
        and evidence["builder_waiter"]["state"]["kind"] == "queued"
        and evidence["second_waiter"]["state"]["kind"] == "queued",
        "registry reservations did not block competing managed work",
    )
    finishing = evidence["finishing"]
    require(
        len(finishing["threads"]) == 2
        and finishing["pull"]["state"]["kind"] == "transferring"
        and finishing["pull"]["archive"] is None
        and finishing["pull"]["preparation"] is None,
        "acquired event released ownership before actual thread end",
    )
    pin = finishing["archive_pin"]["digest"]
    selected = finishing["pull"]["selection"]
    require(
        pin != evidence["builder_waiter"]["request"]["archive"]
        and pin != selected["plan"]["digest"]
        and pin not in {item["digest"] for item in selected["objects"]},
        "archive pin proof is protected by another durable root",
    )
    require(
        len(evidence["shutdown"]["threads"]) == 2
        and "another daemon owns" in evidence["shutdown"]["competing_stderr"],
        "shutdown released the exclusive state lock with live source workers",
    )
    require(
        evidence["resumed"]["first"]["selection"] == selected
        and evidence["resumed"]["first"]["state"]["kind"] == "ready"
        and evidence["resumed"]["second"]["state"]["kind"] == "ready"
        and evidence["resumed"]["second"]["selection"]["manifest"]
        == selected["manifest"],
        "committed source did not survive controller replacement",
    )
    publication = evidence["publisher_memory_waiter"]
    require(
        publication["mem_total_mib"] == 1055
        and publication["publisher_mib"] == 32
        and publication["workload"]["workload"]["desired_replicas"] == 0
        and publication["pull"]["state"]["kind"] == "queued"
        and publication["admitted"]["state"]["kind"] == "transferring",
        "publication memory was not charged at the inclusive boundary",
    )
    cancelled = evidence["cancelled_network_read"]
    require(
        cancelled["partial"]["size_bytes"] == 1
        and cancelled["shutdown_seconds"] < 1.5
        and cancelled["ready"]["state"]["kind"] == "ready"
        and cancelled["ready"]["selection"] == cancelled["partial"]["pull"]["selection"]
        and cancelled["ready"]["selection"]["manifest"]
        == evidence["partial_fixture"]["manifest"],
        "partial network cancellation or pinned recovery was not proved",
    )
    result["baseline_ended_processes"] = len(baseline["observed_processes"])
    result["baseline_sha256"] = digest(baseline_dir / "report.json")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (
        "manifest",
        "qualification-dir",
        "baseline-dir",
        "baseline-cell",
        "output",
    ):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    try:
        result = validate(
            json.loads(args.manifest.read_bytes()),
            args.qualification_dir,
            args.baseline_dir,
            args.baseline_cell,
        )
    except (OSError, ValueError, TypeError, KeyError) as error:
        result = {"result": "failed", "error": str(error)}
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))
    return 1 if result["result"] == "failed" else 0


if __name__ == "__main__":
    raise SystemExit(main())
