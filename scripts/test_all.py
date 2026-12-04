#!/usr/bin/env python3
"""Run every acceptance suite one at a time and summarize the results.

Host suites run unjailed on the development machine against a fault-injection
build. `--root` runs the suites that need root instead, inside the test VM
(`just vm run test-all /results/all --root`); build on the host first.
A suite passes when it exits 0; the runner keeps going after a failure.
"""

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
CAPSID = "target/debug/capsid"
ASSETS = "fixtures/builder/builder.json"
HELLO = "fixtures/hello/prepared.json"
PYTHON_FIXTURE = "fixtures/python/prepared.json"
WORKSPACE = "fixtures/workspace/prepared.json"
SSHFS = "fixtures/workspace-sshfs/prepared.json"
LAYOUT = "fixtures/oci/hello"
WHEEL = "fixtures/wheels/six-1.17.0-py2.py3-none-any.whl"
PRIVATE = [
    "--assets",
    ASSETS,
    "--layout",
    "fixtures/oci/private-network",
    "--postgres-layout",
    "fixtures/oci/postgres",
]
UNJAILED = "--diagnostic-unjailed"
BUILT = ["--capsid", CAPSID, "--assets", ASSETS]
TEMPLATE = [*BUILT, "--wheel", WHEEL, "--prepared", PYTHON_FIXTURE, UNJAILED]

# (name, group, script, arguments); "{report}" is the suite's report directory.
HOST = [
    ("projects", "core", "test_projects.py", []),
    ("cli", "core", "test_cli.py", [UNJAILED]),
    ("run-io", "core", "test_run_io.py", [*BUILT, "--layout", LAYOUT, UNJAILED]),
    ("sandboxes", "core", "test_sandboxes.py", [*BUILT, UNJAILED]),
    ("web", "core", "test_web.py", [*BUILT, UNJAILED]),
    ("schedules", "core", "test_schedules.py", [*BUILT, UNJAILED]),
    ("snapshots", "core", "test_snapshots.py", [*BUILT, UNJAILED]),
    ("volumes", "core", "test_volumes.py", [UNJAILED]),
    ("jobs", "core", "test_jobs.py", ["--assets", ASSETS, UNJAILED]),
    ("updates", "core", "test_updates.py", ["--assets", ASSETS, UNJAILED]),
    ("functions", "core", "test_functions.py", [*BUILT, UNJAILED]),
    ("readiness", "core", "test_readiness.py", [*BUILT, "--prepared", HELLO, UNJAILED]),
    ("registry-login", "core", "test_registry_login.py", []),
    ("templates", "templates", "test_templates.py", TEMPLATE),
    ("template-jobs", "templates", "test_template_jobs.py", TEMPLATE),
    ("template-services", "templates", "test_template_services.py", TEMPLATE),
    ("queue-scale-zero", "templates", "test_queue_scale_zero.py", TEMPLATE),
    ("http-activation", "templates", "test_http_activation.py", TEMPLATE),
    ("warm-sandbox-pools", "templates", "test_warm_sandbox_pools.py", TEMPLATE),
    ("ha", "cluster", "test_ha.py", ["--assets", ASSETS, UNJAILED]),
    ("p2p-network", "cluster", "test_p2p.py", []),
    (
        "p2p-capsid-proxy",
        "cluster",
        "test_p2p_capsid.py",
        ["--assets", ASSETS, UNJAILED, "--proxy", "--files"],
    ),
    (
        "p2p-capsid-relay",
        "cluster",
        "test_p2p_capsid.py",
        ["--assets", ASSETS, UNJAILED, "--relay"],
    ),
    ("autoscale", "cluster", "test_autoscale.py", [UNJAILED]),
    ("queue-autoscale", "cluster", "test_queue_autoscale.py", [UNJAILED]),
    ("scaling", "cluster", "test_scaling.py", ["--assets", ASSETS, UNJAILED]),
    (
        "node-drain",
        "cluster",
        "test_node_drain.py",
        [*BUILT, "--layout", LAYOUT, UNJAILED],
    ),
    ("worker-loss", "cluster", "test_worker_loss.py", []),
    (
        "worker-intent",
        "cluster",
        "test_worker_intent.py",
        [*BUILT, "--probe", "target/debug/examples/worker_intent_probe", UNJAILED],
    ),
    (
        "job-groups",
        "cluster",
        "test_job_groups.py",
        ["--assets", ASSETS, "--layout", LAYOUT],
    ),
    (
        "job-groups-injected",
        "cluster",
        "test_job_groups.py",
        ["--assets", ASSETS, "--layout", LAYOUT, "--case", "core", "--inject-failure"],
    ),
    (
        "workspace-backend",
        "workspaces",
        "test_workspace_backend.py",
        ["--prepared", SSHFS, UNJAILED],
    ),
    (
        "workspace-service",
        "workspaces",
        "test_workspace_service.py",
        ["--prepared", SSHFS, UNJAILED],
    ),
    (
        "workspace-control",
        "workspaces",
        "test_workspace_control.py",
        ["--prepared", WORKSPACE, UNJAILED],
    ),
    (
        "workspace-catalogue",
        "workspaces",
        "test_workspace_catalogue.py",
        ["--prepared", WORKSPACE, UNJAILED],
    ),
    (
        "workspace-mounts",
        "workspaces",
        "test_workspace_mounts.py",
        ["--prepared", WORKSPACE, UNJAILED],
    ),
    (
        "workspace-workflow",
        "workspaces",
        "test_workspace_workflow.py",
        ["--prepared", WORKSPACE, UNJAILED],
    ),
    (
        "private-network",
        "network",
        "test_private_network.py",
        ["--capsid", CAPSID, *PRIVATE],
    ),
    (
        "private-network-faults",
        "network",
        "test_private_network.py",
        ["--capsid", CAPSID, *PRIVATE, "--fault-injection"],
    ),
    (
        "private-workers",
        "network",
        "test_private_workers.py",
        ["--capsid", CAPSID, *PRIVATE],
    ),
    (
        "capabilities",
        "network",
        "test_private_network_capabilities.py",
        ["--capsid", CAPSID],
    ),
    ("egress", "network", "test_egress.py", BUILT),
    ("egress-faults", "network", "test_egress_faults.py", [*BUILT, "--layout", LAYOUT]),
    ("egress-proxy", "network", "test_egress_proxy.py", []),
    ("ssh", "network", "test_remote.py", [*BUILT, UNJAILED]),
    ("ingress", "network", "test_remote_ingress.py", [*BUILT, UNJAILED]),
]

ROOT = [
    ("docker-gvisor", "root", "test_docker.py", ["--isolation", "gvisor"]),
    ("gvisor", "root", "test_gvisor.py", []),
    (
        "guest-protocol",
        "root",
        "test_guest_protocol.py",
        ["--assets", ASSETS, "--image", "fixtures/oci/ledger.oci.tar"],
    ),
    (
        "guest-protocol-enrolled",
        "root",
        "test_guest_protocol.py",
        ["--assets", ASSETS, "--image", "fixtures/oci/ledger.oci.tar", "--enrolled"],
    ),
    (
        "restricted-network",
        "root",
        "test_restricted_network.py",
        ["--vm", "--broker", "--jailed"],
    ),
    (
        "crawler-swarm",
        "root",
        "test_crawler_swarm.py",
        [
            "--jailed",
            "--kill-worker",
            "--assets",
            ASSETS,
            "--image",
            "fixtures/oci/crawler.oci.tar",
        ],
    ),
    # Cluster suites with jailed Firecracker, the default without --diagnostic-unjailed.
    ("ha-jailed", "jailed", "test_ha.py", ["--assets", ASSETS, "--capsid", CAPSID]),
    ("jobs-jailed", "jailed", "test_jobs.py", ["--assets", ASSETS]),
    ("autoscale-jailed", "jailed", "test_autoscale.py", []),
    ("queue-autoscale-jailed", "jailed", "test_queue_autoscale.py", []),
    ("ingress-jailed", "jailed", "test_remote_ingress.py", BUILT),
    (
        "private-network-jailed",
        "jailed",
        "test_private_network.py",
        ["--capsid", CAPSID, *PRIVATE, "--jailed"],
    ),
]

# These suites name their report directory `--report`; the rest use `--report-dir`.
REPORT_FLAG = {"test_p2p.py": "--report", "test_p2p_capsid.py": "--report"}


def firecrackers():
    result = subprocess.run(
        ["pgrep", "-c", "-x", "firecracker"], capture_output=True, text=True
    )
    return int(result.stdout.strip() or 0)


def build():
    for command in (
        [
            "cargo",
            "build",
            "--workspace",
            "--locked",
            "--features",
            "capsid/fault-injection",
        ],
        [
            "cargo",
            "build",
            "--locked",
            "-p",
            "capsid-daemon",
            "--example",
            "worker_intent_probe",
        ],
        [sys.executable, "scripts/build_fixtures.py", "--capsid", CAPSID],
    ):
        print("+", " ".join(command), flush=True)
        subprocess.run(command, cwd=REPO, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument(
        "--root",
        action="store_true",
        help="run the suites that need root, in the test VM",
    )
    parser.add_argument(
        "--only", action="append", default=[], help="a suite or group name; repeatable"
    )
    parser.add_argument(
        "--skip", action="append", default=[], help="a suite or group name; repeatable"
    )
    parser.add_argument(
        "--no-build", action="store_true", help="use the current binaries and fixtures"
    )
    parser.add_argument("--list", action="store_true", help="list suites and groups")
    args = parser.parse_args()
    suites = ROOT if args.root else HOST
    if args.list:
        for name, group, script, _ in suites:
            print(f"{group:12} {name:26} scripts/{script}")
        return 0
    known = {name for name, *_ in suites} | {group for _, group, *_ in suites}
    if unknown := set(args.only + args.skip) - known:
        parser.error(f"unknown suites or groups: {', '.join(sorted(unknown))}")
    selected = [
        suite
        for suite in suites
        if (not args.only or {suite[0], suite[1]} & set(args.only))
        and not {suite[0], suite[1]} & set(args.skip)
    ]
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    if not (args.root or args.no_build):
        build()
    # The fault suites need a fault-injection build; a plain cargo build or
    # cargo test of the capsid package replaces target/debug/capsid with one without it.
    version = json.loads(
        subprocess.check_output([str(REPO / CAPSID), "version", "--json"], text=True)
    )
    if not version.get("fault_injection"):
        parser.error(
            f"{CAPSID} lacks fault injection; build with --features capsid/fault-injection"
        )
    summary = output / "summary.json"
    results = []
    for name, group, script, arguments in selected:
        report = output / name
        command = [
            sys.executable,
            str(REPO / "scripts" / script),
            *arguments,
            REPORT_FLAG.get(script, "--report-dir"),
            str(report),
        ]
        print(f"RUN {name}", flush=True)
        started = time.monotonic()
        with (output / f"{name}.log").open("wb") as log:
            exit_code = subprocess.run(
                command, cwd=REPO, stdout=log, stderr=subprocess.STDOUT
            ).returncode
        result = {
            "name": name,
            "group": group,
            "exit_code": exit_code,
            "seconds": round(time.monotonic() - started),
            "firecracker_after": firecrackers(),
        }
        results.append(result)
        summary.write_text(json.dumps(results, indent=2) + "\n")
        status = "PASS" if exit_code == 0 else "FAIL"
        print(f"{status} {name} ({result['seconds']} s)", flush=True)
        if result["firecracker_after"]:
            print(
                f"  {result['firecracker_after']} Firecracker processes left running",
                flush=True,
            )
    failed = [result["name"] for result in results if result["exit_code"]]
    print(
        f"{len(results) - len(failed)} of {len(results)} suites passed; summary in {summary}"
    )
    if failed:
        print("failed: " + ", ".join(failed))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
