#!/usr/bin/env python3
"""Run every acceptance suite one at a time and summarize the results.

Host suites run confined on the development machine against a fault-injection
build. `--root` runs the suites that need root instead, inside the test VM
(`just vm run test-all /results/all --root`), where they run jailed; build on
the host first.
A suite passes when it exits 0 and is BLOCKED when it exits 77 because the host
cannot run it; the runner keeps going after either and exits 1 if any suite did
not pass.
"""

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

from acceptance_arguments import CAPSID
from acceptance_suite import BLOCKED, REPO

# (name, group, script, arguments); every suite defaults to the binaries and
# fixtures that build() produces, so the arguments name only what differs.
HOST = [
    ("projects", "core", "test_projects.py", []),
    ("usage", "core", "test_usage.py", []),
    ("identity", "core", "test_identity.py", []),
    ("secrets", "core", "test_secrets.py", []),
    ("credentials", "core", "test_credentials.py", []),
    ("kms", "core", "test_kms.py", []),
    ("plan", "core", "test_plan.py", []),
    ("events", "core", "test_events.py", []),
    ("agent-contract", "core", "test_agent_contract.py", []),
    ("ssh-gateway", "core", "test_ssh_gateway.py", []),
    ("sign-in", "core", "test_sign_in.py", []),
    ("cli", "core", "test_cli.py", []),
    ("run-io", "core", "test_run_io.py", []),
    ("sandboxes", "core", "test_sandboxes.py", []),
    ("sandboxes-cluster", "cluster", "test_sandboxes.py", ["--cluster"]),
    ("typescript-sdk", "core", "test_typescript_sdk.py", []),
    ("web", "core", "test_web.py", []),
    ("schedules", "core", "test_schedules.py", []),
    ("logs", "core", "test_logs.py", []),
    ("function-snapshots", "core", "test_function_snapshots.py", []),
    ("snapshots", "core", "test_snapshots.py", []),
    ("durables", "core", "test_durables.py", []),
    ("durables-cluster", "cluster", "test_durables.py", ["--cluster"]),
    ("sleep", "core", "test_sleep.py", []),
    ("sleep-cluster", "cluster", "test_sleep.py", ["--cluster"]),
    ("standby", "cluster", "test_standby.py", []),
    ("wake", "core", "test_wake.py", []),
    ("ledgers", "core", "test_ledgers.py", []),
    ("ledgers-cluster", "cluster", "test_ledgers.py", ["--cluster"]),
    ("buckets", "core", "test_buckets.py", []),
    ("buckets-cluster", "cluster", "test_buckets.py", ["--cluster"]),
    ("scripts", "core", "test_scripts.py", []),
    ("durable-scripts", "core", "test_durable_scripts.py", []),
    (
        "durable-scripts-cluster",
        "cluster",
        "test_durable_scripts.py",
        ["--cluster"],
    ),
    ("admission", "core", "test_admission.py", []),
    ("volumes", "core", "test_volumes.py", []),
    ("jobs", "core", "test_jobs.py", []),
    ("updates", "core", "test_updates.py", []),
    ("rollouts", "core", "test_rollouts.py", []),
    ("traffic-split", "core", "test_traffic_split.py", []),
    ("lifecycle", "core", "test_lifecycle.py", []),
    ("actions", "core", "test_actions.py", []),
    ("stateful", "core", "test_stateful.py", []),
    ("functions", "core", "test_functions.py", []),
    ("durable-execution", "core", "test_durable_execution.py", []),
    ("functions-cluster", "cluster", "test_functions.py", ["--cluster"]),
    ("readiness", "core", "test_readiness.py", []),
    ("registry-login", "core", "test_registry_login.py", []),
    ("guest", "core", "test_guest.py", []),
    ("commit", "images", "test_commit.py", []),
    ("build", "images", "test_build.py", []),
    ("host-runtime", "images", "test_host_runtime.py", []),
    ("image-clones", "images", "test_image_clones.py", []),
    ("image-jobs", "images", "test_image_jobs.py", []),
    ("image-services", "images", "test_image_services.py", []),
    ("queue-scale-zero", "images", "test_queue_scale_zero.py", []),
    ("warm-sandbox-pools", "images", "test_warm_sandbox_pools.py", []),
    ("pool-cluster", "cluster", "test_pool_cluster.py", []),
    ("ha", "cluster", "test_ha.py", []),
    ("scale", "cluster", "test_scale.py", []),
    ("p2p-network", "cluster", "test_p2p.py", []),
    ("p2p-capsid-proxy", "cluster", "test_p2p_capsid.py", ["--proxy", "--files"]),
    ("p2p-capsid-relay", "cluster", "test_p2p_capsid.py", ["--relay"]),
    ("autoscale", "cluster", "test_autoscale.py", []),
    ("edge", "cluster", "test_edge.py", []),
    ("acme", "cluster", "test_acme.py", []),
    ("service-zero", "cluster", "test_service_zero.py", []),
    ("queue-autoscale", "cluster", "test_queue_autoscale.py", []),
    ("scaling", "cluster", "test_scaling.py", []),
    ("node-drain", "cluster", "test_node_drain.py", []),
    ("worker-loss", "cluster", "test_worker_loss.py", []),
    ("cluster-snapshots", "cluster", "test_cluster_snapshots.py", []),
    ("stateful-cluster", "cluster", "test_stateful_cluster.py", []),
    ("faults", "cluster", "test_faults.py", []),
    ("disruption", "cluster", "test_disruption.py", []),
    ("system", "cluster", "test_system.py", []),
    ("cluster-up", "cluster", "test_cluster_up.py", []),
    ("placement", "cluster", "test_placement.py", []),
    ("gpu-cluster", "cluster", "test_gpu_cluster.py", []),
    ("datasets", "cluster", "test_datasets.py", []),
    ("dev", "images", "test_dev.py", []),
    ("gpus", "images", "test_gpus.py", []),
    ("gpus-docker", "images", "test_gpus.py", ["--runtime", "docker"]),
    ("example-chat", "images", "test_examples.py", ["chat"]),
    ("example-batch", "images", "test_examples.py", ["batch"]),
    ("example-platform", "images", "test_examples.py", ["platform"]),
    ("example-rooms", "images", "test_examples.py", ["rooms"]),
    ("example-databases", "images", "test_examples.py", ["databases"]),
    ("job-groups", "cluster", "test_job_groups.py", []),
    (
        "job-groups-injected",
        "cluster",
        "test_job_groups.py",
        ["--case", "core", "--inject-failure"],
    ),
    ("workspace-backend", "workspaces", "test_workspace_backend.py", []),
    ("workspace-service", "workspaces", "test_workspace_service.py", []),
    ("workspace-control", "workspaces", "test_workspace_control.py", []),
    (
        "workspace-catalogue",
        "workspaces",
        "test_workspace_catalogue.py",
        [],
    ),
    ("workspace-mounts", "workspaces", "test_workspace_mounts.py", []),
    (
        "workspace-workflow",
        "workspaces",
        "test_workspace_workflow.py",
        [],
    ),
    ("private-network", "network", "test_private_network.py", []),
    (
        "private-network-faults",
        "network",
        "test_private_network.py",
        ["--fault-injection"],
    ),
    ("private-workers", "network", "test_private_workers.py", []),
    ("edge-address", "network", "test_edge_address.py", []),
    ("edge-address-floating", "network", "test_edge_address.py", ["--floating"]),
    ("capabilities", "network", "test_private_network_capabilities.py", []),
    ("claim-egress", "network", "test_claim_egress.py", []),
    ("egress", "network", "test_egress.py", []),
    ("egress-faults", "network", "test_egress_faults.py", []),
    ("egress-proxy", "network", "test_egress_proxy.py", []),
    (
        "restricted-workloads",
        "network",
        "test_restricted_network.py",
        ["--vm", "--broker", "--workloads", "--scripts"],
    ),
    (
        "restricted-enrolled",
        "network",
        "test_restricted_network.py",
        ["--vm", "--broker", "--workloads", "--enrolled"],
    ),
    (
        "restricted-admission-busy",
        "network",
        "test_restricted_network.py",
        ["--vm", "--broker", "--workloads", "--admission-busy"],
    ),
    *(
        (
            f"restricted-preparation-{category.replace('_', '-')}",
            "network",
            "test_restricted_network.py",
            [
                "--vm",
                "--broker",
                "--workloads",
                "--enrolled",
                "--preparation-rejected",
                category,
            ],
        )
        for category in ("permission_denied", "quota_exceeded")
    ),
    ("ssh", "network", "test_remote.py", []),
    ("ingress", "network", "test_remote_ingress.py", []),
    ("public-api", "network", "test_public_api.py", []),
]

DOCKER = ["--runtime", "docker"]

GVISOR = ["--runtime", "gvisor"]

ROOT = [
    ("containers-docker-jailed", "root", "test_containers.py", DOCKER),
    ("containers-gvisor-jailed", "root", "test_containers.py", GVISOR),
    ("egress-docker", "root", "test_egress.py", DOCKER),
    ("egress-gvisor", "root", "test_egress.py", GVISOR),
    (
        "restricted-network-docker",
        "root",
        "test_restricted_network.py",
        ["--vm", "--broker", *DOCKER],
    ),
    (
        "restricted-network-gvisor-jailed",
        "root",
        "test_restricted_network.py",
        ["--vm", "--broker", *GVISOR],
    ),
    (
        "brokered-network-docker",
        "root",
        "test_restricted_network.py",
        ["--vm", "--broker", "--brokered", *DOCKER],
    ),
    ("publisher-unit", "root", "test_publisher_unit.py", []),
    ("gvisor", "root", "test_gvisor.py", []),
    (
        "guest-protocol",
        "root",
        "test_guest_protocol.py",
        [],
    ),
    ("guest-protocol-gvisor", "root", "test_guest_protocol.py", GVISOR),
    ("guest-protocol-docker", "root", "test_guest_protocol.py", DOCKER),
    (
        "guest-protocol-enrolled",
        "root",
        "test_guest_protocol.py",
        ["--enrolled"],
    ),
    (
        "restricted-network",
        "root",
        "test_restricted_network.py",
        ["--vm", "--broker"],
    ),
    (
        "crawler-swarm",
        "root",
        "test_crawler_swarm.py",
        [],
    ),
    # Host suites again, as root in the test VM, where Firecracker runs jailed.
    ("ha-jailed", "jailed", "test_ha.py", []),
    ("jobs-jailed", "jailed", "test_jobs.py", []),
    ("autoscale-jailed", "jailed", "test_autoscale.py", []),
    ("queue-autoscale-jailed", "jailed", "test_queue_autoscale.py", []),
    ("ingress-jailed", "jailed", "test_remote_ingress.py", []),
    ("private-network-jailed", "jailed", "test_private_network.py", []),
    (
        "restricted-workloads-jailed",
        "jailed",
        "test_restricted_network.py",
        ["--vm", "--broker", "--workloads", "--scripts"],
    ),
    ("ledgers-cluster-jailed", "jailed", "test_ledgers.py", ["--cluster"]),
    ("stateful-cluster-jailed", "jailed", "test_stateful_cluster.py", []),
    ("example-databases-jailed", "jailed", "test_examples.py", ["databases"]),
    ("faults-jailed", "jailed", "test_faults.py", []),
    ("buckets-cluster-jailed", "jailed", "test_buckets.py", ["--cluster"]),
    ("public-api-jailed", "jailed", "test_public_api.py", []),
    ("sign-in-jailed", "jailed", "test_sign_in.py", []),
    ("agent-contract-jailed", "jailed", "test_agent_contract.py", []),
    ("edge-jailed", "jailed", "test_edge.py", []),
]


# A blocked suite is incomplete verification, not a failure.
STATUS = {0: "PASS", BLOCKED: "BLOCKED"}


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
            "egress_proxy",
        ],
        [sys.executable, "scripts/build_fixtures.py"],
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
        subprocess.check_output([str(CAPSID), "--json", "version"], text=True)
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
            "--report-dir",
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
        status = STATUS.get(exit_code, "FAIL")
        print(f"{status} {name} ({result['seconds']} s)", flush=True)
        if result["firecracker_after"]:
            print(
                f"  {result['firecracker_after']} Firecracker processes left running",
                flush=True,
            )
    blocked = [result["name"] for result in results if result["exit_code"] == BLOCKED]
    failed = [
        result["name"] for result in results if result["exit_code"] not in (0, BLOCKED)
    ]
    passed = len(results) - len(blocked) - len(failed)
    print(f"{passed} of {len(results)} suites passed; summary in {summary}")
    if blocked:
        print("blocked: " + ", ".join(blocked))
    if failed:
        print("failed: " + ", ".join(failed))
    return 1 if failed or blocked else 0


if __name__ == "__main__":
    raise SystemExit(main())
