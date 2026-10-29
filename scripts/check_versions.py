#!/usr/bin/env python3
"""Check or regenerate the current protocol table from authoritative Rust constants."""

import argparse
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
CONTRACTS = [
    ("Optional host peer networking", "cell-p2p/src/lib.rs", "VERSION"),
    ("Persistent peer identity", "cell-p2p/src/lib.rs", "IDENTITY_VERSION"),
    ("Private peer API", "cell-p2p/src/lib.rs", "LOCAL_API_VERSION"),
    ("Peer memory reservations", "cell-p2p/src/lib.rs", "MEMORY_RESERVATION_VERSION"),
    ("Enrolled peer bindings", "cell/src/cluster/peers.rs", "VERSION"),
    ("Local peer key activation", "cell/src/cluster/peers.rs", "ACTIVATION_VERSION"),
    (
        "Template-backed local services",
        "cell/src/workload.rs",
        "TEMPLATE_SERVICE_VERSION",
    ),
    (
        "Template-backed local finite jobs",
        "cell/src/workload.rs",
        "TEMPLATE_JOB_VERSION",
    ),
    ("Local warm sandbox pools", "cell/src/pool.rs", "VERSION"),
    ("Filesystem sandbox templates", "cell/src/template.rs", "VERSION"),
    (
        "Fresh template guest initialization",
        "cell-protocol/src/lib.rs",
        "FILESYSTEM_TEMPLATE_VERSION",
    ),
    ("Local service autoscaling", "cell/src/autoscale.rs", "VERSION"),
    ("Local HTTP publications", "cell/src/publication.rs", "HTTP_VERSION"),
    ("Publisher connection samples", "cell/src/publication.rs", "METRICS_VERSION"),
    ("Session checkpoint manifests", "cell/src/checkpoint.rs", "VERSION"),
    ("Guest session checkpoint", "cell-protocol/src/checkpoint.rs", "VERSION"),
    ("Standalone reverse tunnels", "cell/src/tunnel.rs", "VERSION"),
    ("Managed secret environments", "cell/src/secrets.rs", "ENVIRONMENT_VERSION"),
    (
        "Managed secret service configuration",
        "cell/src/secrets.rs",
        "MANAGEMENT_VERSION",
    ),
    ("Offline recovery inventory", "cell/src/recovery.rs", "INVENTORY_VERSION"),
    ("Attachment relay metadata", "cell/src/cluster/proxy/relay.rs", "VERSION"),
    ("Outbound worker registration", "cell/src/cluster/outbound.rs", "VERSION"),
    ("Direct attachment grants", "cell/src/cluster/attachments/direct.rs", "VERSION"),
    (
        "Worker delegated attachments",
        "cell/src/cluster/attachments.rs",
        "DIRECT_CAPABILITY",
    ),
    ("Enrolled proxy routes", "cell/src/cluster/proxy/routes.rs", "VERSION"),
    ("Restricted network catalogue", "cell/src/egress/access.rs", "VERSION"),
    ("Restricted execution grants", "cell/src/egress/grants.rs", "VERSION"),
    ("Broker credential delivery", "cell/src/egress/grants.rs", "CREDENTIAL_VERSION"),
    ("Enrolled network authority", "cell/src/cluster/egress.rs", "VERSION"),
    ("Node destination protection", "cell/src/egress/protection.rs", "VERSION"),
    ("Attempt network lease", "cell/src/egress/linux.rs", "LEASE_VERSION"),
    ("Controller database", "cell/src/store.rs", "CONTROLLER_SCHEMA_VERSION"),
    ("Worker journal", "cell/src/store.rs", "WORKER_SCHEMA_VERSION"),
    ("Worker execution commands", "cell/src/execution.rs", "VERSION"),
    ("Cluster registry", "cell/src/cluster.rs", "REGISTRY_SCHEMA_VERSION"),
    ("Cluster trust record", "cell/src/cluster.rs", "TRUST_VERSION"),
    ("Direct service ingress", "cell/src/cluster/ingress.rs", "VERSION"),
    ("Remote local volumes", "cell/src/remote_volumes.rs", "VERSION"),
    ("Supervisor snapshot", "cell/src/supervisor.rs", "SNAPSHOT_VERSION"),
    ("Disk ownership group", "cell/src/disk.rs", "GROUP_VERSION"),
    ("Application guest protocol", "cell-protocol/src/lib.rs", "VERSION"),
    ("Builder bundle", "cell-image/src/builder.rs", "BUNDLE_SCHEMA_VERSION"),
    (
        "Builder control protocol",
        "cell-image/src/builder.rs",
        "BUILDER_PROTOCOL_VERSION",
    ),
    ("TCP forwarding", "cell-protocol/src/forwarding.rs", "VERSION"),
    ("TCP attachment", "cell/src/client.rs", "TCP_ATTACHMENT_VERSION"),
    ("Private peer data attachment", "cell/src/client.rs", "PEER_DATA_VERSION"),
    ("SSH transport", "cell/src/client/ssh/framing.rs", "VERSION"),
    ("Guest egress", "cell-protocol/src/lib.rs", "EGRESS_VERSION"),
    ("Private networking", "cell-protocol/src/lib.rs", "PRIVATE_NETWORK_VERSION"),
    ("Interactive execution", "cell-protocol/src/session.rs", "VERSION"),
    ("File copy", "cell-protocol/src/copy.rs", "VERSION"),
    ("Worker management intent", "cell/src/remote_management.rs", "VERSION"),
    ("Volume mounting", "cell-protocol/src/volume.rs", "VERSION"),
    ("Workspace storage service", "cell-protocol/src/workspace.rs", "VERSION"),
    ("Dynamic workspace mounts", "cell-protocol/src/workspace.rs", "MOUNT_VERSION"),
    ("Workspace data routes", "cell/src/workspace/data.rs", "VERSION"),
    ("Automatic removal", "cell/src/domain.rs", "AUTO_REMOVE_VERSION"),
    ("Declarative workloads", "cell/src/workload.rs", "VERSION"),
    ("Service publication", "cell/src/publication.rs", "VERSION"),
    ("Service route fencing", "cell/src/publication.rs", "FENCING_VERSION"),
    ("Service route sets", "cell/src/publication.rs", "ROUTE_SET_VERSION"),
    ("Service publisher snapshot", "cell/src/publication.rs", "SNAPSHOT_VERSION"),
    ("Service updates", "cell/src/workload.rs", "UPDATE_VERSION"),
    ("Finite jobs", "cell/src/job.rs", "VERSION"),
    ("Finite job groups", "cell/src/job_group.rs", "VERSION"),
    ("Automatic restart", "cell/src/restart.rs", "VERSION"),
    ("Attempt retention", "cell/src/retention.rs", "VERSION"),
    ("Application readiness", "cell-protocol/src/readiness.rs", "VERSION"),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    lines = [
        "# Current protocol versions",
        "",
        "Generated from Rust constants. Run `uv run --no-project scripts/check_versions.py`",
        "to check this table, or add `--write` to regenerate it. Historical verification",
        "reports retain the versions and executable hashes they actually exercised.",
        "",
        "| Contract | Version | Source |",
        "| --- | ---: | --- |",
    ]
    for label, source, constant in CONTRACTS:
        matches = re.findall(
            rf"^pub(?:\(crate\))? const {constant}: u\d+ = (\d+);$",
            (REPO / source).read_text(),
            re.MULTILINE,
        )
        if len(matches) != 1:
            raise ValueError(f"expected one authoritative {constant} in {source}")
        lines.append(f"| {label} | {matches[0]} | [`{constant}`](../{source}) |")
    lines += [
        "",
        "A newer controller schema prevents an older daemon from ignoring durable policy",
        "or ownership. Guest feature capabilities are independent of that database schema.",
        "A passing protocol check does not establish compatibility or host qualification.",
        "",
    ]
    expected = "\n".join(lines)
    output = REPO / "docs/versions.md"
    if args.write:
        output.write_text(expected)
    elif not output.exists() or output.read_text() != expected:
        print(
            "Protocol table is stale; run scripts/check_versions.py --write",
            file=sys.stderr,
        )
        return 1
    print(
        f"PASS: {len(CONTRACTS)} current protocol versions match their Rust constants"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
