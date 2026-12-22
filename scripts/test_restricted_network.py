#!/usr/bin/env python3
"""Exercise restricted and brokered egress, one case at a time, against an upstream in
a network namespace of its own."""

import os
from functools import partial

import restricted_accounting
import restricted_agents
import restricted_bypass
import restricted_cancellation
import restricted_capacity
import restricted_cleanup
import restricted_ownership
import restricted_preparation
import restricted_pressure
import restricted_protection
import restricted_recovery
import restricted_sandbox
import restricted_scripts
import restricted_tap
import restricted_workloads
from acceptance_arguments import CAPSID, suite_parser
from acceptance_network import reenter_namespace
from acceptance_suite import Blocked, suite
from cli_session import fault_injection
from host_prerequisites import docker, jailed, prerequisites, runsc
from proxy_fixture import Upstream
from restricted_lab import Lab
from restricted_workloads import Workloads


def sandbox(runtime="firecracker", **options):
    """One sandbox under `runtime`."""

    def case(report, upstream, args):
        daemon_args = ()
        if runtime == "docker":
            daemon_args = ("--docker-socket", args.docker_socket)
        lab = Lab(report, upstream, runtime=runtime, daemon_args=daemon_args)
        restricted_sandbox.run(lab, **options)

    case.runtime = runtime
    return case


def workloads(*parts, before=None, faults=False, **options):
    """A job and a service on Firecracker, with `parts` while the service runs. With
    `faults` they need a build that injects faults."""

    def case(report, upstream, _args):
        if faults and not fault_injection(CAPSID):
            raise Blocked("this case needs a binary with the fault-injection feature")
        lab = Workloads(report, upstream, **options)
        restricted_workloads.run(lab, *parts, before=before)

    case.runtime = "firecracker"
    return case


def capacity(report, upstream, args):
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < restricted_capacity.CPUS:
        raise Blocked(f"this case needs {restricted_capacity.CPUS} CPUs")
    # The daemon offers the CPUs that it may run on, each of them once.
    os.sched_setaffinity(0, cpus[: restricted_capacity.CPUS])
    once = ("--cpu-overcommit", "1")
    workloads(restricted_capacity.run, daemon_args=once)(report, upstream, args)


def agents(report, upstream, _args):
    restricted_agents.run(Lab(report, upstream))


def tap(report, upstream, _args):
    restricted_tap.run(report, upstream)


capacity.runtime = agents.runtime = "firecracker"
tap.runtime = None

CASES = {
    "tap": tap,
    "sandbox": sandbox(),
    "sandbox-revocation": sandbox(stalled=True),
    "sandbox-gvisor": sandbox("gvisor"),
    "sandbox-docker": sandbox("docker"),
    "sandbox-docker-brokered": sandbox("docker", brokered=True),
    "agents": agents,
    "workloads": workloads(
        restricted_bypass.run,
        restricted_protection.run,
        before=restricted_scripts.run,
    ),
    "enrolled": workloads(enrolled=True),
    "capacity": capacity,
    "recovery": workloads(restricted_recovery.run, enrolled=True, peers="direct"),
    "recovery-relay": workloads(restricted_recovery.run, enrolled=True, peers="relay"),
    "pressure": workloads(restricted_pressure.run, enrolled=True, peers="direct"),
    **{
        f"owner-{victim}": workloads(
            partial(restricted_ownership.run, victim=victim), enrolled=True
        )
        for victim in ("proxy", "supervisor")
    },
    **{
        f"cleanup-{action}": workloads(
            partial(restricted_cleanup.run, action=action),
            enrolled=True,
            peers="direct",
        )
        for action in ("stop", "remove")
    },
    "accounting-loss": workloads(restricted_accounting.run, faults=True, enrolled=True),
    "admission-busy": workloads(restricted_preparation.held_admission, faults=True),
    "grant-loss": workloads(
        restricted_preparation.lost_grant, faults=True, enrolled=True
    ),
    **{
        f"grant-{name}": workloads(
            partial(restricted_preparation.refused_grant, category=category),
            faults=True,
            enrolled=True,
        )
        for name, category in (
            ("denied", "permission_denied"),
            ("quota", "quota_exceeded"),
        )
    },
    **{
        f"grant-{action}": workloads(
            partial(restricted_cancellation.run, action=action),
            faults=True,
            enrolled=True,
        )
        for action in ("stop", "remove")
    },
}


def main():
    parser = suite_parser(__doc__, "docker-socket")
    parser.add_argument("--case", choices=CASES, default="sandbox")
    args = parser.parse_args()
    case = CASES[args.case]

    def missing():
        if case.runtime == "docker":
            # A container's network namespace belongs to the host's user namespace,
            # which must own the interface that the supervisor moves into it.
            if not jailed():
                return "Docker's sandboxes need real root here, as in the test VM"
            return docker(args.docker_socket)
        checks = {"gvisor": runsc, "firecracker": prerequisites}
        return checks[case.runtime]() if case.runtime else None

    # A jailed supervisor shares the host's mounts, as does Docker's engine.
    reenter_namespace(*(() if jailed() else ("--mount",)))
    with suite(args, requires=missing, case=args.case) as report:
        case(report, Upstream(report), args)
        report.succeed()


if __name__ == "__main__":
    main()
