#!/usr/bin/env python3
"""Qualify durable job groups through two outbound-only workers and real KVM."""

import json
import os
import subprocess
import uuid
from types import SimpleNamespace

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_network import reenter_namespace
from acceptance_process import stop, terminate_owned, wait_until
from acceptance_suite import Blocked, suite
from cli_session import CliSession
from job_group_cases import move_off_lost_worker
from job_group_observer import GroupObserver
from node_observer import NodeObserver
from outbound_network import OutboundNetwork


def cleanup_fixture(session, instances, processes, observers):
    """Finish owned work before its network disappears, including assertion failures."""
    errors = []
    if session and session.running:
        for name in instances:
            try:
                session.command("stop", name)
                session.command("rm", name)
            except Exception as error:
                errors.append(f"stopping {name}: {error}")
    for child in reversed(processes):
        try:
            stop(child)
        except Exception as error:
            errors.append(f"stopping fixture process {child.pid}: {error}")
        finally:
            for pipe in (child.stdout, child.stderr):
                if pipe:
                    pipe.close()
    if session:
        try:
            session.stop_daemon()
        except Exception as error:
            errors.append(f"stopping controller: {error}")
    identities = []
    for observer in observers:
        try:
            identities.extend(observer.stop())
        except Exception as error:
            errors.append(f"joining process observer: {error}")
    # A failing run must not leave its fixture VMs running. A pidfd pins the
    # process after a start-time check, so PID reuse cannot target another job.
    forced, live = terminate_owned(identities)
    if live:
        errors.append("owned processes survived fixture cleanup")
    return {"errors": errors, "forced_processes": forced, "processes": identities}


class Lab:
    def __init__(self, args, report):
        self.args = args
        self.report = report
        self.output = report.directory
        self.root = report.root
        self.session = CliSession(
            args.capsid, report.state(), self.output, args.assets, worker=False
        )
        self.workers = [
            SimpleNamespace(root=self.root / f"w{i}", daemon=None) for i in range(2)
        ]
        self.children = []
        self.observers = [
            NodeObserver(owner) for owner in [self.session, *self.workers]
        ]
        self.network = None
        self.monitor = None
        self.groups = []
        report.defer(self.cleanup)

    def save(self):
        self.report.save()

    def check(self, name, condition=True):
        self.report.check(name, condition, save=True)

    def wait(self, predicate, timeout=90, observe=True):
        def observed():
            if self.monitor and observe:
                self.monitor.check()
            return predicate()

        return wait_until(observed, timeout, 0.1, description="job-group state")

    def inspect(self, target):
        return self.session.json("job-group", "inspect", target)

    def start_worker(self, index):
        owner = self.workers[index]
        cpus = sorted(os.sched_getaffinity(0))[:2]
        if len(cpus) < 2:
            raise Blocked("the suite needs two CPUs")
        with (self.output / f"worker-{index}-{len(self.children)}.log").open(
            "wb"
        ) as log:
            owner.daemon = self.network.workers[index].start(
                "taskset",
                "-c",
                ",".join(map(str, cpus)),
                self.session.capsid,
                "worker",
                "--state-dir",
                owner.root,
                "--control-only",
                stdout=log,
                stderr=subprocess.STDOUT,
                env=self.session.environment,
            )
        self.children.append(owner.daemon)

    def start(self):
        control = unused_port()
        self.network = OutboundNetwork(control)
        self.session.start()
        self.session.initialize_cluster(f"{self.network.controller}:{control}")
        for index, owner in enumerate(self.workers):
            grant = self.root / f"worker-{index}-grant.json"
            self.session.command(
                *("cluster", "token", "--label", "pool=jobs", "--output", grant)
            )
            owner.node = json.loads(
                self.network.workers[index].run(
                    self.session.capsid,
                    "--json",
                    "node",
                    "join",
                    "--state-dir",
                    owner.root,
                    "--enrollment-file",
                    grant,
                )
            )["node"]
            self.start_worker(index)
        self.online()
        for worker in self.network.workers:
            assert not worker.run("ss", "-H", "-ltn").strip(), (
                "worker opened a TCP listener"
            )
        self.monitor = GroupObserver(self.session.root, self.workers)
        self.session.import_image(self.args.layout, "group-input")
        self.check("workers that only dial out enroll and open no TCP listener")

    def online(self):
        def ready():
            nodes = self.session.json("cluster", "nodes")
            online = [
                node
                for node in nodes
                if node["id"] in {worker.node for worker in self.workers}
                and node["availability"] == "online"
            ]
            return online if len(online) == 2 else None

        return self.wait(ready, timeout=30)

    def create(self, name, concurrency=4):
        result = self.session.json(
            "job-group",
            "create",
            name,
            "--concurrency",
            concurrency,
            "--request-id",
            uuid.uuid4(),
        )
        if result["group"]["id"] not in self.groups:
            self.groups.append(result["group"]["id"])
        return result

    def submit(
        self,
        group,
        name,
        shell,
        retry="never",
        attempts=1,
        timeout_ms=60000,
    ):
        path = self.output / f"{name}.toml"
        path.write_text(
            f'name={json.dumps(name)}\nkind="job"\nimage="group-input"\negress="none"\n'
            f'entrypoint="/bin/sh"\nargv={json.dumps(["-c", shell])}\n'
            "[resources]\nvcpus=1\nmemory_mib=128\nwritable_mib=32\n"
            '[placement.labels]\npool="jobs"\n'
            f"[job]\nretry={json.dumps(retry)}\nmax_attempts={attempts}\nbackoff_ms=100\ntimeout_ms={timeout_ms}\n"
        )
        return self.session.json(
            "job-group",
            "submit",
            group,
            path,
            "--request-id",
            uuid.uuid4(),
        )

    def running(self, group, count):
        def current():
            value = self.inspect(group)
            active = [
                member
                for member in value["members"]
                if member["run"]["state"]["kind"] == "watching" and member["instance"]
            ]
            if len(active) != count:
                return None
            for member in active:
                instance = self.session.inspect(member["instance"])
                if (
                    instance["observed"]["kind"] != "running"
                    or member["attempt"] not in self.monitor.seen
                ):
                    return None
            return value

        return self.wait(current)

    def cleanup(self):
        """Stop every group, instance, worker, and owned process; raise if any
        cleanup step failed or a process had to be forced."""
        errors = []
        instances = []
        if self.session.daemon and not self.session.running:
            try:
                self.session.start()
            except Exception as error:
                errors.append(f"restarting controller for cleanup: {error}")
        if self.session.running:
            for group in self.groups:
                try:
                    current = self.inspect(group)
                    if current["group"]["state"] not in {"removing", "removed"}:
                        self.session.command("--json", "job-group", "cancel", group)
                        self.wait(
                            lambda: (
                                self.inspect(group)["group"]["state"] == "cancelled"
                            ),
                            timeout=45,
                            observe=False,
                        )
                    current = self.inspect(group)
                    if current["group"]["state"] != "removed":
                        self.session.command("--json", "job-group", "rm", group)
                        self.wait(
                            lambda: self.inspect(group)["group"]["state"] == "removed",
                            timeout=90,
                            observe=False,
                        )
                except Exception as error:
                    errors.append(f"cleaning group {group}: {error}")
                finally:
                    try:
                        instances.extend(
                            member["instance"]
                            for member in self.inspect(group)["members"]
                            if member["instance"] and not member["removed"]
                        )
                    except Exception as error:
                        errors.append(f"listing group cleanup ownership: {error}")
        if self.monitor:
            try:
                self.report["observations"] = self.monitor.stop()
                if self.report["observations"]["error"]:
                    errors.append(self.report["observations"]["error"])
            except Exception as error:
                errors.append(f"joining group observer: {error}")
        cleanup = cleanup_fixture(
            self.session, instances, self.children, self.observers
        )
        cleanup["errors"].extend(errors)
        self.report["cleanup"] = cleanup
        if self.network:
            try:
                self.network.close()
            except Exception as error:
                cleanup["errors"].append(f"namespace cleanup: {error}")
        self.save()
        if cleanup["errors"] or cleanup["forced_processes"]:
            raise RuntimeError(f"job group cleanup failed: {cleanup}")


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    reenter_namespace()
    with suite(args) as report:
        fixture = Lab(args, report)
        fixture.start()
        move_off_lost_worker(fixture)
        report.succeed()


if __name__ == "__main__":
    main()
