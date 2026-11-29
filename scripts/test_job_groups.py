#!/usr/bin/env python3
"""Qualify durable job groups through two outbound-only workers and real KVM."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import tomllib
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_http import unused_port
from acceptance_network import command, stop
from acceptance_process import process, resources, terminate_owned
from cli_session import CliSession
from guest_images import digest
from job_group_cases import (
    receipt_limits,
    recovery_and_cancel,
    repeated_batches,
    restore_unknown,
    retries_and_timeouts,
)
from job_group_observer import GroupObserver
from node_observer import NodeObserver
from outbound_network import OutboundNetwork
from source_identity import source_identity

REPO = Path(__file__).resolve().parent.parent


def cleanup_fixture(session, instances, processes, observers):
    """Finish owned work before its network disappears, including assertion failures."""
    errors = []
    if session and session.daemon and session.daemon.poll() is None:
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
    def __init__(self, args):
        self.args = args
        self.output = args.report_dir
        self.output.mkdir(mode=0o700, parents=True, exist_ok=False)
        self.root = Path(scratch.mkdtemp(prefix="cell-jg-", default_dir="/var/tmp"))
        os.environ["CELL_CONFIG_DIR"] = str(self.root / "client")
        state = self.root / "controller"
        state.mkdir(mode=0o700)
        self.session = CliSession(args.cell, state, self.output, True, args.assets)
        self.workers = [
            SimpleNamespace(root=self.root / f"worker{i}", daemon=None)
            for i in range(2)
        ]
        self.relay = SimpleNamespace(root=self.root / "relay", daemon=None)
        self.children = []
        self.observers = [
            NodeObserver(owner) for owner in [self.session, self.relay, *self.workers]
        ]
        self.network = None
        self.monitor = None
        self.groups = []
        self.report = {
            "result": "running",
            "checks": [],
            "state_root": str(self.root),
            "scope": "two outbound-only worker namespaces on one Linux kernel; real KVM; diagnostic unjailed",
            "cell_sha256": digest(self.session.cell),
            "source_sha256": source_identity(),
            "driver_sha256": digest(Path(__file__)),
            "observer_sha256": digest(REPO / "scripts/job_group_observer.py"),
            "topology_sha256": digest(REPO / "scripts/outbound_network.py"),
            "guest_assets": json.loads(args.assets.read_bytes()),
            "oci_manifest": json.loads((args.layout / "index.json").read_bytes())[
                "manifests"
            ][0]["digest"],
        }
        self.save()

    def save(self):
        (self.output / "report.json").write_text(
            json.dumps(self.report, indent=2) + "\n"
        )

    def checked(self, name):
        self.report["checks"].append(name)
        self.save()
        print("PASS:", name, flush=True)

    def wait(self, predicate, timeout=90, observe=True):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.monitor and observe:
                self.monitor.check()
            value = predicate()
            if value:
                return value
            time.sleep(0.1)
        raise TimeoutError("job-group state did not converge")

    def inspect(self, target):
        return self.session.json("job-group", "inspect", target)

    def start_worker(self, index):
        owner = self.workers[index]
        cpus = sorted(os.sched_getaffinity(0))[:2]
        assert len(cpus) == 2, "fixture requires two available CPUs"
        with (self.output / f"worker-{index}-{len(self.children)}.log").open(
            "wb"
        ) as log:
            owner.daemon = self.network.workers[index].start(
                "taskset",
                "-c",
                ",".join(map(str, cpus)),
                self.session.cell,
                "worker",
                "--state-dir",
                owner.root,
                "--diagnostic-unjailed",
                "--label",
                "pool=jobs",
                "--control-only",
                stdout=log,
                stderr=subprocess.STDOUT,
                env=self.session.environment,
            )
        self.children.append(owner.daemon)

    def start(self):
        control, relay_port = unused_port(), unused_port()
        assert control != relay_port
        self.network = OutboundNetwork(control, relay_port)
        self.session.start()
        self.session.initialize_cluster(f"{self.network.controller}:{control}")
        grant = self.root / "relay-grant.json"
        self.session.command("cluster", "token", "--role", "proxy", "--output", grant)
        joined = json.loads(
            command(
                self.session.cell,
                "--json",
                "proxy",
                "join",
                "--state-dir",
                self.relay.root,
                "--enrollment-file",
                grant,
            )
        )
        self.relay.node = joined["node"]
        self.relay_target = f"{joined['node']}@{self.network.relay}:{relay_port}"
        with (self.output / "relay.log").open("wb") as log:
            self.relay.daemon = subprocess.Popen(
                [
                    str(self.session.cell),
                    "proxy",
                    "relay",
                    "--state-dir",
                    str(self.relay.root),
                    "--listen",
                    f"{self.network.relay}:{relay_port}",
                    "--advertise",
                    f"{self.network.relay}:{relay_port}",
                ],
                stdout=log,
                stderr=subprocess.STDOUT,
                env=self.session.environment,
            )
        self.children.append(self.relay.daemon)
        for index, owner in enumerate(self.workers):
            grant = self.root / f"worker-{index}-grant.json"
            self.session.command("cluster", "token", "--output", grant)
            owner.node = json.loads(
                self.network.workers[index].run(
                    self.session.cell,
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
        self.report["topology"] = self.network.evidence()
        self.monitor = GroupObserver(self.session.root, self.workers)
        self.session.command(
            "image", "import", self.args.layout, "--name", "group-input", timeout=300
        )
        self.checked(
            "enrolled_outbound_workers_have_no_tcp_listener_and_support_group_execution"
        )
        rejected = self.session.send(
            "/v1/job-groups",
            {
                "request_id": str(uuid.uuid4()),
                "spec": {"name": "invalid", "concurrency": 17},
            },
        )
        try:
            response = rejected.getresponse()
            assert response.status == 422
            assert json.loads(response.read())["code"] == "invalid_input"
        finally:
            rejected.close()
        assert self.session.json("job-group", "ls") == []
        self.checked(
            "invalid_group_concurrency_is_rejected_at_the_api_before_creating_a_group"
        )

    def online(self):
        def ready():
            nodes = self.session.json("cluster", "nodes")
            online = [
                node
                for node in nodes
                if node["id"] in {worker.node for worker in self.workers}
                and node["availability"] == "online"
                and node["report"].get("ingress", {}).get("connected")
            ]
            return online if len(online) == 2 else None

        nodes = self.wait(ready, timeout=30)

        def routes():
            relay = self.relay.root / "relay-status.json"
            if not relay.exists():
                return False
            actor = json.loads(relay.read_bytes())["agent"]
            for worker in self.workers:
                path = worker.root / "outbound-status.json"
                if not path.exists():
                    return False
                status = json.loads(path.read_bytes())
                if not status["connected"] or status.get("relay_agent") != actor:
                    return False
            return any(
                row["node"] == self.relay.node
                and row["online"]
                and row["acknowledged_workers"] == 2
                for row in self.session.json("cluster", "relays")
            )

        self.wait(routes, timeout=30)
        return nodes

    def create(self, name, concurrency=4, request=None):
        result = self.session.json(
            "job-group",
            "create",
            name,
            "--concurrency",
            concurrency,
            "--request-id",
            request or uuid.uuid4(),
        )
        if result["group"]["id"] not in self.groups:
            self.groups.append(result["group"]["id"])
        return result

    def submit(
        self,
        group,
        name,
        shell,
        request=None,
        retry="never",
        attempts=1,
        timeout_ms=60000,
        discard_response=False,
    ):
        path = self.output / f"{name}.toml"
        path.write_text(
            f'name={json.dumps(name)}\nkind="job"\nimage="group-input"\negress="none"\n'
            f'entrypoint="/bin/sh"\nargv={json.dumps(["-c", shell])}\n'
            "[resources]\nvcpus=1\nmemory_mib=128\nwritable_mib=32\n"
            '[placement]\nmode="cluster"\n[placement.labels]\npool="jobs"\n'
            f"[job]\nretry={json.dumps(retry)}\nmax_attempts={attempts}\nbackoff_ms=100\ntimeout_ms={timeout_ms}\n"
        )
        request = str(request or uuid.uuid4())
        if discard_response:
            connection = self.session.send(
                f"/v1/job-groups/{group}/submit",
                {"request_id": request, "spec": tomllib.loads(path.read_text())},
            )
            try:
                self.wait(
                    lambda: any(
                        member["submission"] == request
                        for member in self.inspect(group)["members"]
                    )
                )
            finally:
                connection.close()
        argv = (
            ["job-group", "submit", group, path]
            if group is not None
            else ["deploy", path, "--detach"]
        )
        return self.session.json(
            *argv,
            "--request-id",
            request,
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
                instance = self.session.json("inspect", member["instance"])
                if (
                    instance["observed"]["kind"] != "running"
                    or member["attempt"] not in self.monitor.seen
                ):
                    return None
            return value

        return self.wait(current)

    def cleanup(self):
        errors = []
        instances = []
        if self.session.daemon and self.session.daemon.poll() is not None:
            try:
                self.session.start()
            except Exception as error:
                errors.append(f"restarting controller for cleanup: {error}")
        if self.session.daemon and self.session.daemon.poll() is None:
            for group in self.groups:
                try:
                    current = self.inspect(group)
                    if current["group"]["state"] not in {"removing", "removed"}:
                        self.session.command("job-group", "cancel", group, "--json")
                        self.wait(
                            lambda: (
                                self.inspect(group)["group"]["state"] == "cancelled"
                            ),
                            timeout=45,
                            observe=False,
                        )
                    current = self.inspect(group)
                    if current["group"]["state"] != "removed":
                        self.session.command("job-group", "rm", group, "--json")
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
        if cleanup["errors"] or cleanup["forced_processes"]:
            self.report["result"] = "failed"
        self.save()
        if self.report["result"] == "pass":
            shutil.rmtree(self.root)


def qualify_batch(lab):
    create = str(uuid.uuid4())
    group = lab.create("batch", request=create)["group"]["id"]
    assert lab.create("batch", request=create)["group"]["id"] == group
    submitted = []
    before = resources(lab.session.daemon.pid)
    workers_before = [resources(worker.daemon.pid) for worker in lab.workers]
    started = time.monotonic()
    for index in range(40):
        name = f"member-{index:02}"
        shell = f"echo START-{index}; echo result-{index} > /tmp/result; /bin/busybox sync; "
        shell += (
            "while [ ! -e /tmp/release ]; do sleep 0.1; done; sleep 2; "
            if index < 4
            else "sleep 1; "
        )
        shell += f"echo DONE-{index}"
        request = str(uuid.uuid4())
        accepted_from = time.monotonic()
        timeout_ms = 180000 if index < 4 else 60000
        result = lab.submit(group, name, shell, request=request, timeout_ms=timeout_ms)
        submitted.append(
            {
                "name": name,
                "request": request,
                "shell": shell,
                "workload": result["workload"]["id"],
                "run": result["job_submission"]["id"],
                "submit_started": accepted_from,
                "timeout_ms": timeout_ms,
            }
        )
    held = lab.running(group, 4)
    assert held["occupied"] == 4 and held["queued"] == 36
    assert (
        len({member["worker"] for member in held["members"] if member["admitted"]}) == 2
    )
    lab.checked(
        "forty_durable_jobs_queue_behind_four_application_slots_across_two_workers"
    )
    if lab.args.inject_failure:
        raise RuntimeError("injected driver failure with four live and 36 queued jobs")
    assert (
        lab.session.execute(
            "job-group", "wait", group, "--timeout-seconds", 1, "--json", expected=124
        ).returncode
        == 124
    )
    before_attempts = {
        member["workload"]: member["attempt"]
        for member in held["members"]
        if member["admitted"]
    }
    lab.session.stop_daemon()
    lab.session.start()
    lab.online()
    resumed = lab.wait(
        lambda: (
            value
            if (value := lab.inspect(group))["occupied"] == 4 and value["queued"] == 36
            else None
        )
    )
    assert before_attempts == {
        member["workload"]: member["attempt"]
        for member in resumed["members"]
        if member["admitted"]
    }
    for member in resumed["members"]:
        if member["admitted"]:
            assert process(lab.monitor.seen[member["attempt"]]), (
                "controller restart replaced a live VM"
            )
    assert resumed["queued"] == 36
    replay = submitted[0]
    repeated = lab.submit(
        group,
        replay["name"],
        replay["shell"],
        request=replay["request"],
        timeout_ms=replay["timeout_ms"],
    )
    assert (
        repeated["workload"]["id"] == replay["workload"]
        and repeated["job_submission"]["id"] == replay["run"]
    )
    lab.checked(
        "controller_restart_preserves_queue_slots_attempts_and_original_submission_receipts"
    )
    for member in resumed["members"]:
        if member["admitted"]:
            lab.session.command(
                "exec", member["instance"], "--", "/bin/touch", "/tmp/release"
            )
    # Allow nine normal waves to spend most of their 60-second job deadline
    # in startup after releasing the four setup jobs. The group cap stays four.
    lab.wait(lambda: lab.inspect(group)["progress"] == "succeeded", timeout=600)
    result = lab.session.json("job-group", "wait", group, "--timeout-seconds", 1)
    assert (
        result["progress"] == "succeeded"
        and result["occupied"] == 0
        and result["queued"] == 0
    )
    assert len(result["members"]) == 40
    for index, member in enumerate(result["members"]):
        assert member["workload"] == submitted[index]["workload"]
        assert member["run"]["attempts"] == 1 and member["run"]["state"]["result"][
            "outcome"
        ] == {"kind": "code", "value": 0}
        logs = lab.session.command("logs", member["instance"])
        assert (
            logs.count(f"START-{index}\n") == 1 and logs.count(f"DONE-{index}\n") == 1
        ), logs
    lab.wait(
        lambda: (
            len(
                [
                    record
                    for record in lab.monitor.seen.values()
                    if record["group"] == group
                ]
            )
            == 40
        )
    )
    assert lab.monitor.peak_vms[group] == 4
    lab.report["batch"] = {
        "group": group,
        "elapsed_seconds": time.monotonic() - started,
        "controller_before": before,
        "controller_after": resources(lab.session.daemon.pid),
        "workers_before": workers_before,
        "workers_after": [resources(worker.daemon.pid) for worker in lab.workers],
        "latencies": [],
        "members": result["members"],
    }
    for member, submission in zip(result["members"], submitted, strict=True):
        slot = next(
            value
            for value in lab.monitor.reservations.values()
            if value["workload"] == member["workload"]
            and value["run"] == member["run"]["id"]
        )
        ready = lab.monitor.ready.get(member["attempt"])
        lab.report["batch"]["latencies"].append(
            {
                "workload": member["workload"],
                "submit_to_reservation_seconds": slot["first_observed"]
                - submission["submit_started"],
                "reservation_to_running_seconds": ready - slot["first_observed"]
                if ready is not None
                else None,
                "submit_to_running_seconds": ready - submission["submit_started"]
                if ready is not None
                else None,
            }
        )
    lab.checked(
        "all_forty_jobs_finish_once_with_expected_outputs_while_actual_vmm_count_never_exceeds_four"
    )
    for index in (0, 39):
        target = lab.output / f"result-{index}"
        lab.session.command(
            "cp", f"{result['members'][index]['instance']}:/tmp/result", target
        )
        assert target.read_text() == f"result-{index}\n"
    lab.checked(
        "completed_group_members_retain_private_files_without_holding_execution_slots"
    )


def lab(args):
    fixture = Lab(args)
    try:
        fixture.start()
        cases = {
            "core": qualify_batch,
            "recovery": recovery_and_cancel,
            "retries": retries_and_timeouts,
            "batches": repeated_batches,
            "unknown": restore_unknown,
            "receipts": receipt_limits,
        }
        fixture.report["selected_case"] = args.case
        fixture.report["skipped_cases"] = (
            [] if args.case == "all" else [name for name in cases if name != args.case]
        )
        for name, case in cases.items():
            if args.case in {"all", name}:
                case(fixture)
        assert source_identity() == fixture.report["source_sha256"], (
            "source changed during qualification"
        )
        fixture.report["result"] = "pass"
    except (Exception, KeyboardInterrupt):
        fixture.report["result"] = "failed"
        fixture.report["error"] = traceback.format_exc()
        fixture.save()
        raise
    finally:
        try:
            fixture.cleanup()
        finally:
            fixture.save()
    assert fixture.report["result"] == "pass", fixture.report["cleanup"]
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--layout", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument(
        "--case",
        choices=(
            "all",
            "core",
            "recovery",
            "retries",
            "batches",
            "unknown",
            "receipts",
        ),
        default="all",
    )
    parser.add_argument(
        "--inject-failure",
        action="store_true",
        help="Fail with four real VMs running to qualify cleanup; requires core or all",
    )
    args = parser.parse_args()
    if not hasattr(os, "pidfd_open"):
        parser.error(
            "this driver requires Python with os.pidfd_open; use the host Python inside nix develop"
        )
    if args.inject_failure and args.case not in {"all", "core"}:
        parser.error("--inject-failure requires --case core or all")
    for name in ("cell", "assets", "layout"):
        setattr(args, name, getattr(args, name).resolve(strict=True))
    args.report_dir = args.report_dir.resolve()
    if args.inside:
        return lab(args)
    original = os.readlink("/proc/self/ns/net")
    result = subprocess.run(
        [
            "unshare",
            "--user",
            "--map-root-user",
            "--net",
            sys.executable,
            str(Path(__file__).resolve()),
            "--inside",
            "--cell",
            str(args.cell),
            "--assets",
            str(args.assets),
            "--layout",
            str(args.layout),
            "--report-dir",
            str(args.report_dir),
            "--case",
            args.case,
            *(["--inject-failure"] if args.inject_failure else []),
        ],
        env=dict(os.environ, CELL_OUTBOUND_HOST_NETNS=original),
        check=False,
    )
    assert os.readlink("/proc/self/ns/net") == original
    return result.returncode


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
