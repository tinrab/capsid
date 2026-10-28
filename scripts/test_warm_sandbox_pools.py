"""Claim disposable prepared Python sandboxes with bounded local warm capacity."""

import argparse
import concurrent.futures
import json
import os
import shutil
import signal
import sys
import tempfile
import time
import uuid
from pathlib import Path

from acceptance_process import process, terminate_owned
from cli_session import CliSession, UnixHTTP
from node_observer import NodeObserver
from smoke import prerequisites
from test_templates import WHEEL_SHA256, Fixture, ResourceLimits, digest, terminal

REPO = Path(__file__).resolve().parent.parent
IDLE = """import os, pathlib, sys, time
sys.path.insert(0, '/work/deps')
import six
assert six.__version__ == '1.17.0'
assert 'SOURCE_TOKEN' not in os.environ
pathlib.Path('/tmp/pool-ready').touch()
while True:
    if pathlib.Path('/tmp/exit-requested').exists():
        time.sleep(1)
        sys.exit(7)
    time.sleep(0.1)
"""
TASK = """import json, os, pathlib, sys
sys.path.insert(0, '/work/deps')
import six
assert 'SOURCE_TOKEN' not in os.environ
state = pathlib.Path('/work/caller-state')
previous = state.read_text() if state.exists() else None
state.write_text(sys.argv[1])
result = {'task': sys.argv[1], 'previous': previous,
    'dependency': six.__version__,
    'machine_id': pathlib.Path('/etc/machine-id').read_text().strip(),
    'boot_id': pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip()}
pathlib.Path('/work/result.json').write_text(json.dumps(result))
print(json.dumps(result))
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--faults", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED: " + reason, file=sys.stderr)
        return 77
    assert digest(args.wheel) == WHEEL_SHA256
    assert shutil.disk_usage(REPO).free >= 20 * 1024**3
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(tempfile.mkdtemp(prefix="wp", dir="/var/tmp"))
    session = CliSession(
        args.cell.resolve(),
        root,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    observer, limits = NodeObserver(session), ResourceLimits()
    lab = Fixture(session)
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=3)
    checks, results, timings = [], [], []
    command_completion = {}
    report = {
        "ok": False,
        "root": str(root),
        "checks": checks,
        "results": results,
        "timings": timings,
        "faults": args.faults,
        "driver_sha256": digest(Path(__file__)),
        "assets_sha256": digest(args.assets),
        "prepared_sha256": digest(args.prepared),
        "dependency_sha256": digest(args.wheel),
        "native_mode": "diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
        "helper_sha256": {
            name: digest(REPO / "scripts" / name)
            for name in (
                "test_templates.py",
                "cli_session.py",
                "node_observer.py",
                "acceptance_process.py",
            )
        },
    }
    (output / "driver.py").write_bytes(Path(__file__).read_bytes())
    capacity = root / "faults/run_capacity"
    cleanup = root / "faults/pool_cleanup"
    reservation = root / "faults/pool_claim_reserved"

    def check(name, condition=True):
        assert condition, name
        checks.append(name)
        print("PASS", name, flush=True)

    def inspect():
        return lab.request("GET", "/v1/pools/agents")

    def wait_offline(predicate, timeout):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if value := predicate():
                return value
            time.sleep(0.05)
        raise TimeoutError("offline process state did not settle")

    def settled(ready, leased=0, total=None):
        def selected():
            value = inspect()
            counts = value["counts"]
            return (
                value
                if (
                    counts["ready"] == ready
                    and counts["leased"] == leased
                    and counts["starting"] == 0
                    and counts["retiring"] == 0
                    and (total is None or counts["total"] == total)
                )
                else None
            )

        return session.wait(selected, timeout=60)

    def claim_input(lease_ms=None, wait_ms=0):
        return {
            "request_id": str(uuid.uuid4()),
            "lease_ms": lease_ms,
            "wait_ms": wait_ms,
        }

    def claim_http(request):
        connection = UnixHTTP(session.socket_path)
        try:
            connection.connect()
            connection.sock.settimeout(30)
            connection.request(
                "POST",
                "/v1/pools/agents/claim",
                json.dumps(request),
                {"Content-Type": "application/json"},
            )
            reply = connection.getresponse()
            value = json.loads(reply.read())
            assert reply.status == 200, (reply.status, value)
            return value
        finally:
            connection.close()

    def task(claim, label):
        selection = claim["state"]["selection"]
        instance = session.inspect(selection["instance"])
        assert instance["attempt"] == selection["attempt"]
        value = json.loads(
            lab.exec(instance, "/usr/local/bin/python3", "/work/project/task.py", label)
        )
        command_completion[claim["id"]] = time.monotonic()
        copied = output / (claim["id"] + "-" + label + ".json")
        session.command("cp", f"{instance['id']}:/work/result.json", copied)
        assert json.loads(copied.read_text()) == value
        results.append(
            {
                **value,
                "instance": instance["id"],
                "attempt": instance["attempt"],
                "lease": claim["id"],
            }
        )
        return value

    def release(claim):
        selection = claim["state"]["selection"]
        return json.loads(
            session.command(
                "pool",
                "release",
                claim["id"],
                "--expected-attempt",
                selection["attempt"],
            )
        )

    def claim_cli(label, seconds=90):
        started = time.monotonic()
        value = json.loads(
            session.command(
                "pool", "claim", "agents", "--lease-seconds", str(seconds), "--json"
            )
        )
        result = task(value, label)
        timings.append(
            {
                "kind": "ready_claim_to_command",
                "label": label,
                "seconds": command_completion[value["id"]] - started,
                "instance": value["state"]["selection"]["instance"],
                "attempt": value["state"]["selection"]["attempt"],
            }
        )
        return value, result

    def write_pool(template, path):
        path.write_text(f"""name = "agents"
template = {json.dumps(template)}
ready = 1
max_total = 2
lease_ms = 90000
max_lease_ms = 120000
egress = "none"
argv = ["/usr/local/bin/python3", "/work/project/idle.py"]
[resources]
vcpus = 1
memory_mib = 512
writable_mib = 128
[readiness]
kind = "file"
path = "/tmp/pool-ready"
""")

    try:
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "source",
            "--memory-mib",
            "512",
            "--writable-mib",
            "128",
            "--egress",
            "none",
            "--env",
            "SOURCE_TOKEN=not-inherited",
            "--prepared",
            args.prepared.resolve(),
            "--",
            "/bin/sh",
            "-c",
            "while :; do sleep 1; done",
            timeout=180,
        )
        source = lab.running("source")
        lab.exec(source, "/bin/mkdir", "-p", "/work")
        project = root / "project"
        project.mkdir()
        (project / "idle.py").write_text(IDLE)
        (project / "task.py").write_text(TASK)
        session.command("cp", project, f"{source['id']}:/work/project")
        session.command(
            "cp", args.wheel.resolve(), f"{source['id']}:/tmp/{args.wheel.name}"
        )
        lab.exec(
            source,
            "/usr/local/bin/python3",
            "-m",
            "pip",
            "install",
            "--no-index",
            "--no-deps",
            "--no-cache-dir",
            "--target",
            "/work/deps",
            f"/tmp/{args.wheel.name}",
        )
        session.command("stop", source["id"], timeout=40)
        templates = [
            json.loads(
                session.command(
                    "template",
                    "create",
                    name,
                    "--from",
                    source["id"],
                    "--json",
                    timeout=180,
                )
            )
            for name in ("python", "python-next")
        ]
        session.command("rm", source["id"], timeout=60)
        session.wait(lambda: terminal(root), timeout=40)
        report["templates"] = templates
        sealed = root / "templates" / templates[0]["id"] / "private.ext4"
        report["sealed_digest_before"] = digest(sealed)
        check(
            "prepared template sources are removed before any pool or cold comparison starts"
        )

        started = time.monotonic()
        cold_request = str(uuid.uuid4())
        lab.accept_clone("cold", "python", cold_request)
        cold = lab.running(lab.created(cold_request)["id"])
        cold_result = json.loads(
            lab.exec(cold, "/usr/local/bin/python3", "/work/project/task.py", "cold")
        )
        timings.append(
            {
                "kind": "cold_clone_to_command",
                "seconds": time.monotonic() - started,
                "instance": cold["id"],
            }
        )
        report["cold_result"] = cold_result
        session.command("stop", cold["id"], timeout=40)
        session.command("rm", cold["id"], timeout=40)
        session.wait(lambda: terminal(root), timeout=40)

        definition = root / "pool.toml"
        write_pool("python", definition)
        create_request = str(uuid.uuid4())
        if args.faults:
            capacity.parent.mkdir(exist_ok=True)
            capacity.touch()
        started = time.monotonic()
        initial = json.loads(
            session.command(
                "pool", "create", definition, "--request-id", create_request
            )
        )
        report["accepted"] = initial
        pool_id = initial["pool"]["id"]
        if args.faults:
            blocked = session.wait(
                lambda: (
                    v if (v := inspect())["counts"]["capacity_waits"] == 1 else None
                ),
                timeout=30,
            )
            assert blocked["members"][0]["instance"] is None and terminal(root)
            session.crash_daemon()
            session.start()
            recovered = inspect()
            report["capacity_recovery"] = {"before": blocked, "after": recovered}
            check(
                "capacity waits recover with the same launch and no allocated instance",
                recovered["members"][0]["member"]["run_request"]
                == blocked["members"][0]["member"]["run_request"]
                and recovered["members"][0]["instance"] is None,
            )
            capacity.unlink()
        first_ready = settled(1, total=1)
        report["first_ready"] = first_ready
        timings.append(
            {
                "kind": "pool_creation_to_readiness",
                "seconds": time.monotonic() - started,
            }
        )
        idle_instance = first_ready["members"][0]["instance"]
        session.execute("exec", idle_instance["id"], "--", "/bin/true", expected=1)
        first, first_result = claim_cli("private-caller-state")
        check(
            "a ready claim executes on the already-running member and unclaimed members reject exec",
            first["state"]["selection"]["instance"] == idle_instance["id"]
            and first_result["previous"] is None,
        )
        replenished_at = time.monotonic()
        report["replenished"] = settled(1, 1, 2)
        timings.append(
            {
                "kind": "replenishment_to_readiness",
                "seconds": time.monotonic() - replenished_at,
            }
        )
        second, second_result = claim_cli("second-caller")
        settled(0, 2, 2)
        check(
            "two exclusive leases share the total limit and use distinct private sandboxes",
            first_result["machine_id"] != second_result["machine_id"]
            and second_result["previous"] is None,
        )
        assert "private-caller-state" not in json.dumps(inspect())
        session.command("pool", "resize", "agents", "--ready", "0", "--max-total", "1")
        reduced = inspect()
        check(
            "reducing capacity preserves existing leases and reports their excess ownership",
            reduced["over_limit"] and reduced["counts"]["leased"] == 2,
        )
        session.command("pool", "resize", "agents", "--ready", "1", "--max-total", "2")

        lab.request("POST", "/v1/pools/agents/claim", claim_input(), expected=503)
        timeout_claim = claim_http(claim_input(wait_ms=500))
        check(
            "exhaustion is explicit and bounded waiting expires without selecting a member",
            timeout_claim["state"]
            == {"kind": "ended", "selection": None, "reason": "timed_out"},
        )
        cancellation = claim_input(wait_ms=20000)
        abandoned = session.send("/v1/pools/agents/claim", cancellation)
        session.wait(lambda: inspect()["counts"]["waiters"] == 1)
        abandoned.close()
        session.wait(lambda: inspect()["counts"]["waiters"] == 0, timeout=8)
        cancelled = lab.request("GET", f"/v1/pool-claims/{cancellation['request_id']}")
        check(
            "disconnecting an uncommitted waiter removes it without disturbing leases",
            cancelled["state"]["reason"] == "cancelled"
            and inspect()["counts"]["leased"] == 2,
        )

        pending_request = claim_input(wait_ms=20000)
        pending = executor.submit(claim_http, pending_request)
        session.wait(lambda: inspect()["counts"]["waiters"] == 1)
        if args.faults:
            cleanup.touch()
        released = release(first)
        repeated = release(first)
        assert released["id"] == repeated["id"]
        if args.faults:
            retiring = session.wait(
                lambda: v if (v := inspect())["counts"]["retiring"] == 1 else None
            )
            assert (
                retiring["counts"]["total"] == 2 and retiring["counts"]["waiters"] == 1
            )
            session.crash_daemon()
            try:
                pending.result(timeout=6)
                raise AssertionError("lost controller unexpectedly returned a claim")
            except (OSError, ConnectionError):
                pass
            session.start()
            recovered = inspect()
            report["cleanup_recovery"] = {"before": retiring, "after": recovered}
            assert next(
                m["member"]
                for m in recovered["members"]
                if m["member"]["state"]["kind"] == "retiring"
            ) == next(
                m["member"]
                for m in retiring["members"]
                if m["member"]["state"]["kind"] == "retiring"
            )
            assert (
                lab.request("GET", f"/v1/pool-claims/{pending_request['request_id']}")[
                    "state"
                ]["reason"]
                == "cancelled"
            )
            pending_request = claim_input(wait_ms=20000)
            pending = executor.submit(claim_http, pending_request)
            session.wait(lambda: inspect()["counts"]["waiters"] == 1)
            cleanup.unlink()
            check(
                "interrupted cleanup retains capacity and the same removal ownership across restart"
            )
        third = pending.result(timeout=25)
        third_result = task(third, "fresh-third-caller")
        check(
            "a waiting claim receives a fresh clone only after released resources are collected",
            third_result["previous"] is None
            and third_result["machine_id"]
            not in {first_result["machine_id"], second_result["machine_id"]},
        )
        old_replay = claim_http(first["request"])
        check(
            "replaying a released claim never allocates another sandbox",
            old_replay["id"] == first["id"]
            and old_replay["state"]["kind"] in {"retiring", "ended"},
        )
        session.execute("stop", second["state"]["selection"]["instance"], expected=1)
        session.command("pool", "pause", "agents")
        lab.request("POST", "/v1/pools/agents/claim", claim_input(), expected=409)
        assert task(second, "still-owned")["previous"] == "second-caller"
        release(second)
        release(third)
        settled(0, total=0)
        check("pause preserves leased execution and blocks claims and replenishment")

        session.command("template", "rm", "python", "--json")
        owner = lab.template(templates[0]["id"])
        assert owner["pool_consumers"] == [pool_id]
        session.command("image", "prune", "--all", "--json", timeout=90)
        session.command("pool", "resume", "agents")
        report["retained_source_ready"] = settled(1, total=1)
        check(
            "an empty pool retains a deleting template and replenishes after image pruning",
            report["retained_source_ready"]["pool"]["template"] == templates[0]["id"],
        )

        expiry_request = claim_input(lease_ms=10000)
        expiring = claim_http(expiry_request)
        session.command("pool", "pause", "agents")
        session.wait(
            lambda: (
                inspect()["counts"]["total"] == 1 and inspect()["counts"]["leased"] == 1
            ),
            timeout=10,
        )
        assert (
            expiring["state"]["selection"]["deadline"]["millis"]
            > time.clock_gettime(time.CLOCK_BOOTTIME) * 1000 + 500
        )
        assert not terminal(root)
        session.crash_daemon()
        wait_offline(lambda: terminal(root), timeout=20)
        session.start()
        settled(0, total=0)
        expired = lab.request("GET", f"/v1/pool-claims/{expiring['id']}")
        report["local_expiry"] = {"before": expiring, "after": expired}
        check(
            "the supervisor enforces the original lease deadline during controller outage",
            expired["state"]["reason"] == "expired"
            and expired["state"]["selection"] == expiring["state"]["selection"],
        )

        session.command("pool", "resume", "agents")
        settled(1, total=1)
        early = claim_http(claim_input())
        selected = early["state"]["selection"]
        session.command(
            "exec",
            selected["instance"],
            "--",
            "/usr/local/bin/python3",
            "-c",
            "import pathlib; pathlib.Path('/tmp/exit-requested').touch()",
        )
        ended = session.wait(
            lambda: (
                value
                if (value := lab.request("GET", f"/v1/pool-claims/{early['id']}"))[
                    "state"
                ]["kind"]
                == "ended"
                else None
            ),
            timeout=30,
        )
        completed = session.inspect(selected["instance"])
        report["application_exit"] = {
            "before": early,
            "after": ended,
            "instance": completed,
        }
        check(
            "an early application exit retains its outcome and never replaces a lease attempt",
            ended["state"]["reason"] == "exited"
            and ended["state"]["selection"] == selected
            and completed["completion"]["attempt"]["observed"]["outcome"]
            == {"kind": "code", "value": 7},
        )
        settled(1, total=1)
        if args.faults:
            reservation.touch()
            reserved_input = claim_input()
            lost = session.send("/v1/pools/agents/claim", reserved_input)
            reserved = session.wait(
                lambda: (
                    v
                    if (
                        v := lab.request(
                            "GET",
                            f"/v1/pool-claims/{reserved_input['request_id']}",
                            expected=(200, 404),
                        )
                    )
                    .get("state", {})
                    .get("kind")
                    == "reserved"
                    else None
                )
            )
            selected = reserved["state"]["selection"]
            assert not (
                root / "attempts" / selected["attempt"] / "pool-lease.json"
            ).exists()
            session.execute("exec", selected["instance"], "--", "/bin/true", expected=1)
            session.crash_daemon()
            lost.close()
            reservation.unlink()
            session.start()
            cancelled = lab.request("GET", f"/v1/pool-claims/{reserved['id']}")
            report["reserved_recovery"] = {"before": reserved, "after": cancelled}
            assert cancelled["state"]["reason"] == "cancelled"
            settled(1, total=1)
            check(
                "a crash before deadline handoff cancels the unusable reservation and collects its member"
            )

        lost_input = claim_input()
        if args.faults:
            uncertain = claim_http(claim_input())
            selected = uncertain["state"]["selection"]
            snapshot = json.loads(
                (root / "attempts" / selected["attempt"] / "status.json").read_text()
            )
            supervisor = snapshot["supervisor"]
            descriptor = os.pidfd_open(supervisor["pid"])
            try:
                assert process(supervisor), supervisor
                signal.pidfd_send_signal(descriptor, signal.SIGKILL)
            finally:
                os.close(descriptor)
            ended = session.wait(
                lambda: (
                    value
                    if (
                        value := lab.request(
                            "GET", f"/v1/pool-claims/{uncertain['id']}"
                        )
                    )["state"]["kind"]
                    == "ended"
                    else None
                ),
                timeout=40,
            )
            report["uncertain_failure"] = {
                "before": uncertain,
                "after": ended,
                "snapshot": snapshot,
            }
            check(
                "supervisor loss exposes an uncertain outcome and never moves the lease to another attempt",
                ended["state"]["reason"] == "uncertain"
                and ended["state"]["selection"] == selected,
            )
            settled(1, total=1)
        lost = session.send("/v1/pools/agents/claim", lost_input)
        assert lost.getresponse().status == 200
        lost.close()
        committed = lab.request("GET", f"/v1/pool-claims/{lost_input['request_id']}")
        deadline = (
            root
            / "attempts"
            / committed["state"]["selection"]["attempt"]
            / "pool-lease.json"
        )
        assert (
            json.loads(deadline.read_text())["selection"]
            == committed["state"]["selection"]
        )
        session.command("pool", "pause", "agents")
        session.crash_daemon()
        session.start()
        recovered = claim_http(lost_input)
        report["committed_recovery"] = {"before": committed, "after": recovered}
        check(
            "a lost response and controller restart preserve the exact committed lease and deadline",
            recovered["id"] == committed["id"]
            and recovered["state"] == committed["state"],
        )
        task(recovered, "recovered-caller")

        report["sealed_digest_after"] = digest(sealed)
        check(
            "task data never enters the immutable template or a later caller sandbox",
            report["sealed_digest_before"] == report["sealed_digest_after"],
        )
        session.command("pool", "rm", "agents")
        removing = lab.request("GET", f"/v1/pools/{pool_id}")
        assert (
            removing["pool"]["state"] == "removing"
            and removing["counts"]["leased"] == 1
        )
        lab.request("POST", "/v1/pools/agents/claim", claim_input(), expected=409)
        task(recovered, "graceful-removal-caller")
        check("graceful removal fences new claims while preserving an existing lease")
        release(recovered)
        session.wait(
            lambda: (
                lab.request("GET", f"/v1/pools/{pool_id}")["pool"]["state"] == "removed"
            ),
            timeout=40,
        )
        session.wait(
            lambda: lab.template(templates[0]["id"])["state"]["kind"] == "deleted",
            timeout=40,
        )
        assert not sealed.parent.exists()

        write_pool("python-next", definition)
        replacement = json.loads(session.command("pool", "create", definition))
        replacement_id = replacement["pool"]["id"]
        old_create = lab.request(
            "POST",
            "/v1/pools",
            {"request_id": create_request, "spec": initial["pool"]["spec"]},
        )
        check(
            "pool name reuse cannot redirect an old creation or claim receipt",
            replacement_id != pool_id
            and old_create["pool"]["id"] == pool_id
            and old_create["pool"]["state"] == "removed",
        )
        settled(1, total=1)
        forced_claim = claim_http(claim_input())
        session.command("pool", "rm", "agents", "--force")
        session.wait(
            lambda: (
                lab.request("GET", f"/v1/pools/{replacement_id}")["pool"]["state"]
                == "removed"
            ),
            timeout=40,
        )
        assert (
            lab.request("GET", f"/v1/pool-claims/{forced_claim['id']}")["state"][
                "reason"
            ]
            == "removed"
        )
        check(
            "explicit forced removal terminates an existing lease before its deadline"
        )
        if args.faults:
            bad_spec = {
                **replacement["pool"]["spec"],
                "ready_timeout_ms": 5000,
                "readiness": {"kind": "file", "path": "/tmp/never-ready"},
            }
            bad_pool = lab.request(
                "POST", "/v1/pools", {"request_id": str(uuid.uuid4()), "spec": bad_spec}
            )
            bad_id = bad_pool["pool"]["id"]
            session.wait(
                lambda: any(
                    entry["instance"] is not None
                    and entry["instance"]["observed"]["kind"] == "running"
                    and not entry["instance"]["observed"]["application_ready"]
                    for entry in inspect()["members"]
                ),
                timeout=15,
            )
            failed = session.wait(
                lambda: (
                    value if (value := inspect())["pool"]["failures"] >= 1 else None
                ),
                timeout=15,
            )
            report["readiness_failure"] = failed
            check(
                "an unready application reaches its finite deadline and exposes replenishment backoff",
                failed["counts"]["ready"] == 0
                and failed["pool"]["blocked"] is not None
                and failed["pool"]["retry_at"] is not None,
            )
            session.command("pool", "rm", "agents", "--force")
            session.wait(
                lambda: (
                    lab.request("GET", f"/v1/pools/{bad_id}")["pool"]["state"]
                    == "removed"
                ),
                timeout=40,
            )
        session.command("template", "rm", "python-next", "--json")
        session.wait(
            lambda: lab.template(templates[1]["id"])["state"]["kind"] == "deleted",
            timeout=40,
        )
        session.wait(lambda: terminal(root), timeout=40)
        check(
            "pool removal collects all VMMs, private disks, waiters, names, and template references"
        )
        assert limits.valid()
        report["ok"] = True
    except (AssertionError, RuntimeError, OSError, TimeoutError) as error:
        report["error"] = str(error)
        print("FAIL", error, file=sys.stderr, flush=True)
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                report["failed_pool"] = inspect()
            except (AssertionError, OSError):
                pass
    finally:
        for flag in (capacity, cleanup, reservation):
            flag.unlink(missing_ok=True)
        executor.shutdown(wait=True, cancel_futures=True)
        if session.daemon is not None and session.daemon.poll() is not None:
            try:
                session.start()
            except (AssertionError, RuntimeError, OSError, TimeoutError) as error:
                report["cleanup_error"] = str(error)
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                for pool in lab.request("GET", "/v1/pools"):
                    session.command("pool", "rm", pool["id"], "--force")
                session.wait(
                    lambda: all(
                        pool["state"] == "removed"
                        for pool in lab.request("GET", "/v1/pools")
                    ),
                    timeout=40,
                )
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"], timeout=40)
                    session.command("rm", instance["id"], timeout=40)
                session.wait(lambda: terminal(root), timeout=40)
            except (AssertionError, RuntimeError, OSError, TimeoutError) as error:
                report["cleanup_error"] = str(error)
            session.stop_daemon()
        identities = observer.stop()
        limits.stop()
        forced, remaining = terminate_owned(identities)
        report.update(
            binary_sha256=digest(session.cell),
            processes=identities,
            forced_cleanup=forced,
            all_processes_terminal=not remaining,
            peak_vmm_count=limits.peak_vmm_count,
            minimum_disk_free_bytes=limits.minimum_disk_free_bytes,
            disk_free_bytes=shutil.disk_usage(REPO).free,
        )
        report["ok"] = (
            report["ok"]
            and not forced
            and not remaining
            and "cleanup_error" not in report
            and limits.valid()
        )
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        print(output, flush=True)
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
