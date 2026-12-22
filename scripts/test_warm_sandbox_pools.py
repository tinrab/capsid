#!/usr/bin/env python3
"""Claim disposable sandboxes of a committed Python image with bounded local warm
capacity."""

import concurrent.futures
import json
import time
import uuid

from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_process import kill, terminal
from cli_session import FAILURE, fault_injection
from committed_image import (
    PYTHON,
    RESOURCES,
    commit,
    image_disk,
    python_suite,
)
from guest_images import digest
from manifest import write_manifest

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


POOL = {
    "name": "agents",
    "image": "python",
    "ready": 1,
    "max_total": 2,
    "lease_ms": 90000,
    "max_lease_ms": 120000,
    "egress": "none",
    "argv": [PYTHON, "/work/project/idle.py"],
    "resources": RESOURCES,
    "readiness": {"kind": "file", "path": "/tmp/pool-ready"},
}


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "wheel", python_layout=PYTHON_LAYOUT
    )
    args = parser.parse_args()
    faults = fault_injection(args.capsid)
    with python_suite(args) as (report, session, lab):
        root, output = session.root, report.directory
        report.diagnose(session, {"failed_pool": ["pool", "inspect", "agents"]})
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=3)
        report.defer(executor.shutdown, cancel_futures=True)
        flags = root / "faults"
        flags.mkdir(mode=0o700)
        capacity = flags / "run_capacity"
        cleanup = flags / "pool_cleanup"
        unreported = flags / "lease_unreported"
        for flag in (capacity, cleanup, unreported):
            report.defer(flag.unlink, missing_ok=True)

        def inspect(pool="agents"):
            return session.request("GET", f"/v1/pools/{pool}")

        def inspect_claim(claim):
            return session.request("GET", f"/v1/pool-claims/{claim}")

        def removed(pool):
            """Wait until a pool is gone."""
            session.wait(lambda: inspect(pool)["pool"]["state"] == "removed", 40)

        def ended_claim(claim, timeout):
            """Wait until a claim's lease has ended, and return the claim."""

            def ended():
                value = inspect_claim(claim)
                return value if value["state"]["kind"] == "ended" else None

            return session.wait(ended, timeout)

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
            # A claim long-polls for a pool member, longer than the default timeout.
            return session.request(
                "POST", "/v1/pools/agents/claim", request, timeout=90
            )

        def task(claim, label):
            selection = claim["state"]["selection"]
            instance = session.inspect(selection["instance"])
            assert instance["attempt"] == selection["attempt"]
            value = json.loads(lab.python(instance, "/work/project/task.py", label))
            copied = output / f"{claim['id']}-{label}.json"
            session.command("cp", f"{instance['id']}:/work/result.json", copied)
            assert json.loads(copied.read_text()) == value
            return value

        def release(claim):
            attempt = claim["state"]["selection"]["attempt"]
            return session.json(
                "pool", "release", claim["id"], "--expected-attempt", attempt
            )

        def claim_cli(label):
            value = session.json("pool", "claim", "agents", "--lease", "90s")
            return value, task(value, label)

        files = {"idle.py": IDLE, "task.py": TASK}
        source = lab.python_source(files, args.wheel)
        committed = commit(session, source["id"], "python")
        image = committed["state"]["image"]["id"]
        disk = image_disk(root, image)
        lab.remove(source)
        session.wait(lambda: terminal(root), timeout=40)
        disk_digest = digest(disk)

        definition = write_manifest(root, POOL)
        create_request = str(uuid.uuid4())
        if faults:
            capacity.touch()
        initial = session.json(
            "pool", "deploy", definition, "--request-id", create_request
        )
        pool_id = initial["pool"]["id"]
        if faults:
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
            report.check(
                "capacity waits recover with the same launch and no allocated instance",
                recovered["members"][0]["member"]["run_request"]
                == blocked["members"][0]["member"]["run_request"]
                and recovered["members"][0]["instance"] is None,
            )
            capacity.unlink()
        first_ready = settled(1, total=1)
        idle_instance = first_ready["members"][0]["instance"]
        session.execute(
            "exec", idle_instance["id"], "--", "/bin/true", expected=FAILURE
        )
        first, first_result = claim_cli("private-caller-state")
        report.check(
            "a ready claim executes on the already-running member and unclaimed members reject exec",
            first["state"]["selection"]["instance"] == idle_instance["id"]
            and first_result["previous"] is None,
        )
        settled(1, 1, 2)
        second, second_result = claim_cli("second-caller")
        settled(0, 2, 2)
        report.check(
            "two exclusive leases share the total limit and use distinct private sandboxes",
            first_result["machine_id"] != second_result["machine_id"]
            and second_result["previous"] is None,
        )
        assert "private-caller-state" not in json.dumps(inspect())
        session.command("pool", "resize", "agents", "--ready", "0", "--max-total", "1")
        reduced = inspect()
        report.check(
            "reducing capacity preserves existing leases and reports their excess ownership",
            reduced["over_limit"] and reduced["counts"]["leased"] == 2,
        )
        session.command("pool", "resize", "agents", "--ready", "1", "--max-total", "2")

        session.request("POST", "/v1/pools/agents/claim", claim_input(), expected=503)
        timeout_claim = claim_http(claim_input(wait_ms=500))
        report.check(
            "exhaustion is explicit and bounded waiting expires without selecting a member",
            timeout_claim["state"]
            == {"kind": "ended", "selection": None, "reason": "timed_out"}
            and "maximum of 2 members" in timeout_claim["detail"],
        )
        cancellation = claim_input(wait_ms=20000)
        abandoned = session.send("/v1/pools/agents/claim", cancellation)
        session.wait(lambda: inspect()["counts"]["waiters"] == 1)
        abandoned.close()
        session.wait(lambda: inspect()["counts"]["waiters"] == 0, timeout=8)
        cancelled = inspect_claim(cancellation["request_id"])
        report.check(
            "disconnecting an uncommitted waiter removes it without disturbing leases",
            cancelled["state"]["reason"] == "cancelled"
            and inspect()["counts"]["leased"] == 2,
        )

        pending_request = claim_input(wait_ms=60000)
        pending = executor.submit(claim_http, pending_request)
        session.wait(lambda: inspect()["counts"]["waiters"] == 1)
        if faults:
            cleanup.touch()
        released = release(first)
        repeated = release(first)
        assert released["id"] == repeated["id"]
        if faults:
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
            [before], [after] = (
                [
                    entry["member"]
                    for entry in value["members"]
                    if entry["member"]["state"]["kind"] == "retiring"
                ]
                for value in (retiring, recovered)
            )
            assert before == after
            # The caller asks again and gets the claim that still waits.
            assert recovered["counts"]["waiters"] == 1
            pending = executor.submit(claim_http, pending_request)
            cleanup.unlink()
            report.check(
                "interrupted cleanup retains capacity and the same removal ownership across restart"
            )
        third = pending.result(timeout=60)
        third_result = task(third, "fresh-third-caller")
        report.check(
            "a waiting claim receives a fresh clone only after released resources are collected",
            third_result["previous"] is None
            and third_result["machine_id"]
            not in {first_result["machine_id"], second_result["machine_id"]},
        )
        old_replay = claim_http(first["request"])
        report.check(
            "replaying a released claim never allocates another sandbox",
            old_replay["id"] == first["id"]
            and old_replay["state"]["kind"] in {"retiring", "ended"},
        )
        session.execute(
            "stop", second["state"]["selection"]["instance"], expected=FAILURE
        )
        session.command("pool", "pause", "agents")
        session.request("POST", "/v1/pools/agents/claim", claim_input(), expected=409)
        assert task(second, "still-owned")["previous"] == "second-caller"
        release(second)
        release(third)
        settled(0, total=0)
        report.check(
            "pause preserves leased execution and blocks claims and replenishment"
        )

        session.command("image", "prune")
        session.command("pool", "resume", "agents")
        replenished = settled(1, total=1)
        report.check(
            "an empty pool replenishes from its pinned image after cache pruning",
            replenished["pool"]["sandbox"]["image"] == image,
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
        renewed = session.json("pool", "renew", expiring["id"], "--lease", "4s")
        report.check(
            "a renewal starts the lease anew with another length",
            renewed["state"]["expires_at"] < expiring["state"]["expires_at"]
            and renewed["state"]["selection"] == expiring["state"]["selection"],
        )
        session.crash_daemon()
        time.sleep(5)
        assert not terminal(root)
        session.start()
        settled(0, total=0)
        expired = inspect_claim(expiring["id"])
        report.check(
            "a lease that ended while its worker was down ends when the worker is back",
            expired["state"]["reason"] == "expired"
            and expired["state"]["selection"] == expiring["state"]["selection"]
            and terminal(root),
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
        ended = ended_claim(early["id"], 30)
        completed = session.inspect(selected["instance"])
        report.check(
            "an early application exit retains its outcome and never replaces a lease attempt",
            ended["state"]["reason"] == "exited"
            and ended["state"]["selection"] == selected
            and completed["completion"]["attempt"]["observed"]["outcome"]
            == {"kind": "code", "value": 7},
        )
        settled(1, total=1)
        if faults:
            unreported.touch()
            reserved_input = claim_input()
            lost = session.send("/v1/pools/agents/claim", reserved_input)
            session.wait(unreported.with_suffix(".reached").exists, timeout=20)
            reserved = inspect_claim(reserved_input["request_id"])
            assert reserved["state"]["kind"] == "reserved", reserved
            selected = reserved["state"]["selection"]
            session.execute(
                "exec", selected["instance"], "--", "/bin/true", expected=FAILURE
            )
            session.crash_daemon()
            lost.close()
            unreported.unlink()
            session.start()
            retried = claim_http(reserved_input)
            report.check(
                "a retry after a lost answer from the worker gets the same sandbox",
                retried["id"] == reserved["id"]
                and retried["state"]["kind"] == "active"
                and retried["state"]["selection"] == selected,
            )
            task(retried, "after-a-lost-answer")
            release(retried)
            settled(1, total=1)

        lost_input = claim_input()
        if faults:
            uncertain = claim_http(claim_input())
            selected = uncertain["state"]["selection"]
            snapshot = json.loads(
                (root / "attempts" / selected["attempt"] / "status.json").read_text()
            )
            supervisor = snapshot["supervisor"]
            assert kill(supervisor), supervisor
            ended = ended_claim(uncertain["id"], 40)
            report.check(
                "supervisor loss exposes an uncertain outcome and never moves the lease to another attempt",
                ended["state"]["reason"] == "uncertain"
                and ended["state"]["selection"] == selected,
            )
            settled(1, total=1)
        lost = session.send("/v1/pools/agents/claim", lost_input)
        assert lost.getresponse().status == 200
        lost.close()
        committed = inspect_claim(lost_input["request_id"])
        session.command("pool", "pause", "agents")
        session.crash_daemon()
        session.start()
        recovered = claim_http(lost_input)
        report.check(
            "a lost response and controller restart preserve the exact committed lease and deadline",
            recovered["id"] == committed["id"]
            and recovered["state"] == committed["state"],
        )
        task(recovered, "recovered-caller")

        report.check(
            "task data never enters the committed image or a later caller sandbox",
            digest(disk) == disk_digest,
        )
        session.command("pool", "rm", "agents")
        removing = inspect(pool_id)
        assert (
            removing["pool"]["state"] == "removing"
            and removing["counts"]["leased"] == 1
        )
        session.request("POST", "/v1/pools/agents/claim", claim_input(), expected=409)
        task(recovered, "graceful-removal-caller")
        report.check(
            "graceful removal fences new claims while preserving an existing lease"
        )
        release(recovered)
        removed(pool_id)

        replacement = session.json("pool", "deploy", definition)
        replacement_id = replacement["pool"]["id"]
        old_create = session.request(
            "POST",
            "/v1/pools",
            {"request_id": create_request, "spec": initial["pool"]["spec"]},
        )
        report.check(
            "pool name reuse cannot redirect an old creation or claim receipt",
            replacement_id != pool_id
            and old_create["pool"]["id"] == pool_id
            and old_create["pool"]["state"] == "removed",
        )
        settled(1, total=1)
        forced_claim = claim_http(claim_input())
        session.command("pool", "rm", "agents", "--force")
        removed(replacement_id)
        assert inspect_claim(forced_claim["id"])["state"]["reason"] == "removed"
        report.check(
            "explicit forced removal terminates an existing lease before its deadline"
        )
        if faults:
            bad_spec = {
                **replacement["pool"]["spec"],
                "ready_timeout_ms": 5000,
                "readiness": {"kind": "file", "path": "/tmp/never-ready"},
            }
            bad_pool = session.request(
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
            report.check(
                "an unready application reaches its finite deadline and exposes replenishment backoff",
                failed["counts"]["ready"] == 0
                and failed["pool"]["blocked"] is not None
                and failed["pool"]["retry_at"] is not None,
            )
            session.command("pool", "rm", "agents", "--force")
            removed(bad_id)
        session.wait(lambda: terminal(root), timeout=40)
        report.check(
            "pool removal collects all VMMs, private disks, waiters, and names"
        )
        report.succeed()


if __name__ == "__main__":
    main()
