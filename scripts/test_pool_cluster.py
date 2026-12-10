#!/usr/bin/env python3
"""Claim warm sandboxes on two workers: spreading, settings, deploys, and drains."""

import json
import shutil
import subprocess
import time
import uuid

from acceptance_arguments import suite_parser
from acceptance_process import terminal, wait_until
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster, free_endpoint
from committed_image import commit

# Each worker promises as many CPUs as it is pinned to.
CPUS = 3


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args, "pc") as report:
        root, output = report.root, report.directory
        shutil.copyfile(__file__, output / "driver.py")
        state = root / "s"
        state.mkdir(mode=0o700)
        seal = root / "seal.key"
        subprocess.run(
            [args.capsid.resolve(), "keyring", "keygen", "--output", seal],
            capture_output=True,
            check=True,
            timeout=10,
        )
        session = CliSession(
            args.capsid.resolve(),
            state,
            output,
            True,
            args.assets.resolve(),
            worker=False,
            daemon_args=("--seal-file", seal),
        )
        cluster = Cluster(report, session, 2, cpus=CPUS)

        def definition(environment=None, **settings):
            values = {
                "name": "warm",
                "image": "prepared",
                "ready": 2,
                "max_total": 4,
                "egress": "none",
                "argv": ["/bin/sh", "-c", "sleep 3600"],
                **settings,
            }
            path = root / f"{values['name']}.toml"
            lines = [f"{name} = {json.dumps(value)}" for name, value in values.items()]
            path.write_text(
                "\n".join(lines)
                + "\n[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
                + "[environment]\n"
                + "".join(
                    f"{name} = {json.dumps(value)}\n"
                    for name, value in (environment or {}).items()
                )
            )
            return path

        def inspect(name="warm"):
            value = session.json("pool", "inspect", name)
            most = value["pool"]["spec"]["max_total"]
            assert value["counts"]["total"] <= most, value["counts"]
            return value

        def settled(ready, leased=0, name="warm", timeout=120):
            def find():
                value = inspect(name)
                counts = value["counts"]
                found = [counts[k] for k in ("ready", "leased", "starting", "retiring")]
                return value if found == [ready, leased, 0, 0] else None

            return session.wait(find, timeout)

        def members(value, *states):
            return {
                entry["instance"]["id"]: entry["instance"]["worker"]
                for entry in value["members"]
                if entry["instance"] and entry["member"]["state"]["kind"] in states
            }

        def claim(*options, name="warm"):
            return session.json("pool", "claim", name, *options, timeout=120)

        def shell(claimed, command):
            sandbox = claimed["state"]["selection"]["instance"]
            return session.command("exec", sandbox, "--", "/bin/sh", "-c", command)

        session.start()
        session.command("cluster", "init", "--endpoint", free_endpoint())
        for index in range(2):
            cluster.join(index)
            cluster.start(index)
        session.command(
            "image", "import", args.layout.resolve(), "--name", "base", timeout=300
        )
        session.command(
            *("run", "-d", "--name", "source", "--memory-mib", "128"),
            *("--writable-mib", "32", "--entrypoint", "/bin/sh", "base"),
            *("--", "-c", "sleep 3600"),
            timeout=120,
        )
        commit(session, "source", "prepared")
        session.command("stop", "source", timeout=60)
        session.command("rm", "source", timeout=60)

        session.json("pool", "deploy", definition())
        first = settled(2)
        assert set(members(first, "ready").values()) == set(cluster.nodes), first
        assert len(first["workers"]) == 2 and first["target"] == 2
        report.check("members_spread_over_the_workers")

        session.json("secret", "put", "token", input="only-for-the-claim")
        task = root / "task.json"
        task.write_text('{"url": "https://example.com"}')
        dressed = claim(
            *("--env", "TASK=crawl", "--secret-env", "TOKEN=token"),
            *("--secret-file", "token=token", "--file", f"/work/in/task.json={task}"),
            *("--identity-token", "api=https://api.example", "--label", "user=u1"),
            *("--no-egress", "--lease", "5m"),
        )
        seen = shell(
            dressed,
            'echo "$TASK $TOKEN"; cat /run/capsid/secrets/token; echo; cat /work/in/task.json',
        )
        assert seen.splitlines() == [
            "crawl only-for-the-claim",
            "only-for-the-claim",
            task.read_text(),
        ], seen
        assert shell(dressed, "cat /run/capsid/identity/api.jwt").count(".") == 2
        assert "only-for-the-claim" not in json.dumps(inspect())
        plain = claim()
        assert shell(
            plain, 'echo "[$TASK$TOKEN]"; ls /work /run/capsid/secrets || true'
        )
        assert shell(plain, 'echo "[$TASK$TOKEN]"').strip() == "[]"
        labels = [entry["request"].get("labels") for entry in inspect()["claims"]]
        assert {"user": "u1"} in labels, labels
        report.check("a_claim_brings_settings_that_no_other_member_has")

        session.refused(
            *("pool", "claim", "warm", "--secret-env", "TOKEN=missing"),
            contains="missing",
        )
        report.check("a_claim_with_an_unknown_secret_takes_no_member")

        session.json("pool", "release", dressed["id"])
        session.json("pool", "release", plain["id"])
        before = settled(2)
        session.json("pool", "deploy", definition(environment={"REVISION": "two"}))
        ready = []

        def replaced():
            value = inspect()
            ready.append(value["counts"]["ready"])
            current = members(value, "ready", "starting", "retiring")
            return not set(current) & set(members(before, "ready"))

        session.wait(replaced, 120, 0.2)
        settled(2)
        assert min(ready) >= 1, ready
        second = claim()
        assert shell(second, "echo $REVISION").strip() == "two"
        report.check("a_deploy_replaces_waiting_members_one_at_a_time")
        kept = settled(2, 1)
        session.json(
            *("pool", "deploy", "--recreate"),
            definition(environment={"REVISION": "two"}),
        )
        recreated = settled(2, 1)
        assert not set(members(recreated, "ready")) & set(members(kept, "ready"))
        assert members(recreated, "assigned") == members(kept, "assigned")
        session.json("pool", "release", second["id"])
        settled(2)
        report.check("recreating_spares_the_claimed_member")

        session.json("pool", "deploy", definition(name="cold", ready=0, max_total=1))
        session.refused(
            "pool", "claim", "cold", "--wait", "0s", contains="no member is ready"
        )
        started = claim(name="cold")
        refusal = session.refused(
            "pool", "claim", "cold", "--wait", "1s", contains="maximum of 1 members"
        )
        report["refusal"] = refusal
        session.json("pool", "release", started["id"])
        session.command("pool", "rm", "cold")
        session.wait(lambda: len(session.json("pool", "ls")) == 1, 60)
        report.check("an_empty_pool_starts_a_member_for_a_claim_and_says_why_it_cannot")

        session.json("pool", "deploy", definition(ready=4))
        settled(4)
        for index in range(2 * CPUS):
            session.command(
                *("run", "-d", "--name", f"work-{index}", "--memory-mib", "128"),
                *("--writable-mib", "32", "--entrypoint", "/bin/sh", "base"),
                *("--", "-c", "sleep 3600"),
                timeout=120,
            )
        running = [
            entry
            for entry in session.json("ps")
            if entry["spec"]["name"].startswith("work-")
            and entry["observed"]["kind"] == "running"
        ]
        assert len(running) == 2 * CPUS, running
        squeezed = session.wait(
            lambda: value if (value := inspect())["counts"]["ready"] == 0 else None, 60
        )
        assert squeezed["obstacle"], squeezed
        report["squeezed"] = squeezed["obstacle"]
        waiting = [entry["member"]["run_request"] for entry in squeezed["members"]]
        time.sleep(3)
        later = [entry["member"]["run_request"] for entry in inspect()["members"]]
        assert set(waiting) >= set(later) or set(later) >= set(waiting), (
            waiting,
            later,
        )
        report.check("other_work_takes_the_room_of_waiting_members")
        for index in range(2 * CPUS):
            session.command("stop", f"work-{index}", timeout=60)
            session.command("rm", f"work-{index}", timeout=60)
        settled(4)
        report.check("the_pool_fills_again_once_there_is_room")

        session.json("pool", "deploy", definition())
        settled(2)
        held = claim("--lease", "5m")
        settled(2, 1)
        node = session.inspect(held["state"]["selection"]["instance"])["worker"]
        other = next(entry for entry in cluster.nodes if entry != node)
        session.command("cluster", "drain", node, "-d")

        def drained_of_waiting():
            value = inspect()
            where = members(value, "ready")
            return len(where) == 2 and set(where.values()) == {other}

        session.wait(drained_of_waiting, 120)
        status = session.json("cluster", "drain-status", node)
        assert [entry["kind"] for entry in status["blockers"]] == ["lease"], status
        assert shell(held, "echo here").strip() == "here"
        session.json("pool", "release", held["id"])
        session.wait(
            lambda: session.json("cluster", "drain-status", node)["phase"] == "drained",
            60,
        )
        report.check("a_drain_removes_waiting_members_and_waits_for_claimed_ones")
        session.json("cluster", "resume", node)

        worker = cluster.workers[cluster.nodes.index(other)]
        unreported = worker.root / "faults/lease_unreported"
        unreported.parent.mkdir(exist_ok=True)
        unreported.touch()
        request = str(uuid.uuid4())
        lost = session.send(
            "/v1/pools/warm/claim", {"request_id": request, "lease_ms": 60_000}
        )
        session.wait(unreported.with_suffix(".reached").exists, 30)
        session.crash_daemon()
        lost.close()
        unreported.unlink()
        session.start()
        again = claim("--request-id", request, "--lease", "60s")
        assert again["state"]["kind"] == "active", again
        report.check("a_retry_after_a_lost_answer_gets_its_claim")

        settled(2, 1)
        session.command("pool", "pause", "warm")
        sandbox = again["state"]["selection"]["attempt"]
        status_file = next(
            path
            for entry in cluster.workers
            if (path := entry.root / "attempts" / sandbox / "status.json").exists()
        )

        def stopped():
            return json.loads(status_file.read_bytes())["runtime"]["kind"] == "exited"

        session.json("pool", "renew", request, "--lease", "8s")
        session.crash_daemon()
        assert not stopped()
        wait_until(stopped, 30, description="the end of the lease")
        report.check("a_worker_ends_a_lease_that_no_controller_can_end")
        session.start()
        ended = session.wait(
            lambda: (
                value
                if (value := session.json("pool", "lease", request))["state"]["kind"]
                == "ended"
                else None
            ),
            60,
        )
        assert ended["state"]["reason"] == "expired", ended
        report.check("the_controller_learns_that_the_lease_expired")

        session.command("pool", "rm", "warm")
        session.wait(lambda: session.json("pool", "ls") == [], 120)
        session.wait(lambda: all(terminal(entry.root) for entry in cluster.workers), 60)
        report.succeed(diagnostic=True)


if __name__ == "__main__":
    main()
