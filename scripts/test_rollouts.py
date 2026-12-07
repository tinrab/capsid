#!/usr/bin/env python3
"""Rollout safety and liveness checks on one host.

A service update replaces `max_parallel` replicas at once, pauses after its
canaries until `capsid workload promote`, and with `auto_revert` goes back to
the last healthy revision when a replica fails. A liveness check restarts an
instance that stops answering, and a command readiness check gates a replica.
"""

import json
import shutil
import sys
import traceback
from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_report import Report
from cli_session import CliSession
from host_prerequisites import block, prerequisites
from registry_fixture import RegistryFixture

REPO = Path(__file__).resolve().parent.parent

# Serves `VALUE` at /data and answers /alive until the file is removed.
PROGRAM = (
    "mkdir -p /tmp/www; "
    'printf "%s\\n" "$VALUE" > /tmp/www/data; '
    "touch /tmp/www/alive; "
    "exec /bin/busybox httpd -f -p 8080 -h /tmp/www"
)


def http_check(path):
    return (
        f'{{ kind = "http", port = 8080, path = "{path}", '
        "interval_ms = 200, timeout_ms = 100 }"
    )


def details(events, kind):
    return [
        detail
        for event in events
        for detail in event.get("details", [])
        if detail["kind"] == kind
    ]


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="capsid-r-", default_dir="/var/tmp"))
    registry = RegistryFixture(REPO / "fixtures/oci/hello")
    session = CliSession(
        args.capsid,
        root,
        args.report_dir,
        args.diagnostic_unjailed,
        args.assets,
        daemon_args=("--registry-http-loopback", registry.authority),
    )
    report = Report(args.report_dir, capsid=session.capsid)
    checked = report.checked
    clean = False

    def manifest(name, value, *, replicas=1, update="", extra="", readiness=None):
        readiness = readiness or http_check("/data")
        path = root / f"{name}-{value}.toml"
        path.write_text(
            f'name = "{name}"\nkind = "service"\n'
            f'image = "{registry.authority}/test/app:latest"\n'
            f'entrypoint = "/bin/sh"\nargv = ["-c", {json.dumps(PROGRAM)}]\n'
            f'user = "0:0"\negress = "none"\nreplicas = {replicas}\n'
            f"readiness = {readiness}\n{extra}"
            f'[environment]\nVALUE = "{value}"\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
            f"[update]\nready_timeout_ms = 15000\n{update}"
        )
        return path

    def inspect(name):
        return session.json("workload", "inspect", name)

    def status(name):
        return inspect(name)["workload"].get("update_status") or {}

    def events(name):
        return session.json("events", "--kind", "workload", "--name", name)

    def revisions(name):
        return {entry["replica"]["revision"] for entry in inspect(name)["replicas"]}

    try:
        session.start()
        batches = "max_parallel = 2\nauto_revert = true\n"
        first = session.json(
            "deploy", manifest("web", "one", replicas=3, update=batches), timeout=300
        )
        healthy = first["workload"]["revision"]
        session.wait(
            lambda: status("web").get("state", {}).get("kind") == "succeeded", 60
        )
        assert inspect("web")["workload"]["healthy"] == healthy

        second = session.json(
            "deploy", manifest("web", "two", replicas=3, update=batches), timeout=300
        )
        two = second["workload"]["revision"]
        assert revisions("web") == {two}
        phases = [
            (detail["replica"], detail["phase"])
            for detail in details(events("web"), "rollout")
            if detail["revision"] == two
        ]
        first_success = next(
            index for index, (_, phase) in enumerate(phases) if phase == "succeeded"
        )
        preparing = {
            replica for replica, phase in phases[:first_success] if phase == "preparing"
        }
        assert len(preparing) == 2, phases
        checked("max_parallel_replaces_two_replicas_at_once")

        canary = batches + "canary = 1\n"
        planned = session.command(
            "deploy", "--plan", manifest("web", "three", replicas=3, update=canary)
        )
        assert "canary=1" in planned and "replace\tcanary" in planned, planned
        paused = session.execute(
            "deploy", manifest("web", "three", replicas=3, update=canary), timeout=300
        )
        assert "capsid workload promote web" in paused.stderr, paused.stderr
        three = inspect("web")["workload"]["revision"]
        assert status("web")["state"]["kind"] == "paused"
        assert sorted(
            entry["replica"]["revision"] == three
            for entry in inspect("web")["replicas"]
        ) == [False, False, True]
        session.json("workload", "promote", "web", timeout=300)
        assert revisions("web") == {three}
        session.wait(
            lambda: status("web").get("state", {}).get("kind") == "succeeded", 60
        )
        checked("a_canary_update_pauses_until_promoted")

        broken = manifest(
            "web", "broken", replicas=3, update=canary, readiness=http_check("/absent")
        )
        # The canary never becomes ready, so it fails at once; no promotion
        # is involved.
        failed = session.execute("deploy", broken, expected=1, timeout=300)
        assert "reverted to revision" in failed.stderr, failed.stderr
        reverted = inspect("web")["workload"]
        assert reverted["revision"] == three
        assert reverted["update_status"]["reverts"]["reason"]
        session.wait(
            lambda: status("web").get("state", {}).get("kind") == "succeeded", 60
        )
        assert revisions("web") == {three}
        states = [detail["state"] for detail in details(events("web"), "update")]
        assert "reverting" in states, states
        checked("a_failed_update_reverts_to_the_healthy_revision")

        liveness = (
            'restart = "on_failure"\n'
            'liveness = { kind = "http", port = 8080, path = "/alive", '
            "interval_ms = 200, timeout_ms = 100, failure_threshold = 2 }\n"
        )
        live = session.json(
            "deploy", manifest("live", "one", extra=liveness), timeout=300
        )
        instance = live["replicas"][0]["instance"]["id"]
        session.command("exec", instance, "--", "/bin/rm", "/tmp/www/alive")

        def restarted():
            value = session.json("inspect", instance)
            ready = value["observed"].get("application_ready")
            return value if value["restart"]["restarts"] >= 1 and ready else None

        session.wait(restarted, 60)
        own = [
            event
            for event in session.json("events", "--kind", "instance")
            if event["object"] == instance
        ]
        reasons = [detail["reason"] for detail in details(own, "reason")]
        assert any("failed liveness check" in reason for reason in reasons), reasons
        checked("a_failed_liveness_check_restarts_the_instance")

        gate = (
            '{ kind = "command", argv = ["/bin/sh", "-c", "test -f /tmp/go"], '
            "interval_ms = 200, timeout_ms = 200 }"
        )
        session.json(
            "deploy", "-d", manifest("gated", "one", readiness=gate), timeout=300
        )

        def waiting():
            entry = inspect("gated")["replicas"][0]
            observed = (entry.get("instance") or {}).get("observed", {})
            result = (observed.get("readiness") or {}).get("last_result") or {}
            return entry if result.get("kind") == "command_failed" else None

        entry = session.wait(waiting, 120)
        assert not entry["instance"]["observed"]["application_ready"]
        session.command("exec", entry["instance"]["id"], "--", "/bin/touch", "/tmp/go")
        session.wait(
            lambda: inspect("gated")["replicas"][0]["instance"]["observed"].get(
                "application_ready"
            ),
            30,
        )
        checked("a_command_readiness_check_gates_the_replica")

        for name in ("web", "live", "gated"):
            session.command("workload", "rm", name, timeout=300)
        report.succeed(diagnostic=args.diagnostic_unjailed)
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        try:
            # Leave no VM behind when a check failed midway.
            if not clean and session.daemon and session.daemon.poll() is None:
                for workload in session.json("workload", "ls"):
                    session.command("workload", "rm", workload["id"], timeout=300)
        except Exception:
            report["cleanup_error"] = traceback.format_exc()
        finally:
            session.stop_daemon()
            registry.close()
        report["state_root"] = None if clean else str(root)
        report.save()
        if clean:
            shutil.rmtree(root)
        else:
            print(f"RETAINED: {root}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
