#!/usr/bin/env python3
"""Rollout safety and liveness checks on one host.

A service update replaces `max_parallel` replicas at once, pauses after its
canaries until `capsid workload promote`, and with `auto_revert` goes back to
the last healthy revision when a replica fails. A liveness check restarts an
instance that stops answering, and a command readiness check gates a replica.
"""

from acceptance_arguments import LAYOUT, suite_parser
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, details
from manifest import write_manifest
from registry_fixture import RegistryFixture

# Serves `VALUE` at /data and answers /alive until the file is removed.
PROGRAM = (
    "mkdir -p /tmp/www; "
    'printf "%s\\n" "$VALUE" > /tmp/www/data; '
    "touch /tmp/www/alive; "
    "exec /bin/busybox httpd -f -p 8080 -h /tmp/www"
)


def http_check(path, **fields):
    times = {"interval_ms": 200, "timeout_ms": 100}
    return {"kind": "http", "port": 8080, "path": path, **times, **fields}


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    args = parser.parse_args()
    with suite(args) as report:
        root = report.state()
        registry = RegistryFixture(LAYOUT)
        report.defer(registry.close)
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.assets,
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        report.defer(session.stop_daemon)

        report.defer(session.remove_everything)

        def manifest(name, value, *, replicas=1, update=None, readiness=None, **fields):
            spec = {
                "name": name,
                "kind": "service",
                "image": f"{registry.authority}/test/app:latest",
                "entrypoint": "/bin/sh",
                "argv": ["-c", PROGRAM],
                "user": "0:0",
                "egress": "none",
                "replicas": replicas,
                "readiness": readiness or http_check("/data"),
                "environment": {"VALUE": value},
                "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
                "update": {"ready_timeout_ms": 15000, **(update or {})},
                **fields,
            }
            return write_manifest(root, spec)

        def inspect(name):
            return session.json("workload", "inspect", name)

        def status(name):
            return inspect(name)["workload"].get("update_status") or {}

        def events(name):
            return session.json("events", "--kind", "workload", "--name", name)

        def revisions(name):
            return {entry["replica"]["revision"] for entry in inspect(name)["replicas"]}

        session.start()
        batches = {"max_parallel": 2, "auto_revert": True}
        first = session.json(
            "deploy", manifest("web", "one", replicas=3, update=batches)
        )
        healthy = first["workload"]["revision"]
        session.wait(
            lambda: status("web").get("state", {}).get("kind") == "succeeded", 60
        )
        assert inspect("web")["workload"]["healthy"] == healthy

        second = session.json(
            "deploy", manifest("web", "two", replicas=3, update=batches)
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
        report.check("max_parallel replaces two replicas at once")

        canary = {**batches, "canary": 1}
        planned = session.command(
            "deploy", "--plan", manifest("web", "three", replicas=3, update=canary)
        )
        assert "canary=1" in planned and "replace\tcanary" in planned, planned
        paused = session.execute(
            "deploy", manifest("web", "three", replicas=3, update=canary)
        )
        assert "capsid workload promote web" in paused.stderr, paused.stderr
        three = inspect("web")["workload"]["revision"]
        assert status("web")["state"]["kind"] == "paused"
        assert sorted(
            entry["replica"]["revision"] == three
            for entry in inspect("web")["replicas"]
        ) == [False, False, True]
        session.json("workload", "promote", "web")
        assert revisions("web") == {three}
        session.wait(
            lambda: status("web").get("state", {}).get("kind") == "succeeded", 60
        )
        report.check("a canary update pauses until promoted")

        broken = manifest(
            "web", "broken", replicas=3, update=canary, readiness=http_check("/absent")
        )
        # The canary never becomes ready, so it fails at once; no promotion
        # is involved.
        failed = session.execute("deploy", broken, expected=FAILURE)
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
        report.check("a failed update reverts to the healthy revision")

        liveness = http_check("/alive", failure_threshold=2)
        live = session.json(
            "deploy", manifest("live", "one", restart="on_failure", liveness=liveness)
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
        report.check("a failed liveness check restarts the instance")

        gate = {
            "kind": "command",
            "argv": ["/bin/sh", "-c", "test -f /tmp/go"],
            "interval_ms": 200,
            "timeout_ms": 200,
        }
        session.command("deploy", "-d", manifest("gated", "one", readiness=gate))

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
        report.check("a command readiness check gates the replica")

        report.succeed()


if __name__ == "__main__":
    main()
