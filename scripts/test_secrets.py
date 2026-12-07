#!/usr/bin/env python3
"""Secrets bound by name against one daemon.

A sandbox binds one secret to an environment variable that follows its newest
revision, the same secret pinned at revision 1, and another as a file that
signals the process when it changes. The guest agent fetches them before the
process starts. A new revision rewrites the file and signals the process; the
environment keeps its value until the next attempt, which takes the newest
followed revision and the pinned one. A service whose binding restarts on a
change replaces its replica with one that reads the new value.
"""

import subprocess
from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_report import Report
from cli_session import CliSession
from host_prerequisites import block, prerequisites

DIRECTORY = "/run/capsid/secrets"

# Writes the environment it started with, counts SIGHUPs, and is ready at once.
PROGRAM = (
    ": > /tmp/reloads; "
    'echo "$TOKEN $PINNED" > /tmp/env; '
    "trap 'echo reloaded >> /tmp/reloads' HUP; "
    "touch /ready; while true; do sleep 1; done"
)


def main():
    parser = suite_parser(__doc__, "capsid", "prepared", "diagnostic-unjailed")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    # Short enough for the guest channel sockets of a jailed attempt.
    base = Path(scratch.mkdtemp(prefix="capsid-s-", default_dir="/var/tmp"))
    root = base / "s"
    root.mkdir(mode=0o700)
    key = base / "seal.key"
    session = CliSession(
        args.capsid,
        root,
        args.report_dir,
        args.diagnostic_unjailed,
        daemon_args=["--seal-file", key],
    )
    subprocess.run(
        [session.capsid, "keyring", "keygen", "--output", key],
        capture_output=True,
        check=True,
        timeout=10,
    )
    report = Report(args.report_dir, capsid=session.capsid)
    checked = report.checked
    sizes = ["--memory-mib", 128, "--writable-mib", 64]

    def put(name, value, expect=None):
        options = ["--expect", expect] if expect else []
        stored = session.json("secret", "put", name, *options, input=value)
        reference = stored["reference"]
        return f"{reference['id']}:{reference['revision']}"

    def read(instance, path):
        return session.command("exec", instance, "--", "cat", path).strip()

    def running(name):
        observed = session.json("inspect", name)["observed"]
        return observed["kind"] == "running" and observed.get("application_ready")

    try:
        session.start()
        token = put("token", "first")
        config = put("config", "one")

        session.command(
            "run",
            "-d",
            "--name",
            "app",
            "--prepared",
            args.prepared,
            *sizes,
            "--secret-env",
            "TOKEN=token",
            "--secret-env",
            "PINNED=token@1",
            "--secret-file",
            "config.txt=config:SIGHUP",
            "--",
            "/bin/sh",
            "-c",
            PROGRAM,
            timeout=300,
        )
        session.wait(lambda: running("app"), 120)
        assert read("app", "/tmp/env") == "first first"
        assert read("app", f"{DIRECTORY}/config.txt") == "one"
        secrets = session.json("inspect", "app")["spec"]["secrets"]
        assert secrets["files"] == {"config.txt": "config:SIGHUP"}, secrets
        checked("the_process_starts_with_its_secrets_in_place")

        put("config", "two", expect=config)
        session.wait(
            lambda: (
                read("app", f"{DIRECTORY}/config.txt") == "two"
                and "reloaded" in read("app", "/tmp/reloads")
            ),
            30,
        )
        checked("a_new_revision_rewrites_the_file_and_signals_the_process")

        token = put("token", "second", expect=token)
        assert read("app", "/tmp/env") == "first first"
        session.command("stop", "app", timeout=120)
        session.command("start", "app", timeout=120)
        # The writable disk keeps /ready and /tmp/env from the first attempt.
        session.wait(
            lambda: running("app") and read("app", "/tmp/env") == "second first", 120
        )
        checked(
            "the_next_attempt_takes_the_newest_followed_revision_and_keeps_a_pinned_one"
        )

        users = session.json("secret", "inspect", "token")["users"]
        assert users == [{"kind": "instances", "names": ["app"]}], users
        session.refused("secret", "rm", "token", contains="still used by instances app")
        session.refused(
            "run",
            "--prepared",
            args.prepared,
            *sizes,
            "--secret-env",
            "TOKEN=token:restart",
            contains="needs a service",
        )
        session.refused(
            "run",
            "--prepared",
            args.prepared,
            *sizes,
            "--secret-env",
            "TOKEN=absent",
            contains="secret absent does not exist",
        )
        checked("bindings_name_existing_secrets_and_keep_them_from_removal")

        # A service starts from a template of a plain sandbox.
        session.command(
            "run",
            "-d",
            "--name",
            "base",
            "--prepared",
            args.prepared,
            *sizes,
            "--",
            "/bin/sh",
            "-c",
            "touch /ready; sleep 600",
            timeout=300,
        )
        session.wait(lambda: running("base"), 120)
        session.command("stop", "base", timeout=120)
        session.json("template", "create", "base", "--from", "base", timeout=300)
        session.command("rm", "base", timeout=120)
        manifest = base / "web.toml"
        manifest.write_text(
            'name = "web"\nkind = "service"\ntemplate = "base"\negress = "none"\n'
            'argv = ["/bin/sh", "-c", "echo $TOKEN > /tmp/token; touch /ready; sleep 600"]\n'
            'readiness = { kind = "file", path = "/ready" }\n'
            "[resources]\nmemory_mib = 128\nwritable_mib = 64\n"
            '[secrets.environment]\nTOKEN = "token:restart"\n'
        )
        session.json("deploy", manifest, timeout=300)

        def replica():
            replicas = [
                entry
                for entry in session.json("workload", "inspect", "web")["replicas"]
                if entry["replica"]["state"]["kind"] == "bound"
            ]
            instance = replicas[0]["instance"] if len(replicas) == 1 else None
            if (
                instance
                and instance["observed"]["kind"] == "running"
                and instance["observed"].get("application_ready")
            ):
                return instance
            return None

        first = session.wait(replica, 120)
        assert read(first["id"], "/tmp/token") == "second"
        put("token", "third", expect=token)

        def replaced():
            current = replica()
            return current if current and current["id"] != first["id"] else None

        second = session.wait(replaced, 180)
        assert read(second["id"], "/tmp/token") == "third"
        assert len(session.json("workload", "revisions", "web")) == 2
        checked("a_service_that_restarts_on_change_replaces_its_replica")
        report.succeed()
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for workload in session.json("workload", "ls"):
                    session.command("workload", "rm", workload["id"], timeout=120)
                for instance in session.json("ps"):
                    session.command("stop", instance["id"], timeout=120)
                    session.command("rm", instance["id"])
        except Exception:
            report.fail()
            raise
        finally:
            session.stop_daemon()
            report.save()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
