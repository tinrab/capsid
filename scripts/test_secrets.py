#!/usr/bin/env python3
"""Secrets bound by name against one daemon.

A sandbox binds one secret to an environment variable that follows its newest
revision, the same secret pinned at revision 1, and another as a file that
signals the process when it changes. The guest agent fetches them before the
process starts. A new revision rewrites the file and signals the process; the
environment keeps its value until the next attempt, which takes the newest
followed revision and the pinned one. A service whose binding restarts on a
change replaces its replica with one that reads the new value. A fork of a
checkpoint waits for the checkpoint's key while the keyring is sealed, and
starts once it is unsealed.
"""

import json
import subprocess
import uuid

from acceptance_arguments import APP_READINESS, suite_parser
from acceptance_suite import suite
from cli_session import CliSession

DIRECTORY = "/run/capsid/secrets"

# Writes the environment it started with, counts SIGHUPs, and is ready at once.
PROGRAM = (
    ": > /tmp/reloads; "
    'echo "$TOKEN $PINNED" > /tmp/env; '
    "trap 'echo reloaded >> /tmp/reloads' HUP; "
    "touch /ready; while true; do sleep 1; done"
)


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout", "app")
    args = parser.parse_args()
    # Short enough for the guest channel sockets of a jailed attempt.
    with suite(args, "capsid-s-") as report:
        base = report.root
        root = base / "s"
        root.mkdir(mode=0o700)
        key = base / "seal.key"
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.assets.resolve(),
            daemon_args=["--seal-file", key],
        )
        report.defer(session.stop_daemon)

        @report.defer
        def remove_instances():
            if session.daemon is not None and session.daemon.poll() is None:
                for workload in session.json("workload", "ls"):
                    session.command("workload", "rm", workload["id"], timeout=120)
                for instance in session.json("ps"):
                    session.command("stop", instance["id"], timeout=120)
                    session.command("rm", instance["id"])

        subprocess.run(
            [session.capsid, "keyring", "keygen", "--output", key],
            capture_output=True,
            check=True,
            timeout=10,
        )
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

        session.start()
        session.import_image(args.app, "fixture")
        token = put("token", "first")
        config = put("config", "one")

        session.command(
            "run",
            "-d",
            "--name",
            "app",
            "fixture",
            *APP_READINESS,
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
        report.check("the_process_starts_with_its_secrets_in_place")

        put("config", "two", expect=config)
        session.wait(
            lambda: (
                read("app", f"{DIRECTORY}/config.txt") == "two"
                and "reloaded" in read("app", "/tmp/reloads")
            ),
            30,
        )
        report.check("a_new_revision_rewrites_the_file_and_signals_the_process")

        token = put("token", "second", expect=token)
        assert read("app", "/tmp/env") == "first first"
        session.command("stop", "app", timeout=120)
        session.command("start", "app", timeout=120)
        # The writable disk keeps /ready and /tmp/env from the first attempt.
        session.wait(
            lambda: running("app") and read("app", "/tmp/env") == "second first", 120
        )
        report.check(
            "the_next_attempt_takes_the_newest_followed_revision_and_keeps_a_pinned_one"
        )

        users = session.json("secret", "inspect", "token")["users"]
        assert users == [{"kind": "instances", "names": ["app"]}], users
        session.refused("secret", "rm", "token", contains="still used by instances app")
        session.refused(
            "run",
            "fixture",
            *sizes,
            "--secret-env",
            "TOKEN=token:restart",
            contains="needs a service",
        )
        session.refused(
            "run",
            "fixture",
            *sizes,
            "--secret-env",
            "TOKEN=absent",
            contains="secret absent does not exist",
        )
        report.check("bindings_name_existing_secrets_and_keep_them_from_removal")

        # A shared secret reaches a sandbox in a project below, and keeps the
        # team from unsharing it while that sandbox binds it.
        session.command("project", "create", "default/below")
        session.command("image", "share", "fixture", "--with", "subtree")
        session.command("secret", "share", "token", "--with", "subtree")
        below = ["--project", "default/below"]
        session.command(
            *below, "run", "-d", "--name", "heir", "fixture", *APP_READINESS, *sizes,
            "--secret-env", "TOKEN=token", "--", "/bin/sh", "-c", PROGRAM,
            timeout=300,
        )  # fmt: skip
        session.wait(
            lambda: (
                session.json(*below, "inspect", "heir")["observed"]["kind"] == "running"
            ),
            120,
        )
        heard = session.command(*below, "exec", "heir", "--", "cat", "/tmp/env")
        assert heard.strip() == "second", heard
        users = session.json("secret", "inspect", "token")["users"]
        assert any(
            name.endswith("below/heir") for entry in users for name in entry["names"]
        ), users
        session.refused(
            "secret", "share", "token", "--with", "none", contains="still used below"
        )
        session.command(*below, "stop", "heir", timeout=120)
        session.command(*below, "rm", "heir")
        session.command("secret", "share", "token", "--with", "none")
        session.command("project", "rm", "default/below")
        report.check("a_shared_secret_reaches_a_sandbox_below_and_stays_while_bound")

        session.command("image", "import", args.layout, "--name", "base", timeout=300)
        manifest = base / "web.toml"
        manifest.write_text(
            'name = "web"\nkind = "service"\nimage = "base"\nentrypoint = ""\negress = "none"\n'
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
        report.check("a_service_that_restarts_on_change_replaces_its_replica")

        saved = session.json(
            "checkpoint", "create", "app", "--name", "saved", timeout=300
        )
        session.stop_daemon()
        session.daemon_args = ()
        session.start()
        assert session.json("keyring", "inspect")["sealed"]
        connection = session.send(
            f"/v1/checkpoints/{saved['id']}/fork",
            {"request_id": str(uuid.uuid4()), "names": ["forked"]},
        )
        response = connection.getresponse()
        assert response.status < 300, response.read()
        connection.close()

        def waiting_for_key():
            observed = session.json("inspect", "forked")["observed"]
            return observed.get("reason") == "checkpoint_key" or None

        session.wait(waiting_for_key, 60)
        report.check("a_fork_waits_for_the_checkpoint_key_while_the_keyring_is_sealed")

        session.stop_daemon()
        session.daemon_args = ("--seal-file", key)
        session.start()
        session.wait(lambda: running("forked"), 180)
        assert read("forked", "/tmp/env") == "second first"
        (report.directory / "forked.json").write_text(
            json.dumps(session.json("inspect", "forked"))
        )
        session.command("stop", "forked", timeout=120)
        session.command("checkpoint", "rm", "saved", timeout=120)
        report.check("the_fork_starts_from_the_checkpoint_once_the_keyring_is_unsealed")
        report.succeed()


if __name__ == "__main__":
    main()
