#!/usr/bin/env python3
"""Database credentials an issuer creates for each attempt.

A PostgreSQL instance publishes its port on loopback, where the controller
reaches it with an admin URL kept as a secret. A sandbox that binds the issuer
gets its own database user, which can log in and holds only the role's grants.
A restart replaces the user, a revocation the database refuses shows on the
instance until it succeeds, and removing the sandbox drops its last user.
"""

import shutil
import subprocess
import sys
import traceback
from pathlib import Path

import scratch
from acceptance_arguments import POSTGRES_LAYOUT, suite_parser
from acceptance_http import unused_port
from acceptance_report import Report
from cli_session import CliSession
from host_prerequisites import block, prerequisites

DIRECTORY = "/run/capsid/credentials/db"

ADMIN_PASSWORD = "admin-password-for-the-suite"

START_POSTGRES = (
    "mkdir -p /dev/shm; chmod 1777 /dev/shm; "
    "exec /usr/local/bin/docker-entrypoint.sh postgres"
)

SETUP = (
    "CREATE ROLE readers NOLOGIN; "
    "CREATE TABLE orders (id integer); "
    "INSERT INTO orders VALUES (1); "
    "GRANT SELECT ON orders TO readers;"
)


def main():
    parser = suite_parser(
        __doc__,
        "capsid",
        "assets",
        "diagnostic-unjailed",
        postgres_layout=POSTGRES_LAYOUT,
    )
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    base = Path(scratch.mkdtemp(prefix="capsid-k-", default_dir="/var/tmp"))
    root = base / "s"
    root.mkdir(mode=0o700)
    key = base / "seal.key"
    session = CliSession(
        args.capsid,
        root,
        args.report_dir,
        args.diagnostic_unjailed,
        args.assets,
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
    clean = False
    port = unused_port()
    admin = f"postgres://postgres:{ADMIN_PASSWORD}@127.0.0.1:{port}/postgres"

    def sql(query, *, url=None, expected=0):
        target = ["-U", "postgres"] if url is None else [url]
        return session.execute(
            "exec", "db", "--", "psql", *target, "-tAc", query, expected=expected
        )

    def users():
        names = sql("SELECT rolname FROM pg_roles WHERE rolname LIKE 'capsid_%'")
        return set(names.stdout.split())

    def credentials(name):
        return session.json("inspect", name, "--credentials")

    def read(name, part):
        return session.command("exec", name, "--", "cat", f"{DIRECTORY}/{part}").strip()

    def running(name):
        observed = session.json("inspect", name)["observed"]
        return observed["kind"] == "running"

    def remove(name, expected=0):
        session.execute("stop", name, expected=expected, timeout=120)
        session.execute("rm", name, expected=expected, timeout=120)

    def put_admin(value, expect=None):
        options = ["--expect", expect] if expect else []
        stored = session.json("secret", "put", "orders-admin", *options, input=value)
        reference = stored["reference"]
        return f"{reference['id']}:{reference['revision']}"

    try:
        session.start()
        session.command(
            "image", "import", args.postgres_layout, "--name", "postgres", timeout=300
        )
        session.command(
            "run", "-d", "--name", "db", "--memory-mib", 256, "--writable-mib", 128,
            "--egress", "none", "-p", f"{port}:5432",
            "-e", f"POSTGRES_PASSWORD={ADMIN_PASSWORD}",
            # TCP logins need their password, loopback included.
            "-e", "POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256",
            "--entrypoint", "/bin/sh", "postgres", "--", "-c", START_POSTGRES,
            timeout=300,
        )  # fmt: skip
        # The image's first start runs a server on a socket only; TCP answers
        # once the real one is up.
        session.wait(
            lambda: (
                session.execute(
                    "exec", "db", "--", "pg_isready", "-h", "127.0.0.1", expected=None
                ).returncode
                == 0
            ),
            120,
        )
        sql(SETUP)
        reference = put_admin(admin)
        issuer = session.json(
            "issuer", "put", "orders", "--admin-secret", "orders-admin",
            "--role", "readers", "--lease-ms", 300_000,
            "--guest-address", "127.0.0.1:5432",
        )  # fmt: skip
        assert issuer["spec"]["roles"] == ["readers"], issuer

        session.command(
            "run", "-d", "--name", "app", "--memory-mib", 128, "--writable-mib", 32,
            "--egress", "none", "--credential", "db=orders",
            "--entrypoint", "/bin/sh", "postgres", "--", "-c", "sleep infinity",
            timeout=300,
        )  # fmt: skip
        session.wait(lambda: running("app"), 120)
        [first] = credentials("app")
        assert first["state"] == "issued", first
        username = read("app", "username")
        assert username == first["username"] and username in users()
        url = read("app", "url")
        assert url.startswith(f"postgres://{username}:"), url
        assert ADMIN_PASSWORD not in session.command(
            "exec", "app", "--", "/bin/sh", "-c", f"cat {DIRECTORY}/*; env"
        )
        login = sql("SELECT current_user, (SELECT count(*) FROM orders)", url=url)
        assert login.stdout.strip() == f"{username}|1", login.stdout
        password = read("app", "password")
        wrong = sql(
            "SELECT 1", url=url.replace(password, "not-the-password"), expected=2
        )
        assert "password authentication failed" in wrong.stderr, wrong.stderr
        refused = sql("INSERT INTO orders VALUES (2)", url=url, expected=1)
        assert "permission denied" in refused.stderr, refused.stderr
        checked("an_attempt_logs_in_as_its_own_user_with_only_the_roles_grants")

        session.command("stop", "app", timeout=120)
        session.wait(lambda: username not in users(), 60)
        session.command("start", "app", timeout=300)
        session.wait(lambda: running("app"), 120)
        replacement = read("app", "username")
        assert replacement != username
        assert users() == {replacement}
        states = {
            credential["username"]: credential["state"]
            for credential in credentials("app")
        }
        assert states == {username: "revoked", replacement: "issued"}, states
        checked("a_new_attempt_gets_a_new_user_and_the_old_one_is_dropped")

        reference = put_admin(admin.replace(ADMIN_PASSWORD, "wrong"), reference)
        session.command("stop", "app", timeout=120)

        def failing():
            [credential] = [
                c for c in credentials("app") if c["username"] == replacement
            ]
            return credential if credential.get("error") else None

        stuck = session.wait(failing, 60)
        assert stuck["state"] == "revoking", stuck
        assert replacement in users()
        events = session.json("events", "--kind", "instance", "--name", "app")
        assert any(
            detail.get("kind") == "credential" and detail.get("error")
            for event in events
            for detail in event.get("details", [])
        ), events
        put_admin(admin, reference)
        # The retry waits out its backoff, ten seconds after the first failure.
        session.wait(lambda: replacement not in users(), 90)
        checked("a_refused_revocation_shows_on_the_instance_and_is_retried")

        session.command("start", "app", timeout=300)
        session.wait(lambda: running("app"), 120)
        last = read("app", "username")
        session.refused("issuer", "rm", "orders", contains="still bound by")
        remove("app")
        session.wait(lambda: last not in users(), 60)
        session.wait(
            lambda: (
                session.execute("issuer", "rm", "orders", expected=None).returncode == 0
            ),
            60,
        )
        assert session.json("issuer", "ls") == []
        checked("removing_the_sandbox_drops_its_user_and_frees_the_issuer")

        remove("db")
        report.succeed(diagnostic=args.diagnostic_unjailed)
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        try:
            # Leave no VM behind when a check failed midway.
            if not clean and session.daemon and session.daemon.poll() is None:
                for name in ("app", "db"):
                    remove(name, expected=None)
        except Exception:
            report["cleanup_error"] = traceback.format_exc()
        finally:
            session.stop_daemon()
        report["state_root"] = None if clean else str(base)
        report.save()
        if clean:
            shutil.rmtree(base)
        else:
            print(f"RETAINED: {base}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
