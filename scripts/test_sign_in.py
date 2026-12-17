#!/usr/bin/env python3
"""People sign in through an OpenID Connect provider.

A project's provider points at a fake provider over HTTPS with its own CA.
`capsid login` with the provider's sign-in file shows a device code, and once
the suite approves it at the provider, the controller verifies the ID token
and opens a session that acts as the person. A person who holds no role, and
one who declines at the provider, are refused. A grant to the person lets
them run commands in a sandbox, the sign-in is in the activity log with the
client's address, and `whoami` names the person and their groups.
"""

import json
import os
import shutil
import socket
import subprocess

from acceptance_arguments import suite_parser
from acceptance_suite import Blocked, suite
from cli_session import EXIT_CODES, CliSession
from cluster_fixture import free_endpoint
from oidc_provider import OidcProvider

CLIENT_ID = "capsid-suite"

CLIENT_SECRET = "client-secret-for-the-suite"


class Person:
    """The CLI as a person on their laptop: contexts and `~/.ssh` of their own."""

    def __init__(self, capsid, root, name):
        self.capsid = capsid
        self.home = root / name
        self.home.mkdir(mode=0o700)
        self.environment = {
            **os.environ,
            "HOME": str(self.home),
            "CAPSID_CONFIG_DIR": str(self.home / "capsid"),
        }
        self.environment.pop("CAPSID_CREDENTIALS", None)
        self.environment.pop("CAPSID_PROJECT", None)

    def execute(self, *argv, expected=0, timeout=60):
        result = subprocess.run(
            [str(self.capsid), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=timeout,
            env=self.environment,
        )
        if expected is not None and result.returncode != expected:
            raise AssertionError(
                f"capsid {' '.join(map(str, argv))} exited {result.returncode}:\n"
                f"{result.stdout}\n{result.stderr}"
            )
        return result

    def json(self, *argv, expected=0, timeout=60):
        return json.loads(
            self.execute("--json", *argv, expected=expected, timeout=timeout).stdout
        )

    def login(self, provider, *argv, approve=None, deny=False):
        """`capsid login`, approving its code at the provider for the claims
        `approve` names; returns the finished process."""
        process = subprocess.Popen(
            [str(self.capsid), "--json", "login", *map(str, argv)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=self.environment,
        )
        try:
            code = json.loads(process.stdout.readline())
            assert code["kind"] == "code", code
            assert code["verification_uri"].startswith(provider.issuer), code
            if deny:
                provider.deny(code["user_code"])
            else:
                provider.approve(code["user_code"], **approve)
            stdout, stderr = process.communicate(timeout=60)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
        return subprocess.CompletedProcess(
            process.args, process.returncode, stdout, stderr
        )


def listening(endpoint):
    host, port = endpoint.rsplit(":", 1)
    with socket.socket() as probe:
        return probe.connect_ex((host, int(port))) == 0


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout", "diagnostic-unjailed")
    args = parser.parse_args()
    with suite(args, "capsid-sign-in-") as report:
        if shutil.which("openssl") is None:
            raise Blocked("openssl is not on PATH")

        root = report.root
        state = root / "s"
        state.mkdir(mode=0o700)
        fixture = root / "provider"
        fixture.mkdir()
        provider = OidcProvider(fixture, CLIENT_ID, CLIENT_SECRET)
        report.defer(provider.close)
        seal = root / "seal.key"
        subprocess.run(
            [args.capsid, "keyring", "keygen", "--output", seal],
            capture_output=True,
            check=True,
            timeout=10,
        )
        api = free_endpoint()
        session = CliSession(
            args.capsid.resolve(),
            state,
            report.directory,
            args.diagnostic_unjailed,
            args.assets.resolve(),
            daemon_args=("--seal-file", seal, "--api-listen", api),
        )
        report.defer(session.stop_daemon)
        session.start()
        # Controllers name their network API once the cluster is initialized.
        session.initialize_cluster(free_endpoint())
        session.wait(lambda: listening(api), 30)
        session.command("project", "create", "shop")
        shop = ("--project", "shop")
        session.command(
            *shop, "image", "import", args.layout, "--name", "base", timeout=300
        )
        session.command(
            *shop, "run", "-d", "--name", "box", "--memory-mib", "128",
            "--writable-mib", "64", "--entrypoint", "/bin/sh", "base",
            "--", "-c", "exec sleep 3600",
            timeout=300,
        )  # fmt: skip
        session.wait(
            lambda: (
                session.json(*shop, "inspect", "box")["observed"]["kind"] == "running"
            ),
            120,
        )

        secret = root / "client-secret"
        secret.write_text(CLIENT_SECRET + "\n")
        created = session.json(
            *shop, "oidc", "create", "corp",
            "--issuer", provider.issuer, "--client-id", CLIENT_ID,
            "--client-secret-file", secret, "--ca-file", provider.ca_file,
            "--scope", "groups", "--groups-claim", "groups",
            "--domain", "acme.example",
        )  # fmt: skip
        assert created["has_secret"] is True, created
        assert CLIENT_SECRET not in json.dumps(created), created
        assert CLIENT_SECRET not in session.command(*shop, "oidc", "inspect", "corp")
        sign_in_file = root / "corp.json"
        session.command(*shop, "oidc", "sign-in-file", "corp", "--output", sign_in_file)
        written = json.loads(sign_in_file.read_text())
        assert "token" not in written, written
        assert written["sign_in"] == {"provider": "corp", "project": "shop"}, written
        report.check("a_provider_keeps_its_client_secret_and_writes_a_sign_in_file")

        alice = Person(session.capsid, root, "alice")
        claims = {"email": "alice@acme.example", "groups": ["devs"], "sub": "alice"}
        refused = alice.login(
            provider, sign_in_file, "--context", "alice", approve=claims
        )
        assert refused.returncode == EXIT_CODES["permission_denied"], refused
        assert "alice@acme.example holds no role through corp" in refused.stderr, (
            refused
        )
        declined = alice.login(provider, sign_in_file, "--context", "alice", deny=True)
        assert declined.returncode == EXIT_CODES["permission_denied"], declined
        assert "declined" in declined.stderr, declined.stderr
        report.check("a_person_without_a_role_or_who_declines_is_refused")

        session.command(
            *shop, "access", "grant", "member", "--to", "person/corp/alice@acme.example"
        )
        signed_in = alice.login(
            provider, sign_in_file, "--context", "alice", approve=claims
        )
        assert signed_in.returncode == 0, signed_in
        opened = json.loads(signed_in.stdout)
        assert opened["person"] == "alice@acme.example", opened
        assert opened["groups"] == ["devs"], opened
        assert "token" not in opened and "bearer" not in opened, opened
        whoami = alice.json("whoami")
        assert whoami["principal"]["kind"] == "person", whoami
        assert whoami["principal"]["name"] == "alice@acme.example", whoami
        assert [group["name"] for group in whoami["groups"]] == ["devs"], whoami
        assert whoami["expires_at"] == opened["expires_at"], whoami
        assert [role["role"] for role in whoami["roles"]] == ["member"], whoami
        ran = alice.execute("exec", "box", "--", "echo", "from alice")
        assert ran.stdout == "from alice\n", ran
        report.check("a_grant_to_a_person_lets_them_run_commands_in_a_sandbox")

        entries = session.json(*shop, "activity")
        [entry] = [
            entry
            for entry in entries
            if entry["route"] == "/v1/sign-in"
            and entry["principal"]["name"] == "alice@acme.example"
        ]
        assert entry["principal"]["kind"] == "person", entry
        assert entry["principal"]["name"] == "alice@acme.example", entry
        assert entry["peer"].startswith("127.0.0.1:"), entry
        report.check("the_sign_in_is_in_the_activity_log")

        session.command(*shop, "stop", "box", timeout=120)
        session.command(*shop, "rm", "box", timeout=120)
        report.succeed(diagnostic=args.diagnostic_unjailed)


if __name__ == "__main__":
    main()
