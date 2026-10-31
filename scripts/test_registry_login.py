#!/usr/bin/env python3
"""Pull from a registry that requires a login, with the password in a managed secret."""

import argparse
import base64
import json
import subprocess
import sys
from pathlib import Path

import scratch
from cli_session import CliSession
from registry_fixture import TOKEN, RegistryFixture

REPO = Path(__file__).resolve().parent.parent
USERNAME = "fixture-user"
PASSWORD = "fixture-password-must-not-be-persisted"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--docker-socket", type=Path, default="/var/run/docker.sock")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    registry = RegistryFixture(REPO / "fixtures/oci/hello")
    registry.login = f"{USERNAME}:{PASSWORD}"
    base = Path(scratch.mkdtemp(prefix="cell-login-", default_dir="/var/tmp"))
    root = base / "state"
    root.mkdir(mode=0o700)
    key = base / "secret.key"
    session = CliSession(
        args.cell,
        root,
        args.report_dir,
        diagnostic_unjailed=True,
        guest_assets=args.assets,
        daemon_args=[
            "--registry-http-loopback",
            registry.authority,
            "--secret-key-file",
            key,
            "--docker-socket",
            args.docker_socket,
        ],
    )
    subprocess.run(
        [session.cell, "secret", "keygen", "--output", key],
        capture_output=True,
        check=True,
        timeout=10,
    )
    image = f"{registry.authority}/test/app:latest"
    checks = []

    def check(name):
        checks.append(name)
        print(f"PASS: {name}", flush=True)

    try:
        session.start()
        refused = session.execute(
            "pull", "--runtime", "docker", image, expected=None, timeout=120
        )
        assert refused.returncode != 0, refused
        check("anonymous_pull_is_refused")

        subprocess.run(
            [
                session.cell,
                "--socket",
                session.socket_path,
                "secret",
                "put",
                "registry",
            ],
            input=PASSWORD.encode(),
            capture_output=True,
            check=True,
            timeout=30,
        )
        session.command(
            "registry",
            "login",
            registry.authority,
            "--username",
            USERNAME,
            "--secret",
            "registry",
        )
        logins = json.loads(session.command("registry", "ls", "--json"))
        assert logins == [
            {
                "registry": registry.authority,
                "username": USERNAME,
                "secret": "registry",
            }
        ], logins
        check("login_names_a_secret_without_its_value")

        session.command("pull", "--runtime", "docker", image, timeout=600)
        basic = "Basic " + base64.b64encode(f"{USERNAME}:{PASSWORD}".encode()).decode()
        token_requests = [r for r in registry.records if r["path"] == "/token"]
        other = [r for r in registry.records if r["path"] != "/token"]
        assert any(r["auth"] == basic for r in token_requests), token_requests
        assert all(r["auth"] in (None, f"Bearer {TOKEN}") for r in other), other
        check("login_authenticates_only_the_token_request")

        leaked = subprocess.run(
            ["grep", "-rla", PASSWORD, str(base)], capture_output=True, text=True
        ).stdout.split()
        assert not leaked, leaked
        check("the_password_is_not_stored_in_plaintext")

        session.command("registry", "logout", registry.authority)
        assert json.loads(session.command("registry", "ls", "--json")) == []
        check("logout_forgets_the_login")
    finally:
        session.stop_daemon()
        (args.report_dir / "report.json").write_text(
            json.dumps({"checks": checks}, indent=2) + "\n"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
