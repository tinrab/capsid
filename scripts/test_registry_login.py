#!/usr/bin/env python3
"""Pull from a registry that requires a login, with the password in a managed secret."""

import base64
import subprocess
from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_report import Report
from cli_session import CliSession
from registry_fixture import TOKEN, RegistryFixture

REPO = Path(__file__).resolve().parent.parent
USERNAME = "fixture-user"
PASSWORD = "fixture-password-must-not-be-persisted"


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument("--docker-socket", type=Path, default="/var/run/docker.sock")
    args = parser.parse_args()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    registry = RegistryFixture(REPO / "fixtures/oci/hello")
    registry.login = f"{USERNAME}:{PASSWORD}"
    base = Path(scratch.mkdtemp(prefix="capsid-login-", default_dir="/var/tmp"))
    root = base / "state"
    root.mkdir(mode=0o700)
    key = base / "secret.key"
    session = CliSession(
        args.capsid,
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
        [session.capsid, "secret", "keygen", "--output", key],
        capture_output=True,
        check=True,
        timeout=10,
    )
    image = f"{registry.authority}/test/app:latest"
    report = Report(args.report_dir, capsid=session.capsid)
    check = report.checked

    try:
        session.start()
        refused = session.execute(
            "pull", "--runtime", "docker", image, expected=None, timeout=120
        )
        assert refused.returncode != 0, refused
        check("anonymous_pull_is_refused")

        subprocess.run(
            [
                session.capsid,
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
        logins = session.json("registry", "ls")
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
        assert session.json("registry", "ls") == []
        check("logout_forgets_the_login")
        report.succeed()
    finally:
        session.stop_daemon()
        report.save()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
