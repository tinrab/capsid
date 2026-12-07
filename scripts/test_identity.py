#!/usr/bin/env python3
"""Workload identity against one daemon.

A sandbox asks for a token and a certificate. The guest agent writes them
under /run/capsid/identity before the process starts and renews them at half
their lifetime. `capsid identity verify` checks the token against the
published keys, a rotation keeps earlier tokens verifiable, and once the
sandbox stops its last token expires and nothing replaces it.
"""

import base64
import json
import subprocess
import time
from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_report import Report
from cli_session import CliSession
from host_prerequisites import block, prerequisites

ISSUER = "https://issuer.example"
AUDIENCE = "sts.example"
LIFETIME_SECONDS = 30
DIRECTORY = "/run/capsid/identity"


def kid(token):
    header = token.split(".")[0]
    return json.loads(base64.urlsafe_b64decode(header + "=" * (-len(header) % 4)))[
        "kid"
    ]


def main():
    parser = suite_parser(__doc__, "capsid", "prepared", "diagnostic-unjailed")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    base = Path(scratch.mkdtemp(prefix="capsid-identity-", default_dir="/var/tmp"))
    root = base / "state"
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

    def keys():
        time.sleep(1)
        status = session.json("identity", "inspect")
        return {(key["kind"], key["state"]) for key in status["keys"]}

    def read(name):
        return session.command("exec", "app", "--", "cat", f"{DIRECTORY}/{name}")

    def verify(token, expected=0):
        return session.execute(
            "--json", "identity", "verify", "--audience", AUDIENCE, token,
            expected=expected,
        )

    def renewed(previous):
        time.sleep(1)
        return read("aws.jwt") != previous

    try:
        session.start()
        session.wait(
            lambda: {("token", "active"), ("certificate", "active")} <= keys(), 60
        )
        settings = session.json(
            "identity",
            "set",
            "--issuer",
            ISSUER,
            "--default-lifetime-seconds",
            LIFETIME_SECONDS,
        )
        assert settings["issuer"] == ISSUER, settings
        checked("the_leader_creates_signing_keys_once_unsealed")

        session.command(
            "run",
            "-d",
            "--name",
            "app",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--identity-token",
            f"aws={AUDIENCE}",
            "--identity-certificate",
            timeout=300,
        )
        session.wait(
            lambda: session.json("inspect", "app")["observed"]["kind"] == "running",
            120,
        )
        token = read("aws.jwt")
        claims = json.loads(verify(token).stdout)
        instance = session.json("inspect", "app")
        assert claims["iss"] == ISSUER, claims
        assert claims["aud"] == AUDIENCE, claims
        assert claims["capsid"]["instance"] == instance["id"], claims
        assert claims["capsid"]["attempt"] == instance["attempt"], claims
        assert claims["sub"].endswith("/instance/app"), claims
        assert claims["exp"] - claims["iat"] == LIFETIME_SECONDS, claims
        listing = session.command("exec", "app", "--", "ls", "-l", DIRECTORY)
        assert "-r--------" in listing, listing
        assert "BEGIN CERTIFICATE" in read("certificate.pem")
        assert "PRIVATE KEY" in read("key.pem")
        assert "BEGIN CERTIFICATE" in read("bundle.pem")
        refused = verify(token.replace(".", ".x", 1), expected=None)
        assert refused.returncode != 0, refused.stdout
        wrong = session.execute(
            "identity", "verify", "--audience", "other", token, expected=None
        )
        assert wrong.returncode != 0 and "audience" in wrong.stderr, wrong.stderr
        checked("the_sandbox_reads_a_token_that_verifies_for_its_attempt")

        session.wait(lambda: renewed(token), LIFETIME_SECONDS)
        checked("the_agent_renews_the_token_before_it_expires")

        discovery = session.request("GET", "/.well-known/openid-configuration")
        assert discovery["issuer"] == ISSUER, discovery
        assert discovery["jwks_uri"] == f"{ISSUER}/.well-known/jwks.json", discovery
        published = session.request("GET", "/.well-known/jwks.json")
        assert [key["kid"] for key in published["keys"]] == [kid(token)], published
        assert json.loads(session.command("identity", "jwks")) == published
        checked("discovery_documents_answer_without_a_credential")

        before = read("aws.jwt")
        session.json("identity", "rotate", "--kind", "token", "--now")
        assert len(session.request("GET", "/.well-known/jwks.json")["keys"]) == 2
        verify(before)
        session.wait(lambda: kid(read("aws.jwt")) != kid(before), LIFETIME_SECONDS)
        verify(read("aws.jwt"))
        checked("a_rotation_keeps_earlier_tokens_verifiable")

        last = read("aws.jwt")
        session.command("stop", "app", timeout=120)
        expires = json.loads(verify(last).stdout)["exp"]
        # Verifiers allow a minute of clock skew past the expiry.
        time.sleep(max(0, expires + 61 - time.time()))
        expired = session.execute(
            "identity", "verify", "--audience", AUDIENCE, last, expected=None
        )
        assert expired.returncode != 0 and "expired" in expired.stderr, expired.stderr
        checked("credentials_end_with_the_attempt")
        report.succeed()
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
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
