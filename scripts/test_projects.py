#!/usr/bin/env python3
"""Projects over the TLS network API: isolation, roles, tokens, quotas, policies, and activity.

A controller serves `--api-listen` beside one enrolled worker. The socket owner
creates projects `alpha` and `beta` and writes a credentials file for a token
of each role; every project operation after that goes through those files and
the TLS endpoint.
"""

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import traceback
from pathlib import Path

import scratch
from cli_session import CliSession
from cluster_fixture import enroll, free_endpoint

REPO = Path(__file__).resolve().parent.parent


SDK_FLOW = """
import sys
from cell import Sandbox
from cell.host import Cli

cli = Cli(binary=sys.argv[1], credentials=sys.argv[2])
sandbox = Sandbox.attach("web", cli=cli)
print(sandbox.exec("echo", "from-sdk", check=True).text, end="")
"""


class Token:
    """Runs the CLI with one credentials file and no socket."""

    def __init__(self, session, credentials):
        self.session = session
        self.environment = {**session.environment, "CELL_CREDENTIALS": str(credentials)}

    def execute(self, *argv, expected=0, timeout=60):
        result = subprocess.run(
            [str(self.session.cell), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
            env=self.environment,
        )
        if expected is not None and result.returncode != expected:
            raise AssertionError(
                f"cell {' '.join(map(str, argv))} exited {result.returncode}:\n{result.stdout}\n{result.stderr}"
            )
        return result

    def command(self, *argv, **options):
        return self.execute(*argv, **options).stdout

    def json(self, *argv, **options):
        return json.loads(self.command("--json", *argv, **options))

    def refused(self, *argv, contains):
        result = self.execute(*argv, expected=None)
        assert result.returncode != 0, f"cell {' '.join(map(str, argv))} succeeded"
        assert contains in result.stderr, result.stderr
        return result.stderr


def listening(endpoint):
    host, port = endpoint.rsplit(":", 1)
    with socket.socket() as probe:
        return probe.connect_ex((host, int(port))) == 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-projects-", default_dir="/var/tmp"))
    os.environ["CELL_CONFIG_DIR"] = str(root / "client")
    state = root / "s"
    state.mkdir(mode=0o700)
    api = free_endpoint()
    session = CliSession(
        args.cell, state, output, True, daemon_args=("--api-listen", api)
    )
    prepared = args.prepared.resolve()
    checks = []
    worker = None
    report = {"result": "failed", "checks": checks, "state_root": str(root)}

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def run(token, name, *extra, node=None, **options):
        placement = ("--node", node) if node else ()
        return token.command(
            "run",
            "-d",
            "--name",
            name,
            "--prepared",
            prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            *placement,
            *extra,
            **options,
        )

    try:
        session.start()
        worker = enroll(session, root, root / "w", output)
        controller = session.json("whoami")["controller"]
        nodes = session.json("cluster", "nodes")
        executor = next(node["id"] for node in nodes if node["id"] != controller)

        def token(project, name, role):
            credentials = root / f"{project}-{name}.json"
            session.command(
                "--project",
                project,
                "token",
                "create",
                name,
                "--role",
                role,
                "--credentials",
                credentials,
            )
            assert credentials.stat().st_mode & 0o777 == 0o600
            return Token(session, credentials)

        for project in ("alpha", "beta"):
            session.command("project", "create", project)
        alpha = token("alpha", "alpha-admin", "admin")
        alpha_member = token("alpha", "alpha-member", "member")
        alpha_viewer = token("alpha", "alpha-viewer", "viewer")
        beta = token("beta", "beta-admin", "admin")
        # The listener starts once the cluster identity exists.
        session.wait(lambda: listening(api), 30)
        whoami = alpha_member.json("whoami")
        assert whoami["principal"]["name"] == "alpha-member", whoami
        checked("credentials_files_reach_the_tls_endpoint_and_whoami_names_the_token")

        # Both projects use the same names; each sees only its own records.
        run(alpha, "web", node=executor)
        run(beta, "web", node=executor)
        alpha.command("volume", "create", "data", "--size", "64MiB")
        beta.command("volume", "create", "data", "--size", "64MiB")
        alpha_web = alpha.json("inspect", "web")
        beta_web = beta.json("inspect", "web")
        assert alpha_web["id"] != beta_web["id"]
        alpha_data = alpha.json("volume", "inspect", "data")["volume"]
        beta_data = beta.json("volume", "inspect", "data")["volume"]
        assert beta_data["id"] != alpha_data["id"]
        assert [entry["id"] for entry in beta.json("ps")] == [beta_web["id"]]
        checked("projects_reuse_names_and_list_only_their_own_records")

        beta.refused("inspect", alpha_web["id"], contains="not found")
        beta.refused("volume", "inspect", alpha_data["id"], contains="not found")
        beta.refused("exec", alpha_web["id"], "--", "true", contains="not found")
        beta.refused("rm", alpha_web["id"], contains="not found")
        mount = f"volume={alpha_data['id']},target=/data,mode=rw"
        beta.refused(
            "run",
            "-d",
            "--name",
            "borrow",
            "--prepared",
            prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--mount",
            mount,
            contains="not found",
        )
        checked("another_projects_records_are_not_found_by_name_or_id")

        session.wait(
            lambda: alpha.json("inspect", "web")["observed"].get(
                "application_ready", False
            ),
            90,
        )
        assert alpha_member.command("exec", "web", "--", "echo", "delegated") == (
            "delegated\n"
        )
        assert "CELL_APP_READY" in alpha_viewer.command("logs", "web")
        checked("exec_and_logs_reach_a_worker_sandbox_through_the_network_endpoint")

        # The SDK reaches the same sandbox through a credentials file.
        sdk = subprocess.run(
            [
                sys.executable,
                "-c",
                SDK_FLOW,
                str(session.cell),
                str(root / "alpha-alpha-member.json"),
            ],
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
            env={**session.environment, "PYTHONPATH": str(REPO / "sdk/python")},
        )
        assert sdk.returncode == 0 and sdk.stdout == "from-sdk\n", sdk
        checked("the_python_sdk_runs_with_a_credentials_file")

        alpha_viewer.refused("exec", "web", "--", "true", contains="may not")
        alpha_viewer.refused(
            "volume", "create", "other", "--size", "64MiB", contains="may not"
        )
        alpha_member.refused("token", "create", "extra", contains="may not")
        checked("viewers_cannot_change_resources_and_members_cannot_mint_tokens")

        session.command("--project", "alpha", "token", "revoke", "alpha-viewer")
        alpha_viewer.refused("ps", contains="invalid or expired token")
        checked("a_revoked_token_is_refused_on_its_next_request")

        session.command("project", "set", "beta", "--vcpus", 1)
        stderr = beta.refused(
            "run",
            "-d",
            "--name",
            "large",
            "--prepared",
            prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            contains="vCPUs",
        )
        assert "project beta uses 1 of 1 vCPUs; this needs 1" in stderr, stderr
        checked("a_quota_refuses_a_run_with_the_numbers")
        session.command("project", "set", "beta", "--unset", "vcpus")

        beta.refused(
            "run",
            "-d",
            "--name",
            "published",
            "--prepared",
            prepared,
            "-p",
            "8080:80",
            contains="does not allow published host ports",
        )
        checked("the_default_policy_refuses_published_host_ports")

        entries = session.json("--all-projects", "activity", "--limit", 1000)
        principals = {
            entry["principal"].get("name")
            for entry in entries
            if entry["principal"]["kind"] == "token"
        }
        assert {"alpha-admin", "alpha-member", "beta-admin"} <= principals, principals
        assert any(
            entry["project_name"] == "beta" and entry["status"] >= 400
            for entry in entries
        )
        own = alpha_member.json("activity")
        assert own and all(
            entry["principal"].get("name") == "alpha-member" for entry in own
        ), own
        assert {entry["project_name"] for entry in alpha.json("activity")} == {"alpha"}
        checked("activity_names_tokens_and_shows_each_role_its_share")

        report["result"] = "passed"
    except Exception:
        traceback.print_exc()
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in session.json("--all-projects", "ps"):
                    session.command("--all-projects", "stop", instance["id"])
                    session.command("--all-projects", "rm", instance["id"])
                session.wait(lambda: not session.json("--all-projects", "ps"), 60)
        except Exception:
            report["result"] = "failed"
            report["cleanup_error"] = traceback.format_exc()
            traceback.print_exc()
        if worker is not None and worker.poll() is None:
            worker.terminate()
            try:
                worker.wait(timeout=15)
            except subprocess.TimeoutExpired:
                worker.kill()
        session.stop_daemon()
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        if report["result"] == "passed":
            shutil.rmtree(root, ignore_errors=True)
        else:
            print(f"RETAINED: {root}", file=sys.stderr)
    return 0 if report["result"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
