#!/usr/bin/env python3
"""Projects over the TLS network API: isolation, roles, tokens, quotas, policies, and activity.

A controller serves `--api-listen` beside one enrolled worker. The socket owner
creates projects `alpha` and `beta` and writes a credentials file for a token
of each role; every project operation after that goes through those files and
the TLS endpoint.
"""

import json
import os
import socket
import subprocess
import sys
import time

from acceptance_arguments import APP_READINESS, suite_parser
from acceptance_suite import REPO, suite
from cli_session import CliSession
from cluster_fixture import enroll, free_endpoint
from committed_image import commit
from registry_fixture import RegistryFixture

REGISTRY_LOGIN = ("alpha-user", "alpha-password")


SDK_FLOW = """
import sys
from capsid import Sandbox
from capsid.host import Cli

cli = Cli(binary=sys.argv[1], credentials=sys.argv[2])
sandbox = Sandbox.attach("web", cli=cli)
print(sandbox.exec("echo", "from-sdk", check=True).text, end="")
"""


def record_id(value):
    if "id" in value:
        return value["id"]
    nested = [
        item for item in value.values() if isinstance(item, dict) and "id" in item
    ]
    assert len(nested) == 1, value
    return nested[0]["id"]


def fetch(port, path):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=5) as stream:
            stream.sendall(
                f"GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n".encode()
            )
            response = b""
            while part := stream.recv(65536):
                response += part
    except OSError:
        return None
    head, _, body = response.partition(b"\r\n\r\n")
    return (
        body
        if head.startswith(b"HTTP/1.0 200") or head.startswith(b"HTTP/1.1 200")
        else None
    )


def listening(endpoint):
    host, port = endpoint.rsplit(":", 1)
    with socket.socket() as probe:
        return probe.connect_ex((host, int(port))) == 0


def main():
    parser = suite_parser(__doc__, "capsid", "app", "layout", "assets")
    args = parser.parse_args()
    with suite(args, "capsid-projects-") as report:
        root, output = report.root, report.directory
        os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
        state = root / "s"
        state.mkdir(mode=0o700)
        api = free_endpoint()
        registry = RegistryFixture(REPO / "fixtures/oci/hello")
        report.defer(registry.close)
        registry.login = ":".join(REGISTRY_LOGIN)
        key = root / "seal.key"
        subprocess.run(
            [args.capsid, "keyring", "keygen", "--output", key],
            capture_output=True,
            check=True,
            timeout=10,
        )
        session = CliSession(
            args.capsid,
            state,
            output,
            args.assets.resolve(),
            daemon_args=(
                "--api-listen",
                api,
                "--registry-http-loopback",
                registry.authority,
                "--seal-file",
                key,
            ),
        )
        report.defer(session.stop_daemon)
        worker = None

        @report.defer
        def stop_worker():
            if worker is not None and worker.poll() is None:
                worker.terminate()
                try:
                    worker.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    worker.kill()

        @report.defer
        def remove_records():
            if session.daemon is None or session.daemon.poll() is not None:
                return
            # Records that hold an instance go first.
            present = {project["name"] for project in session.json("project", "ls")}
            for project in ("alpha", "beta"):
                if project not in present:
                    continue

                for kind in ("pool", "workload", "checkpoint"):
                    for item in session.json("--project", project, kind, "ls"):
                        session.execute(
                            "--project",
                            project,
                            kind,
                            "rm",
                            record_id(item),
                            expected=None,
                        )
            for instance in session.json("--all-projects", "ps"):
                session.command("--all-projects", "stop", instance["id"])
                session.command("--all-projects", "rm", instance["id"])
            session.wait(lambda: not session.json("--all-projects", "ps"), 60)

        def run(token, name, *extra, node=None, **options):
            placement = ("--node", node) if node else ()
            return token.command(
                "run",
                "-d",
                "--name",
                name,
                "fixture",
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                *placement,
                *extra,
                **options,
            )

        session.start()
        # Every project runs the one fixture image, which the cluster shares.
        session.import_image(args.app, "fixture")
        session.command("image", "share", "fixture", "--with", "cluster")
        worker, _ = enroll(session, root, root / "w", output)
        controller = session.json("whoami")["controller"]
        nodes = session.json("cluster", "nodes")
        executor = next(node["id"] for node in nodes if node["id"] != controller)

        def token(project, name, role, *extra):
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
                *extra,
            )
            assert credentials.stat().st_mode & 0o777 == 0o600
            return session.with_credentials(credentials)

        # Each project takes a plan of its own, so changing one plan leaves the
        # other project alone.
        for project in ("alpha", "beta"):
            session.command("profile", "set", f"{project}-plan")
            session.command(
                "project", "create", project, "--profile", f"{project}-plan"
            )
        alpha = token("alpha", "alpha-admin", "admin")
        alpha_member = token("alpha", "alpha-member", "member")
        alpha_viewer = token("alpha", "alpha-viewer", "viewer")
        beta = token("beta", "beta-admin", "admin")
        brief = token("alpha", "alpha-brief", "viewer", "--ttl", "1m")
        brief_expires = time.monotonic() + 60
        # The listener starts once the cluster identity exists.
        session.wait(lambda: listening(api), 30)
        brief.json("ps")
        whoami = alpha_member.json("whoami")
        assert whoami["principal"]["name"] == "alpha-member", whoami
        report.check(
            "credentials_files_reach_the_tls_endpoint_and_whoami_names_the_token"
        )

        # Both projects use the same names; each sees only its own records.
        run(alpha, "web", *APP_READINESS, node=executor)
        run(beta, "web", *APP_READINESS, node=executor)
        alpha.command("volume", "create", "data", "--size", "64MiB")
        beta.command("volume", "create", "data", "--size", "64MiB")
        alpha_web = alpha.json("inspect", "web")
        beta_web = beta.json("inspect", "web")
        assert alpha_web["id"] != beta_web["id"]
        alpha_data = alpha.json("volume", "inspect", "data")["volume"]
        beta_data = beta.json("volume", "inspect", "data")["volume"]
        assert beta_data["id"] != alpha_data["id"]
        assert [entry["id"] for entry in beta.json("ps")] == [beta_web["id"]]
        report.check("projects_reuse_names_and_list_only_their_own_records")

        beta.refused("inspect", alpha_web["id"], contains="not found")
        beta.refused("volume", "inspect", alpha_data["id"], contains="not found")
        beta.refused("exec", alpha_web["id"], "--", "true", contains="not found")
        beta.refused("logs", alpha_web["id"], contains="not found")
        beta.refused(
            "cp",
            f"{alpha_web['id']}:/etc/hostname",
            root / "taken",
            contains="not found",
        )
        beta.refused("project", "usage", "alpha", contains="not found")
        beta.refused("rm", alpha_web["id"], contains="not found")
        mount = f"volume={alpha_data['id']},target=/data,mode=rw"
        beta.refused(
            "run",
            "-d",
            "--name",
            "borrow",
            "fixture",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--mount",
            mount,
            contains="not found",
        )
        report.check("another_projects_records_are_not_found_by_name_or_id")

        # The other kinds of record, each made in alpha under a name beta
        # also has or could guess, are not found from beta by name or by ID.
        policy = root / "agent-egress.json"
        policy.write_text(
            json.dumps(
                {
                    "kind": "policy",
                    "spec": {
                        "permissions": [
                            {
                                "destination": {"host": "example.com", "port": 443},
                                "operation": "connect",
                            }
                        ],
                        "limits": {
                            "concurrent": 2,
                            "requests": 10,
                            "bytes": 1024,
                            "lifetime_seconds": 60,
                            "idle_seconds": 10,
                        },
                    },
                }
            )
        )
        alpha.command("egress", "put", "agent", "--file", policy)
        beta.refused("egress", "inspect", "agent", contains="not found")
        network = record_id(
            alpha.json("network", "create", "app", "--service", "db:5432")
        )
        beta.json("network", "create", "app", "--service", "db:5432")
        beta.refused("network", "inspect", network, contains="not found")
        group = record_id(
            alpha.json("job-group", "create", "batch", "--concurrency", 1)
        )
        beta.refused("job-group", "inspect", "batch", contains="not found")
        beta.refused("job-group", "inspect", group, contains="not found")
        backup = record_id(
            alpha.json(
                "volume", "backup", "create", "data", "--name", "nightly", timeout=300
            )
        )
        beta.refused("volume", "backup", "inspect", backup, contains="not found")
        run(alpha, "source", node=executor)
        checkpoint = record_id(
            alpha.json("checkpoint", "create", "source", "--name", "saved", timeout=300)
        )
        beta.refused("checkpoint", "inspect", "saved", contains="not found")
        beta.refused("checkpoint", "inspect", checkpoint, contains="not found")
        beta.refused(
            "checkpoint", "fork", checkpoint, "--name", "taken", contains="not found"
        )
        alpha.command("stop", "source", timeout=120)
        # Pools and durable classes have no entrypoint of their own, so they
        # run an image committed from a sandbox whose command is the shell
        # rather than the imported image's echo.
        alpha.command(
            "image", "import", args.layout.resolve(), "--name", "shell", timeout=300
        )
        alpha.command(
            "run",
            "-d",
            "--name",
            "shell",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--entrypoint",
            "/bin/sh",
            "shell",
            "--",
            "-c",
            "sleep 3600",
            timeout=300,
        )
        session.wait(
            lambda: alpha.json("inspect", "shell")["observed"]["kind"] == "running",
            120,
        )
        commit(alpha, "shell", "base")
        alpha.command("stop", "shell", timeout=120)
        alpha.command("rm", "shell", timeout=120)
        beta.refused("image", "inspect", "base", contains="image is not imported")
        pool_file = root / "pool.toml"
        pool_file.write_text(
            'name = "warm"\nimage = "base"\nready = 0\nmax_total = 1\n'
            'lease_ms = 90000\nmax_lease_ms = 120000\negress = "none"\n'
            'argv = ["/bin/sh", "-c", "sleep 3600"]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 64\n"
        )
        pool = record_id(alpha.json("pool", "deploy", pool_file))
        beta.refused("pool", "inspect", "warm", contains="not found")
        beta.refused("pool", "inspect", pool, contains="not found")
        # beta cannot build a pool on alpha's image either.
        beta.refused("pool", "deploy", pool_file, contains="not cached")
        durable_file = root / "durable.toml"
        durable_file.write_text(
            'name = "rooms"\nimage = "base"\nport = 8080\negress = "none"\n'
            'argv = ["/bin/sh", "-c", "sleep 3600"]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 64\n"
        )
        alpha.json("durable", "class", "create", durable_file)
        alpha.json("durable", "activate", "rooms/r1", timeout=300)
        beta.refused("durable", "class", "inspect", "rooms", contains="not found")
        beta.refused("durable", "inspect", "rooms/r1", contains="not found")
        beta.refused("durable", "activate", "rooms/r1", contains="not found")
        beta.refused("durable", "class", "create", durable_file, contains="not cached")
        job_file = root / "job.toml"
        job_file.write_text(
            'name = "once"\nkind = "job"\nimage = "base"\negress = "none"\n'
            'argv = ["/bin/sh", "-c", "exit 0"]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 64\n"
        )
        workload = alpha.json("deploy", job_file)["workload"]["id"]
        beta.refused("workload", "inspect", "once", contains="not found")
        beta.refused("workload", "inspect", workload, contains="not found")
        report.check("every_kind_of_record_is_not_found_from_another_project")

        session.wait(
            lambda: alpha.json("inspect", "web")["observed"].get(
                "application_ready", False
            ),
            90,
        )
        assert alpha_member.command("exec", "web", "--", "echo", "delegated") == (
            "delegated\n"
        )
        assert "CAPSID_APP_READY" in alpha_member.command("logs", "web")
        report.check(
            "exec_and_logs_reach_a_worker_sandbox_through_the_network_endpoint"
        )

        # Forwarded TCP and `cp` reach a published sandbox over the network
        # endpoint; remote runs cannot publish, so this one runs on the
        # controller.
        session.command("profile", "set", "alpha-plan", "--host-ports", "20000-20999")
        published = 20000 + int.from_bytes(os.urandom(2), "big") % 1000
        program = (
            "/bin/busybox mkdir -p /tmp/www; echo forwarded > /tmp/www/data;"
            " exec /bin/busybox httpd -f -p 8080 -h /tmp/www"
        )
        run(
            alpha,
            "http",
            "--readiness-http",
            "8080:/data",
            "-p",
            f"{published}:8080",
            "--",
            "/bin/sh",
            "-c",
            program,
        )
        session.wait(
            lambda: alpha.json("inspect", "http")["observed"].get(
                "application_ready", False
            ),
            90,
        )
        forward_log = output / "forward.err"
        with forward_log.open("wb") as error:
            forwarding = subprocess.Popen(
                [str(session.capsid), "forward", "http", "0:8080"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=error,
                env=alpha_member.environment,
            )
        try:

            def local_port():
                for line in forward_log.read_text().splitlines():
                    if line.startswith("forwarding "):
                        return int(line.split()[1].rsplit(":", 1)[1])
                return None

            port = session.wait(local_port, 30)
            session.wait(lambda: fetch(port, "/data") == b"forwarded\n", 60)
            copied = root / "copied.txt"
            copied.write_text("copied over the network\n")
            alpha_member.command("cp", copied, "http:/tmp/www/copied")
            assert fetch(port, "/copied") == b"copied over the network\n"
        finally:
            forwarding.terminate()
            forwarding.wait(timeout=15)
        http_id = alpha.json("inspect", "http")["id"]
        beta.refused("cp", copied, f"{http_id}:/tmp/www/x", contains="not found")
        report.check("forwarded_tcp_and_cp_reach_a_sandbox_over_the_network_endpoint")

        # The SDK reaches the same sandbox through a credentials file.
        sdk = subprocess.run(
            [
                sys.executable,
                "-c",
                SDK_FLOW,
                str(session.capsid),
                str(root / "alpha-alpha-member.json"),
            ],
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
            env={**session.environment, "PYTHONPATH": str(REPO / "sdk/python")},
        )
        assert sdk.returncode == 0 and sdk.stdout == "from-sdk\n", sdk
        report.check("the_python_sdk_runs_with_a_credentials_file")

        # Secrets, ledgers, and bundles stay in their project too.
        alpha.json("secret", "put", "registry", input=REGISTRY_LOGIN[1])
        beta.refused("secret", "inspect", "registry", contains="not found")
        beta.refused(
            "run",
            "-d",
            "--name",
            "secretive",
            "fixture",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--secret-env",
            "TOKEN=registry",
            contains="secret registry does not exist in the project",
        )
        alpha.command("ledger", "create", "events")
        beta.refused("ledger", "inspect", "events", contains="not found")
        content = root / "bundle"
        content.mkdir()
        (content / "main.py").write_text("print('alpha')\n")
        bundle = alpha.json("bundle", "import", content)["id"]
        assert [entry["id"] for entry in beta.json("bundle", "ls")] == []
        beta.refused("bundle", "rm", bundle, contains="not found")
        beta.refused(
            "run",
            "-d",
            "--name",
            "bundled",
            "fixture",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--bundle",
            f"{bundle}:/app",
            contains="not found",
        )
        report.check("secrets_ledgers_and_bundles_are_not_found_from_another_project")

        # A private image one project pulled with its login is not handed to a
        # project without one, though its layers are cached.
        image = f"{registry.authority}/test/app:latest"
        alpha.command(
            "registry",
            "login",
            registry.authority,
            "--username",
            REGISTRY_LOGIN[0],
            "--secret",
            "registry",
        )
        # Alpha shares its imported fixture image with the cluster, so only the
        # preparation the pull added counts.
        before = {entry["preparation"]["id"] for entry in alpha.json("image", "ls")}
        alpha.command("pull", image, timeout=600)
        pulled = {
            entry["preparation"]["id"] for entry in alpha.json("image", "ls")
        } - before
        assert pulled, "alpha has no image after its pull"
        anonymous = beta.execute("pull", image, expected=None, timeout=120)
        assert anonymous.returncode != 0, anonymous
        assert not pulled & {
            entry["preparation"]["id"] for entry in beta.json("image", "ls")
        }
        beta.refused("image", "inspect", image, contains="image is not imported")
        report.check("a_private_image_is_refused_to_a_project_without_a_login")

        alpha_viewer.refused("exec", "web", "--", "true", contains="may not")
        alpha_viewer.refused("logs", "web", contains="may not")
        assert record_id(alpha_viewer.json("inspect", "web")) == record_id(
            alpha_member.json("inspect", "web")
        )
        alpha_viewer.refused(
            "volume", "create", "other", "--size", "64MiB", contains="may not"
        )
        alpha_member.refused("token", "create", "extra", contains="may not")
        report.check(
            "viewers_read_records_but_not_output_or_changes_and_members_cannot_mint_tokens"
        )

        # A role on one record reaches that record and nothing else; the
        # project admin grants more, up to what it holds itself.
        web_only = token("alpha", "alpha-web", "viewer", "--on", "instance/web")
        assert [entry["id"] for entry in web_only.json("ps")] == [alpha_web["id"]]
        web_only.refused("volume", "ls", contains="may not")
        web_only.refused("volume", "inspect", "data", contains="may not")
        web_only.refused("logs", "web", contains="may not")
        alpha.command(
            "access",
            "grant",
            "member",
            "--on",
            "instance/web",
            "--to",
            "token/alpha-web",
        )
        web_only.command("logs", "web")
        held = {
            (entry["object_name"], entry["role"])
            for entry in web_only.json("access", "ls", "--subject", "token/alpha-web")
        }
        assert held == {("web", "viewer"), ("web", "member")}, held
        alpha.refused(
            "access",
            "grant",
            "operator",
            "--to",
            "token/alpha-web",
            contains="may not grant",
        )
        session.command(
            "role",
            "create",
            "log-reader",
            "--action",
            "instance.read",
            "--action",
            "instance.output",
        )
        alpha.command("access", "grant", "log-reader", "--to", "token/alpha-viewer")
        alpha_viewer.command("logs", "web")
        session.refused("role", "rm", "log-reader", contains="still granted")
        alpha.command("access", "revoke", "log-reader", "--from", "token/alpha-viewer")
        session.command("role", "rm", "log-reader")
        report.check("roles_on_one_record_and_custom_roles_reach_only_what_they_name")

        session.command("--project", "alpha", "token", "revoke", "alpha-viewer")
        alpha_viewer.refused("ps", contains="invalid or expired token")
        time.sleep(max(0, brief_expires + 2 - time.monotonic()))
        brief.refused("ps", contains="invalid or expired token")
        report.check("revoked_and_expired_tokens_are_refused_on_their_next_request")

        session.command("profile", "set", "beta-plan", "--vcpus", 1)
        stderr = beta.refused(
            "run",
            "-d",
            "--name",
            "large",
            "fixture",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            contains="vCPUs",
        )
        assert "project beta uses 1 of 1 vCPUs; this needs 1" in stderr, stderr
        report.check("a_quota_refuses_a_run_with_the_numbers")
        session.command("profile", "set", "beta-plan", "--unset", "vcpus")

        # A project at its limit of a cluster-wide kind of record is refused
        # with the limit's name while another project still creates one, and
        # an unset limit returns to its default share.
        def ledger_limit(project):
            usage = session.json("project", "usage", project)
            return next(entry for entry in usage if entry["limit"] == "ledgers")

        session.command("profile", "set", "beta-plan", "--ledgers", 1)
        beta.command("ledger", "create", "first")
        stderr = beta.refused("ledger", "create", "second", contains="ledgers")
        assert "project beta uses 1 of 1 ledgers" in stderr, stderr
        assert "capsid profile set beta-plan --ledgers" in stderr, stderr
        alpha.command("ledger", "create", "second")
        assert ledger_limit("beta") == {
            "limit": "ledgers",
            "used": 1,
            "quota": 1,
            "unit": "ledgers",
        }
        session.command("profile", "set", "beta-plan", "--unset", "ledgers")
        beta.command("ledger", "create", "second")
        assert ledger_limit("beta")["quota"] == 512
        assert "quota" not in ledger_limit("default")
        report.check(
            "a_project_at_a_cluster_wide_limit_is_refused_while_another_is_not"
        )

        # The provider's profile caps the largest sandbox; a tenant admin
        # lowers it further for their own project, and neither the tenant nor
        # its members can raise what the profile allows.
        def large(*extra):
            return (
                "run",
                "-d",
                "--name",
                "large",
                "fixture",
                "--writable-mib",
                64,
                *extra,
            )

        session.command(
            "profile", "set", "beta-plan", "--ceiling", "instance_memory_mib=256"
        )
        stderr = beta.refused(
            *large("--memory-mib", 512), contains="instance_memory_mib"
        )
        assert "profile beta-plan limits instance_memory_mib to 256" in stderr, stderr
        beta.command("project", "restrict", "--ceiling", "instance_memory_mib=128")
        stderr = beta.refused(*large("--memory-mib", 192), contains="restricts")
        assert "project beta restricts instance_memory_mib to 128" in stderr, stderr
        effective = session.json("project", "inspect", "beta")["effective"]
        assert effective["ceilings"]["instance_memory_mib"] == {
            "value": 128,
            "from": "restriction",
            "project": "beta",
        }, effective
        # A restriction above the profile changes nothing.
        beta.command("project", "restrict", "--ceiling", "instance_memory_mib=4096")
        effective = session.json("project", "inspect", "beta")["effective"]
        assert effective["ceilings"]["instance_memory_mib"]["from"] == "profile", (
            effective
        )
        # beta's admin writes beta's own profiles, which the projects below
        # beta take, never the cluster's, and none above beta's own terms.
        beta.refused(
            "profile",
            "set",
            "resale",
            "--ceiling",
            "instance_memory_mib=512",
            contains="above project beta's ceiling",
        )
        beta.refused("profile", "inspect", "beta-plan", contains="not found")
        beta_member = token("beta", "beta-member", "member")
        beta_member.refused("project", "restrict", "--vcpus", 1, contains="may not")
        beta.command("project", "restrict", "--ceiling", "instance_memory_mib")
        session.command(
            "profile", "set", "beta-plan", "--ceiling", "instance_memory_mib"
        )
        session.refused("profile", "rm", "beta-plan", contains="projects still use")
        report.check(
            "a_profile_ceiling_and_a_tenant_restriction_cap_the_largest_sandbox"
        )

        # Moving a project to another profile changes its limits at once.
        session.command("profile", "set", "small-plan", "--ceiling", "instance_vcpus=1")
        session.command("project", "set", "beta", "--profile", "small-plan")
        beta.refused(*large("--cpus", 2, "--memory-mib", 128), contains="small-plan")
        session.command("project", "set", "beta", "--profile", "beta-plan")
        listed = session.json("profile", "ls")
        assert listed["projects"]["beta-plan"] == 1, listed
        assert "small-plan" not in listed["projects"], listed
        session.command("profile", "rm", "small-plan")
        report.check("moving_a_project_to_another_profile_changes_its_limits")

        # A rolling update's surge replica that would pass the quota waits
        # with a blocker, and goes ahead once the quota is lifted.
        def service(version):
            path = root / "steady.toml"
            path.write_text(
                'name = "steady"\nkind = "service"\nimage = "base"\n'
                'egress = "none"\nreplicas = 1\n'
                'argv = ["/bin/sh", "-c", "sleep 3600"]\n'
                f'[environment]\nVERSION = "{version}"\n'
                "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 64\n"
            )
            return path

        def rollout_phases():
            replicas = alpha.json("workload", "inspect", "steady")["replicas"]
            return [
                entry["replica"]["rollout"]["phase"]
                for entry in replicas
                if entry["replica"].get("rollout") is not None
            ]

        used = next(
            item["used"]
            for item in session.json("project", "usage", "alpha")
            if item["limit"] == "vcpus"
        )
        session.command("profile", "set", "alpha-plan", "--vcpus", used + 1)
        alpha.json("deploy", service(1), timeout=300)
        alpha.command("deploy", "-d", service(2))
        blocked = session.wait(
            lambda: next(
                (
                    phase
                    for phase in rollout_phases()
                    if phase["kind"] == "preparing"
                    and "project alpha uses" in str(phase.get("blocked"))
                ),
                None,
            ),
            90,
        )
        assert "vCPUs" in blocked["blocked"], blocked
        session.command("profile", "set", "alpha-plan", "--unset", "vcpus")
        session.wait(
            lambda: all(phase["kind"] == "succeeded" for phase in rollout_phases()),
            180,
        )
        report.check("a_surge_replica_waits_for_the_quota_with_a_blocker")

        beta.refused(
            "run",
            "-d",
            "--name",
            "published",
            "fixture",
            "-p",
            "8080:80",
            contains="does not allow published host ports",
        )
        report.check("the_default_policy_refuses_published_host_ports")

        session.command("project", "set", "beta", "--label", "customer=b-corp")
        labelled = session.json("project", "ls", "--selector", "customer=b-corp")
        assert [project["name"] for project in labelled] == ["beta"], labelled
        beta.refused("project", "suspend", "beta", contains="may not")
        suspended = session.json("project", "suspend", "beta")
        assert "web" in suspended["changed"], suspended

        def observed(kind):
            return beta.json("inspect", "web")["observed"]["kind"] == kind

        session.wait(lambda: observed("stopped"), 120)
        beta.refused("run", "-d", "--name", "late", "fixture", contains="suspended")
        assert beta.json("ps"), "a suspended project's records are unreadable"
        resumed = session.json("project", "resume", "beta")
        assert resumed["changed"] == ["web"], resumed
        session.wait(lambda: observed("running"), 120)
        report.check("a_suspended_project_stops_its_instances_and_resume_starts_them")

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
        report.check("activity_names_tokens_and_shows_each_role_its_share")

        alpha_id = record_id(alpha.json("project", "inspect", "alpha")["project"])
        totals = alpha_member.json("usage")
        assert totals and all(t["project"] == alpha_id for t in totals), totals
        exported = alpha_member.json("usage", "export")["buckets"]
        assert all(b["project"] == alpha_id for b in exported), exported
        session.command("profile", "set", "beta-plan", "--token-requests-per-minute", 5)
        for _ in range(10):
            limited = beta.execute("ps", expected=None)
            if limited.returncode != 0:
                break
        assert "requests a minute" in limited.stderr, limited
        assert alpha.json("ps") is not None, "another project shared beta's rate"
        session.command(
            "profile", "set", "beta-plan", "--token-requests-per-minute", "none"
        )
        quota = session.json("profile", "inspect", "beta-plan")["quota"]
        assert "token_requests_per_minute" not in quota, quota
        report.check(
            "usage_reads_stay_in_the_project_and_a_token_rate_refuses_with_a_retry"
        )

        # A platform on Capsid: the provider sells x a plan; x sells its
        # customer acme a profile of its own; acme runs a shop below itself.
        session.command("profile", "set", "platform-plan", "--vcpus", 2)
        session.command(
            "project", "create", "x", "--kind", "platform", "--profile", "platform-plan"
        )
        platform = token("x", "x-admin", "admin")
        platform.command("profile", "set", "customer", "--projects", 1)
        platform.refused(
            "profile", "set", "rich", "--vcpus", 4, contains="more than project x's"
        )
        platform.command(
            "project", "create", "x/acme", "--kind", "customer", "--profile", "customer"
        )
        platform.command("project", "create", "x/other")
        acme_credentials = root / "acme-admin.json"
        platform.command(
            "--project",
            "x/acme",
            "token",
            "create",
            "acme-admin",
            "--role",
            "admin",
            "--credentials",
            acme_credentials,
        )
        acme = session.with_credentials(acme_credentials)
        acme.command("project", "create", "acme/shop")
        assert [p["path"] for p in acme.json("project", "ls")] == [
            "acme",
            "acme/shop",
        ]
        acme.refused("--project", "x", "ps", contains="not found")
        acme.refused("--project", "other", "ps", contains="not found")
        acme.refused("project", "set", "acme", "--profile", "rich", contains="may not")
        report.check("a_project_token_sees_its_own_subtree_and_nothing_above_or_beside")

        # Developers of x create projects below it and administer only those;
        # x's terms and records stay out of their reach.
        ana = token("x", "x-ana", "developer")
        bo = token("x", "x-bo", "developer")
        ana.command("project", "create", "x/dev-ana")
        bo.command("project", "create", "x/dev-bo")
        ana.refused(
            "project", "create", "x/dev-rich", "--profile", "customer",
            contains="parent's terms",
        )  # fmt: skip
        ana.command(
            "--project", "x/dev-ana", "volume", "create", "scratch", "--size", "32MiB"
        )
        ana.command("project", "create", "x/dev-ana/fork-1")
        ana.refused("project", "set", "x/dev-ana", "--label", "a=b", contains="may not")
        ana.refused(
            "--project", "x/dev-bo", "volume", "create", "theirs", "--size", "32MiB",
            contains="may not",
        )  # fmt: skip
        ana.refused("project", "rm", "x/dev-bo", contains="may not")
        ana.refused("volume", "create", "team", "--size", "32MiB", contains="may not")
        granted = platform.json("--project", "x/dev-ana", "access", "ls")
        assert any(
            entry["role"] == "admin" and entry["subject"]["kind"] == "token"
            for entry in granted
        ), granted
        ana.command("project", "rm", "x/dev-ana/fork-1")
        ana.command("--project", "x/dev-ana", "volume", "rm", "scratch")
        ana.command("project", "rm", "x/dev-ana")
        platform.command(
            "access",
            "revoke",
            "admin",
            "--on",
            "project/x/dev-bo",
            "--from",
            "token/x-bo",
        )
        bo.refused(
            "--project", "x/dev-bo", "volume", "create", "data", "--size", "32MiB",
            contains="may not",
        )  # fmt: skip
        platform.command("project", "rm", "x/dev-bo")
        report.check("a_developer_administers_the_projects_it_creates_and_nothing_else")

        # x's two vCPUs count its whole subtree: x runs one sandbox, so shop
        # gets one more, though acme's own profile sets no vCPU limit. acme's
        # token learns that a parent is full, not which or by how much.
        run(platform, "x-web", "--cpus", 1, node=executor)
        run(acme, "shop-web", "--project", "acme/shop", "--cpus", 1, node=executor)
        stderr = acme.refused(
            "--project",
            "acme/shop",
            "run",
            "-d",
            "--name",
            "late",
            "fixture",
            "--cpus",
            1,
            contains="a parent project has no room",
        )
        assert "project x" not in stderr, stderr
        stderr = platform.refused(
            "--project",
            "x/acme",
            "run",
            "-d",
            "--name",
            "late",
            "fixture",
            "--cpus",
            1,
            contains="counting the projects below it",
        )
        assert "project x uses 2 of 2 vCPUs" in stderr, stderr
        acme.refused("project", "create", "acme/blog", contains="projects")
        report.check("a_limit_at_the_top_counts_every_project_below_it")

        def children():
            rows = platform.json("usage", "--by", "child")
            return {row.get("name") for row in rows}

        session.wait(lambda: {"x", "x/acme"} <= children(), 180)
        report.check("usage_by_child_splits_a_platforms_usage_by_customer")

        def shop_kind():
            web = acme.json("--project", "acme/shop", "inspect", "shop-web")
            return web["observed"]["kind"]

        suspended = session.json("project", "suspend", "x")
        assert {"x-web", "shop-web"} <= set(suspended["changed"]), suspended
        session.wait(lambda: shop_kind() == "stopped", 120)
        acme.refused(
            "--project",
            "acme/shop",
            "run",
            "-d",
            "--name",
            "late",
            "fixture",
            contains="suspended",
        )
        resumed = session.json("project", "resume", "x")
        assert "shop-web" in resumed["changed"], resumed
        session.wait(lambda: shop_kind() == "running", 120)
        report.check("suspending_a_platform_stops_its_customers_and_resume_starts_them")

        session.refused("project", "rm", "x", contains="still holds")
        session.command("project", "rm", "x", "--purge", "--wait", timeout=900)
        session.refused("project", "inspect", "x/acme/shop", contains="not found")
        acme.refused("ps", contains="invalid or expired token")
        report.check("a_purge_removes_a_platform_and_every_project_below_it")

        # alpha now holds a record of nearly every kind. A plain removal names
        # what is left, even an unnamed record; a purge removes it all, then
        # the project, its tokens, and its role grants, and leaves beta alone.
        unnamed = record_id(
            alpha.json("volume", "backup", "create", "data", timeout=300)
        )
        held = session.refused("project", "rm", "alpha", contains="still holds")
        assert unnamed in held, held
        session.command("project", "rm", "alpha", "--purge", "--wait", timeout=900)
        session.refused("project", "inspect", "alpha", contains="not found")
        alpha_member.refused("ps", contains="invalid or expired token")
        assert record_id(beta.json("inspect", "web")) == beta_web["id"]
        session.command("project", "create", "alpha")
        assert session.json("--project", "alpha", "ps") == []
        totals = session.json("--all-projects", "usage")
        assert alpha_id in {total["project"] for total in totals}, totals
        report.check("a_purge_removes_every_record_then_the_project_and_its_tokens")

        report.succeed()


if __name__ == "__main__":
    main()
