#!/usr/bin/env python3
"""Projects over the TLS network API: isolation, roles, tokens, quotas, and policies.

A controller serves `--api-listen` beside one enrolled worker. The socket owner
creates projects `alpha` and `beta` and writes a credentials file for a token
of each role; every project operation after that goes through those files and
the TLS endpoint.
"""

import json
import os
import socket
import subprocess
import time

from acceptance_arguments import APP_READINESS, LAYOUT, suite_parser
from acceptance_http import listening
from acceptance_process import stop
from acceptance_suite import suite
from cli_session import CliSession, seal_key
from cluster_fixture import Cluster, free_endpoint
from committed_image import commit
from registry_fixture import RegistryFixture

REGISTRY_LOGIN = ("alpha-user", "alpha-password")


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


def main():
    args = suite_parser(__doc__, "capsid", "app", "layout", "assets").parse_args()
    with suite(args) as report:
        root, output = report.root, report.directory
        api = free_endpoint()
        registry = RegistryFixture(LAYOUT)
        report.defer(registry.close)
        registry.login = ":".join(REGISTRY_LOGIN)
        key = seal_key(args.capsid, root / "seal.key")
        session = CliSession(
            args.capsid,
            report.state(),
            output,
            args.assets,
            daemon_args=(
                *("--api-listen", api, "--seal-file", key),
                *("--registry-http-loopback", registry.authority),
            ),
        )
        cluster = Cluster(report, session, 1, cpus=None)
        report.defer(session.remove_everything)

        def run(token, name, *extra, node=None, **options):
            placement = ("--node", node) if node else ()
            return token.command(
                *("run", "-d", "--name", name, "fixture"),
                *("--memory-mib", 128, "--writable-mib", 64),
                *(*placement, *extra),
                **options,
            )

        session.start()
        # Every project runs the one fixture image, which the cluster shares.
        session.import_image(args.app, "fixture")
        session.command("image", "share", "fixture", "--with", "cluster")
        [executor] = cluster.up()

        def token(project, name, role, *extra):
            credentials = root / f"{project}-{name}.json"
            session.command(
                *("--project", project, "token", "create", name),
                *("--role", role, "--credentials", credentials, *extra),
            )
            assert credentials.stat().st_mode & 0o777 == 0o600
            return session.with_credentials(credentials)

        # Each project takes a plan of its own, so changing one plan leaves the
        # other project alone.
        for project in ("alpha", "beta"):
            session.command("profile", "put", f"{project}-plan")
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
            "a credentials file reaches the TLS endpoint, and whoami names its token"
        )

        # Both projects use the same names; each sees only its own records.
        run(alpha, "web", *APP_READINESS, node=executor)
        run(beta, "web", *APP_READINESS, node=executor)
        alpha.command("volume", "create", "data", "--size", "64MiB")
        beta.command("volume", "create", "data", "--size", "64MiB")
        alpha_web = alpha.inspect("web")
        beta_web = beta.inspect("web")
        assert alpha_web["id"] != beta_web["id"]
        alpha_data = alpha.json("volume", "inspect", "data")["volume"]
        beta_data = beta.json("volume", "inspect", "data")["volume"]
        assert beta_data["id"] != alpha_data["id"]
        assert [entry["id"] for entry in beta.json("ps")] == [beta_web["id"]]
        report.check("projects reuse names and list only their own records")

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
        report.check("another project's records aren't found by name or ID")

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
                            "lifetime_ms": 60_000,
                            "idle_ms": 10_000,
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
            alpha.json("volume", "backup", "create", "data", "--name", "nightly")
        )
        beta.refused("volume", "backup", "inspect", backup, contains="not found")
        run(alpha, "source", node=executor)
        checkpoint = record_id(
            alpha.json("checkpoint", "create", "source", "--name", "saved")
        )
        beta.refused("checkpoint", "inspect", "saved", contains="not found")
        beta.refused("checkpoint", "inspect", checkpoint, contains="not found")
        beta.refused(
            "checkpoint", "fork", checkpoint, "--name", "taken", contains="not found"
        )
        alpha.command("stop", "source")
        # Pools and durable classes have no entrypoint of their own, so they
        # run an image committed from a sandbox whose command is the shell
        # rather than the imported image's echo.
        alpha.import_image(args.layout, "shell")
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
        )
        session.wait(
            lambda: alpha.inspect("shell")["observed"]["kind"] == "running",
            120,
        )
        commit(alpha, "shell", "base")
        alpha.command("stop", "shell")
        alpha.command("rm", "shell")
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
        alpha.json("durable", "activate", "rooms/r1")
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
        report.check("no kind of record is found from another project")

        session.wait(
            lambda: alpha.inspect("web")["observed"].get("application_ready", False),
            90,
        )
        assert alpha_member.command("exec", "web", "--", "echo", "delegated") == (
            "delegated\n"
        )
        assert "CAPSID_APP_READY" in alpha_member.command("logs", "web")
        report.check(
            "exec and logs reach a worker sandbox through the network endpoint"
        )

        # Forwarded TCP and `cp` reach a published sandbox over the network
        # endpoint; remote runs cannot publish, so this one runs on the
        # controller.
        session.command("profile", "put", "alpha-plan", "--host-ports", "20000-20999")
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
            lambda: alpha.inspect("http")["observed"].get("application_ready", False),
            90,
        )
        forward_log = output / "forward.err"
        with forward_log.open("wb") as error:
            forwarding = alpha_member.spawn(
                *("forward", "http", "0:8080"), stdout=subprocess.DEVNULL, stderr=error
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
            stop(forwarding, 15)
        http_id = alpha.inspect("http")["id"]
        beta.refused("cp", copied, f"{http_id}:/tmp/www/x", contains="not found")
        report.check(
            "a forwarded port and cp reach a sandbox through the network endpoint"
        )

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
        report.check("secrets, ledgers, and bundles aren't found from another project")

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
        anonymous = beta.execute("pull", image, expected=None)
        assert anonymous.returncode != 0, anonymous
        assert not pulled & {
            entry["preparation"]["id"] for entry in beta.json("image", "ls")
        }
        beta.refused("image", "inspect", image, contains="image is not imported")
        report.check("a private image is refused to a project without a login")

        alpha_viewer.refused("exec", "web", "--", "true", contains="may not")
        alpha_viewer.refused("logs", "web", contains="may not")
        assert record_id(alpha_viewer.inspect("web")) == record_id(
            alpha_member.inspect("web")
        )
        alpha_viewer.refused(
            "volume", "create", "other", "--size", "64MiB", contains="may not"
        )
        alpha_member.refused("token", "create", "extra", contains="may not")
        report.check(
            "viewers read records but no output and change nothing, and members can't make tokens"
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
            "put",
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
        report.check("roles on one record and custom roles reach only what they name")

        session.command("--project", "alpha", "token", "revoke", "alpha-viewer")
        alpha_viewer.refused("ps", contains="invalid or expired token")
        time.sleep(max(0, brief_expires + 2 - time.monotonic()))
        brief.refused("ps", contains="invalid or expired token")
        report.check("revoked and expired tokens are refused on their next request")

        session.command("profile", "put", "beta-plan", "--vcpus", 1)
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
        report.check("a quota refuses a run with the numbers")
        session.command("profile", "put", "beta-plan", "--unset", "vcpus")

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
            "profile", "put", "beta-plan", "--ceiling", "instance_memory_mib=256"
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
            "put",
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
            "profile", "put", "beta-plan", "--ceiling", "instance_memory_mib"
        )
        session.refused("profile", "rm", "beta-plan", contains="projects still use")
        report.check(
            "a profile ceiling and a tenant restriction cap the largest sandbox"
        )

        # Moving a project to another profile changes its limits at once.
        session.command("profile", "put", "small-plan", "--ceiling", "instance_vcpus=1")
        session.command("project", "set", "beta", "--profile", "small-plan")
        beta.refused(*large("--cpus", 2, "--memory-mib", 128), contains="small-plan")
        session.command("project", "set", "beta", "--profile", "beta-plan")
        listed = session.json("profile", "ls")
        assert listed["projects"]["beta-plan"] == 1, listed
        assert "small-plan" not in listed["projects"], listed
        session.command("profile", "rm", "small-plan")
        report.check("moving a project to another profile changes its limits")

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
        report.check("the default policy refuses published host ports")

        session.command("project", "set", "beta", "--label", "customer=b-corp")
        labelled = session.json("project", "ls", "--selector", "customer=b-corp")
        assert [project["name"] for project in labelled] == ["beta"], labelled
        beta.refused("project", "suspend", "beta", contains="may not")
        suspended = session.json("project", "suspend", "beta")
        assert "web" in suspended["changed"], suspended

        def observed(kind):
            return beta.inspect("web")["observed"]["kind"] == kind

        session.wait(lambda: observed("stopped"), 120)
        beta.refused("run", "-d", "--name", "late", "fixture", contains="suspended")
        assert beta.json("ps"), "a suspended project's records are unreadable"
        resumed = session.json("project", "resume", "beta")
        assert resumed["changed"] == ["web"], resumed
        session.wait(lambda: observed("running"), 120)
        report.check(
            "a suspended project stops its instances, and a resumed one starts them"
        )

        alpha_id = record_id(alpha.json("project", "inspect", "alpha")["project"])

        # A platform on Capsid: the provider sells x a plan; x sells its
        # customer acme a profile of its own; acme runs a shop below itself.
        session.command("profile", "put", "platform-plan", "--vcpus", 2)
        session.command(
            "project", "create", "x", "--kind", "platform", "--profile", "platform-plan"
        )
        platform = token("x", "x-admin", "admin")
        platform.command("profile", "put", "customer", "--projects", 1)
        platform.refused(
            "profile", "put", "rich", "--vcpus", 4, contains="more than project x's"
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
        report.check("a project token sees its own subtree and nothing above or beside")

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
        report.check("a limit at the top counts every project below it")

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
        report.check(
            "a suspended platform stops its customers, and a resumed one starts them"
        )

        session.refused("project", "rm", "x", contains="still holds")
        session.command("project", "rm", "x", "--purge", "--yes", timeout=900)
        session.refused("project", "inspect", "x/acme/shop", contains="not found")
        acme.refused("ps", contains="invalid or expired token")
        report.check("a purge removes a platform and every project below it")

        # alpha now holds a record of nearly every kind. A plain removal names
        # what is left, even an unnamed record; a purge removes it all, then
        # the project, its tokens, and its role grants, and leaves beta alone.
        unnamed = record_id(alpha.json("volume", "backup", "create", "data"))
        held = session.refused("project", "rm", "alpha", contains="still holds")
        assert unnamed in held, held
        session.command("project", "rm", "alpha", "--purge", "--yes", timeout=900)
        session.refused("project", "inspect", "alpha", contains="not found")
        alpha_member.refused("ps", contains="invalid or expired token")
        assert record_id(beta.inspect("web")) == beta_web["id"]
        session.command("project", "create", "alpha")
        assert session.json("--project", "alpha", "ps") == []
        totals = session.json("--all-projects", "usage")
        assert alpha_id in {total["project"] for total in totals}, totals
        report.check("a purge removes every record, then the project and its tokens")
        report.succeed()


if __name__ == "__main__":
    main()
