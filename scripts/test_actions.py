#!/usr/bin/env python3
"""Named workload actions on one host.

A service declares actions in its manifest. `workload action` runs one in the
lowest ready replica or the one `--replica` names, with the user, directory,
and environment the manifest gives, and exits with the command's status.
Each run is a `workload` event. A token whose role grants `workload.act`
runs the actions but cannot exec into the replicas, and a viewer runs
neither.
"""

from acceptance_arguments import LAYOUT, suite_parser
from acceptance_http import listening
from acceptance_suite import suite
from cli_session import CliSession, seal_key
from cluster_fixture import free_endpoint
from registry_fixture import RegistryFixture


def manifest(path, image):
    path.write_text(
        'name = "web"\nkind = "service"\n'
        f'image = "{image}"\n'
        'entrypoint = "/bin/sh"\nargv = ["-c", "exec sleep 600"]\n'
        'user = "0:0"\negress = "none"\nreplicas = 2\n'
        '[environment]\nGREETING = "hello"\n'
        "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
        "[actions.greet]\n"
        'argv = ["/bin/sh", "-c", "echo $GREETING from $(pwd)"]\n'
        'working_directory = "/tmp"\n'
        'environment = { GREETING = "hi" }\n'
        "[actions.fail]\n"
        'argv = ["/bin/sh", "-c", "echo broken >&2; exit 3"]\n'
    )
    return path


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    args = parser.parse_args()
    with suite(args) as report:
        root = report.root
        registry = RegistryFixture(LAYOUT)
        report.defer(registry.close)
        image = f"{registry.authority}/test/app:latest"
        api = free_endpoint()
        key = root / "seal.key"
        (root / "s").mkdir(mode=0o700)
        seal_key(args.capsid, key)
        session = CliSession(
            args.capsid,
            root / "s",
            report.directory,
            args.assets,
            daemon_args=(
                "--registry-http-loopback",
                registry.authority,
                "--api-listen",
                api,
                "--seal-file",
                key,
            ),
        )
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        def token(name, role):
            credentials = root / f"{name}.json"
            session.command(
                "token", "create", name, "--role", role, "--credentials", credentials
            )
            return session.with_credentials(credentials)

        def actions():
            return [
                detail
                for event in session.json(
                    "events", "--kind", "workload", "--name", "web"
                )
                for detail in event.get("details", [])
                if detail.get("kind") == "action"
            ]

        session.start()
        session.initialize_cluster()
        listed = session.command(
            "deploy", manifest(root / "web.toml", image), timeout=300
        )
        assert "actions\tfail,greet" in listed, listed
        deployed = session.json("workload", "inspect", "web")
        assert deployed["revision"]["spec"]["actions"].keys() == {"greet", "fail"}

        greeted = session.execute("workload", "action", "web", "greet")
        assert greeted.stdout.strip() == "hi from /tmp", greeted.stdout
        failed = session.execute("workload", "action", "web", "fail", expected=3)
        assert "broken" in failed.stderr, failed.stderr
        report.check("an action runs with its manifest settings and exit status")

        session.command("workload", "action", "web", "greet", "--replica", "1")
        ran = actions()
        assert [d["ordinal"] for d in ran] == [0, 0, 1], ran
        assert [d["action"] for d in ran] == ["greet", "fail", "greet"], ran
        session.refused("workload", "action", "web", "nope", contains="not found")
        report.check("replica picks the replica and each run is an event")

        session.command(
            "role",
            "create",
            "web-actions",
            "--action",
            "workload.read",
            "--action",
            "workload.act",
        )
        # The listener starts once the cluster identity exists.
        session.wait(lambda: listening(api), 30)
        actor = token("actor", "web-actions")
        viewer = token("viewer", "viewer")
        replica = deployed["replicas"][0]["instance"]["id"]
        greeted = actor.execute("workload", "action", "web", "greet")
        assert greeted.stdout.strip() == "hi from /tmp", greeted.stdout
        actor.refused("exec", replica, "--", "/bin/true", contains="may not")
        viewer.refused("workload", "action", "web", "greet", contains="may not")
        assert actions()[-1]["by"].startswith("token actor"), actions()
        report.check("workload act runs actions without exec")

        session.command("workload", "rm", "web", timeout=300)
        report.succeed()


if __name__ == "__main__":
    main()
