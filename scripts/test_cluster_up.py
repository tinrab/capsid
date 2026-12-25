#!/usr/bin/env python3
"""Make, change, stop, and remove a cluster on three Ubuntu hosts with
`capsid cluster up` and `capsid cluster down`, over SSH from this machine, and
upgrade it to a later release.

It needs two releases, from `just release` and `just release --version`, and
boots the hosts itself under QEMU.
"""

import json
import os
import subprocess
import tarfile
import tomllib

from acceptance_arguments import suite_parser
from acceptance_process import wait_until
from acceptance_suite import suite
from compression import zstd
from release import archive_name
from repository import REPO
from ubuntu_hosts import Hosts, missing

COUNT = 3
IMAGE = "docker.io/library/alpine:3.22"
CREDENTIALS = "operator.json"
LEFTOVERS = "/opt/capsid /etc/capsid /var/lib/capsid /var/lib/capsid-worker /usr/local/bin/capsid /etc/systemd/system/capsid.service /etc/systemd/system/capsid-worker.service"
CURRENT_RELEASE = "/opt/capsid/current/release.json"
BOOT_ID = "/proc/sys/kernel/random/boot_id"


def workspace_version():
    manifest = tomllib.loads((REPO / "capsid/Cargo.toml").read_text())
    return manifest["package"]["version"]


def entry(host, name, role, **fields):
    lines = [
        "[[host]]",
        f'name = "{name}"',
        f'ssh = "{host.name}"',
        f'address = "{host.address}"',
        f'role = "{role}"',
        *(f"{key} = {value}" for key, value in fields.items()),
    ]
    return "\n".join(lines) + "\n"


class Operator:
    """The release's own `capsid` on this machine, with contexts of its own."""

    def __init__(self, report, hosts, archive):
        self.report = report
        self.hosts = hosts
        self.archive = archive
        self.file = report.root / "cluster.toml"
        self.contexts = report.root / "contexts"
        directory = report.root / archive.name.removesuffix(".tar.zst")
        directory.mkdir()
        self.capsid = directory / "capsid"
        with (
            zstd.open(archive) as stream,
            tarfile.open(fileobj=stream, mode="r|") as tar,
        ):
            for member in tar:
                if member.name.endswith("/bin/capsid"):
                    member.name = "capsid"
                    tar.extract(member, directory, filter="data")
                    break

    def write(self, *hosts, head=""):
        self.file.write_text(f'name = "suite"\n{head}\n' + "\n".join(hosts))

    def run(self, *arguments, check=True):
        done = subprocess.run(
            [str(self.capsid), "--json", *map(str, arguments)],
            capture_output=True,
            text=True,
            timeout=1800,
            env={**os.environ, "CAPSID_CONFIG_DIR": str(self.contexts)},
        )
        with (self.report.directory / "operator.log").open("a") as log:
            log.write(
                f"$ capsid {' '.join(map(str, arguments))}\n{done.stdout}{done.stderr}"
            )
        if check and done.returncode != 0:
            raise RuntimeError(f"capsid {arguments[:3]} failed: {done.stderr}")
        return done

    def cluster(self, command, *arguments, check=True):
        return self.run(
            "cluster",
            command,
            self.file,
            "--ssh-config",
            self.hosts.config,
            *arguments,
            check=check,
        )

    def up(self, *arguments):
        done = self.cluster("up", "--release", self.archive, *arguments)
        return json.loads(done.stdout)


def actions(report):
    return {host["name"]: host["actions"] for host in report["hosts"]}


def pid(host, unit):
    return host.ssh(f"systemctl show -p MainPID --value {unit}").stdout.strip()


def main():
    version = workspace_version()
    next_version = f"{version}.next"
    parser = suite_parser(
        __doc__,
        release=REPO / "dist" / archive_name(version),
        next_release=REPO / "dist" / archive_name(next_version),
    )
    args = parser.parse_args()

    def requires():
        if not args.release.is_file():
            return "no release in dist/; run just release"
        if not args.next_release.is_file():
            return f"nothing to upgrade to; run just release --version {next_version}"
        return missing(COUNT)

    with suite(args, requires=requires) as report:
        hosts = Hosts(report.root, report.directory, COUNT)
        report.defer(hosts.stop)
        hosts.boot()
        report.defer(hosts.collect)
        first, second, third = hosts.all
        operator = Operator(report, hosts, args.release)

        def member(*arguments):
            """`capsid` with the operator's token on a host, not as root: only
            the hosts reach the controllers' addresses."""
            command = f"CAPSID_CREDENTIALS={CREDENTIALS} capsid {' '.join(arguments)}"
            return first.ssh(command).stdout

        def answer(*arguments):
            return json.loads(member("--json", *arguments))

        c1 = entry(first, "c1", "controller", edge="true")
        w1 = entry(second, "w1", "worker", labels='{ zone = "a" }')

        operator.write(c1, w1)
        planned = operator.up("--plan")
        untouched = all(
            host.ssh("ls /opt/capsid", check=False).returncode != 0
            for host in hosts.all
        )
        report.check(
            "a plan on fresh hosts names what it would do and changes nothing",
            actions(planned)
            == {
                "c1": ["copy_release", "install", "start_cluster"],
                "w1": ["copy_release", "install", "join"],
            }
            and not planned["applied"]
            and untouched,
        )

        made = operator.up()
        kept = operator.contexts / "credentials/suite.json"
        first.ssh(
            f"umask 077; cat > {CREDENTIALS}",
            input=kept.read_text(),
        )
        nodes = answer("cluster", "nodes")
        report.check(
            "cluster up starts a controller and joins a worker",
            made["applied"]
            and made["context_changed"]
            and made["unlisted"] == []
            and len(nodes) == 2,
        )

        member("run", "-d", "--name", "box", IMAGE, "--", "sleep", "infinity")
        member("exec", "box", "--", "touch", "/kept")
        report.check(
            "the operator's token runs a sandbox and a command in it",
            member("exec", "box", "--", "ls", "/kept").strip() == "/kept",
        )

        before = pid(first, "capsid"), pid(second, "capsid-worker")
        again = operator.up()
        report.check(
            "a second run restarts nothing and keeps the context",
            actions(again) == {"c1": [], "w1": []}
            and not again["context_changed"]
            and before == (pid(first, "capsid"), pid(second, "capsid-worker")),
        )

        w1 = w1.replace('"a"', '"b"')
        head = (
            '[api]\nhost = "capsid.suite.test"\n\n[acme]\nemail = "ops@suite.test"\n'
            'agree_terms = true\ndirectory = "https://acme.suite.test/directory"\n'
        )
        operator.write(c1, w1, head=head)
        changed = operator.up()
        account = answer("certificate", "acme", "inspect")
        route = answer("route", "inspect", "api")
        report.check(
            "[acme] and [api] set the CA, the route, and the operator's URL",
            account["contact"] == "ops@suite.test"
            and route["host"] == "capsid.suite.test"
            and json.loads(kept.read_text())["url"] == "https://capsid.suite.test"
            and changed["context_changed"],
        )
        settled = pid(first, "capsid"), pid(second, "capsid-worker")
        w1 = w1.replace('"b"', '"c"')
        operator.write(c1, w1, head=head)
        relabeled = operator.up()
        marked = [node.get("marks") for node in answer("cluster", "nodes")]
        report.check(
            "a label change restarts nothing",
            actions(relabeled) == {"c1": [], "w1": ["mark"]}
            and {"labels": {"zone": "c"}} in marked
            and settled == (pid(first, "capsid"), pid(second, "capsid-worker")),
        )

        second.ssh(
            f"sudo capsid install --ingress-endpoint {second.address}:7001"
            " -- --cpu-overcommit 2"
        )
        w1 = f"{w1.rstrip()}\nargs = ['--cpu-overcommit', '2']\n"
        operator.write(c1, w1, head=head)
        report.check(
            "capsid install changes a worker's flags without its enrollment file",
            actions(operator.up("--plan")) == {"c1": [], "w1": []},
        )

        operator.write(
            c1, w1.replace('"worker"', '"controller"'), entry(third, "c3", "controller")
        )
        refused = operator.cluster("up", check=False)
        kept_role = operator.cluster("down", "--host", "w1", "--yes", check=False)
        report.check(
            "a changed role is refused before anything changes",
            refused.returncode != 0
            and "w1: it has another role now, worker" in refused.stderr
            and kept_role.returncode != 0
            and "put its role back in the file" in kept_role.stderr
            and third.ssh("ls /opt/capsid", check=False).returncode != 0,
        )

        w2 = entry(third, "w2", "worker")
        operator.write(c1, w1, w2, head=head)
        operator.up()
        grown = answer("cluster", "nodes")
        operator.cluster("down", "--host", "w2", "--yes")
        operator.cluster("down", "--host", "w1", "--yes")
        report.check(
            "a host added to the file joins, and down --host removes it",
            len(grown) == 3
            and all(
                host.ssh(f"ls -d {LEFTOVERS}", check=False).stdout == ""
                for host in (second, third)
            ),
        )

        c2 = entry(second, "c2", "controller")
        c3 = entry(third, "c3", "controller")
        operator.write(c1, c2, c3)
        operator.up()
        voters = answer("cluster", "controllers")["voters"]
        servers = json.loads(kept.read_text())["servers"]
        report.check(
            "two controllers join, and the operator's context names all three",
            len(voters) == 3 and len(servers) == 3,
        )

        operator.cluster("down")
        stopped = all(
            host.ssh("systemctl is-active capsid", check=False).returncode != 0
            for host in hosts.all
        )
        restarted = operator.up()
        report.check(
            "down stops the daemons and up starts them, with the sandbox still running",
            stopped
            and all(done == ["start"] for done in actions(restarted).values())
            and member("exec", "box", "--", "ls", "/kept").strip() == "/kept",
        )

        member("run", "-d", "--name", "nap", IMAGE, "--", "sleep", "infinity")
        booted = member("exec", "nap", "--", "cat", BOOT_ID)
        member("sleep", "nap")
        asleep = answer("inspect", "nap")["sleep"]
        attempt = answer("inspect", "box")["attempt"]
        before = [pid(host, "capsid") for host in hosts.all]
        upgrader = Operator(report, hosts, args.next_release)
        unasked = upgrader.cluster("up", check=False)
        report.check(
            "a later release is refused without --upgrade",
            unasked.returncode != 0
            and f"c1: it runs Capsid {version}; --upgrade" in unasked.stderr,
        )

        second.ssh(f"cp -L {CURRENT_RELEASE} release.json")
        second.ssh(
            """sudo sed -i 's/"store_schema": [0-9]*/"store_schema": 1/' """
            + CURRENT_RELEASE
        )
        differs = upgrader.cluster(
            "up", "--upgrade", "--release", upgrader.archive, check=False
        )
        second.ssh(f"sudo cp release.json {CURRENT_RELEASE}")
        report.check(
            "an upgrade across store schemas is refused before anything changes",
            differs.returncode != 0
            and "store_schema from 1 to" in differs.stderr
            and "c1: " not in differs.stderr
            and before == [pid(host, "capsid") for host in hosts.all],
        )

        upgraded = upgrader.up("--upgrade")
        installed = [
            host.ssh("readlink /opt/capsid/current; ls /opt/capsid/releases").stdout
            for host in hosts.all
        ]
        report.check(
            "--upgrade moves every host and keeps the release before it",
            all(
                done == ["copy_release", "upgrade"]
                for done in actions(upgraded).values()
            )
            and upgraded["stranded"] == {"sandboxes": [], "checkpoints": []}
            and all(
                listing.split()
                == [f"/opt/capsid/releases/{next_version}", version, next_version]
                for listing in installed
            ),
        )
        report.check(
            "a sandbox runs on through the upgrade",
            answer("inspect", "box")["attempt"] == attempt
            and member("exec", "box", "--", "ls", "/kept").strip() == "/kept",
        )
        report.check(
            "a sandbox that slept through the upgrade wakes with its memory",
            asleep is not None
            and member("exec", "nap", "--", "cat", BOOT_ID) == booted,
        )
        member("stop", "box")
        member("start", "box")
        report.check(
            "an image prepared before the upgrade boots after it",
            member("exec", "box", "--", "echo", "up").strip() == "up",
        )
        operator = upgrader

        # A leader that leaves steps down halfway through its own removal.
        first.ssh("sudo systemctl stop capsid")

        def leading():
            for name, host in (("c2", second), ("c3", third)):
                status = json.loads(
                    host.ssh("sudo capsid --json cluster controllers").stdout
                )
                if status["leader"] == status["member"]:
                    return name
            return None

        leader = wait_until(leading, 120, 1, description="another leader")
        first.ssh("sudo capsid up")
        operator.cluster("down", "--host", leader, "--yes")
        voters = answer("cluster", "controllers")["voters"]
        report.check("down --host removes the controller that leads", len(voters) == 2)

        operator.cluster("down", "--purge", "--yes")
        report.check(
            "down --purge leaves no unit, process, or file of Capsid",
            all(
                host.ssh(f"ls -d {LEFTOVERS}", check=False).stdout == ""
                and host.ssh(
                    "systemctl list-units --all --plain --no-legend 'capsid*'"
                ).stdout
                == ""
                and host.ssh("pgrep -af 'capsid|firecracker'", check=False).stdout == ""
                for host in hosts.all
            ),
        )
        report.succeed()


if __name__ == "__main__":
    main()
