#!/usr/bin/env python3
"""A repository's environment with `capsid dev`, on one host.

The suite writes a `capsid.toml` over the BusyBox fixture with one step, locks
it, and builds the environment once. Runs read a snapshot of the tree without
what `.gitignore` and `[sync] exclude` name, pass their exit status through,
and write an output that downloads into the tree. Twenty runs fan out four at
a time and each output comes back. Batches of lines rebuild some of those
outputs, and the lines of a batch that fails are named. An instance's box takes
pushes: a new file arrives, a removed one goes, and an excluded directory in
the box stays. Two pushes at once both succeed, and a push repairs what an
interrupted one left. A prebuild saves a box after its first start, and a new
box starts from it.
`dev fork --count 2` copies the instance, its service's data and the box's
files included, into two projects below it.

A token that holds only `developer` on the team's project runs the
instance's commands, which write in the instance's own project. A box that
sleeps wakes for `dev exec`, for a push of `dev sync --watch`, and for a fork,
and the service it calls wakes for the call. The box's port has a URL that
`dev open` lets a person into, and a request there wakes it. The team
shares a secret and a `db` service, and the box reads the one and calls the
other.

Nix packages need the network and are not covered here. With `--runtime gvisor`,
which needs root, the daemon finds no KVM.
"""

import http.client
import os
import signal
import subprocess
from functools import partial

from acceptance_arguments import suite_parser
from acceptance_http import follow, free_endpoint, unused_port
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, seal_key
from host_prerequisites import runtime
from node_observer import NodeObserver

FILE = """[environment]
name = "suite"
image = "base"
memory_mib = 256
writable_mib = 256
secrets = { GREETING = "greeting" }

[[environment.steps]]
run = "for applet in cp ln rmdir; do /bin/busybox ln -sf busybox /bin/$applet; done"
inputs = ["step-input.txt"]

[sync]
exclude = ["scratch/"]

[services.kv]
image = "base"
egress = "none"
entrypoint = "/bin/sh"
argv = ["-c", "[ -f /data/value ] || cat /proc/sys/kernel/random/uuid > /data/value; exec /bin/busybox httpd -f -p 8080 -h /data"]
exposed_ports = [8080]
resources = { vcpus = 1, memory_mib = 128, writable_mib = 32 }
volumes = { data = { size_mib = 32, path = "/data" } }

[dev]
prebuild = ["echo $CAPSID_WORKLOAD > /work/prebuilt.txt"]
import = ["team/db"]
forward = [8000]
"""

FILES = 20


def main():
    args = suite_parser(__doc__, "capsid", "assets", "layout", "runtime").parse_args()
    with suite(args, requires=partial(runtime, args.runtime)) as report:
        edge = unused_port()
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            kvm=args.runtime != "gvisor",
            daemon_args=(
                *("--api-listen", free_endpoint()),
                *("--seal-file", seal_key(args.capsid, report.root / "seal.key")),
                *("--edge", f"127.0.0.1:{edge}"),
            ),
        )
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        session.start()
        # Tokens reach the network API, which a cluster names.
        session.initialize_cluster()
        session.import_image(args.layout, "base")
        # The service runs the same image from the instance's project.
        session.command("image", "share", "base", "--with", "subtree")

        # The team shares a secret and a `db` service with the projects below,
        # where a developer may only create projects.
        session.command("secret", "put", "greeting", input="hello from the team")
        session.command("secret", "share", "greeting", "--with", "subtree")
        session.command("network", "create", "team", "--service", "db:8080")
        session.command(
            "network", "share", "team", "--service", "db", "--with", "subtree"
        )
        session.command(
            "run", "-d", "--name", "team-db", "--memory-mib", "128",
            "--writable-mib", "32", "--egress", "none", "--network", "team",
            "--private-service", "db:8080", "--entrypoint", "/bin/sh", "base", "--",
            "-c", "mkdir -p /srv && echo team-db > /srv/value && exec /bin/busybox httpd -f -p 8080 -h /srv",
        )  # fmt: skip
        credentials = report.root / "developer.json"
        session.command(
            "--project", "default", "token", "create", "suite-dev",
            "--role", "developer", "--credentials", credentials,
        )  # fmt: skip
        developer = session.with_credentials(credentials)

        tree = report.root / "repository"
        (tree / "inputs").mkdir(parents=True)
        (tree / "scratch").mkdir()
        (tree / "capsid.toml").write_text(FILE)
        (tree / "step-input.txt").write_text("one\n")
        (tree / ".gitignore").write_text("*.log\n")
        (tree / "hello.txt").write_text("from the laptop\n")
        (tree / "build.log").write_text("ignored\n")
        (tree / "scratch" / "notes").write_text("excluded\n")
        for index in range(FILES):
            (tree / "inputs" / f"{index}.txt").write_text(f"input {index}\n")
        os.chdir(tree)

        def dev(*argv, expected=0, timeout=600, who=developer):
            return who.execute("dev", *argv, expected=expected, timeout=timeout)

        box = ["--instance", "suite-box"]
        instance = ["--project", "default/suite-box"]

        def shell(script, *options, expected=0):
            return dev(
                "run", *box, *options, "--", "/bin/sh", "-c", script, expected=expected
            )

        refused = dev("run", *box, "--", "/bin/sh", "-c", "true", expected=FAILURE)
        assert "capsid dev lock" in refused.stderr, refused.stderr
        dev("lock", *box)
        lock = (tree / "capsid.lock").read_text()
        assert "manifest" in lock, lock
        report.check("a run without a lock is refused and lock writes one")

        # The team builds the environment and saves a warm box; a developer may
        # do neither in the team's project, and their builds reuse the team's.
        developer.refused("dev", "prebuild", contains="may not")
        prebuilt = dev("prebuild", timeout=1200, who=session).stdout.strip()
        assert prebuilt.startswith("prebuild-"), prebuilt
        first = dev("build", *box).stdout.strip()
        again = dev("build", *box).stdout.strip()
        assert first.startswith("step-") and first == again, (first, again)

        def steps(who, *scope):
            return [
                image
                for image in who.json(*scope, "image", "ls")["images"]
                if str(image.get("name", "")).startswith("step-")
            ]

        assert len(steps(session)) == 1, steps(session)
        seen = steps(developer, *instance)
        assert seen and all(image["foreign"] for image in seen), seen
        report.check("the team builds the environment once and an instance reuses it")

        read = shell("cat /work/hello.txt; ls /work")
        assert read.stdout.startswith("from the laptop\n"), read.stdout
        listed = read.stdout.split()
        assert "build.log" not in listed and "scratch" not in listed, listed
        assert "capsid.toml" in listed, listed
        report.check("a run reads the snapshot without ignored and excluded paths")

        shell("exit 7", expected=7)
        changed = shell("echo changed > /work/hello.txt; cat /work/hello.txt")
        assert changed.stdout == "changed\n", changed.stdout
        assert (tree / "hello.txt").read_text() == "from the laptop\n"
        report.check("a run passes its status through and writes only its overlay")

        greeting = shell("echo $GREETING")
        assert greeting.stdout == "hello from the team\n", greeting.stdout
        report.check("a run reads a secret the team shares")

        shell("echo result > /work/out/result.txt", "--out", "out/")
        report.check(
            "a run writes an output that downloads into the tree",
            (tree / "out" / "result.txt").read_text() == "result\n",
        )

        fanned = dev(
            "run", *box, "--each", "inputs/*.txt", "--concurrency", "4", "--out", "results/",
            "--", "/bin/sh", "-c", "cat {} > results/{stem}.out; echo $CAPSID_COUNT >> results/{stem}.out",
            timeout=1800,
        )  # fmt: skip
        report["fan_out"] = fanned.stderr
        for index in range(FILES):
            got = (tree / "results" / f"{index}.out").read_text()
            assert got == f"input {index}\n{FILES}\n", (index, got)
        report.check("twenty runs fan out and each output comes back")

        # The results of the runs above are still in the tree.
        (tree / "names.txt").write_text("0\n1\n\n2\nbad\n")
        rebuilt = dev(
            "run", *box, "--each-line", "names.txt", "--batch", "2", "--out", "results/",
            "--", "/bin/sh", "-c",
            '[ -z "$(ls results)" ] || exit 9; for n; do [ $n != bad ] || exit 1; echo again $n > results/$n.out; done',
            "sh", "{}",
            timeout=1800, expected=FAILURE,
        )  # fmt: skip
        assert "it had 2, bad" in rebuilt.stderr, rebuilt.stderr
        assert "it had 0" not in rebuilt.stderr, rebuilt.stderr
        assert "2 files from 1 runs" in rebuilt.stdout, rebuilt.stdout
        for index, expected in enumerate(
            ["again 0\n", "again 1\n", f"input 2\n{FILES}\n"]
        ):
            got = (tree / "results" / f"{index}.out").read_text()
            assert got == expected, (index, got)
        outputs = session.json(*instance, "dataset", "inspect", "dev-out-suite")
        assert outputs["versions"] == [], outputs
        report.check(
            "batches of lines bring back only what they made, and failed lines are named"
        )

        up = dev("up", "suite-box", timeout=1200)
        preview = f"http://box-8000.suite-box.localhost:{edge}"
        assert up.stdout.split() == ["default/suite-box", preview], up.stdout
        got = dev("exec", *box, "--", "/bin/cat", "/work/prebuilt.txt")
        assert got.stdout == "prebuild\n", got.stdout
        report.check("a new box starts from the prebuild")

        team = dev(
            "exec", *box, "--", "/bin/sh", "-c",
            "echo $GREETING; /bin/busybox wget -qO- http://db:8080/value",
        )  # fmt: skip
        assert team.stdout == "hello from the team\nteam-db\n", team.stdout
        report.check("the box reads the team's secret and calls its shared service")

        (tree / "new.txt").write_text("pushed\n")
        got = dev("exec", *box, "--", "/bin/sh", "-c", "cat /work/new.txt")
        assert got.stdout == "pushed\n", got.stdout
        report.check("a push brings a new file to the box")

        dev(
            "exec",
            *box,
            "--",
            "/bin/sh",
            "-c",
            "mkdir -p /work/scratch && echo box > /work/scratch/own",
        )
        (tree / "new.txt").unlink()
        gone = dev(
            "exec", *box, "--", "/bin/sh", "-c",
            "test -e /work/new.txt && echo present; cat /work/scratch/own",
        )  # fmt: skip
        assert gone.stdout == "box\n", gone.stdout
        report.check("a removed file leaves the box and an excluded directory stays")

        def in_box(script):
            got = dev("exec", *box, "--", "/bin/sh", "-c", f"cd /work; {script}")
            return got.stdout

        hello = tree / "hello.txt"
        before = in_box("cat .capsid-version").strip()
        hello.write_text("half pushed\n")
        after = in_box("cat .capsid-version").strip()
        assert before != after, (before, after)
        # What a push leaves that ends before it is recorded.
        target = developer.json(*instance, "workload", "inspect", "box")
        target = target["replicas"][0]["instance"]["id"]
        developer.command(
            *instance, "exec", target, "--", "/bin/sh", "-c",
            f"echo '{before}' > /work/.capsid-version; echo '+{after}' >> /work/.capsid-version",
        )  # fmt: skip
        hello.write_text("from the laptop\n")
        assert in_box("cat hello.txt") == "from the laptop\n"
        assert "+" not in in_box("cat .capsid-version")
        report.check("a push repairs what an interrupted one left")

        (tree / "both.txt").write_text("both\n")
        pushes = [
            subprocess.Popen(
                [developer.capsid, "dev", "sync", *box],
                env=developer.environment,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            for _ in range(2)
        ]
        ended = [(push.communicate(timeout=300)[1], push.returncode) for push in pushes]
        assert [status for _, status in ended] == [0, 0], ended
        assert in_box("cat both.txt") == "both\n"
        report.check("two pushes at once both succeed")

        def kv(instance):
            return dev(
                "exec", "--instance", instance, "--",
                "/bin/busybox", "wget", "-qO-", "http://kv:8080/value",
            ).stdout  # fmt: skip

        value = kv("suite-box")
        assert len(value.strip()) == 36, value

        def replica(name):
            inspection = developer.json(*instance, "workload", "inspect", name)
            return next(
                entry["instance"]
                for entry in inspection["replicas"]
                if entry["replica"]["state"]["kind"] == "bound"
            )

        def put_to_sleep():
            """Put both replicas to sleep; one that still settles a wake answers
            busy."""
            for name in ("box", "kv"):
                target = replica(name)["id"]
                developer.wait(
                    lambda target=target: (
                        developer.execute(
                            *instance, "sleep", target, expected=None
                        ).returncode
                        == 0
                    ),
                    60,
                    1,
                    description=f"the sleep of {name}",
                )
            return developer.wait(
                lambda: "sleeping" in dev("ls").stdout, 120, 1, description="the sleep"
            )

        assert replica("box")["spec"]["sleep_after_ms"] == 30 * 60 * 1000
        assert replica("kv")["spec"]["sleep_after_ms"] == 30 * 60 * 1000
        assert "running" in dev("ls").stdout
        dev(
            "exec", *box, "--", "/bin/sh", "-c",
            "(/bin/busybox sleep 86400 & echo $! > /work/scratch/pid) >/dev/null 2>&1",
        )  # fmt: skip
        slept = {name: replica(name)["attempt"] for name in ("box", "kv")}
        put_to_sleep()
        assert kv("suite-box") == value
        alive = dev(
            "exec", *box, "--", "/bin/sh", "-c", "kill -0 $(cat /work/scratch/pid)"
        )
        assert alive.returncode == 0, alive
        assert all(replica(name)["attempt"] != slept[name] for name in slept), slept
        report.check("exec wakes a sleeping box and its call wakes the service")

        dev(
            "exec", *box, "--", "/bin/sh", "-c",
            "/bin/busybox httpd -p 8000 -h /work",
        )  # fmt: skip
        status, location, cookie = follow(dev("open", *box, "--print").stdout.strip())
        assert (status, location) == (303, "/"), (status, location)
        put_to_sleep()

        def visit(path, headers):
            client = http.client.HTTPConnection("127.0.0.1", edge, timeout=150)
            try:
                client.request(
                    "GET", path, headers={"Host": preview.split("/")[2], **headers}
                )
                response = client.getresponse()
                return response.status, response.read().decode()
            finally:
                client.close()

        assert visit("/hello.txt", {})[0] == 401
        assert "sleeping" in dev("ls").stdout
        seen = visit("/hello.txt", {"Cookie": cookie})
        assert seen == (200, "from the laptop\n"), seen
        report.check("a request to the box's URL wakes it for a person with a pass")

        watch = subprocess.Popen(
            [developer.capsid, "dev", "sync", *box, "--watch"],
            env=developer.environment,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        try:
            # It watches once the first push is done.
            for line in watch.stderr:
                if line.startswith(b"watching "):
                    break
            put_to_sleep()
            (tree / "watched.txt").write_text("after a sleep\n")
            developer.wait(
                lambda: replica("box")["desired"] == "running",
                120,
                1,
                description="the watch waking the box",
            )
            arrived = developer.wait(
                lambda: developer.execute(
                    *instance, "fs", "cat", replica("box")["id"], "/work/watched.txt",
                    expected=None,
                ).stdout,
                60,
                1,
                description="the watched file",
            )  # fmt: skip
        finally:
            watch.send_signal(signal.SIGINT)
            watch.wait(timeout=30)
        assert arrived == "after a sleep\n", arrived
        report.check("a watch pushes to a box that slept since it started")

        put_to_sleep()
        dev("fork", "--from", "suite-box", "--count", "2", timeout=1800)
        for copy in ("suite-box/fork-1", "suite-box/fork-2"):
            assert kv(copy) == value, copy
            routes = developer.json("--project", f"default/{copy}", "route", "ls")
            assert [route["name"] for route in routes] == ["box-8000"], routes
            got = dev("exec", "--instance", copy, "--", "/bin/cat", "/work/scratch/own")
            assert got.stdout == "box\n", (copy, got.stdout)
        dev(
            "exec", "--instance", "suite-box/fork-1", "--",
            "/bin/sh", "-c", "echo fork > /work/scratch/own",
        )  # fmt: skip
        got = dev("exec", *box, "--", "/bin/cat", "/work/scratch/own")
        assert got.stdout == "box\n", got.stdout
        report.check("a fork copies the box and the service data into projects below")

        listed = dev("ls").stdout
        assert "suite-box" in listed and "suite-box/fork-2" in listed, listed
        assert "token suite-dev" in listed, listed
        dev("down", *box, "--purge", "--yes")
        report.check("an instance lists and purges")
        dev("prebuild", "--rm", who=session)
        report.succeed()


if __name__ == "__main__":
    main()
