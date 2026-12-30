#!/usr/bin/env python3
"""Restart the daemon of an Ubuntu host with a sandbox, a service, and a job on it,
then reboot the host, and cut its power.

It needs a release, from `just release`, and boots the host itself under QEMU.
"""

import json
import tarfile

from acceptance_arguments import suite_parser
from acceptance_process import wait_until
from acceptance_suite import suite
from release import built_release, workspace_version
from ubuntu_hosts import Hosts, missing

IMAGE = "docker.io/library/alpine:3.22"

SETTLED_SECONDS = 180

BOOT_SECONDS = 300

SERVICE = f"""name = "web"
kind = "service"
image = "{IMAGE}"
argv = ["sleep", "infinity"]
restart = "never"
pre_stop = ["sh", "-c", "date >> /data/stops"]

[resources]
memory_mib = 128

[[mounts]]
volume = "web-data"
target = "/data"
"""

JOB = f"""name = "work"
kind = "job"
image = "{IMAGE}"
argv = ["sleep", "infinity"]

[resources]
memory_mib = 128

[job]
retry = "on_failure"
max_attempts = 3
"""


def main():
    parser = suite_parser(__doc__, release=built_release(workspace_version()))
    args = parser.parse_args()

    def requires():
        if not args.release.is_file():
            return "no release in dist/; run just release"
        return missing(1)

    with suite(args, requires=requires) as report:
        hosts = Hosts(report.root, report.directory, 1)
        report.defer(hosts.stop)
        hosts.boot()
        [host] = hosts.all
        with tarfile.open(args.release) as release:
            directory = release.next().name.split("/")[0]
        with args.release.open("rb") as archive:
            host.ssh("tar -xz", stdin=archive)
        host.ssh(f"sudo {directory}/bin/capsid install")
        report.defer(hosts.collect)

        def capsid(*arguments, check=True):
            return host.ssh(f"sudo capsid {' '.join(arguments)}", check=check)

        def answer(*arguments):
            return json.loads(capsid("--json", *arguments).stdout)

        def instance(workload):
            """The ID of what a workload runs, or None."""
            shown = answer("workload", "inspect", workload)["instance"]
            return shown["id"] if shown else None

        def runs_attempt(number):
            job = answer("workload", "inspect", "work")["job"]
            return job["attempts"] == number and job["state"]["kind"] == "watching"

        def attempts():
            return {row["id"]: row["attempt"] for row in answer("ps")}

        def deploy(manifest, name):
            host.ssh(f"cat > {name}.toml", input=manifest)
            capsid("deploy", f"{name}.toml", "--detach")

        def in_web(command):
            """What a command prints in the service's replica, or None."""
            replica = instance("web")
            if replica is None:
                return None
            run = ("exec", replica, "--", "sh", "-c", f"'{command}'")
            done = capsid(*run, check=False)
            return done.stdout if done.returncode == 0 else None

        def settled(what, description):
            wait_until(what, SETTLED_SECONDS, 3, description=description)

        def booted(before):
            def another():
                now = host.boot_id()
                return now is not None and now != before

            wait_until(another, BOOT_SECONDS, 3, description="the host to boot")
            settled(
                lambda: capsid("ps", check=False).returncode == 0, "the daemon to start"
            )

        capsid("volume", "create", "web-data", "--size", "64MiB")
        capsid(
            *("run", "-d", "--name", "box", "--memory-mib", "128"),
            *(IMAGE, "--", "sleep", "infinity"),
        )
        capsid("exec", "box", "--", "sh", "-c", "'echo kept > /dev/shm/note'")
        deploy(SERVICE, "web")
        deploy(JOB, "work")
        settled(lambda: in_web("true") is not None, "the service")
        settled(lambda: runs_attempt(1), "the job")

        before = attempts()
        host.ssh("sudo systemctl restart capsid")
        settled(
            lambda: capsid("ps", check=False).returncode == 0, "the daemon to restart"
        )
        assert attempts() == before
        assert in_web("cat /data/stops") is None
        report.check("a restart of the daemon disturbs nothing")

        before = host.boot_id()
        host.ssh("sudo systemctl reboot", check=False)
        booted(before)
        settled(
            lambda: (
                capsid("exec", "box", "--", "cat", "/dev/shm/note", check=False).stdout
                == "kept\n"
            ),
            "the sandbox to wake",
        )
        report.check("a sandbox has its memory after a reboot")

        settled(lambda: in_web("true") is not None, "the service to start again")
        stops = in_web("cat /data/stops")
        report.check(
            "a service ran its hook before the reboot, and runs again after it",
            stops is not None and len(stops.splitlines()) == 1,
        )

        settled(lambda: runs_attempt(2), "the job to run again")
        report.check("a job that the reboot interrupted runs again")

        host.ssh("sync")
        before = host.boot_id()
        host.stop()
        host.power_on()
        booted(before)
        settled(lambda: in_web("true") is not None, "the service to start again")
        assert len(in_web("cat /data/stops").splitlines()) == 1
        box = answer("inspect", "box")
        report["box"] = box
        report.check(
            "after a power cut the service runs again, and a sandbox without a "
            "restart policy says that it was interrupted",
            "interrupted" in json.dumps(box["observed"]),
        )
        report.succeed()


if __name__ == "__main__":
    main()
