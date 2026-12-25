#!/usr/bin/env python3
"""Read the results runs post back."""

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from node_observer import NodeObserver

RESOURCES = ["--memory-mib", "128", "--writable-mib", "64", "--egress", "none"]
SHELL = ["--entrypoint", "/bin/busybox", "hello", "--", "sh", "-c"]
# The guest gateway binds shortly after boot, so a fast process retries.
POST = (
    "for i in $(/bin/busybox seq 40); do /bin/busybox wget -q -O /dev/null "
    "--post-file={source} http://127.0.0.1:7377/v1/result && exit 0; "
    "/bin/busybox sleep 0.25; done; exit 9"
)


def main():
    args = suite_parser(__doc__, "capsid", "assets", "layout").parse_args()
    with suite(args) as report:
        session = CliSession(args.capsid, report.state(), report.directory, args.assets)
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        session.start()
        session.import_image(args.layout, "hello")

        session.command(
            "run",
            "--name",
            "poster",
            *RESOURCES,
            *SHELL,
            "printf 'answer 42' > /tmp/out; " + POST.format(source="/tmp/out"),
        )
        posted = session.execute("result", "poster")
        report.check(
            "a run posts a result that outlives its process",
            posted.stdout == "answer 42",
        )
        report.succeed()


if __name__ == "__main__":
    main()
