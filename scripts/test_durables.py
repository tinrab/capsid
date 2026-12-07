#!/usr/bin/env python3
"""Durable sandboxes in real Firecracker guests, driven through the CLI.

The suite builds a Python template, creates the counter class from
`examples/durable/counter.toml` with a short idle time, and checks that each
key keeps its own state on its own volume, that an idle sandbox stops and the
next request starts it with its state, that a class update replaces a stopped
sandbox and keeps its volume, that concurrent first requests to one key make
one sandbox, and that removal takes the instance and the volume.
A second class checkpoints idle sandboxes, and the suite checks that they
resume with their memory and their volume, several at once, and that removal
discards the checkpoint.
"""

import concurrent.futures
import shutil
import sys
from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_process import terminal
from acceptance_report import Report
from cli_session import CliSession
from host_prerequisites import block, prerequisites

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

EXAMPLE = REPO / "examples/durable/counter.toml"
IDLE_MS = 4000


def kind(value):
    return value.get("kind") if isinstance(value, dict) else value


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cdu", default_dir="/var/tmp"))
    session = CliSession(
        args.capsid.resolve(),
        root,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    report = Report(output, capsid=session.capsid, image=args.image)
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=4)

    def check(name, condition=True):
        assert condition, name
        report.checked(name)

    def definition(name, *, greeting=None, resume=False):
        text = EXAMPLE.read_text()
        text = text.replace("idle_ms = 30000", f"idle_ms = {IDLE_MS}")
        extra = "ready_timeout_ms = 180000\n"
        if greeting:
            extra += f'environment = {{ GREETING = "{greeting}" }}\n'
        if resume:
            text = text.replace('name = "counter"', 'name = "resume"')
            extra += 'idle = "checkpoint"\n'
        text = text.replace('egress = "none"\n', f'egress = "none"\n{extra}')
        path = root / name
        path.write_text(text)
        return path

    def fetch(key, path="/count", *, class_name="counter"):
        return session.command(
            "durable", "fetch", f"{class_name}/{key}", path, timeout=240
        ).strip()

    def inspect(key, *, class_name="counter"):
        return session.json("durable", "inspect", f"{class_name}/{key}")

    def state(key, *, class_name="counter"):
        return inspect(key, class_name=class_name)["durable"]["state"]

    def stopped(key, *, class_name="counter"):
        return session.wait(
            lambda: state(key, class_name=class_name) == "stopped", timeout=120
        )

    def checkpoint_state(identifier):
        return kind(session.json("checkpoint", "inspect", identifier)["state"])

    def volumes():
        return {
            volume["spec"]["name"]: kind(volume["state"])
            for volume in session.json("volume", "ls")
            if kind(volume["state"]) != "removed"
        }

    try:
        session.start()
        session.command("pull", args.image, timeout=900)
        session.wait(lambda: terminal(root, ["preparations"]), timeout=60)
        session.command(
            "run",
            "-d",
            "--name",
            "python-base",
            "--writable-mib",
            256,
            "--egress",
            "none",
            args.image,
            "--pull",
            "never",
            "--",
            "sleep",
            "infinity",
            timeout=180,
        )
        session.command("stop", "python-base", timeout=120)
        session.json(
            "template", "create", "python", "--from", "python-base", timeout=180
        )
        session.wait(
            lambda: (
                kind(session.json("template", "inspect", "python")["state"]) == "ready"
            ),
            timeout=120,
        )

        created = session.json("durable", "class", "create", definition("counter.toml"))
        check("a class is created from the example", created["revision"] == 1)

        check("the first request creates the sandbox", fetch("room-1") == "1")
        first = inspect("room-1")
        check(
            "the second request reaches the same sandbox with its state",
            fetch("room-1") == "2"
            and inspect("room-1")["instance"]["id"] == first["instance"]["id"],
        )
        check("another key has its own state", fetch("room-2") == "1")
        check(
            "each key owns a volume named for its instance",
            {first["durable"]["instance_name"]} <= set(volumes()),
        )

        stopped("room-1")
        check(
            "an idle sandbox stops its instance",
            kind(session.inspect(first["durable"]["instance_name"])["observed"])
            == "stopped",
        )
        check("the next request starts it with its state", fetch("room-1") == "3")
        woken = inspect("room-1")
        check(
            "a restart from idle keeps the instance",
            woken["instance"]["id"] == first["instance"]["id"]
            and woken["durable"]["generation"] == 1
            and woken["durable"]["cycle"] == 1,
        )

        updated = session.json(
            "durable",
            "class",
            "update",
            "counter",
            definition("counter-v2.toml", greeting="v2"),
        )
        check("an update makes a new revision", updated["revision"] == 2)
        check(
            "a running sandbox keeps its revision until it stops",
            fetch("room-1", "/greeting") == ""
            and inspect("room-1")["durable"]["revision"] == 1,
        )
        stopped("room-1")
        check(
            "a stopped sandbox starts on the new revision",
            fetch("room-1", "/greeting") == "v2",
        )
        replaced = inspect("room-1")
        check(
            "the replacement keeps the volume and moves the generation",
            fetch("room-1") == "4"
            and replaced["durable"]["revision"] == 2
            and replaced["durable"]["generation"] == 2
            and replaced["durable"]["volume"] == first["durable"]["volume"]
            and replaced["instance"]["id"] != first["instance"]["id"],
        )

        counts = sorted(pool.map(lambda _: int(fetch("room-3")), range(4)))
        rooms = [
            entry
            for entry in session.json("durable", "ls", "counter")
            if entry["key"] == "room-3"
        ]
        check(
            "concurrent first requests to one key reach one sandbox",
            counts == [1, 2, 3, 4] and len(rooms) == 1,
        )

        session.refused(
            "durable", "class", "rm", "counter", contains="remove them first"
        )
        removed_name = first["durable"]["instance_name"]
        session.json("durable", "rm", "counter/room-1")
        session.wait(
            lambda: all(
                entry["key"] != "room-1"
                for entry in session.json("durable", "ls", "counter")
            ),
            timeout=120,
        )
        check(
            "removal takes the instance and the volume",
            removed_name not in volumes()
            and all(
                instance["spec"]["name"] != removed_name
                for instance in session.json("ps")
            ),
        )
        check("a removed key starts fresh", fetch("room-1") == "1")

        for key in ["room-1", "room-2", "room-3"]:
            session.json("durable", "rm", f"counter/{key}")
        session.wait(
            lambda: session.json("durable", "ls", "counter") == [], timeout=180
        )
        session.json("durable", "class", "rm", "counter")
        check(
            "a class without sandboxes is removed",
            session.json("durable", "class", "ls") == [],
        )

        session.json(
            "durable", "class", "create", definition("resume.toml", resume=True)
        )
        keys = ["room-1", "room-2"]
        for key in keys:
            fetch(key, "/hits", class_name="resume")
            fetch(key, class_name="resume")
        before = {key: inspect(key, class_name="resume") for key in keys}
        for key in keys:
            stopped(key, class_name="resume")
        checkpoints = {
            key: inspect(key, class_name="resume")["durable"].get("checkpoint")
            for key in keys
        }
        check(
            "every idle sandbox of a checkpoint class is captured",
            all(checkpoints.values())
            and all(
                session.wait(
                    lambda identifier=identifier: (
                        checkpoint_state(identifier) == "ready"
                    ),
                    timeout=120,
                )
                for identifier in checkpoints.values()
            ),
        )
        check(
            "a checkpointed sandbox resumes with its memory and its volume",
            fetch("room-1", "/hits", class_name="resume") == "2"
            and fetch("room-1", class_name="resume") == "2",
        )
        resumed = inspect("room-1", class_name="resume")
        check(
            "a resume keeps the instance and discards the used checkpoint",
            resumed["instance"]["id"] == before["room-1"]["instance"]["id"]
            and session.wait(
                lambda: checkpoint_state(checkpoints["room-1"]) == "deleted",
                timeout=120,
            )
            and "checkpoint_error" not in resumed["durable"],
        )
        stopped("room-1", class_name="resume")
        check(
            "a resumed sandbox is checkpointed again when idle",
            fetch("room-1", "/hits", class_name="resume") == "3",
        )

        session.refused(
            "checkpoint",
            "fork",
            checkpoints["room-2"],
            "--name",
            "copy",
            contains="only into its own sandbox",
        )
        removed_name = before["room-2"]["durable"]["instance_name"]
        session.json("durable", "rm", "resume/room-2")
        session.wait(
            lambda: all(
                entry["key"] != "room-2"
                for entry in session.json("durable", "ls", "resume")
            ),
            timeout=180,
        )
        check(
            "removing a checkpointed sandbox discards its checkpoint",
            checkpoint_state(checkpoints["room-2"]) == "deleted"
            and removed_name not in volumes(),
        )
        session.json("durable", "rm", "resume/room-1")
        session.wait(lambda: session.json("durable", "ls", "resume") == [], timeout=180)
        session.json("durable", "class", "rm", "resume")
        session.command("rm", "python-base", timeout=60)
        session.wait(lambda: session.json("ps") == [], timeout=120)
        session.wait(lambda: terminal(root), timeout=60)
        check("no instance or volume outlives its sandbox", volumes() == {})
        report.succeed()
    finally:
        pool.shutdown(wait=False, cancel_futures=True)
        session.stop_daemon()
        report.save()
        if report.passed:
            shutil.rmtree(root)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
