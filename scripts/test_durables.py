#!/usr/bin/env python3
"""Durable sandboxes in real Firecracker guests, driven through the CLI.

The suite pulls a Python image, creates the counter class from
`examples/durable/counter.toml` with a short idle time, and checks that each
key keeps its own state on its own volume, that an idle sandbox stops and the
next request starts it with its state, that a class update replaces a stopped
sandbox and keeps its volume, that concurrent first requests to one key make
one sandbox, and that removal takes the instance and the volume.
A second class checkpoints idle sandboxes, and the suite checks that they
resume with their memory and their volume, several at once, and that removal
discards the checkpoint.
The class `notes` from `examples/durable/notes.toml` keeps each key's rows in
SQLite storage that the guest agent serves, without a volume: the suite checks
that its rows come back after the sandbox stops, that a serial class takes one
request at a time where another takes them side by side, that an alarm set
before the sandbox stops starts it again when due and reaches it, and that a
sandbox calls an object of a script class through `/v1/durables`.

With `--cluster`, the daemon is a controller, drained, with three workers that
keep the replicas, and the sandbox of a `notes` key runs on one of the two
that the class's placement labels allow. That worker
is killed; once its lease and the margin pass, the key starts on the other
worker at a newer generation, with every row it had.
"""

import concurrent.futures
import signal
import sys

from acceptance_arguments import suite_parser
from acceptance_process import kill, process, terminal
from acceptance_suite import REPO, suite
from cli_session import CliSession
from cluster_fixture import Cluster, free_endpoint

sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

EXAMPLE = REPO / "examples/durable/counter.toml"
NOTES = REPO / "examples/durable/notes.toml"
IDLE_MS = 4000

# Long enough that the sandbox stops before the alarm is due.
ALARM_DELAY_MS = 20_000

GREETINGS = """name = "greetings"
script = "greeter"
export = "Greeter"
shards = 2
"""

GREETER_SETTINGS = """name = "greeter"
main = "index.js"
"""

GREETER = """export class Greeter {
    constructor(ctx) {
        this.ctx = ctx;
    }

    async fetch(request) {
        const count = (this.ctx.storage.get("count") ?? 0) + 1;
        this.ctx.storage.put("count", count);
        return new Response(`hello ${count}`);
    }
}

export default {
    async fetch() {
        return new Response("ok");
    },
};
"""


def kind(value):
    return value.get("kind") if isinstance(value, dict) else value


def notes(root, image, name, *, serial=False, idle_ms=IDLE_MS, labels=None):
    """The notes example as class `name`, on the suite's image."""
    text = NOTES.read_text()
    text = text.replace('name = "notes"', f'name = "{name}"')
    text = text.replace("idle_ms = 30000", f"idle_ms = {idle_ms}")
    text = text.replace(
        'image = "docker.io/library/python:3.13-slim"', f'image = "{image}"'
    )
    extra = 'ready_timeout_ms = 180000\ndurables = ["greetings"]\n'
    if serial:
        extra += "serial = true\n"
    text = text.replace('egress = "none"\n', f'egress = "none"\n{extra}')
    if labels:
        text += "\n[placement.labels]\n" + "".join(
            f'{key} = "{value}"\n' for key, value in labels.items()
        )
    path = root / f"{name}.toml"
    path.write_text(text)
    return path


def storage_checks(session, report, root, image, pool):
    """Rows, serial requests, alarms, and calls of a class with storage."""

    def fetch(target, path, *arguments):
        result = session.execute(
            "durable", "fetch", target, path, *arguments, expected=None, timeout=240
        )
        return result.stdout.strip() if result.returncode == 0 else None

    def state(target):
        return session.json("durable", "inspect", target)["durable"]["state"]

    definition = root / "greetings.toml"
    definition.write_text(GREETINGS)
    session.json("durable", "class", "create", definition)
    directory = root / "greeter"
    directory.mkdir()
    (directory / "script.toml").write_text(GREETER_SETTINGS)
    (directory / "index.js").write_text(GREETER)
    deployed = session.json(
        "script", "deploy", directory, "--timeout", "300s", timeout=360
    )
    report.check("the script of the called class loads", deployed["state"] == "ready")

    created = session.json("durable", "class", "create", notes(root, image, "notes"))
    report.check(
        "a class with storage gets its shards and keeps no volume",
        created["spec"]["storage_mib"] == 16
        and "volume" not in created["spec"]
        and len(session.json("durable", "shards", "notes")) == 64,
    )
    counts = [fetch("notes/kitchen", "/notes?text=milk", "-X", "POST")]
    counts.append(fetch("notes/kitchen", "/notes?text=eggs", "-X", "POST"))
    report.check(
        "a sandbox writes rows through the guest API",
        counts == ["1", "2"] and fetch("notes/kitchen", "/notes") == "milk,eggs",
    )
    report.check(
        "another key has its own database", fetch("notes/garage", "/notes") == ""
    )
    first = session.json("durable", "inspect", "notes/kitchen")
    session.wait(lambda: state("notes/kitchen") == "stopped", timeout=120)
    report.check(
        "the rows come back after the sandbox stops",
        fetch("notes/kitchen", "/notes") == "milk,eggs"
        and session.json("durable", "inspect", "notes/kitchen")["instance"]["id"]
        == first["instance"]["id"],
    )

    report.check(
        "a sandbox calls an object of a script class its class lists",
        fetch("notes/kitchen", "/call?target=greetings/k1&path=/hello") == "hello 1"
        and fetch("notes/kitchen", "/call?target=greetings/k1&path=/hello")
        == "hello 2",
    )
    report.check(
        "a class the sandbox's class doesn't list is refused",
        fetch("notes/kitchen", "/call?target=notes/garage&path=/notes") is None,
    )

    # Four requests at once: side by side, the peak of requests in the
    # sandbox reaches more than one; a serial class's worker sends one at a
    # time.
    fetch("notes/busy", "/notes")
    peaks = list(pool.map(lambda _: fetch("notes/busy", "/slow"), range(4)))
    session.json("durable", "class", "create", notes(root, image, "queue", serial=True))
    fetch("queue/busy", "/notes")
    serial = list(pool.map(lambda _: fetch("queue/busy", "/slow"), range(4)))
    report["peaks"] = {"notes": peaks, "queue": serial}
    report.check(
        "a serial class's sandbox takes one request at a time",
        all(peak == "1" for peak in serial)
        and max(int(peak or 0) for peak in peaks) > 1,
    )

    # The alarm is due after the sandbox stops; the controller starts it, and
    # its guest agent delivers the alarm, without any request.
    fetch("notes/alarm", "/alarm?in=" + str(ALARM_DELAY_MS), "-X", "POST")
    session.wait(lambda: state("notes/alarm") == "stopped", timeout=120)
    woke = session.wait(
        lambda: state("notes/alarm") in ("starting", "running"),
        timeout=ALARM_DELAY_MS / 1000 + 120,
    )
    report.check(
        "an alarm starts its stopped sandbox and reaches it once",
        woke
        and session.wait(
            lambda: (
                session.json("durable", "inspect", "notes/alarm")["durable"].get(
                    "alarm"
                )
                is None
                and state("notes/alarm") == "stopped"
            ),
            timeout=120,
        )
        and fetch("notes/alarm", "/rang") == "1",
    )

    for target in ("notes/kitchen", "notes/garage", "notes/busy", "notes/alarm"):
        session.json("durable", "rm", target)
    session.json("durable", "rm", "queue/busy")
    for name in ("notes", "queue"):
        session.wait(
            lambda name=name: session.json("durable", "ls", name) == [], timeout=180
        )
        session.json("durable", "class", "rm", name)
    session.json("durable", "class", "rm", "greetings")
    session.json("script", "rm", "greeter")


def cluster_suite(args):
    with suite(args, "cduc", image=args.image) as report:
        root, output = report.root, report.directory
        state = root / "state"
        state.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            state,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
        )
        cluster = Cluster(report, session, 3, cpus=None)

        @report.defer
        def diagnose():
            if report.passed or session.daemon is None or session.daemon.poll():
                return
            for key, argv in (
                ("shards", ("durable", "shards", "notes")),
                ("durables", ("durable", "ls", "notes")),
                ("nodes", ("cluster", "nodes")),
                ("instances", ("--all-projects", "ps")),
            ):
                result = session.execute(*argv, expected=None)
                report[key] = result.stdout + result.stderr

        def fetch(path, *arguments, timeout=240):
            result = session.execute(
                "durable",
                "fetch",
                "notes/kitchen",
                path,
                *arguments,
                expected=None,
                timeout=timeout,
            )
            return result.stdout.strip() if result.returncode == 0 else None

        def kill_worker(index):
            """End the worker and everything it ran at once, as when its host is lost."""
            daemon = cluster.workers[index].daemon
            if daemon.poll() is None:
                daemon.send_signal(signal.SIGKILL)
                daemon.wait(timeout=15)
            identities = cluster.observers[index + 1].identities
            for identity in list(identities.values()):
                kill(identity)
            session.wait(
                lambda: not any(process(identity) for identity in identities.values()),
                timeout=30,
            )

        session.start()
        session.command("pull", args.image, timeout=900)
        session.wait(lambda: terminal(state, ["preparations"]), timeout=60)
        session.command("cluster", "init", "--endpoint", free_endpoint())
        nodes = [cluster.join(index) for index in range(3)]
        for index in range(3):
            cluster.start(index, ["pool=durables"] if index < 2 else [])
        # The controller's own worker has no ingress that the others reach,
        # so it drains, and keeps no replica.
        controller = next(
            node["id"]
            for node in session.json("cluster", "nodes")
            if node["id"] not in nodes
        )
        session.command("cluster", "drain", controller, "--timeout", "1s", "-d")

        session.json(
            "durable",
            "class",
            "create",
            notes(
                root,
                args.image,
                "notes",
                idle_ms=600_000,
                labels={"pool": "durables"},
            ),
        )

        def replicated():
            current = session.json("durable", "shards", "notes")
            return (
                current
                if all(
                    sorted(shard.get("replicas", [])) == sorted(nodes)
                    and not shard.get("previous")
                    for shard in current
                )
                else None
            )

        session.wait(replicated, timeout=120)
        written = [
            fetch(f"/notes?text=row{index}", "-X", "POST") for index in range(1, 4)
        ]
        before = session.json("durable", "inspect", "notes/kitchen")
        worker = before["instance"]["worker"]
        report.check(
            "the key's sandbox writes its rows on one of the labelled workers",
            written == ["1", "2", "3"] and worker in nodes[:2],
        )

        kill_worker(nodes.index(worker))

        def moved():
            current = session.json("durable", "inspect", "notes/kitchen")
            instance = current.get("instance") or {}
            return (
                current
                if instance.get("worker") not in (None, worker)
                and current["durable"]["generation"] > before["durable"]["generation"]
                and current["durable"]["state"] == "running"
                else None
            )

        after = session.wait(moved, timeout=400)
        report.check(
            "the key starts on the other worker at a newer generation",
            after["instance"]["worker"] in nodes[:2]
            and after["instance"]["worker"] != worker,
        )
        rows = session.wait(lambda: fetch("/notes", timeout=60), timeout=300)
        report["rows"] = rows
        report.check(
            "every row the old sandbox wrote is there",
            rows == "row1,row2,row3",
        )
        report.check(
            "the new sandbox writes on",
            fetch("/notes?text=row4", "-X", "POST") == "4",
        )
        session.execute("durable", "rm", "notes/kitchen", expected=None)
        report.succeed()


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    parser.add_argument(
        "--cluster",
        action="store_true",
        help="run a controller and two workers, and lose the worker of a key with storage",
    )
    args = parser.parse_args()
    if args.cluster:
        cluster_suite(args)
        return
    with suite(args, "cdu", image=args.image) as report:
        root = report.root
        session = CliSession(
            args.capsid.resolve(),
            root,
            report.directory,
            args.diagnostic_unjailed,
            args.assets.resolve(),
        )
        report.defer(session.stop_daemon)

        # Supervisors outlive the daemon, so stop what the suite left running.
        @report.defer
        def stop_instances():
            if session.daemon is None or session.daemon.poll() is not None:
                return
            for instance in session.json("--all-projects", "ps", expected=None) or []:
                session.execute(
                    "--all-projects", "stop", instance["id"], expected=None, timeout=120
                )

        pool = concurrent.futures.ThreadPoolExecutor(max_workers=4)
        report.defer(pool.shutdown, wait=False, cancel_futures=True)

        def definition(name, *, greeting=None, resume=False):
            text = EXAMPLE.read_text()
            text = text.replace("idle_ms = 30000", f"idle_ms = {IDLE_MS}")
            text = text.replace(
                'image = "docker.io/library/python:3.13-slim"',
                f'image = "{args.image}"',
            )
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

        session.start()
        session.command("pull", args.image, timeout=900)
        session.wait(lambda: terminal(root, ["preparations"]), timeout=60)

        created = session.json("durable", "class", "create", definition("counter.toml"))
        report.check("a class is created from the example", created["revision"] == 1)

        report.check("the first request creates the sandbox", fetch("room-1") == "1")
        first = inspect("room-1")
        report.check(
            "the second request reaches the same sandbox with its state",
            fetch("room-1") == "2"
            and inspect("room-1")["instance"]["id"] == first["instance"]["id"],
        )
        report.check("another key has its own state", fetch("room-2") == "1")
        report.check(
            "each key owns a volume named for its instance",
            {first["durable"]["instance_name"]} <= set(volumes()),
        )

        stopped("room-1")
        report.check(
            "an idle sandbox stops its instance",
            kind(session.inspect(first["durable"]["instance_name"])["observed"])
            == "stopped",
        )
        report.check(
            "the next request starts it with its state", fetch("room-1") == "3"
        )
        woken = inspect("room-1")
        report.check(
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
        report.check("an update makes a new revision", updated["revision"] == 2)
        report.check(
            "a running sandbox keeps its revision until it stops",
            fetch("room-1", "/greeting") == ""
            and inspect("room-1")["durable"]["revision"] == 1,
        )
        stopped("room-1")
        report.check(
            "a stopped sandbox starts on the new revision",
            fetch("room-1", "/greeting") == "v2",
        )
        replaced = inspect("room-1")
        report.check(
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
        report.check(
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
        report.check(
            "removal takes the instance and the volume",
            removed_name not in volumes()
            and all(
                instance["spec"]["name"] != removed_name
                for instance in session.json("ps")
            ),
        )
        report.check("a removed key starts fresh", fetch("room-1") == "1")

        for key in ["room-1", "room-2", "room-3"]:
            session.json("durable", "rm", f"counter/{key}")
        session.wait(
            lambda: session.json("durable", "ls", "counter") == [], timeout=180
        )
        session.json("durable", "class", "rm", "counter")
        report.check(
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
        report.check(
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
        report.check(
            "a checkpointed sandbox resumes with its memory and its volume",
            fetch("room-1", "/hits", class_name="resume") == "2"
            and fetch("room-1", class_name="resume") == "2",
        )
        resumed = inspect("room-1", class_name="resume")
        report.check(
            "a resume keeps the instance and discards the used checkpoint",
            resumed["instance"]["id"] == before["room-1"]["instance"]["id"]
            and session.wait(
                lambda: checkpoint_state(checkpoints["room-1"]) == "deleted",
                timeout=120,
            )
            and "checkpoint_error" not in resumed["durable"],
        )
        stopped("room-1", class_name="resume")

        # A fetch during the idle capture is refused, so wait until it is done.
        def recaptured():
            identifier = inspect("room-1", class_name="resume")["durable"].get(
                "checkpoint"
            )
            return identifier is not None and checkpoint_state(identifier) == "ready"

        session.wait(recaptured, timeout=120, description="the idle checkpoint")
        report.check(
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
        report.check(
            "removing a checkpointed sandbox discards its checkpoint",
            checkpoint_state(checkpoints["room-2"]) == "deleted"
            and removed_name not in volumes(),
        )
        session.json("durable", "rm", "resume/room-1")
        session.wait(lambda: session.json("durable", "ls", "resume") == [], timeout=180)
        session.json("durable", "class", "rm", "resume")

        storage_checks(session, report, root, args.image, pool)
        session.wait(lambda: session.json("ps") == [], timeout=180)
        session.wait(lambda: terminal(root), timeout=60)
        report.check("no instance or volume outlives its sandbox", volumes() == {})
        report.succeed()


if __name__ == "__main__":
    main()
