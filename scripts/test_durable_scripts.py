#!/usr/bin/env python3
"""Durable scripts: objects of a script-backed class, stored on the worker.

The suite runs one daemon that is its own controller and worker, pushes the
`capsid-isolate` fixture that `just fixtures` builds as a bundle, and runs one
script host on the Python image.
It creates the class `counters`, backed by the `Counter` class that the script
`counter` exports, whose objects count requests in SQLite, and whose default
handler sends each request to the object named by the first path segment.
It checks that the host owns every shard, that the count of one key rises
through `capsid script fetch`, that the worker keeps each commit in its copy
of the object's database, that a restart of the host moves the shards to its
new attempt at a new generation and the count goes on from the worker's copy,
that two keys count apart, and that removing the class removes its storage
from the worker.
"""

import hashlib
import json
import sys

from acceptance_arguments import ISOLATE, suite_parser
from acceptance_process import terminal
from acceptance_suite import REPO, suite
from cli_session import CliSession

sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

BUNDLE_PATH = "/opt/capsid-isolate"
HOST = "counter-host"
SHARDS = 4

CLASS = f"""name = "counters"
script = "counter"
export = "Counter"
shards = {SHARDS}
"""

SETTINGS = """name = "counter"
main = "index.js"

[durables]
COUNTERS = "counters"
"""

SOURCE = """export class Counter {
    constructor(ctx) {
        this.ctx = ctx;
        ctx.storage.sql(
            "CREATE TABLE IF NOT EXISTS hits (id INTEGER PRIMARY KEY CHECK (id = 1), count INTEGER NOT NULL)",
        );
    }

    async fetch() {
        this.ctx.storage.sql(
            "INSERT INTO hits VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET count = count + 1",
        );
        return new Response(String(this.get()));
    }

    get() {
        const rows = this.ctx.storage.sql("SELECT count FROM hits WHERE id = 1");
        return rows.length === 0 ? 0 : rows[0].count;
    }
}

export default {
    async fetch(request, env) {
        const [key, method] = new URL(request.url).pathname.slice(1).split("/");
        const counter = env.COUNTERS.get(key);
        if (method === "get") {
            return new Response(String(await counter.get()));
        }
        return counter.fetch(request);
    },
};
"""


def shard_of(key, shards):
    """The shard of a key, as `capsid_model::durable::shard_of` picks it."""
    digest = hashlib.sha256(key.encode()).digest()
    return int.from_bytes(digest[:2], "big") % shards


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "diagnostic-unjailed", isolate=ISOLATE
    )
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    args = parser.parse_args()
    with suite(args, "cds", image=args.image) as report:
        base, output = report.root, report.directory
        root = base / "state"
        root.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
        )
        report.defer(session.stop_daemon)

        # A failed run stops its host, whose supervisor outlives the daemon.
        @report.defer
        def stop_instances():
            if session.daemon is None or session.daemon.poll() is not None:
                return
            for instance in session.json("--all-projects", "ps", expected=None) or []:
                if not report.passed:
                    logs = session.execute(
                        "--all-projects", "logs", instance["id"], expected=None
                    )
                    (output / f"{instance['spec']['name']}.log").write_text(
                        logs.stdout + logs.stderr
                    )
                session.execute(
                    "--all-projects", "stop", instance["id"], expected=None, timeout=120
                )
                session.execute("--all-projects", "rm", instance["id"], expected=None)

        def fetch(path):
            """The count an object answers with, or None when the request failed."""
            result = session.execute(
                "script", "fetch", "counter", path, expected=None, timeout=60
            )
            text = result.stdout.strip()
            return int(text) if result.returncode == 0 and text.isdigit() else None

        def shards():
            return session.json("durable", "shards", "counters")

        def owned_by(attempt):
            current = shards()
            owned = all(
                (shard.get("owner") or {}).get("attempt") == attempt
                for shard in current
            )
            return current if owned else None

        def host_attempt():
            return session.inspect(HOST)["attempt"]

        def stored(class_id, key):
            """The worker's copy of an object: its shard's state, the record of its
            last commit, and its database file."""
            directory = root / "durables" / class_id / str(shard_of(key, SHARDS))
            name = hashlib.sha256(key.encode()).hexdigest()
            state = directory / "state.json"
            record = directory / "objects" / f"{name}.json"
            database = directory / "objects" / f"{name}.db"
            if not (state.exists() and record.exists() and database.exists()):
                return None
            return (
                json.loads(state.read_text()),
                json.loads(record.read_text()),
                database.read_bytes(),
            )

        session.start()
        session.command("pull", args.image, timeout=900)
        session.wait(lambda: terminal(root, ["preparations"]), timeout=60)

        definition = base / "counters.toml"
        definition.write_text(CLASS)
        created = session.json("durable", "class", "create", definition)
        class_id = created["id"]
        report.check(
            "a class backed by a script export is created with its shards",
            created["spec"]["script"] == "counter" and len(shards()) == SHARDS,
        )

        bundle = session.json("bundle", "push", args.isolate.resolve(), timeout=300)
        session.command(
            "run",
            "-d",
            "--name",
            HOST,
            "--script-host",
            "--memory-mib",
            512,
            "--bundle",
            f"{bundle['id']}:{BUNDLE_PATH}",
            args.image,
            "--pull",
            "never",
            "--",
            f"{BUNDLE_PATH}/capsid-isolate",
            "serve",
            "--port",
            8080,
            timeout=180,
        )
        directory = base / "counter"
        directory.mkdir()
        (directory / "script.toml").write_text(SETTINGS)
        (directory / "index.js").write_text(SOURCE)
        deployed = session.json(
            "script", "deploy", directory, "--timeout", "180s", timeout=240
        )
        report.check("the script loads in the host", deployed["state"] == "ready")

        first = session.wait(lambda: owned_by(host_attempt()), timeout=120)
        table = session.command("durable", "shards", "counters")
        host_id = session.inspect(HOST)["id"]
        report.check(
            "the host owns every shard at a first generation",
            all(shard["generation"] >= 1 for shard in first)
            and table.count(host_id) == SHARDS,
        )

        counts = [session.wait(lambda: fetch("/alpha"), timeout=60)]
        counts += [fetch("/alpha") for _ in range(4)]
        report.check(
            "the count of one key rises with each request",
            counts == [1, 2, 3, 4, 5],
        )

        state, record, database = session.wait(
            lambda: stored(class_id, "alpha"), timeout=10
        )
        alpha = shard_of("alpha", SHARDS)
        generation = first[alpha]["generation"]
        # The new database's schema is the object's first commit, and each
        # request makes one more.
        report.check(
            "the worker keeps the object's database with its last commit",
            state["generation"] == generation
            and record["sequence"] >= 1 + len(counts)
            and database.startswith(b"SQLite format 3\x00")
            and len(database) % record["page_size"] == 0,
        )
        sequence = record["sequence"]

        before = host_attempt()
        session.command("stop", HOST, timeout=120)
        session.command("start", HOST, timeout=180)
        after = session.wait(
            lambda: (attempt := host_attempt()) != before and attempt, timeout=60
        )
        moved = session.wait(lambda: owned_by(after), timeout=180)
        report.check(
            "a new attempt of the host owns the shards at a newer generation",
            all(
                new["generation"] > old["generation"]
                for old, new in zip(first, moved, strict=True)
            ),
        )

        resumed = session.wait(lambda: fetch("/alpha"), timeout=120)
        state, record, _ = stored(class_id, "alpha")
        report.check(
            "the count goes on from the worker's copy after the move",
            resumed == 6
            and state["generation"] == moved[alpha]["generation"]
            and record["sequence"] > sequence,
        )

        report.check(
            "two keys count apart",
            fetch("/beta") == 1 and fetch("/beta") == 2 and fetch("/alpha/get") == 6,
        )

        removed = session.json("durable", "class", "rm", "counters")
        report.check("the class is removed", removed["state"] == "removed")
        session.wait(
            lambda: not (root / "durables" / class_id).exists(),
            timeout=60,
            description="the worker deletes the removed class's storage",
        )
        report.check("the worker deletes the storage of the removed class")

        session.command("script", "rm", "counter", timeout=60)
        session.command("stop", HOST, timeout=120)
        session.command("rm", HOST, timeout=60)
        session.wait(lambda: session.json("ps") == [], timeout=120)
        report.succeed()


if __name__ == "__main__":
    main()
