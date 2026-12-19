#!/usr/bin/env python3
"""Durable scripts: objects of a script-backed class, stored on the worker.

The suite runs one daemon that is its own controller and worker.
It creates the class `counters`, backed by the `Counter` class that the script
`counter` exports, whose objects count requests in SQLite, and whose default
handler sends each request to the object named by the first path segment.
The class brings up the project's script host, which Capsid runs.
It checks that the host owns every shard, that the count of one key rises
through `capsid script fetch`, that the worker keeps each commit in its copy
of the object's database, that a new host replica after a change of the
host's settings takes the shards at a new generation and the count goes on
from the worker's copy, and that two keys count apart.
`capsid durable inspect` reports a key's stored copy from its host, and each
shard's move to the new replica is a `durable_shard` event.
A second replica then takes half of the shards once they have settled, and
the default handler on either replica reaches objects on both through `env`.
An edge route with `--durable` reaches objects from outside, by path and by
header, and `capsid durable fetch` reaches them through the API.
An alarm set before the host's replica is replaced runs once, after it was
due, on the host that took the shards, which learned it from the worker's
index. `capsid durable rm` deletes one key's storage, whose count starts again.
The hosts' meter reports count the requests as `durable_requests`, and
`capsid script logs --durable` prints only one object's records.
Two WebSocket clients join a room of the class `rooms` through an edge route;
the room's object sleeps after its idle time while their sockets stay open,
and the next message wakes a new instance that reads each socket's attachment.
Removing that class closes a socket still open with 1012, since its host no
longer owns the shard.
Last, removing the class removes its storage from the worker, and the host
goes with the class and the script.

With `--cluster`, the suite runs a controller and three workers instead. Each
shard keeps a replica on every worker, and a commit is acknowledged at two.
A client increments one key while the worker of its shard's owner is killed;
the shard moves to the host on another worker at a newer generation once the
lost worker's lease and the margin have passed, and every count the client
saw stays: the counts it saw rise without a repeat, and the next one follows
the highest. The lost worker, started again, keeps no copy at the old
generation. Before that, an object on one worker passes on the events of an
object on another while that one still writes them.
"""

import hashlib
import http.client
import json
import subprocess
import threading
import time

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import suite
from acceptance_websocket import Closed, Refused, WebSocket
from cli_session import CliSession
from cluster_fixture import Cluster, free_endpoint

SHARDS = 4

CLASS = f"""name = "counters"
script = "counter"
export = "Counter"
shards = {SHARDS}
"""

# Long enough that the host's replica is replaced before the alarm is due.
ALARM_DELAY_MS = 180_000

ROOMS = f"""name = "rooms"
script = "counter"
export = "Room"
shards = {SHARDS}
idle_ms = 1000
"""

SETTINGS = """name = "counter"
main = "index.js"

[durables]
COUNTERS = "counters"
"""

SOURCE = """export class Counter {
    constructor(ctx, env) {
        this.ctx = ctx;
        this.env = env;
        ctx.storage.sql(
            "CREATE TABLE IF NOT EXISTS hits (id INTEGER PRIMARY KEY CHECK (id = 1), count INTEGER NOT NULL)",
        );
    }

    async fetch(request) {
        const url = new URL(request.url);
        if (url.pathname.endsWith("/alarm")) {
            const at = Date.now() + Number(url.searchParams.get("in"));
            this.ctx.alarm.set(at);
            return new Response(String(at));
        }
        if (url.pathname === "/events") return new Response(this.events());
        if (url.pathname === "/pass") {
            const other = this.env.COUNTERS.get(url.searchParams.get("from"));
            return other.fetch("http://counter/events");
        }
        this.ctx.storage.sql(
            "INSERT INTO hits VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET count = count + 1",
        );
        return new Response(String(this.get()));
    }

    events() {
        let sent = 0;
        return new ReadableStream({
            pull: async (controller) => {
                if (sent === 4) return controller.close();
                if (sent > 0) await new Promise((resolve) => setTimeout(resolve, 1000));
                this.ctx.storage.put("sent", ++sent);
                controller.enqueue(new TextEncoder().encode(`event ${sent}\\n`));
            },
        });
    }

    async alarm(info) {
        const runs = this.ctx.storage.get("rang") ?? [];
        runs.push({ at: Date.now(), retry: info.retryCount });
        this.ctx.storage.put("rang", runs);
    }

    get() {
        const rows = this.ctx.storage.sql("SELECT count FROM hits WHERE id = 1");
        return rows.length === 0 ? 0 : rows[0].count;
    }

    rang() {
        return this.ctx.storage.get("rang") ?? [];
    }
}

let constructed = 0;

export class Room {
    constructor(ctx) {
        this.ctx = ctx;
        constructed++;
    }

    async fetch(request) {
        const name = new URL(request.url).searchParams.get("name") ?? "anon";
        const { socket, response } = this.ctx.sockets.accept(request, {
            tags: ["member"],
            attachment: { name },
        });
        socket.send(JSON.stringify({ welcome: name, constructed }));
        return response;
    }

    socketMessage(socket, data) {
        const text = JSON.stringify({ from: socket.attachment.name, data, constructed });
        for (const other of this.ctx.sockets.list("member")) other.send(text);
    }

    socketClose(socket, code) {
        const text = JSON.stringify({ left: socket.attachment.name, code });
        for (const other of this.ctx.sockets.list("member")) other.send(text);
    }
}

export default {
    async fetch(request, env) {
        const [key, method] = new URL(request.url).pathname.slice(1).split("/");
        const counter = env.COUNTERS.get(key);
        if (method === "get") {
            return new Response(String(await counter.get()));
        }
        if (method === "rang") {
            return Response.json(await counter.rang());
        }
        return counter.fetch(request);
    },
};
"""


def shard_of(key, shards):
    """The shard of a key, as `capsid_model::durable::shard_of` picks it."""
    digest = hashlib.sha256(key.encode()).digest()
    return int.from_bytes(digest[:2], "big") % shards


def object_files(root, class_id, key):
    """The files of an object on the worker in `root`: its shard's state, the
    record of its last commit, and its database."""
    directory = root / "durables" / class_id / str(shard_of(key, SHARDS))
    name = hashlib.sha256(key.encode()).hexdigest()
    objects = directory / "objects"
    return directory / "state.json", objects / f"{name}.json", objects / f"{name}.db"


def stored_version(root, class_id, key):
    """The generation the worker in `root` accepted for the key's shard, and
    the record of the key's last commit there, or None for each it lacks."""
    state, record, _ = object_files(root, class_id, key)
    return (
        json.loads(state.read_text())["generation"] if state.exists() else None,
        json.loads(record.read_text()) if record.exists() else None,
    )


def cluster_suite(args):
    with suite(args, "cdsc") as report:
        base, output = report.root, report.directory
        root = base / "state"
        root.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.assets.resolve(),
            worker=False,
        )
        cluster = Cluster(report, session, 3, cpus=None)

        @report.defer
        def diagnose():
            if report.passed or session.daemon is None or session.daemon.poll():
                return
            for key, argv in (
                ("shards", ("durable", "shards", "counters")),
                ("nodes", ("cluster", "nodes")),
                ("instances", ("--all-projects", "ps")),
            ):
                result = session.execute(*argv, expected=None)
                report[key] = result.stdout + result.stderr

        def shards():
            return session.json("durable", "shards", "counters")

        def durable_fetch(path, timeout=30):
            """The count the object answers, or None when the request failed."""
            result = session.execute(
                "durable", "fetch", f"counters/{path}", expected=None, timeout=timeout
            )
            text = result.stdout.strip()
            return int(text) if result.returncode == 0 and text.isdigit() else None

        session.start()
        session.command("cluster", "init", "--endpoint", free_endpoint())
        nodes = [cluster.join(index) for index in range(3)]
        for index in range(3):
            cluster.start(index)

        definition = base / "counters.toml"
        definition.write_text(CLASS)
        class_id = session.json("durable", "class", "create", definition)["id"]
        directory = base / "counter"
        directory.mkdir()
        (directory / "script.toml").write_text(SETTINGS)
        (directory / "index.js").write_text(SOURCE)
        session.json("script", "host", "--replicas", 2, timeout=60)
        deployed = session.json(
            "script", "deploy", directory, "--timeout", "300s", timeout=360
        )
        report.check(
            "the script loads in the hosts that Capsid runs on the workers",
            deployed["state"] == "ready",
        )

        def replicated():
            current = shards()
            whole = all(
                shard.get("owner")
                and sorted(shard.get("replicas", [])) == sorted(nodes)
                and not shard.get("previous")
                for shard in current
            )
            return current if whole else None

        def spread():
            # The host that is ready first owns every shard until the other is.
            current = replicated()
            return (
                current
                if current and len({shard["owner"]["node"] for shard in current}) > 1
                else None
            )

        placed = session.wait(spread, timeout=300)
        alpha = shard_of("alpha", SHARDS)
        before = placed[alpha]
        owner = before["owner"]["node"]
        report.check(
            "every shard has an owner and a replica on each of the three workers",
            before["replicas"][0] == owner,
        )

        counts = [session.wait(lambda: durable_fetch("alpha"), timeout=120)]
        counts += [durable_fetch("alpha") for _ in range(4)]

        def majority_holds():
            sequences = [
                (stored_version(worker.root, class_id, "alpha")[1] or {}).get(
                    "sequence", 0
                )
                for worker in cluster.workers
            ]
            return sum(sequence >= sequences[0] for sequence in sequences) >= 2 and (
                max(sequences) >= len(counts)
            )

        report.check(
            "a commit reaches a majority of the shard's replicas before it is acknowledged",
            counts == [1, 2, 3, 4, 5] and session.wait(majority_holds, timeout=10),
        )

        away = next(
            key
            for key in map("remote-{}".format, range(1000))
            if placed[shard_of(key, SHARDS)]["owner"]["node"] != owner
        )
        session.wait(lambda: durable_fetch(away), timeout=120)
        passing = subprocess.Popen(
            [
                str(session.capsid), "--socket", str(session.socket_path),
                "durable", "fetch", "counters/alpha", f"/pass?from={away}",
            ],
            stdout=subprocess.PIPE,
            text=True,
            env=session.environment,
        )  # fmt: skip
        events = [(time.monotonic(), line.strip()) for line in passing.stdout]
        status = passing.wait(timeout=30)
        report["events"] = events
        report.check(
            "an object passes on the events of one on another worker as they come",
            status == 0
            and [line for _, line in events] == [f"event {n}" for n in range(1, 5)]
            and events[-1][0] - events[0][0] > 2,
        )

        # A client increments the key without pause while the worker of its
        # shard's owner is killed.
        seen, stop, times = list(counts), threading.Event(), {}

        def write():
            while not stop.is_set():
                count = durable_fetch("alpha", timeout=20)
                if count is None:
                    times.setdefault("failed", time.monotonic())
                    time.sleep(0.5)
                else:
                    seen.append(count)
                    if "failed" in times:
                        times.setdefault("resumed", time.monotonic())

        writer = threading.Thread(target=write, daemon=True)
        writer.start()
        session.wait(lambda: len(seen) >= len(counts) + 3, timeout=60)
        lost = nodes.index(owner)
        killed = time.monotonic()
        cluster.kill(lost)
        acknowledged_before = len(seen)

        def moved():
            shard = shards()[alpha]
            current = (shard.get("owner") or {}).get("node")
            return (
                shard
                if current not in (None, owner)
                and shard["generation"] > before["generation"]
                and len(seen) >= acknowledged_before + 5
                else None
            )

        after = session.wait(moved, timeout=300)
        report["failover_seconds"] = round(times.get("resumed", killed) - killed, 1)
        stop.set()
        writer.join(timeout=60)
        report["counts"] = seen
        report.check(
            "the shard moves to a host on another worker at a newer generation",
            after["owner"]["node"] != owner
            and after["generation"] > before["generation"],
        )
        report.check(
            "every count the client saw stays: they rise without a repeat",
            all(
                later > earlier for earlier, later in zip(seen, seen[1:], strict=False)
            ),
        )
        final = durable_fetch("alpha")
        report.check(
            "the next count follows the highest one the client saw",
            final is not None and final > max(seen),
        )

        def settled():
            shard = shards()[alpha]
            return (
                shard
                if owner not in shard.get("replicas", []) and not shard.get("previous")
                else None
            )

        settled_shard = session.wait(settled, timeout=120)
        report.check(
            "the lost worker leaves the shard's replicas once the copy settles",
            len(settled_shard["replicas"]) == 2,
        )

        # The lost worker comes back: it keeps no copy at the old generation,
        # so nothing it still held could be committed there.
        cluster.start(lost)

        def fenced():
            generation, _ = stored_version(
                cluster.workers[lost].root, class_id, "alpha"
            )
            return generation is None or generation > before["generation"]

        session.wait(fenced, timeout=120)
        report.check(
            "the restarted worker no longer accepts the old generation",
        )
        again = session.wait(lambda: durable_fetch("alpha"), timeout=120)
        report.check(
            "the count goes on after the lost worker returns", again == final + 1
        )
        session.execute("durable", "class", "rm", "counters", expected=None)
        session.execute("script", "rm", "counter", expected=None)
        report.succeed()


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument(
        "--cluster",
        action="store_true",
        help="run a controller and three workers, and lose the worker of a shard's owner",
    )
    args = parser.parse_args()
    if args.cluster:
        cluster_suite(args)
        return
    with suite(args, "cds") as report:
        base, output = report.root, report.directory
        root = base / "state"
        root.mkdir(mode=0o700)
        edge = unused_port()
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.assets.resolve(),
            daemon_args=["--edge", f"127.0.0.1:{edge}"],
        )
        report.defer(session.stop_daemon)

        # A failed run removes the class and the script, and so the host,
        # whose supervisor outlives the daemon.
        @report.defer
        def stop_instances():
            if session.daemon is None or session.daemon.poll() is not None:
                return
            for instance in session.json("--all-projects", "ps", expected=None) or []:
                if not report.passed:
                    logs = session.execute(
                        "--all-projects", "logs", instance["id"], expected=None
                    )
                    (output / f"{instance['id']}.log").write_text(
                        logs.stdout + logs.stderr
                    )
            session.execute("durable", "class", "rm", "counters", expected=None)
            session.execute("durable", "class", "rm", "rooms", expected=None)
            session.execute("script", "rm", "counter", expected=None)
            session.wait(
                lambda: session.json("--all-projects", "ps", expected=None) == [],
                timeout=180,
            )

        def fetch_text(path):
            """What the script answers, or None when the request failed."""
            result = session.execute(
                "script", "fetch", "counter", path, expected=None, timeout=60
            )
            return result.stdout.strip() if result.returncode == 0 else None

        def fetch(path):
            """The count an object answers with, or None when the request failed."""
            text = fetch_text(path)
            return int(text) if text is not None and text.isdigit() else None

        def shards():
            return session.json("durable", "shards", "counters")

        def call(host, path, key, headers=None):
            """The status and body of a request through the edge."""
            client = http.client.HTTPConnection("127.0.0.1", edge, timeout=60)
            sent = {"Host": host, "Authorization": f"Bearer {key}", **(headers or {})}
            try:
                client.request("GET", path, headers=sent)
                response = client.getresponse()
                return response.status, response.read().decode().strip()
            finally:
                client.close()

        def counted(host, path, key, headers=None):
            """The count an object answers through the edge, or None."""
            status, text = call(host, path, key, headers)
            return int(text) if status == 200 and text.isdigit() else None

        def durable_fetch(target, *arguments):
            """The count `capsid durable fetch` prints, or None."""
            result = session.execute(
                "durable", "fetch", target, *arguments, expected=None, timeout=60
            )
            text = result.stdout.strip()
            return int(text) if result.returncode == 0 and text.isdigit() else None

        def hosts(*settings):
            """The script host's serving replicas, after changing `settings`."""
            status = session.json("script", "host", *settings, timeout=60)
            return [
                instance
                for instance in status.get("instances", [])
                if instance["observed"].get("application_ready")
            ]

        def owned_by(attempt):
            if attempt is None:
                return None
            current = shards()
            owned = all(
                (shard.get("owner") or {}).get("attempt") == attempt
                for shard in current
            )
            return current if owned else None

        def host_attempt():
            """The attempt of the one replica that serves, or None."""
            serving = hosts()
            return serving[0]["attempt"] if len(serving) == 1 else None

        def stored(class_id, key):
            """The worker's copy of an object: its shard's state, the record of its
            last commit, and its database file."""
            state, record, database = object_files(root, class_id, key)
            if not (state.exists() and record.exists() and database.exists()):
                return None
            return (
                json.loads(state.read_text()),
                json.loads(record.read_text()),
                database.read_bytes(),
            )

        session.start()

        definition = base / "counters.toml"
        definition.write_text(CLASS)
        created = session.json("durable", "class", "create", definition)
        class_id = created["id"]
        report.check(
            "a class backed by a script export is created with its shards",
            created["spec"]["script"] == "counter" and len(shards()) == SHARDS,
        )
        rooms_definition = base / "rooms.toml"
        rooms_definition.write_text(ROOMS)
        session.json("durable", "class", "create", rooms_definition)

        directory = base / "counter"
        directory.mkdir()
        (directory / "script.toml").write_text(SETTINGS)
        (directory / "index.js").write_text(SOURCE)
        deployed = session.json(
            "script", "deploy", directory, "--timeout", "300s", timeout=360
        )
        report.check(
            "the script loads in the host that Capsid runs for the class",
            deployed["state"] == "ready",
        )

        first = session.wait(lambda: owned_by(host_attempt()), timeout=120)
        table = session.command("durable", "shards", "counters")
        host_id = hosts()[0]["id"]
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

        inspected = session.json("durable", "inspect", "counters/alpha")
        report["inspect"] = inspected
        report.check(
            "capsid durable inspect asks the key's host about its object without waking it",
            inspected["shard"] == alpha
            and inspected["generation"] == generation
            and inspected["stored"]["bytes"] > 0
            and inspected["stored"]["sequence"] >= sequence
            and inspected["stored"]["generation"] == generation
            and inspected["sockets"] == 0
            and isinstance(inspected["awake"], bool),
        )

        # An alarm is set on the host whose replica is about to be replaced.
        alarm_at = int(
            session.wait(
                lambda: fetch_text("/sleeper/alarm?in=" + str(ALARM_DELAY_MS)),
                timeout=60,
            )
        )

        # A change of the host's settings replaces its replica.
        before = host_attempt()
        hosts("--memory-mib", 640)
        after = session.wait(
            lambda: (attempt := host_attempt()) not in (None, before) and attempt,
            timeout=300,
        )
        moved = session.wait(lambda: owned_by(after), timeout=180)
        moved_at = time.time() * 1000
        host_id = hosts()[0]["id"]
        report.check(
            "a new replica of the host owns the shards at a newer generation",
            all(
                new["generation"] > old["generation"]
                for old, new in zip(first, moved, strict=True)
            ),
        )

        def shard_moves():
            """The events of the shards of `counters` that moved to the new host."""
            moves = [
                detail
                for event in session.json("events", "--kind", "durable_shard")
                if event["name"].startswith("counters/")
                for detail in event["details"]
                if detail["kind"] == "shard_moved"
                and detail["reason"] in ("drain", "failover")
                and detail["to"] == host_id
            ]
            return moves if len(moves) == SHARDS else None

        moves = session.wait(shard_moves, timeout=60)
        report["moves"] = moves
        report.check(
            "each shard's move to the new replica is an event with its reason and generations",
            all(move["generation"] > move["before"] for move in moves),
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

        removed_key = session.json("durable", "rm", "counters/beta")
        report.check(
            "capsid durable rm deletes one key's storage, and its count starts again",
            removed_key == {"class": class_id, "key": "beta"}
            and fetch("/beta") == 1
            and fetch("/alpha/get") == 6,
        )

        # A second replica takes half of the shards once they have stayed 30
        # seconds where they moved last.
        hosts("--replicas", 2)
        second = session.wait(
            lambda: next(
                (instance for instance in hosts() if instance["id"] != host_id), None
            ),
            timeout=300,
        )

        def spread():
            current = shards()
            owners = [(shard.get("owner") or {}).get("instance") for shard in current]
            even = owners.count(host_id) == owners.count(second["id"]) == SHARDS // 2
            return current if even else None

        balanced = session.wait(spread, timeout=180)
        report.check(
            "a new replica takes half of the shards, each at a newer generation",
            all(
                new["generation"] == old["generation"] + 1
                for old, new in zip(moved, balanced, strict=True)
                if new["owner"]["instance"] == second["id"]
            ),
        )

        def key_of(instance):
            """A new key whose shard `instance` owns."""
            for index in range(1000):
                key = f"key-{index}"
                owner = balanced[shard_of(key, SHARDS)]["owner"]["instance"]
                if owner == instance:
                    return key
            raise AssertionError("no key on that host")

        near, far = key_of(host_id), key_of(second["id"])
        # The hosts learn the moves a moment after the leader's table shows
        # them, and a request that writes on the old owner meanwhile fails
        # without counting, so each one is tried until it answers.
        counts = [
            session.wait(lambda path=path: fetch(path), timeout=60)
            for path in (f"/{near}", f"/{far}", f"/{near}", f"/{far}", f"/{far}/get")
        ]
        report.check(
            "a script reaches objects on its own host and on the other through env",
            counts == [1, 1, 2, 2, 2],
        )
        report.check(
            "the count of a key goes on after its shard may have moved",
            fetch("/alpha") == 7,
        )

        api_key = session.json("key", "create", "counters-app")["secret"]
        put = session.json("route", "put", "counters", "--durable", "counters")
        by_header = session.json(
            "route",
            "put",
            "counters-by-header",
            "--durable",
            "counters",
            "--key-header",
            "x-counter",
        )
        # The route reaches the edge a moment after it is put; the count the
        # first answer carries is where this check starts.
        reached = session.wait(
            lambda: counted(put["host"], "/alpha/edge", api_key), timeout=60
        )
        edge_counts = [
            counted(put["host"], "/alpha", api_key),
            counted(put["host"], f"/{far}", api_key),
        ]
        report["edge_counts"] = {"reached": reached, "after": edge_counts}
        report.check(
            "an edge route reaches an object by the first segment of its path",
            reached >= 8 and edge_counts == [reached + 1, 3],
        )
        missing, _ = call(put["host"], "/", api_key)
        report.check("a request without a key is refused", missing == 400)
        by_name = session.wait(
            lambda: counted(by_header["host"], "/", api_key, {"x-counter": near}),
            timeout=60,
        )
        report.check("an edge route reaches an object by a header", by_name == 3)

        report.check(
            "capsid durable fetch reaches the object of a script class",
            durable_fetch("counters/alpha") == 10
            and durable_fetch("counters/alpha", "/again", "-X", "POST", "-d", "x") == 11
            and durable_fetch(f"counters/{far}") == 4,
        )

        def rang():
            text = fetch_text("/sleeper/rang")
            runs = json.loads(text) if text else []
            return runs or None

        remaining = max(0.0, (alarm_at - time.time() * 1000) / 1000)
        runs = session.wait(rang, timeout=remaining + 120)
        report["alarm"] = {"due": alarm_at, "moved": round(moved_at), "runs": runs}
        report.check(
            "an alarm set before the host was replaced runs once, when due, on the new host",
            moved_at < alarm_at
            and len(runs) == 1
            and runs[0]["at"] >= alarm_at
            and runs[0]["retry"] == 0,
        )

        def durable_requests():
            """The requests that reached the project's durables, once the hosts
            reported at least the ones this suite made to alpha."""
            requests = sum(
                total["milli"]
                for total in session.json("usage")
                if total["meter"] == "durable_requests"
            )
            return requests if requests >= 11 * 1000 else None

        # The hosts report their meters once a minute.
        report["durable_requests"] = session.wait(durable_requests, timeout=150)
        report.check("requests to objects count toward the durable_requests meter")

        # A host keeps only its recent output, which polling for the alarm
        # filled, so the object gets a request of its own first.
        session.wait(lambda: fetch("/alpha/get"), timeout=60)
        lines = session.command(
            "script", "logs", "counter", "--durable", "counters/alpha"
        )
        records = [json.loads(line) for line in lines.splitlines() if line.strip()]
        report.check(
            "capsid script logs --durable prints only the records of one object",
            records
            and all(record.get("durable") == "counters/alpha" for record in records),
        )

        rooms = session.json("route", "put", "rooms", "--durable", "rooms")

        def join(name):
            return WebSocket(
                edge,
                f"/lobby?name={name}",
                {"Host": rooms["host"], "Authorization": f"Bearer {api_key}"},
            )

        def joined(name):
            try:
                return join(name)
            except (OSError, Closed, Refused) as error:
                report[f"join_{name}"] = str(error)
                return None

        ana = session.wait(lambda: joined("ana"), timeout=60)
        bob = join("bob")
        welcome = [json.loads(ana.receive()), json.loads(bob.receive())]
        ana.send("hi")
        first = [json.loads(ana.receive()), json.loads(bob.receive())]
        report.check(
            "two clients join a room through an edge route and hear each other",
            [message.get("welcome") for message in welcome] == ["ana", "bob"]
            and all(
                message["from"] == "ana" and message["data"] == "hi"
                for message in first
            ),
        )

        # The room's object sleeps after its idle time; the sockets stay open.
        time.sleep(3)
        bob.send("again")
        second = [json.loads(ana.receive()), json.loads(bob.receive())]
        report["room"] = {"welcome": welcome, "first": first, "second": second}
        report.check(
            "the room sleeps and wakes on the next message, with each socket's attachment",
            all(
                message["from"] == "bob"
                and message["constructed"] > first[0]["constructed"]
                for message in second
            ),
        )
        bob.close()
        left = json.loads(ana.receive())
        report.check(
            "a client that leaves is a close event",
            left == {"left": "bob", "code": 1000},
        )

        session.json("durable", "class", "rm", "rooms")
        try:
            ana.receive()
            code = None
        except Closed as closed:
            code = closed.code
        except OSError:
            code = "dropped"
        report["room_close"] = code
        report.check(
            "a socket whose host no longer owns its durable closes with 1012",
            code == 1012,
        )
        session.command("route", "rm", "rooms")

        removed = session.json("durable", "class", "rm", "counters")
        report.check("the class is removed", removed["state"] == "removed")
        session.wait(
            lambda: not (root / "durables" / class_id).exists(),
            timeout=60,
            description="the worker deletes the removed class's storage",
        )
        report.check("the worker deletes the storage of the removed class")

        session.command("route", "rm", "counters")
        session.command("route", "rm", "counters-by-header")
        session.command("script", "rm", "counter", timeout=60)
        session.wait(lambda: session.json("ps") == [], timeout=180)
        report.check(
            "the host goes with the project's last script and script class",
            "workload" not in session.json("script", "host"),
        )
        report.succeed()


if __name__ == "__main__":
    main()
