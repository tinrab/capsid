"""Sandboxes that reach each other over private networks: PostgreSQL behind a
readiness file, and the probe in `guest/private-network.rs`."""

from cli_session import FAILURE

PROBE = "/app/private-network"
READY = "/var/lib/postgresql/data/.capsid-ready"
# The row that the probe's `serve` and `query` write and read.
ROW = "capsid-private\n"


class PrivateGuests:
    """`api`, the image of the probe, and `postgres` in `session`'s daemon."""

    def __init__(self, session, args):
        self.session = session
        session.import_image(args.layout, "api")
        session.import_image(args.postgres_layout, "postgres")

    def running(self, name):
        """The inspection of `name` once it runs."""

        def inspect():
            instance = self.session.inspect(name)
            assert instance["observed"]["kind"] != "failed", instance
            return instance if instance["observed"]["kind"] == "running" else None

        return self.session.wait(inspect, 90)

    def run(
        self, name, *options, entrypoint, argv, image="api", network="app", egress=None
    ):
        self.session.command(
            *("run", "-d", "--name", name, "--memory-mib", 256),
            *("--writable-mib", 128, "--egress", egress or "none"),
            *(("--network", network) if network else ()),
            *(*options, "--entrypoint", entrypoint, image, "--", *argv),
        )
        return self.running(name)

    def idle(self, name, *options, **choices):
        """A sandbox to run probes in."""
        return self.run(
            name, *options, entrypoint="/bin/sleep", argv=["3600"], **choices
        )

    def program(self, name, *options, argv, **choices):
        """A sandbox that runs the probe as a server."""
        return self.run(name, *options, entrypoint=PROBE, argv=argv, **choices)

    def database(self, *options):
        """`db`, which provides `db:5432` once `set_ready` says so."""
        database = self.run(
            "db",
            *options,
            *("--private-service", "db:5432", "--readiness-file", READY),
            *("-e", "POSTGRES_USER=capsid", "-e", "POSTGRES_DB=capsid"),
            *("-e", "POSTGRES_HOST_AUTH_METHOD=trust"),
            image="postgres",
            entrypoint="/bin/sh",
            argv=[
                "-c",
                "mkdir -p /dev/shm; chmod 1777 /dev/shm;"
                " exec /usr/local/bin/docker-entrypoint.sh postgres",
            ],
        )
        started = "database system is ready to accept connections"
        self.session.wait(lambda: started in self.session.command("logs", "db"), 90)
        return database

    def set_ready(self, ready):
        tool = "/bin/touch" if ready else "/bin/rm"
        self.session.command("exec", "db", "--", tool, READY)
        self.session.wait(
            lambda: (
                bool(self.session.inspect("db")["observed"].get("application_ready"))
                == ready
            ),
            30,
        )

    def probe(self, name, *argv, expected=0):
        return self.session.command("exec", name, "--", PROBE, *argv, expected=expected)

    def refused(self, name, *argv):
        self.probe(name, *argv, expected=1)

    def answered(self, name, address):
        """Whether the server at `address` gives `name` any HTTP response: one
        without its database answers 503."""
        result = self.session.execute(
            "exec", name, "--", PROBE, "http", address, expected=None
        )
        return "HTTP/1.1 " in result.stdout + result.stderr

    def request(self, name, method, path):
        """The status and the body of a request to `api:8080`, whose server says
        what it got."""
        return self.probe(name, "request", method, "api:8080", path).strip()

    def callers(self, gate=(), caller=()):
        """A backend that lists one of its two callers. It runs with the options
        `gate`, and they with the options `caller`."""
        self.session.command("network", "create", "rules", "--service", "gate:8080")
        self.program(
            *("gate", *gate, "--private-service", "gate:8080"),
            *("--allow-caller", "instance/allowed"),
            argv=["serve", "db:5432"],
            network="rules",
        )
        for name in ("allowed", "refused"):
            self.idle(*(name, *caller, "--allow-service", "gate:8080"), network="rules")
        self.session.wait(lambda: self.answered("allowed", "gate:8080"), 90)
        assert not self.answered("refused", "gate:8080")
        refused = self.member("rules", "refused")
        assert refused["connections"][0]["denial"] == "not_a_caller", refused

    def member(self, network, name):
        members = self.session.json("network", "inspect", network)["members"]
        return next(member for member in members if member["name"] == name)

    def remove(self, *names):
        for name in names:
            self.session.command("stop", name)
            self.session.command("rm", name)

    def saturate(self, name):
        """Open as many connections as one replica takes, and one more after."""
        limit = self.session.json("limits")["connections_per_replica"]
        answer = self.probe(name, "saturate", "db:5432", limit)
        assert answer.strip() == f"saturated-and-recovered: {ROW.strip()}", answer

    def remove_all(self, *networks):
        """Remove every instance, then the networks, which members hold."""
        self.session.command("network", "rm", networks[0], expected=FAILURE)
        self.remove(*(instance["id"] for instance in self.session.json("ps")))
        for network in networks:
            self.session.command("network", "rm", network)
