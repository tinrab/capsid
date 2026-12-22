#!/usr/bin/env python3
"""Kill supervisors at each step of a network's setup and cleanup, and check that
the worker finishes the cleanup and leaves alone what isn't its own."""

import errno
import json
import socket
import subprocess
import uuid

from acceptance_arguments import suite_parser
from acceptance_network import command, reenter_namespace
from acceptance_process import journal, kill, process, stop
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, require_fault_injection
from host_prerequisites import jailed

SETUP = (
    "network_reserved",
    "network_namespace",
    "network_link_private",
    "network_link_tagged",
    "network_link_created",
    "network_node_policy",
    "network_instance_policy",
    "network_dns_ready",
)
CLEANUP = (
    "network_dns_stopped",
    "network_link_deleted",
    "network_conntrack_deleted",
    "network_table_deleted",
)
# The points at which the node has the attempt's interface.
LINKED = (*SETUP[4:], CLEANUP[0])
# A confined attempt has no veth or table on the node; its uplink is a pasta
# that the supervisor starts before it leaves the node's namespaces.
CONFINED_SETUP = (
    "network_reserved",
    "network_namespace",
    "network_uplink_ready",
    "network_instance_policy",
    "network_dns_ready",
)
CONFINED_CLEANUP = ("network_dns_stopped",)
ENDED = {"kind": "code", "value": 0}


def links():
    return json.loads(command("ip", "-json", "link"))


def table(name):
    return json.loads(command("nft", "-json", "list", "table", "inet", name))


def tables():
    listed = json.loads(command("nft", "-json", "list", "tables"))["nftables"]
    return [row["table"]["name"] for row in listed if "table" in row]


def add_table(name, witness):
    command(
        *("nft", "-f", "-"),
        input=f'table inet {name} {{ comment "of the suite"; counter witness {{ {witness} }}\n}}\n',
    )


def slot_free(lease):
    """Whether the subnet that a jailed attempt reserved is free."""
    with socket.socket(socket.AF_UNIX) as reserve:
        try:
            reserve.bind(f"\0capsid-egress-slot-{lease['slot']}")
        except OSError as error:
            assert error.errno == errno.EADDRINUSE, error
            return False
    return True


class Attempt:
    """An instance whose supervisor waits at the fault point `point`."""

    def __init__(self, lab, name, point, argv):
        self.session = session = lab.session
        self.name = name
        self.launch = (
            *("run", "-d", "--name", name, "--request-id", uuid.uuid4()),
            *("--memory-mib", 128, "--writable-mib", 64, "--egress", "public"),
            *("--entrypoint", "/bin/busybox", "hello", "--", *argv),
        )
        self.flag = session.pause(point)
        with (lab.report.directory / f"client-{name}.log").open("wb") as log:
            self.client = subprocess.Popen(
                [session.capsid, "--socket", session.socket_path]
                + [str(argument) for argument in self.launch],
                stdout=log,
                stderr=log,
            )
        lab.report.defer(stop, self.client)
        session.reached(self.flag, 15)
        reached = json.loads(self.flag.with_suffix(".reached").read_text())
        self.instance = session.inspect(name)
        self.id = self.instance["attempt"]
        self.directory = lab.root / "attempts" / self.id
        self.status = self.record("status")
        self.interface = "ce" + self.id.replace("-", "")[:12]
        self.table = "capsid_" + self.id.replace("-", "")
        assert reached["attempt"] == self.id
        assert reached["process"] == self.status["supervisor"]

    def record(self, name):
        return json.loads((self.directory / f"{name}.json").read_bytes())

    def link(self):
        """The attempt's interface on the node, or None."""
        found = [link for link in links() if link["ifname"] == self.interface]
        return found[0] if found else None

    def observed(self):
        return self.session.inspect(self.name)["observed"]

    def kill_supervisor(self):
        assert kill(self.status["supervisor"])
        self.flag.unlink()
        self.session.wait(lambda: not process(self.status["supervisor"]))

    def journal(self):
        # The first of two answers may come from before a reconciliation that is
        # under way.
        self.session.command("ps")
        self.session.command("ps")
        return journal(self.session.root, self.id)

    def ask_to_stop(self):
        self.session.request(
            "POST",
            f"/v1/instances/{self.name}/stop",
            {"request_id": str(uuid.uuid4())},
        )

    def stopped(self):
        self.session.wait(lambda: self.observed()["kind"] == "stopped")

    def remove(self):
        self.session.command("rm", self.name)
        self.client.wait(timeout=5)
        assert not any(link["ifname"].startswith("ce") for link in links())
        assert not any(name.startswith("capsid_") for name in tables())


class Lab:
    def __init__(self, args, report):
        require_fault_injection(args.capsid)
        self.report = report
        self.root = report.state()
        self.session = CliSession(
            args.capsid, self.root, report.directory, args.assets, default_egress=None
        )
        report.defer(self.session.stop_daemon)
        report.defer(self.session.remove_everything)
        report.defer(self.session.release_faults)
        assert [link["ifname"] for link in links()] == ["lo"]
        command("ip", "link", "set", "lo", "up")
        command("ip", "link", "add", "wan0", "type", "dummy")
        command("ip", "addr", "add", "192.0.2.1/24", "dev", "wan0")
        command("ip", "link", "set", "wan0", "up")
        command("ip", "route", "add", "default", "dev", "wan0")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
        self.session.start()
        self.session.import_image(args.layout, "hello")

    def crash(self, point, setup):
        """The supervisor dies at `point`, during setup or during cleanup."""
        session = self.session
        name = point.replace("_", "-")
        attempt = Attempt(self, name, point, ["sleep", "3600"] if setup else ["true"])
        lease = attempt.record("network")
        helper = lease.get("uplink_helper")
        if jailed():
            link = attempt.link()
            if point in LINKED:
                boot = lease["supervisor"]["boot"]
                assert link["ifalias"] == f"capsid:{boot}:{attempt.id}", link
            else:
                assert link is None, link
            assert not slot_free(lease)
        else:
            # The uplink starts right after the reservation.
            assert "slot" not in lease, lease
            assert (helper is None) == (point == "network_reserved"), lease
        # The daemon answers while the supervisor hangs.
        assert session.health()
        session.command("ps")
        before = attempt.status
        if setup:
            assert before["runtime"]["kind"] == "not_started"
        else:
            assert before["observed"] == {"kind": "stopped", "outcome": ENDED}

        attempt.kill_supervisor()
        saved = attempt.journal()
        if setup:
            retried = session.execute(*attempt.launch, expected=FAILURE, timeout=5)
            assert "creation outcome is unknown" in retried.stderr, retried.stderr
        else:
            assert saved["observed"] == before["observed"], saved
            session.wait(lambda: attempt.observed().get("outcome") == ENDED, 30)
            session.command(*attempt.launch)
        assert session.inspect(name)["attempt"] == attempt.id
        attempt.ask_to_stop()
        attempt.stopped()
        attempt.remove()
        removed = session.inspect(attempt.instance["id"])
        assert removed["observed"]["kind"] == "removed"
        if jailed():
            assert slot_free(lease)
        elif helper is not None:
            # The uplink dies with its supervisor, or the worker collects it.
            session.wait(lambda: not process(helper))
        self.report.check(
            f"a supervisor lost at {point} leaves nothing behind and starts nothing again"
        )

    def cancel(self):
        attempt = Attempt(self, "cancel", "network_dns_ready", ["sleep", "3600"])
        attempt.ask_to_stop()
        self.session.wait((attempt.directory / "stop.json").exists)
        attempt.flag.unlink()
        attempt.stopped()
        assert not (attempt.directory / "vm/api.sock").exists()
        final = attempt.record("status")
        assert final["runtime"] == {"kind": "exited", "code": None}, final
        assert final["observed"] == {"kind": "stopped", "outcome": None}, final
        attempt.remove()
        self.report.check("a stop during the network's setup starts no VM")

    def replaced(self, kind):
        """Something of the suite takes the name of the attempt's interface or
        table, and blocks the cleanup until it goes."""
        attempt = Attempt(self, kind, "network_dns_ready", ["sleep", "3600"])
        attempt.kill_supervisor()
        self.session.wait(lambda: attempt.link() is None)
        if kind == "interface":
            command("ip", "link", "add", attempt.interface, "type", "dummy")
            command("ip", "link", "set", attempt.interface, "alias", "of the suite")
        else:
            command("nft", "delete", "table", "inet", attempt.table)
            add_table(attempt.table, "packets 8 bytes 888;")

        def foreign():
            return attempt.link() if kind == "interface" else table(attempt.table)

        before = foreign()
        attempt.ask_to_stop()
        assert attempt.journal()["cleanup"] == "pending"
        assert attempt.observed()["kind"] == "unknown"
        assert foreign() == before
        if kind == "interface":
            command("ip", "link", "set", attempt.interface, "name", "foreign0")
        else:
            command("nft", "delete", "table", "inet", attempt.table)
        attempt.stopped()
        attempt.remove()
        self.report.check(
            f"the cleanup leaves a foreign {kind} alone and waits until it goes"
        )


def main():
    args = suite_parser(__doc__, "capsid", "assets", "layout").parse_args()
    reenter_namespace()
    with suite(args, jailed=jailed()) as report:
        lab = Lab(args, report)
        add_table("foreign_keep", "packets 7 bytes 777;")
        kept = table("foreign_keep")
        for point in SETUP if jailed() else CONFINED_SETUP:
            lab.crash(point, setup=True)
        for point in CLEANUP if jailed() else CONFINED_CLEANUP:
            lab.crash(point, setup=False)
        lab.cancel()
        # A confined attempt owns nothing on the node that a foreign interface
        # or table could take the place of.
        if jailed():
            lab.replaced("interface")
            lab.replaced("table")
        assert table("foreign_keep") == kept
        report.check("other rules and counters of the host stay as they were")
        report.succeed()


if __name__ == "__main__":
    main()
