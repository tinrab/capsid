"""The path between a controller and its worker over libp2p, direct or through a relay,
which a case can cut."""

import json
import subprocess

from acceptance_http import unused_port
from proxy_fixture import command, end, wait_for

PROTOCOLS = ["capsid-control-v1", "capsid-bulk-v1", "capsid-data-v1"]
# Tables of nftables, by what they are for.
GUARD = "capsid_restricted_direct_guard"
PARTITION = "capsid_restricted_partition"


def peer(identity, addresses=(), protocols=()):
    return {
        "id": identity,
        "addresses": list(addresses),
        "protocols": list(protocols),
        "gossip": False,
    }


def block(table, *rules):
    """Drop what leaves this namespace and matches one of `rules`."""
    body = "".join(f"{rule} counter drop;\n" for rule in rules)
    subprocess.run(
        ["nft", "-f", "-"],
        input=(
            f"table inet {table} {{\nchain output {{\n"
            f"type filter hook output priority -10; policy accept;\n{body}}}\n}}\n"
        ).encode(),
        check=True,
        capture_output=True,
        timeout=10,
    )


def unblock(table):
    command(["nft", "delete", "table", "inet", table])


class PeerPath:
    def __init__(self, session, root, directory, peers):
        self.session = session
        self.root = root
        self.directory = directory
        self.relayed = peers == "relay"
        self.relay = None
        self.relay_state = root / "relay"
        self.cut = False
        self.guarded = False

    def local(self, *args, check=True):
        result = subprocess.run(
            [self.session.capsid, "--json", "peer", *args],
            capture_output=True,
            timeout=10,
            check=check,
            env=self.session.environment,
        )
        return json.loads(result.stdout) if result.returncode == 0 else None

    def inspect(self, state):
        """What a running peer says of itself."""
        return self.local("inspect", "--state-dir", state)

    def profiles(self, states):
        """Give the controller and the worker in `states` their identities, and return
        the `--peer-config` of each."""
        identities = {
            role: self.local("init", "--state-dir", state / "peer")["peer"]
            for role, state in states.items()
        }
        self.ports = {role: unused_port() for role in states}
        relays, others = [], []
        controller = f"/ip4/127.0.0.1/tcp/{self.ports['controller']}"
        if self.relayed:
            relay, address = self.start_relay(identities.values())
            relays, others = [address], [peer(relay, [address])]
            controller = f"{address}/p2p-circuit"
        known = {
            # The worker dials, so the controller learns its address from it.
            "controller": peer(identities["worker"], protocols=PROTOCOLS),
            "worker": peer(
                identities["controller"],
                [f"{controller}/p2p/{identities['controller']}"],
                PROTOCOLS,
            ),
        }
        paths = {}
        for role, other in known.items():
            paths[role] = self.root / f"{role}-peer.json"
            paths[role].write_text(
                json.dumps(
                    {
                        "network": "capsid-restricted",
                        "listen": [f"/ip4/127.0.0.1/tcp/{self.ports[role]}"],
                        "advertise": [],
                        "relays": relays,
                        "limits": {},
                        "peers": [other, *others],
                        "protocols": [],
                        "topics": [],
                    }
                )
            )
        return paths

    def start_relay(self, identities):
        """Run a relay for the given peers, drop their direct connections, and return
        the relay's identity and address."""
        relay = self.local("init", "--state-dir", self.relay_state)["peer"]
        self.relay_port = unused_port()
        endpoint = f"/ip4/127.0.0.1/tcp/{self.relay_port}"
        profile = self.root / "relay-profile.json"
        profile.write_text(
            json.dumps(
                {
                    "network": "capsid-restricted",
                    "listen": [endpoint],
                    "advertise": [endpoint],
                    "peers": [peer(identity) for identity in identities],
                    "protocols": [],
                    "topics": [],
                    "relays": [],
                    "relay_server": {},
                    "limits": {},
                }
            )
        )
        with (self.directory / "relay.log").open("wb") as log:
            self.relay = subprocess.Popen(
                [
                    *(self.session.capsid, "peer", "run"),
                    *("--state-dir", self.relay_state, "--config", profile),
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                env=self.session.environment,
            )

        def answers():
            assert self.relay.poll() is None, "the relay exited; see relay.log"
            return self.local("inspect", "--state-dir", self.relay_state, check=False)

        wait_for(answers, timeout=10)
        ports = ", ".join(map(str, self.ports.values()))
        block(
            GUARD,
            f"ip daddr 127.0.0.1 tcp dport {{ {ports} }} tcp flags & (syn | ack) == syn",
        )
        self.guarded = True
        return relay, f"{endpoint}/p2p/{relay}"

    def partition(self):
        """Cut the controller off from the worker."""
        ports = [self.relay_port] if self.relayed else self.ports.values()
        ports = ", ".join(map(str, ports))
        block(
            PARTITION,
            f"ip daddr 127.0.0.1 tcp dport {{ {ports} }}",
            f"ip saddr 127.0.0.1 tcp sport {{ {ports} }}",
        )
        self.cut = True

    def heal(self):
        if self.cut:
            unblock(PARTITION)
            self.cut = False

    def observe(self):
        """What the relay carried, or None for a direct path."""
        if not self.relayed:
            return None
        record = self.inspect(self.relay_state)["status"]["relay_server"]
        assert record["accepted_circuits"] > 0, record
        assert record["traffic"]["bytes_read"] > 0, record
        return record

    def close(self):
        self.heal()
        end(self.relay)
        if self.guarded:
            unblock(GUARD)
            self.guarded = False
