"""Own an explicit direct or relay peer path in the disposable network namespace."""

import json
import socket
import subprocess

from test_egress_proxy import command, end, wait_for


class PeerPath:
    def __init__(self, session, root, report, relayed=False):
        self.session = session
        self.root = root
        self.report = report
        self.relayed = relayed
        self.process = None
        self.cut = False
        self.guarded = False
        self.addresses = {}
        self.relays = []
        self.extra_peers = []
        self.record = None

    def local(self, *args, check=True):
        result = subprocess.run(
            [self.session.capsid, "--json", *args],
            capture_output=True,
            timeout=10,
            check=False,
            env=self.session.environment,
        )
        if check and result.returncode != 0:
            raise RuntimeError(
                f"peer fixture command failed: {result.stderr.decode(errors='replace')}"
            )
        return json.loads(result.stdout) if result.returncode == 0 else None

    def configure(self, identities, addresses):
        self.addresses = {
            name: f"{address}/p2p/{identities[name]}"
            for name, address in addresses.items()
        }
        self.ports = [int(address.rsplit("/", 1)[1]) for address in addresses.values()]
        if not self.relayed:
            return
        directory = self.root / "relay" / "peer"
        directory.parent.mkdir(mode=0o700)
        peer = self.local("peer", "init", "--state-dir", directory)["peer"]
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            self.relay_port = listener.getsockname()[1]
        endpoint = f"/ip4/127.0.0.1/tcp/{self.relay_port}"
        relay_address = f"{endpoint}/p2p/{peer}"
        self.relays = [relay_address]
        self.extra_peers = [
            {"id": peer, "addresses": [relay_address], "protocols": [], "gossip": False}
        ]
        profile = self.root / "relay-profile.json"
        profile.write_text(
            json.dumps(
                {
                    "network": "capsid-restricted",
                    "listen": [endpoint],
                    "advertise": [endpoint],
                    "peers": [
                        {
                            "id": identity,
                            "addresses": [],
                            "protocols": [],
                            "gossip": False,
                        }
                        for identity in identities.values()
                    ],
                    "protocols": [],
                    "topics": [],
                    "relays": [],
                    "relay_server": {},
                    "limits": {},
                }
            )
        )
        self.directory = directory
        with (self.report / "relay.log").open("wb") as log:
            self.process = subprocess.Popen(
                [
                    self.session.capsid,
                    "peer",
                    "run",
                    "--state-dir",
                    directory,
                    "--config",
                    profile,
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                env=self.session.environment,
            )
        wait_for(lambda: self.status(check=False), timeout=10)
        ports = ", ".join(map(str, self.ports))
        self.rules(
            "capsid_restricted_direct_guard",
            f"ip daddr 127.0.0.1 tcp dport {{ {ports} }} tcp flags & (syn | ack) == syn counter drop;",
        )
        self.guarded = True
        self.addresses = {
            name: f"{relay_address}/p2p-circuit/p2p/{identity}"
            for name, identity in identities.items()
        }

    def rules(self, name, rule):
        result = subprocess.run(
            ["nft", "-f", "-"],
            input=(
                f"table inet {name} {{\nchain output {{\ntype filter hook output priority -10; policy accept;\n{rule}\n}}\n}}\n"
            ).encode(),
            check=False,
            capture_output=True,
            timeout=10,
        )

        if result.returncode != 0:
            raise RuntimeError(
                f"peer path firewall failed: {result.stderr.decode(errors='replace')}"
            )

    def status(self, check=True):
        if self.process is not None and self.process.poll() is not None:
            raise RuntimeError("relay exited; inspect relay.log")
        return self.local("peer", "inspect", "--state-dir", self.directory, check=check)

    def partition(self):
        ports = ", ".join(map(str, [self.relay_port] if self.relayed else self.ports))
        self.rules(
            "capsid_restricted_partition",
            f"ip daddr 127.0.0.1 tcp dport {{ {ports} }} counter drop; ip saddr 127.0.0.1 tcp sport {{ {ports} }} counter drop;",
        )
        self.cut = True

    def heal(self):
        if self.cut:
            command(["nft", "delete", "table", "inet", "capsid_restricted_partition"])
            self.cut = False

    def observe(self):
        if self.relayed:
            record = self.status()["status"]["relay_server"]
            assert (
                record["accepted_circuits"] > 0 and record["traffic"]["bytes_read"] > 0
            ), record
            self.record = record
        return {
            "relayed": self.relayed,
            "direct_dials_blocked": self.guarded,
            "relay": self.record,
        }

    def close(self):
        self.heal()
        end(self.process)
        if self.guarded:
            command(
                ["nft", "delete", "table", "inet", "capsid_restricted_direct_guard"]
            )
            self.guarded = False
