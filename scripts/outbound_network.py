"""Two workers with stateful outbound-only access to controller and relay ports."""

import json
import os
from contextlib import contextmanager

from acceptance_network import Namespace, command


class OutboundNetwork:
    """Own disposable worker namespaces inside an already isolated router namespace."""

    controller = "10.46.0.1"
    relay = "10.46.0.2"

    def __init__(self, control_port, relay_port):
        original = os.environ.get("CELL_OUTBOUND_HOST_NETNS")
        if not original or original == os.readlink("/proc/self/ns/net"):
            raise RuntimeError(
                "outbound fixture requires a disposable router namespace"
            )
        if self.links() != {"lo"}:
            raise RuntimeError("outbound router must initially contain only loopback")
        if not all(1024 <= port <= 65535 for port in (control_port, relay_port)):
            raise ValueError("fixture ports must be unprivileged TCP ports")
        self.control_port, self.relay_port = control_port, relay_port
        self.workers = []
        try:
            command("ip", "link", "set", "lo", "up")
            for address in (self.controller, self.relay):
                command("ip", "address", "add", f"{address}/32", "dev", "lo")
            command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
            for index in range(2):
                worker = Namespace()
                self.workers.append(worker)
                uplink = f"outbound{index}"
                command(
                    "ip",
                    "link",
                    "add",
                    uplink,
                    "type",
                    "veth",
                    "peer",
                    "name",
                    "uplink",
                )
                command("ip", "link", "set", "uplink", "netns", worker.process.pid)
                command(
                    "ip", "address", "add", f"10.45.{index + 1}.1/30", "dev", uplink
                )
                command("ip", "link", "set", uplink, "up")
                worker.run("ip", "link", "set", "lo", "up")
                worker.run(
                    "ip",
                    "address",
                    "add",
                    f"{self.worker_address(index)}/30",
                    "dev",
                    "uplink",
                )
                worker.run("ip", "link", "set", "uplink", "up")
                worker.run(
                    "ip", "route", "add", "default", "via", f"10.45.{index + 1}.1"
                )
                worker.run("nft", "-f", "-", input=self.worker_policy())
            command("nft", "-f", "-", input=self.router_policy())
        except BaseException:
            self.close()
            raise

    @staticmethod
    def links():
        return {link["ifname"] for link in json.loads(command("ip", "-json", "link"))}

    @staticmethod
    def worker_address(index):
        return f"10.45.{index + 1}.2"

    def worker_policy(self):
        return f"""table inet cell_outbound {{
            counter inbound_denied {{ }}
            counter outbound_denied {{ }}
            chain input {{
                type filter hook input priority filter; policy accept;
                iifname "uplink" ct state established,related accept
                iifname "uplink" counter name inbound_denied drop
            }}
            chain output {{
                type filter hook output priority filter; policy accept;
                oifname "uplink" ip daddr {self.controller} tcp dport {self.control_port} accept
                oifname "uplink" ip daddr {self.relay} tcp dport {self.relay_port} accept
                oifname "uplink" counter name outbound_denied drop
            }}
        }}"""

    def router_policy(self):
        return f"""table inet cell_outbound {{
            counter inbound_denied {{ }}
            counter direct_denied {{ }}
            counter unsolicited_denied {{ }}
            chain input {{
                type filter hook input priority filter; policy accept;
                iifname "outbound0" ip saddr != 10.45.1.2 drop
                iifname "outbound1" ip saddr != 10.45.2.2 drop
                iifname {{ "outbound0", "outbound1" }} ip daddr {self.controller} tcp dport {self.control_port} accept
                iifname {{ "outbound0", "outbound1" }} ip daddr {self.relay} tcp dport {self.relay_port} accept
                iifname {{ "outbound0", "outbound1" }} counter name inbound_denied drop
            }}
            chain forward {{
                type filter hook forward priority filter; policy drop;
                counter name direct_denied drop
            }}
            chain output {{
                type filter hook output priority filter; policy accept;
                oifname {{ "outbound0", "outbound1" }} ct state established,related accept
                oifname {{ "outbound0", "outbound1" }} counter name unsolicited_denied drop
            }}
        }}"""

    def evidence(self):
        return {
            "router_namespace": os.readlink("/proc/self/ns/net"),
            "controller": f"{self.controller}:{self.control_port}",
            "relay": f"{self.relay}:{self.relay_port}",
            "workers": [
                {
                    "namespace": os.readlink(worker.path),
                    "address": self.worker_address(index),
                    "rules": json.loads(
                        worker.run(
                            "nft", "-json", "list", "table", "inet", "cell_outbound"
                        )
                    ),
                }
                for index, worker in enumerate(self.workers)
            ],
            "router_rules": json.loads(
                command("nft", "-json", "list", "table", "inet", "cell_outbound")
            ),
        }

    @contextmanager
    def worker_partition(self, index):
        """Drop worker uplink traffic without changing its addresses or routes."""
        worker = self.workers[index]
        worker.run(
            "nft",
            "-f",
            "-",
            input="""table inet cell_worker_fault {
            chain input {
                type filter hook input priority -10; policy accept;
                iifname "uplink" counter drop
            }
            chain output {
                type filter hook output priority -10; policy accept;
                oifname "uplink" counter drop
            }
        }""",
        )
        try:
            yield
        finally:
            worker.run("nft", "delete", "table", "inet", "cell_worker_fault")

    @contextmanager
    def control_partition(self, index):
        """Drop new control connections; preserve already-established data TCP."""
        worker = self.workers[index]
        evidence = {
            "worker": index,
            "controller": self.controller,
            "port": self.control_port,
            "scope": "drop new TCP connections to controller; established streams remain allowed",
        }
        worker.run(
            "nft",
            "-f",
            "-",
            input=f"""table inet cell_control_fault {{
            counter established_allowed {{ }}
            counter new_denied {{ }}
            chain output {{
                type filter hook output priority -10; policy accept;
                ip daddr {self.controller} tcp dport {self.control_port} ct state established counter name established_allowed accept
                ip daddr {self.controller} tcp dport {self.control_port} ct state new counter name new_denied drop
            }}
        }}""",
        )
        try:
            yield evidence
        finally:
            try:
                evidence["rules"] = json.loads(
                    worker.run(
                        "nft", "-json", "list", "table", "inet", "cell_control_fault"
                    )
                )
            finally:
                worker.run("nft", "delete", "table", "inet", "cell_control_fault")

    @contextmanager
    def relay_partition(self, index):
        """Silently drop this worker's relay packets while control stays reachable."""
        worker = self.workers[index]
        worker.run(
            "nft",
            "-f",
            "-",
            input=f"""table inet cell_relay_fault {{
            chain input {{
                type filter hook input priority -10; policy accept;
                ip saddr {self.relay} tcp sport {self.relay_port} counter drop
            }}
            chain output {{
                type filter hook output priority -10; policy accept;
                ip daddr {self.relay} tcp dport {self.relay_port} counter drop
            }}
        }}""",
        )
        try:
            yield
        finally:
            worker.run("nft", "delete", "table", "inet", "cell_relay_fault")

    def close(self):
        for worker in reversed(self.workers):
            worker.close()
        self.workers.clear()
        for index in range(2):
            if (uplink := f"outbound{index}") in self.links():
                try:
                    command("ip", "link", "delete", uplink)
                except RuntimeError:
                    # The kernel can remove the veth after the namespace's
                    # last reference ends, between the observation and deletion.
                    if uplink in self.links():
                        raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
