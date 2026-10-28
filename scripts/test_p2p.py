#!/usr/bin/env python3
"""Exercise standalone libp2p applications over direct and firewall-isolated relay paths."""

import argparse
import errno
import hashlib
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import tomllib
from pathlib import Path

from acceptance_network import Namespace, command
from acceptance_process import resources

REPO = Path(__file__).resolve().parent.parent


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def wait(predicate, description, timeout=45):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            last = str(error)
        time.sleep(0.1)
    raise TimeoutError(f"{description}: {last}")


def receive(stream):
    def exact(length):
        result = bytearray()
        while len(result) < length:
            data = stream.recv(length - len(result))
            if not data:
                raise RuntimeError("private peer API closed")
            result.extend(data)
        return bytes(result)

    length = struct.unpack("!I", exact(4))[0]
    if length > 8 * 1024 * 1024:
        raise RuntimeError("oversized private peer response")
    envelope = json.loads(exact(length))
    assert envelope["version"] == 3
    response = envelope["body"]
    if response["kind"] != "ok":
        raise RuntimeError(response["message"])
    return response["value"]


def subscribe(root):
    stream = socket.socket(socket.AF_UNIX)
    stream.settimeout(15)
    stream.connect(str(root / "peer.sock"))
    data = json.dumps(
        {"version": 3, "body": {"kind": "subscribe", "topic": "objects"}}
    ).encode()
    stream.sendall(struct.pack("!I", len(data)) + data)
    assert receive(stream) == {"subscribed": "objects"}
    return stream


class Fixture:
    def __init__(self, binary, root, report):
        self.binary, self.root, self.report = binary, root, report
        self.processes = {}
        self.logs = []
        self.namespaces = []
        self.identities = {}
        self.configs = {}
        self.checks = []
        self.started = time.monotonic()

    def cli(self, name, *args, check=True):
        result = subprocess.run(
            [
                str(self.binary),
                "peer",
                *map(str, args),
                "--state-dir",
                str(self.root / name),
            ],
            capture_output=True,
            timeout=40,
        )
        if check and result.returncode:
            raise RuntimeError(result.stderr.decode(errors="replace"))
        return result

    def inspect(self, name):
        if name in self.processes and self.processes[name].poll() is not None:
            raise RuntimeError(f"peer {name} exited")
        return json.loads(self.cli(name, "inspect").stdout)

    def start(self, name, namespace=None):
        path = self.root / f"{name}.json"
        path.write_text(json.dumps(self.configs[name]))
        # Configurations contain public identities and permissions, never key material.
        (self.report / f"{name}-config.json").write_text(path.read_text())
        log = (self.report / f"{name}-{len(self.logs)}.log").open("wb")
        self.logs.append(log)
        prefix = namespace.prefix() if namespace else []
        args = [
            *prefix,
            str(self.binary),
            "peer",
            "run",
            "--state-dir",
            str(self.root / name),
            "--config",
            str(path),
        ]
        if name != "relay":
            args += ["--echo", "--validate-announcements"]
        if name in ("b", "d"):
            args += ["--object", str(self.root / "object.bin")]
        self.processes[name] = subprocess.Popen(args, stdout=log, stderr=log)
        wait(lambda: self.inspect(name), f"{name} local API")

    def stop(self, name):
        process = self.processes.pop(name, None)
        if process is None:
            return
        if process.poll() is None:
            process.send_signal(signal.SIGINT)
        try:
            result = process.wait(timeout=12)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            raise RuntimeError(f"peer {name} did not shut down gracefully") from None
        if result:
            raise RuntimeError(f"peer {name} exited with {result}")
        assert not (self.root / name / "peer.sock").exists()
        assert not (self.root / name / "control.sock").exists()

    def checked(self, name, **evidence):
        self.checks.append(
            {
                "name": name,
                "elapsed_seconds": time.monotonic() - self.started,
                "processes": {
                    name: resources(process.pid)
                    for name, process in self.processes.items()
                    if process.poll() is None
                },
                **evidence,
            }
        )

    def exchange(self, mode, source="a", destination="b"):
        connected = wait(
            lambda: [
                connection
                for connection in self.inspect(source)["status"]["connections"]
                if connection["peer"] == self.identities[destination]
                and connection["network_verified"]
                and connection["relayed"] == (mode == "relay")
            ],
            f"{mode} {source}-{destination} connection",
        )
        self.cli(
            source,
            "request",
            self.identities[destination],
            "echo-v1",
            "--input",
            self.root / "input.bin",
            "--output",
            self.root / f"echo-{source}-{destination}.bin",
        )
        assert (self.root / f"echo-{source}-{destination}.bin").read_bytes() == (
            self.root / "input.bin"
        ).read_bytes()
        expected = sha256(self.root / "object.bin")
        with (
            subscribe(self.root / source) as subscriber,
            subscribe(self.root / destination),
        ):

            def publish():
                result = self.cli(
                    destination, "announce", "objects", expected, check=False
                )
                return result.returncode == 0

            wait(publish, "accepted object announcement")
            message = receive(subscriber)
            assert message["source"] == self.identities[destination]
            assert bytes(message["data"]).decode() == expected
        self.cli(
            source,
            "fetch",
            self.identities[destination],
            expected,
            "--output",
            self.root / f"fetched-{source}-{destination}.bin",
        )
        assert sha256(self.root / f"fetched-{source}-{destination}.bin") == expected
        self.checked(
            f"{mode}_{source}_{destination}_binary_gossip_verified_fetch",
            path=connected,
            object_sha256=expected,
        )

    def interrupted_raw_stream(self):
        process = subprocess.Popen(
            [
                str(self.binary),
                "peer",
                "stream",
                "--state-dir",
                str(self.root / "a"),
                self.identities["b"],
                "echo-v1",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            process.stdin.write(struct.pack("!I", 1024) + b"x" * 100)
            process.stdin.flush()
            wait(
                lambda: self.inspect("b")["active_streams"] > 0,
                "active partial raw stream",
            )
            failed_peer = self.processes.pop("b")
            failed_peer.kill()
            failed_peer.wait(timeout=5)
            process.stdin.close()
            code = process.wait(timeout=10)
            error = process.stderr.read().decode(errors="replace")
            assert code != 0, "lost peer was reported as a successful raw stream"
            wait(
                lambda: self.inspect("a")["active_streams"] == 0,
                "failed raw stream permit released",
            )
            self.checked(
                "interrupted_raw_stream_reports_failure",
                exit_code=code,
                diagnostic=error[:512],
            )
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
            for pipe in (process.stdin, process.stdout, process.stderr):
                if pipe and not pipe.closed:
                    pipe.close()

    def close(self):
        errors = []
        for name in list(self.processes):
            try:
                self.stop(name)
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                errors.append(str(error))
        for namespace in reversed(self.namespaces):
            namespace.close()
        for log in self.logs:
            log.close()
        if errors:
            raise RuntimeError("; ".join(errors))


def network(fixture):
    command("ip", "link", "set", "lo", "up")
    command("ip", "address", "add", "10.88.0.1/32", "dev", "lo")
    command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
    for index in range(2):
        namespace = Namespace()
        fixture.namespaces.append(namespace)
        link = f"peer{index}"
        command("ip", "link", "add", link, "type", "veth", "peer", "name", "uplink")
        command("ip", "link", "set", "uplink", "netns", namespace.process.pid)
        command("ip", "address", "add", f"10.89.{index + 1}.1/30", "dev", link)
        command("ip", "link", "set", link, "up")
        namespace.run("ip", "link", "set", "lo", "up")
        namespace.run(
            "ip", "address", "add", f"10.89.{index + 1}.2/30", "dev", "uplink"
        )
        namespace.run("ip", "link", "set", "uplink", "up")
        namespace.run("ip", "route", "add", "default", "via", f"10.89.{index + 1}.1")


def run(fixture):
    network(fixture)
    for name in ("a", "b", "c", "d", "relay"):
        fixture.identities[name] = json.loads(fixture.cli(name, "init").stdout)["peer"]
    addresses = {
        "a": "/ip4/10.89.1.2/tcp/19001",
        "b": "/ip4/10.89.2.2/tcp/19002",
        "c": "/ip4/10.89.1.2/tcp/19003",
        "d": "/ip4/10.89.2.2/tcp/19004",
        "relay": "/ip4/10.88.0.1/tcp/19000",
    }
    full = {
        name: f"{address}/p2p/{fixture.identities[name]}"
        for name, address in addresses.items()
    }

    def peer(name, paths, application=True):
        return {
            "id": fixture.identities[name],
            "addresses": paths,
            "protocols": ["echo-v1", "objects-v1"] if application else [],
            "gossip": application,
        }

    for name in ("a", "b", "c", "d", "relay"):
        fixture.configs[name] = {
            "network": "second-objects" if name in ("c", "d") else "local-objects",
            "listen": [addresses[name]],
            "advertise": [addresses[name]],
            "peers": [],
            "protocols": ["echo-v1", "objects-v1"] if name != "relay" else [],
            "topics": ["objects"] if name != "relay" else [],
            "relays": [],
            "relay_server": {} if name == "relay" else None,
            "limits": {"operation_seconds": 30},
        }
    fixture.configs["relay"]["peers"] = [peer("a", [], False), peer("b", [], False)]
    fixture.configs["a"]["peers"] = [
        peer("b", [full["b"]]),
        peer("c", [full["c"]]),
        peer("relay", [full["relay"]], False),
    ]
    fixture.configs["b"]["peers"] = [
        peer("a", []),
        peer("relay", [full["relay"]], False),
    ]
    fixture.configs["c"]["peers"] = [peer("d", [full["d"]]), peer("a", [])]
    fixture.configs["d"]["peers"] = [peer("c", [])]
    (fixture.root / "input.bin").write_bytes(b"binary request\x00\xff\n" * 200)
    (fixture.root / "object.bin").write_bytes(
        b"opaque application object\x00\xff" * 1024
    )
    fixture.start("relay")
    fixture.start("b", fixture.namespaces[1])
    fixture.start("a", fixture.namespaces[0])
    fixture.start("d", fixture.namespaces[1])
    fixture.start("c", fixture.namespaces[0])
    fixture.exchange("direct")
    fixture.exchange("direct", "c", "d")
    cross = fixture.cli(
        "a",
        "request",
        fixture.identities["c"],
        "echo-v1",
        "--input",
        fixture.root / "input.bin",
        "--output",
        fixture.root / "cross-network.bin",
        check=False,
    )
    assert cross.returncode != 0 and not (fixture.root / "cross-network.bin").exists()
    management = fixture.cli(
        "a",
        "request",
        fixture.identities["b"],
        "cell-control-v1",
        "--input",
        fixture.root / "input.bin",
        "--output",
        fixture.root / "management.bin",
        check=False,
    )
    assert management.returncode != 0 and not (fixture.root / "management.bin").exists()
    fixture.checked(
        "separate_application_networks_and_management_denied",
        cross_network_error=cross.stderr.decode(errors="replace")[:512],
        management_error=management.stderr.decode(errors="replace")[:512],
    )
    fixture.interrupted_raw_stream()
    fixture.stop("a")
    fixture.stop("b")
    fixture.stop("c")
    fixture.stop("d")
    command(
        "nft",
        "-f",
        "-",
        input="""table inet cell_p2p {
            counter direct_denied { }
            chain forward {
                type filter hook forward priority filter; policy drop;
                counter name direct_denied drop;
            }
        }
        """,
    )
    probe = fixture.namespaces[0].run(
        sys.executable,
        "-c",
        "import socket; s=socket.socket(); s.settimeout(0.5); "
        "r=s.connect_ex(('10.89.2.2',19002)); print(r); assert r != 0",
    )
    assert int(probe) in (errno.EAGAIN, errno.ETIMEDOUT), probe
    fixture.checked("direct_path_blocked", connect_result=probe.strip())
    fixture.configs["a"]["peers"][0]["addresses"] = [
        f"{full['relay']}/p2p-circuit/p2p/{fixture.identities['b']}"
    ]
    fixture.configs["b"]["peers"][0]["addresses"] = []
    for name in ("a", "b"):
        fixture.configs[name]["relays"] = [full["relay"]]
    fixture.start("b", fixture.namespaces[1])
    fixture.start("a", fixture.namespaces[0])
    fixture.exchange("relay")
    fixture.stop("relay")
    wait(
        lambda: not fixture.inspect("a")["status"]["reservations"],
        "relay loss observed",
    )
    fixture.start("relay")
    wait(
        lambda: (
            fixture.identities["relay"]
            in fixture.inspect("b")["status"]["reservations"]
        ),
        "relay reservation recovered",
        timeout=65,
    )
    fixture.exchange("relay")
    fixture.checked("relay_restart_preserves_identity", identities=fixture.identities)
    fixture.cli("a", "revoke", fixture.identities["b"])
    result = fixture.cli(
        "a",
        "request",
        fixture.identities["b"],
        "echo-v1",
        "--input",
        fixture.root / "input.bin",
        "--output",
        fixture.root / "revoked.bin",
        check=False,
    )
    assert result.returncode != 0 and not (fixture.root / "revoked.bin").exists()
    fixture.checked("revoked_peer_denied")
    (fixture.report / "firewall.json").write_text(
        command("nft", "-j", "list", "table", "inet", "cell_p2p")
    )
    counters = json.loads((fixture.report / "firewall.json").read_text())["nftables"]
    assert any(
        entry.get("counter", {}).get("name") == "direct_denied"
        and entry["counter"]["packets"] > 0
        for entry in counters
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    original = os.environ.get("CELL_P2P_HOST_NETNS")
    if not original:
        env = {**os.environ, "CELL_P2P_HOST_NETNS": os.readlink("/proc/self/ns/net")}
        os.execvpe(
            "unshare",
            [
                "unshare",
                "--user",
                "--map-root-user",
                "--net",
                sys.executable,
                str(Path(__file__).resolve()),
                *sys.argv[1:],
            ],
            env,
        )
    assert original != os.readlink("/proc/self/ns/net")
    assert {entry["ifname"] for entry in json.loads(command("ip", "-j", "link"))} == {
        "lo"
    }
    report = args.report.resolve()
    report.mkdir(parents=True, exist_ok=False)
    binary = report / "cell"
    shutil.copy2(args.binary.resolve(strict=True), binary)
    summary = {
        "status": "failed",
        "binary_sha256": sha256(binary),
        "reference_revision": command(
            "git", "-C", REPO / "thirdparty/rust-libp2p", "rev-parse", "HEAD"
        ).strip(),
        "reference_clean": not command(
            "git", "-C", REPO / "thirdparty/rust-libp2p", "status", "--porcelain"
        ).strip(),
        "dependencies": {
            package["name"]: package["version"]
            for package in tomllib.loads((REPO / "Cargo.lock").read_text())["package"]
            if package["name"].startswith("libp2p")
            or package["name"] in ("multiaddr", "yamux", "tokio")
        },
        "source": {
            str(path.relative_to(REPO)): sha256(path)
            for path in [
                REPO / "Cargo.toml",
                REPO / "Cargo.lock",
                *sorted(REPO.glob("cell*/Cargo.toml")),
                *sorted(REPO.glob("cell*/src/**/*.rs")),
                REPO / "scripts/acceptance_network.py",
                REPO / "scripts/acceptance_process.py",
                Path(__file__).resolve(),
            ]
        },
        "scope": "Local standalone application networking in disposable namespaces. No controller, guest assets, or VMs. No internet NAT or physical-host qualification.",
    }
    with tempfile.TemporaryDirectory(prefix="cell-p2p-") as temporary:
        fixture = Fixture(binary, Path(temporary), report)
        try:
            run(fixture)
            summary["status"] = "passed"
        finally:
            try:
                fixture.close()
                summary["cleanup"] = {
                    "owned_processes": 0,
                    "owned_namespaces": 0,
                    "owned_peer_sockets": 0,
                    "owned_vms": 0,
                }
            finally:
                summary["checks"] = fixture.checks
                (report / "summary.json").write_text(
                    json.dumps(summary, indent=2) + "\n"
                )
    print(
        json.dumps(
            {
                "status": summary["status"],
                "checks": len(summary["checks"]),
                "report": str(report),
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
