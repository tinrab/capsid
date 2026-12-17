"""File and private-service operations used by the native peer workflow."""

import base64
import json
import subprocess
import uuid

from acceptance_process import wait_until
from cli_session import FAILURE
from guest_images import digest


def wait(predicate, description, timeout=45):
    """Wait for a peer observation; transport errors count as not yet observed."""
    return wait_until(
        predicate,
        timeout,
        0.1,
        description=description,
        ignored=(OSError, RuntimeError, subprocess.SubprocessError),
    )


class PeerCopy:
    """Retain one running upload identity across transport and role restarts."""

    def __init__(self, session, root, instance):
        self.session = session
        self.root = root
        self.instance = instance
        self.request = str(uuid.uuid4())
        self.source = root / "peer-payload.bin"
        self.source.write_bytes(bytes(range(256)) * 4096 + b"\0peer-copy\xff")
        self.destination = f"{instance['id']}:/tmp/peer-copy.bin"
        self.receipt = None
        self.downloads = 0

    def upload(self):
        return self.session.json(
            "cp",
            self.source,
            self.destination,
            "--attempt",
            self.instance["attempt"],
            "--request-id",
            self.request,
            timeout=120,
        )

    def start(self):
        self.receipt = self.upload()
        self.session.command(
            "exec",
            self.instance["id"],
            "--",
            "/bin/sh",
            "-c",
            "printf receipt-marker >> /tmp/peer-copy.bin",
        )
        self.verify()
        self.session.execute(
            "--json",
            "cp",
            self.source,
            self.destination,
            "--attempt",
            str(uuid.uuid4()),
            "--request-id",
            self.request,
            expected=FAILURE,
        )
        self.verify()
        return {
            "request": self.request,
            "attempt": self.instance["attempt"],
            "source_sha256": digest(self.source),
            "source_bytes": self.source.stat().st_size,
            "receipt": self.receipt,
        }

    def verify(self):
        replayed = self.upload()
        assert replayed["identity"] == self.receipt["identity"]
        self.downloads += 1
        output = self.root / f"peer-download-{self.downloads}.bin"
        self.session.command(
            "--json",
            "cp",
            self.destination,
            output,
            "--attempt",
            self.instance["attempt"],
            timeout=120,
        )
        assert output.read_bytes() == self.source.read_bytes() + b"receipt-marker"


class PrivateService:
    """Probe an allowed and a denied service on the same remote ready guest."""

    def __init__(self, session, state, node, network, destination):
        self.session = session
        self.state = state
        self.node = node
        self.network = network
        self.destination = destination
        self.instance = None
        self.original = None

    def start(self):
        self.session.command(
            "exec",
            self.destination["id"],
            "--",
            "/bin/sh",
            "-c",
            "echo served > /tmp/www/private-data",
        )
        self.session.command(
            "run",
            "-d",
            "--name",
            "peer-client",
            "--node",
            self.node,
            "--network",
            "peer-private",
            "--allow-service",
            "web:8080",
            "--egress",
            "none",
            "--memory-mib",
            "512",
            "--writable-mib",
            "128",
            "--entrypoint",
            "/bin/sh",
            "base",
            "--",
            "-c",
            """while :; do
if test -f /tmp/peer-start-stream && ! test -f /tmp/peer-stream-ended; then
echo peer-private-stream-started
/bin/busybox wget -T 10 -q -O - http://web:8080/cgi-bin/stream
echo peer-private-stream-ended
echo done > /tmp/peer-stream-ended
if /bin/busybox wget -T 2 -q -O /tmp/peer-retry http://web:8080/private-data; then
echo peer-private-retry-unexpectedly-accepted
else
echo peer-private-retry-denied
fi
fi
/bin/busybox sleep 0.2
done""",
            timeout=120,
        )
        self.instance = wait(self.running, "private caller guest ready", timeout=120)
        assert self.instance["worker"] == self.node
        self.original = self.snapshot()
        self.verify()
        return {
            "network": self.network["id"],
            "source_node": self.node,
            "destination_node": self.destination["worker"],
            "instance": self.instance["id"],
            "attempt": self.instance["attempt"],
            "vmm": self.original["runtime"],
        }

    def running(self):
        value = self.session.json("inspect", "peer-client")
        return value if value["observed"]["kind"] == "running" else None

    def snapshot(self):
        return json.loads(
            (
                self.state / "attempts" / self.instance["attempt"] / "status.json"
            ).read_bytes()
        )

    def fetch(self, service="web", expected=0):
        return self.session.command(
            "exec",
            self.instance["id"],
            "--",
            "/bin/busybox",
            "wget",
            "-T",
            "2",
            "-q",
            "-O",
            "-",
            f"http://{service}:8080/private-data",
            expected=expected,
            timeout=15,
        )

    def available(self):
        try:
            return self.fetch() == "served\n"
        except AssertionError as error:
            # A read-only probe can wait for fresh worker and private route leases.
            raise RuntimeError(str(error)) from error

    def verify(self):
        wait(
            self.available, "allowed cross-worker private service response", timeout=90
        )
        self.fetch("hidden", expected=1)
        current = self.running()
        assert (
            current
            and current["id"] == self.instance["id"]
            and current["attempt"] == self.instance["attempt"]
        )
        after = self.snapshot()
        assert (
            after["runtime"] == self.original["runtime"]
            and after["supervisor"] == self.original["supervisor"]
        )

    def readiness(self):
        self.session.command(
            "exec", self.destination["id"], "--", "/bin/rm", "/tmp/www/data"
        )
        # Readiness fails independently of the content requested by the caller.
        local_response = self.session.command(
            "exec",
            self.destination["id"],
            "--",
            "/bin/busybox",
            "wget",
            "-T",
            "2",
            "-q",
            "-O",
            "-",
            "http://127.0.0.1:8080/private-data",
        )
        assert local_response == "served\n"

        def withdrawn():
            try:
                self.fetch(expected=1)
                return True
            except AssertionError:
                return False

        wait(withdrawn, "private route readiness withdrawal")
        self.session.command(
            "exec",
            self.destination["id"],
            "--",
            "/bin/sh",
            "-c",
            "echo served > /tmp/www/data",
        )
        self.verify()
        return {
            "probe_path": "/data",
            "request_path": "/private-data",
            "provider_local_response_while_unready": local_response,
            "private_route_withdrawn": True,
            "recovered_same_guest": True,
        }

    def stop(self):
        self.session.command("stop", self.instance["id"])

    def stream_log(self):
        path = (
            self.state / "attempts" / self.instance["attempt"] / "application-log.json"
        )
        return base64.b64decode(json.loads(path.read_bytes())["bytes"])

    def arm_stream(self):
        self.session.command(
            "exec",
            self.instance["id"],
            "--",
            "/bin/busybox",
            "touch",
            "/tmp/peer-start-stream",
        )
        wait(
            lambda: b"tick" in self.stream_log(),
            "guest-owned private stream receiving bytes",
        )
        assert b"peer-private-stream-ended" not in self.stream_log()

    def stream_fenced(self):
        log = self.stream_log()
        assert b"peer-private-retry-unexpectedly-accepted" not in log
        return (
            b"peer-private-stream-ended" in log and b"peer-private-retry-denied" in log
        )

    def remove(self):
        self.session.command("rm", self.instance["id"])


def stopped_copy(session, root, instance):
    """Transfer a stopped remote guest's files through its management helper."""
    source = root / "peer-stopped-payload.bin"
    source.write_bytes(bytes(range(256)) * 1024 + b"\0stopped-peer-copy\xff")
    request = str(uuid.uuid4())
    target = f"{instance['id']}:/tmp/stopped-peer-copy.bin"
    before = session.json("inspect", instance["id"])
    assert before["observed"]["kind"] == "stopped"
    receipt = session.json("cp", source, target, "--request-id", request, timeout=120)
    replayed = session.json("cp", source, target, "--request-id", request, timeout=120)
    assert replayed == receipt
    output = root / "peer-stopped-download.bin"
    session.command("--json", "cp", target, output, timeout=120)
    assert source.read_bytes() == output.read_bytes()
    after = session.json("inspect", instance["id"])
    assert (
        after["observed"]["kind"] == "stopped" and after["attempt"] == before["attempt"]
    )
    return {
        "request": request,
        "instance": instance["id"],
        "attempt": after["attempt"],
        "source_sha256": digest(source),
        "download_sha256": digest(output),
        "source_bytes": source.stat().st_size,
        "receipt": receipt,
    }
