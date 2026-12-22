"""What a guest behind peer routes is asked to do, before and after they change:
file copies and calls over a private network."""

import base64
import json
import subprocess
import uuid

from acceptance_process import wait_until
from cli_session import FAILURE


def wait(predicate, description, timeout=45):
    """Wait for something that peers do; an error counts as not yet."""
    return wait_until(
        predicate,
        timeout,
        0.1,
        description=description,
        ignored=(OSError, RuntimeError, AssertionError, subprocess.SubprocessError),
    )


class PeerCopy:
    """One upload, repeated under its request ID after each change: it writes
    nothing again, so the guest's own edit of the file stays."""

    def __init__(self, session, directory, instance):
        self.session = session
        self.instance = instance
        self.request = uuid.uuid4()
        self.source = directory / "upload.bin"
        self.source.write_bytes(bytes(range(256)) * 4096 + b"\0peer-copy\xff")
        self.output = directory / "download.bin"
        self.target = f"{instance['id']}:/tmp/peer-copy.bin"
        self.receipt = self.upload()
        edit = "printf edited >> /tmp/peer-copy.bin"
        session.command("exec", instance["id"], "--", "/bin/sh", "-c", edit)
        self.verify()
        session.command(*self.arguments(uuid.uuid4()), expected=FAILURE)
        self.verify()

    def arguments(self, attempt):
        return (
            *("cp", self.source, self.target, "--attempt", attempt),
            *("--request-id", self.request),
        )

    def upload(self):
        return self.session.json(*self.arguments(self.instance["attempt"]))

    def verify(self):
        assert self.upload()["identity"] == self.receipt["identity"]
        self.session.command("cp", self.target, self.output)
        assert self.output.read_bytes() == self.source.read_bytes() + b"edited"


def copy_stopped(session, directory, instance):
    """Copy a file to a stopped guest and back, which leaves it stopped."""
    before = session.inspect(instance["id"])
    assert before["observed"]["kind"] == "stopped"
    source, output = directory / "stopped-upload.bin", directory / "stopped.bin"
    source.write_bytes(bytes(range(256)) * 1024 + b"\0stopped-peer-copy\xff")
    target = f"{instance['id']}:/tmp/stopped-peer-copy.bin"
    upload = ("cp", source, target, "--request-id", uuid.uuid4())
    assert session.json(*upload) == session.json(*upload)
    session.command("cp", target, output)
    assert output.read_bytes() == source.read_bytes()
    after = session.inspect(instance["id"])
    assert after["observed"]["kind"] == "stopped"
    assert after["attempt"] == before["attempt"]


# Once told to, it reads a stream of the service until that breaks, then asks
# again.
CALLER = """while :; do
if test -f /tmp/start-stream && ! test -f /tmp/stream-ended; then
/bin/busybox wget -T 10 -q -O - http://web:8080/cgi-bin/stream
echo stream-ended
echo done > /tmp/stream-ended
if /bin/busybox wget -T 2 -q -O /tmp/retry http://web:8080/private-data; then
echo retry-accepted
else
echo retry-denied
fi
fi
/bin/busybox sleep 0.2
done"""


class PrivateCaller:
    """A guest on worker `role` that may call `web` of `destination`, a guest on
    another one, and not its service `hidden`."""

    def __init__(self, session, role, destination):
        self.session = session
        self.role = role
        self.destination = destination
        self.serve("private-data")
        session.command(
            *("run", "-d", "--name", "peer-client", "--node", role.node),
            *("--network", "peer-private", "--allow-service", "web:8080"),
            *("--egress", "none", "--memory-mib", 512, "--writable-mib", 128),
            *("--entrypoint", "/bin/sh", "base", "--", "-c", CALLER),
        )
        self.instance = wait(self.running, "the private caller", 120)
        assert self.instance["worker"] == role.node
        self.processes = self.role.processes(self.instance)
        self.verify()

    def serve(self, name):
        command = f"echo served > /tmp/www/{name}"
        self.session.command(
            "exec", self.destination["id"], "--", "/bin/sh", "-c", command
        )

    def running(self):
        value = self.session.inspect("peer-client")
        return value if value["observed"]["kind"] == "running" else None

    def fetch(self, instance, host, expected=0):
        return self.session.command(
            *("exec", instance["id"], "--", "/bin/busybox", "wget", "-T", 2),
            *("-q", "-O", "-", f"http://{host}:8080/private-data"),
            expected=expected,
        )

    def verify(self):
        wait(
            lambda: self.fetch(self.instance, "web") == "served\n",
            "an allowed private call",
            90,
        )
        self.fetch(self.instance, "hidden", expected=1)
        assert self.running()["attempt"] == self.instance["attempt"]
        assert self.role.processes(self.instance) == self.processes

    def lose_readiness(self):
        """`web` takes no call while its probe fails, although it would answer."""
        self.session.command(
            "exec", self.destination["id"], "--", "/bin/rm", "/tmp/www/data"
        )
        assert self.fetch(self.destination, "127.0.0.1") == "served\n"
        wait(
            lambda: self.fetch(self.instance, "web", expected=1) == "",
            "the end of the private route",
        )
        self.serve("data")
        self.verify()

    def log(self):
        attempt = self.role.root / "attempts" / self.instance["attempt"]
        kept = json.loads((attempt / "application-log.json").read_bytes())
        return base64.b64decode(kept["bytes"])

    def open_stream(self):
        self.session.command(
            "exec",
            self.instance["id"],
            "--",
            "/bin/busybox",
            "touch",
            "/tmp/start-stream",
        )
        wait(lambda: b"tick" in self.log(), "bytes of the private stream")
        assert b"stream-ended" not in self.log()

    def fenced(self):
        """Whether the stream ended and the next call was refused."""
        log = self.log()
        assert b"retry-accepted" not in log
        return b"stream-ended" in log and b"retry-denied" in log
