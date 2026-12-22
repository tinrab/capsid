"""The guest storage service over vsock: protocol constants, RPCs, routes, and the storage guest."""

import base64
import json
import select
import socket
import struct
import subprocess
import threading
import uuid

from acceptance_process import wait_until
from guest_images import make_disk, rust_constant
from guest_vm import Guest, exact, launch


def execute(guest, command, *, success=True):
    result = guest.execute(["/bin/sh", "-c", command])
    assert not result["truncated"], "probe output exceeded its observation bound"
    passed = result["outcome"] == {"kind": "code", "value": 0}
    assert passed == success, {
        "command": command,
        "outcome": result["outcome"],
        "stdout": base64.b64decode(result["stdout"]).decode(errors="replace"),
        "stderr": base64.b64decode(result["stderr"]).decode(errors="replace"),
    }
    return base64.b64decode(result["stdout"]).decode()


def constant(source, name):
    return rust_constant(f"capsid-protocol/src/{source}", name)


VERSION = constant("lib.rs", "VERSION")
CONTROL_PORT = constant("ports.rs", "WORKSPACE_CONTROL")
DATA_PORT = constant("ports.rs", "WORKSPACE_DATA")


def identity():
    return str(uuid.uuid4())


def connect(guest, port):
    stream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        stream.settimeout(3)
        stream.connect(str(guest.root / "vsock.sock"))
        stream.sendall(f"CONNECT {port}\n".encode())
        reply = bytearray()
        while not reply.endswith(b"\n") and len(reply) < 64:
            reply.extend(exact(stream, 1))
        assert reply.startswith(b"OK "), reply
        return stream
    except BaseException:
        stream.close()
        raise


def send(stream, value):
    payload = json.dumps(value).encode()
    assert len(payload) <= 65536
    stream.sendall(struct.pack(">I", len(payload)) + payload)


def receive(stream):
    length = struct.unpack(">I", exact(stream, 4))[0]
    assert 0 < length <= 65536
    return json.loads(exact(stream, length))


class GuestStream:
    """The host's end of a stream that a guest opened, as `capsid-protocol`'s
    `stream` frames it. Its connection is never cut here, so none resumes."""

    DATA, END, TAKEN, STOP, PING, GONE = range(6)
    WINDOW = 256 * 1024
    MAX_DATA = 16 * 1024

    @classmethod
    def accept(cls, wire):
        opened = receive(wire)
        assert opened["version"] == VERSION, opened
        if opened["resumes"]:
            wire.sendall(struct.pack(">BQ", cls.GONE, 0))
            return None
        return cls(wire)

    def __init__(self, wire):
        self.wire = wire
        self.buffer = bytearray()
        self.ended = False
        self.taken = self.sent = self.acknowledged = 0
        # Each side says first what it has, and sends data after that.
        self.put(self.TAKEN, 0)
        self.frame()

    def fileno(self):
        return self.wire.fileno()

    def put(self, kind, value, data=b""):
        self.wire.sendall(struct.pack(">BQ", kind, value) + data)

    def frame(self):
        kind, value = struct.unpack(">BQ", exact(self.wire, 9))
        if kind == self.DATA:
            self.buffer += exact(self.wire, value)
            self.taken += value
            self.put(self.TAKEN, self.taken)
        elif kind == self.END:
            self.ended = True
            self.taken += 1
            self.put(self.TAKEN, self.taken)
        elif kind == self.TAKEN:
            self.acknowledged = value

    def recv(self, count):
        while not self.buffer and not self.ended:
            self.frame()
        data = bytes(self.buffer[:count])
        del self.buffer[:count]
        return data

    def sendall(self, data):
        for start in range(0, len(data), self.MAX_DATA):
            piece = data[start : start + self.MAX_DATA]
            while self.sent + len(piece) - self.acknowledged > self.WINDOW:
                self.frame()
            self.put(self.DATA, len(piece), piece)
            self.sent += len(piece)

    def end(self):
        """Say that nothing follows, and wait until the guest has taken all."""
        self.put(self.END, 0)
        self.sent += 1
        while self.acknowledged < self.sent:
            self.frame()


def rpc(storage, action, *, lose_response=False, error=False):
    with connect(storage, CONTROL_PORT) as stream:
        send(
            stream,
            {"version": VERSION, "storage_attempt": storage.id, "action": action},
        )
        if lose_response:
            return None
        response = receive(stream)
        assert (
            response["version"] == VERSION and response["storage_attempt"] == storage.id
        ), response
        result = response["result"]
        assert (result["kind"] == "error") == error, result
        return result


class Route:
    """Fixture host chooses the grant and destination; client bytes cannot alter them."""

    def __init__(self, client, storage, port, grant):
        self.storage, self.client, self.port, self.grant = storage, client, port, grant
        self.stop = threading.Event()
        self.error = None
        self.listener = client.listener(port)
        self.listener.settimeout(0.1)
        self.thread = threading.Thread(target=self.run)
        self.thread.start()

    def run(self):
        try:
            while not self.stop.is_set():
                try:
                    client, _ = self.listener.accept()
                    break
                except TimeoutError:
                    pass
            else:
                return
            with client, connect(self.storage, DATA_PORT) as server:
                send(
                    server,
                    {
                        "version": VERSION,
                        "storage_attempt": self.storage.id,
                        "grant": self.grant["id"],
                        "attempt": self.client.id,
                    },
                )
                response = receive(server)
                assert response == {"kind": "connected", "grant": self.grant["id"]}, (
                    response
                )
                client.settimeout(2)
                while not self.stop.is_set():
                    ready, _, _ = select.select([client, server], [], [], 0.1)
                    for source in ready:
                        data = source.recv(65536)
                        if not data:
                            return
                        (server if source is client else client).sendall(data)
        except BaseException as error:
            self.error = repr(error)

    def close(self):
        self.stop.set()
        self.thread.join(timeout=5)
        self.listener.close()
        assert not self.thread.is_alive(), "route termination unconfirmed"
        assert self.error is None, self.error


def mount(report, client, storage, port, grant, target="/mnt/alpha"):
    execute(
        client,
        f"mkdir -p {target}; /bin/busybox mount -t tmpfs -o ro,nodev,nosuid,size=4k unavailable {target}",
    )
    report.defer(Route(client, storage, port, grant).close)
    result = client.request(
        {
            "kind": "exec",
            "argv": ["/bin/workspace-probe", "mount", str(port), target],
        },
        f"mount-{port}",
    )
    assert result["kind"] == "exec", result

    def mounted():
        if f" {target} fuse.sshfs " in execute(client, "cat /proc/mounts"):
            return True
        status = client.request({"kind": "exec_status", "exec_id": f"mount-{port}"})
        assert status["state"]["kind"] != "exited", status
        return False

    wait_until(mounted, 10, description="workspace service mount")


def grant(storage, workspace, client, access="read_write"):
    return {
        "id": identity(),
        "workspace": workspace,
        "attachment": identity(),
        "generation": 1,
        "instance": identity(),
        "attempt": client.id,
        "storage_attempt": storage.id,
        "access": access,
    }


def start_service(storage, number):
    request_id = f"service-{number}"
    result = storage.request(
        {
            "kind": "exec",
            "argv": [
                "/bin/capsid-workspace",
                "serve",
                "/storage",
                "/bin/sftp-server",
            ],
        },
        request_id,
    )
    assert result["kind"] == "exec", result

    def hello():
        status = storage.request({"kind": "exec_status", "exec_id": request_id})
        assert status["state"]["kind"] != "exited", status
        return rpc(storage, {"kind": "hello"})

    # The service answers hello once it listens; until then connecting fails.
    return wait_until(
        hello, 10, ignored=(OSError,), description="storage service hello"
    )


def quota_disk(path, size_mib):
    """An empty ext4 disk with user quotas. No filesystem tool of the host touches
    it once a guest has mounted it."""
    make_disk(path, size_mib=size_mib)
    subprocess.run(
        ["tune2fs", "-O", "quota", "-Q", "usrquota", "-m", "10", str(path)],
        check=True,
        capture_output=True,
        timeout=30,
    )
    return path


def storage_guest(report, prepared, disk):
    storage = Guest(
        report,
        prepared,
        memory_mib=512,
        extra_drives=[
            {
                "drive_id": "workspaces",
                "path_on_host": str(disk),
                "is_root_device": False,
                "is_read_only": False,
            }
        ],
    )
    storage.wait({"kind": "hello"}, lambda r: r.get("state", {}).get("kind") == "ready")
    mounted = storage.request(
        {
            "kind": "mount_volumes",
            "layout": {
                "mounts": [{"device": 0, "target": "/storage", "read_only": False}]
            },
        }
    )
    assert mounted == {"kind": "state", "state": {"kind": "ready"}}, mounted
    launch(storage, "storage")
    start_service(storage, 1)
    return storage
