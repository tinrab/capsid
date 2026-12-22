#!/usr/bin/env python3
"""Verify application and guest-protocol behavior with real microVMs."""

import base64
import socket
import struct

from acceptance_arguments import HELLO, suite_parser
from acceptance_suite import suite
from guest_images import FIXTURE_PROCESS, digest
from guest_vm import Guest, exact, finish, launch, stop_guest


def main():
    args = suite_parser(__doc__, prepared=HELLO).parse_args()
    with suite(args, prepared_sha256=digest(args.prepared)) as report:

        def ready(guest):
            guest.wait(
                {"kind": "status"},
                lambda r: r.get("state", {}).get("application_ready", False),
            )

        first, second = Guest(report, args.prepared), Guest(report, args.prepared)
        for guest, marker in ((first, "first"), (second, "second")):
            launch(guest, marker)
            ready(guest)
        report.check("the application of each guest becomes ready")
        # Losing the creation response must not repeat the command's side effect.
        action = {
            "kind": "exec",
            "argv": [
                "/bin/sh",
                "-c",
                "echo once >> /state/events; echo private > /state/shared; cat /state/owner; echo error >&2; exit 7",
            ],
        }
        first.request(action, "retry-exec", lose_response=True)
        result = first.wait(
            {"kind": "exec_status", "exec_id": "retry-exec"},
            lambda r: r.get("state", {}).get("kind") == "exited",
        )
        assert result["state"]["outcome"] == {"kind": "code", "value": 7}, result
        assert base64.b64decode(result["state"]["stdout"]) == b"first\n"
        assert base64.b64decode(result["state"]["stderr"]) == b"error\n"
        report.check("an exec returns the exit code and both output streams")
        assert first.request(action, "retry-exec") == result
        changed = first.request(
            {"kind": "exec", "argv": ["echo", "different"]}, "retry-exec"
        )
        assert changed["kind"] == "error", changed
        once = first.execute(["cat", "/state/events"])
        assert base64.b64decode(once["stdout"]) == b"once\n", once
        report.check("an exec whose reply was lost runs once when it is retried")
        isolated = second.execute(
            ["/bin/sh", "-c", "test ! -e /state/shared && cat /state/owner"]
        )
        assert isolated["outcome"] == {"kind": "code", "value": 0}, isolated
        assert base64.b64decode(isolated["stdout"]) == b"second\n", isolated
        report.check("guests of one image don't see each other's files")
        orphan = first.execute(["/bin/sh", "-c", "sleep 0.05 & exit 0"])
        assert orphan["outcome"] == {"kind": "code", "value": 0}, orphan
        reaped = first.execute(
            [
                "/bin/sh",
                "-c",
                'for f in /proc/[0-9]*/stat; do if read pid name state rest < "$f"; then case "$state" in Z) echo "zombie:$pid"; exit 1;; esac; fi; done',
            ]
        )
        assert reaped["outcome"] == {"kind": "code", "value": 0}, reaped
        report.check("the guest agent reaps orphans")
        logs = first.request({"kind": "logs", "offset": 0})
        assert b"CAPSID_APP_READY" in base64.b64decode(logs["bytes"])
        assert logs["next_offset"] >= logs["offset"]
        report.check("the guest agent returns the application's log")
        # Malformed framing must terminate only that request, not the guest agent.
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
            stream.settimeout(3)
            stream.connect(str(first.root / "vsock.sock"))
            stream.sendall(b"CONNECT 1024\n")
            reply = bytearray()
            while not reply.endswith(b"\n"):
                reply.extend(exact(stream, 1))
                assert len(reply) <= 64, "oversized vsock acknowledgement"
            stream.sendall(struct.pack(">I", 65537))
        report.check(
            "a malformed frame ends only its own connection",
            first.request({"kind": "status"})["state"]["kind"] == "running",
        )
        stop_guest(first)
        stop_guest(second)
        report.check("a stop lets the application end by itself")
        for argv, expected in [
            (["/app/hello", "exit", "42"], {"kind": "code", "value": 42}),
            (["/app/hello", "ignore-term"], {"kind": "signal", "value": 9}),
        ]:
            guest = Guest(report, args.prepared)
            launch(guest, "mode-test", argv)
            if argv[1] == "ignore-term":
                ready(guest)
                guest.request({"kind": "stop", "grace_ms": 50})
            finish(guest, expected)
        report.check(
            "a guest reports its application's exit code, or the signal that ended it"
        )
        missing = Guest(report, args.prepared)
        missing.wait(
            {"kind": "hello"}, lambda r: r.get("state", {}).get("kind") == "ready"
        )
        failure = missing.request(
            {
                "kind": "launch",
                "argv": ["/does-not-exist"],
                "env": {},
                "settings": FIXTURE_PROCESS,
            },
            "missing-main",
        )
        assert failure["state"]["kind"] == "launch_failed", failure
        assert missing.request({"kind": "ack_exit"})["kind"] == "accepted"
        assert missing.process.wait(timeout=10) == 0
        report.check("a program that can't start is reported as a failed launch")
        report.succeed()


if __name__ == "__main__":
    main()
