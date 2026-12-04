#!/usr/bin/env python3
"""Verify application and guest-protocol behavior with real microVMs."""

import base64
import os
import shutil
import signal
import socket
import struct
import sys
from pathlib import Path

import scratch
from acceptance_arguments import HELLO, suite_parser
from acceptance_report import Report
from guest_images import FIXTURE_PROCESS, digest
from guest_vm import Guest, exact, finish, launch
from host_prerequisites import block, prerequisites


def main():
    parser = suite_parser(__doc__, "diagnostic-unjailed", prepared=HELLO)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    args.report_dir.mkdir(parents=True, exist_ok=False)
    work = Path(scratch.mkdtemp(prefix="capsid-guest-test-", default_dir="/var/tmp"))
    guests = []
    success = False
    try:
        for marker in ("first", "second"):
            guest = Guest(work, args.prepared, args.diagnostic_unjailed, guests)
            launch(guest, marker)
            guest.wait(
                {"kind": "status"},
                lambda r: r.get("state", {}).get("application_ready", False),
            )
        first, second = guests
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
        assert first.request(action, "retry-exec") == result
        changed = first.request(
            {"kind": "exec", "argv": ["echo", "different"]}, "retry-exec"
        )
        assert changed["kind"] == "error", changed
        once = first.execute(["cat", "/state/events"])
        assert base64.b64decode(once["stdout"]) == b"once\n", once
        isolated = second.execute(
            ["/bin/sh", "-c", "test ! -e /state/shared && cat /state/owner"]
        )
        assert isolated["outcome"] == {"kind": "code", "value": 0}, isolated
        assert base64.b64decode(isolated["stdout"]) == b"second\n", isolated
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
        logs = first.request({"kind": "logs", "offset": 0})
        assert b"CAPSID_APP_READY" in base64.b64decode(logs["bytes"])
        assert logs["next_offset"] >= logs["offset"]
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
        assert first.request({"kind": "status"})["state"]["kind"] == "running"
        for guest in (first, second):
            assert (
                guest.request({"kind": "stop", "grace_ms": 2000})["kind"] == "accepted"
            )
            finish(guest, {"kind": "code", "value": 0})
        for argv, expected in [
            (["/app/hello", "exit", "42"], {"kind": "code", "value": 42}),
            (["/app/hello", "ignore-term"], {"kind": "signal", "value": 9}),
        ]:
            guest = Guest(work, args.prepared, args.diagnostic_unjailed, guests)
            launch(guest, "mode-test", argv)
            if argv[1] == "ignore-term":
                guest.wait(
                    {"kind": "status"},
                    lambda r: r.get("state", {}).get("application_ready", False),
                )
                guest.request({"kind": "stop", "grace_ms": 50})
            finish(guest, expected)
        missing = Guest(work, args.prepared, args.diagnostic_unjailed, guests)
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
        success = True
    finally:
        errors = []
        for guest in guests:
            try:
                guest.close()
            except Exception as error:
                errors.append(error)
        for log in work.glob("*.log"):
            shutil.copyfile(log, args.report_dir / log.name)
        report = Report(
            args.report_dir,
            guest_count=len(guests),
            host_kernel=os.uname().release,
            manifest_sha256=digest(args.prepared),
            observed_processes=[
                guest.identity for guest in guests if guest.identity is not None
            ],
            state_root=None
            if all(guest.confirmed_stopped for guest in guests)
            else str(work),
            assertions=[
                "readiness",
                "exec_exit_status",
                "stdout_stderr",
                "lost_response_deduplication",
                "private_overlays",
                "orphan_reaping",
                "logs",
                "malformed_frame",
                "graceful_stop",
                "known_exit",
                "forced_stop",
                "launch_failure",
                "immutable_artifacts",
            ],
        )
        if success and not errors:
            report.succeed(diagnostic=args.diagnostic_unjailed)
        report.save()
        if all(guest.confirmed_stopped for guest in guests):
            shutil.rmtree(work)
        else:
            print(
                f"termination uncertain; resources preserved at {work}", file=sys.stderr
            )
        if errors:
            raise errors[0]
    print(
        "PASS "
        + ("DIAGNOSTIC ONLY (unjailed)" if args.diagnostic_unjailed else "JAILED")
        + ": application and guest-protocol checks"
    )
    return 0


if __name__ == "__main__":

    def interrupted(signum, _frame):
        raise KeyboardInterrupt(f"signal {signum}")

    signal.signal(signal.SIGTERM, interrupted)
    try:
        raise SystemExit(main())
    except (Exception, KeyboardInterrupt) as error:
        print(f"FAIL: {error}", file=sys.stderr)
        raise SystemExit(1) from error
