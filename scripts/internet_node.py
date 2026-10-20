"""Disposable internet-connected compute-node namespace for acceptance tests.

slirp4netns is only the outer test uplink. Cell owns the real per-VM kernel
networking inside this node; no host routes, interfaces, or resolver files change.
"""

import hashlib
import json
import os
import select
import shutil
import subprocess
import sys
from pathlib import Path

from acceptance_network import command, stop
from guest_images import digest


def run_node(script, arguments, report_dir):
    report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    original = os.readlink("/proc/self/ns/net")

    def links():
        return {
            (v["ifindex"], v["ifname"], v["address"])
            for v in json.loads(command("ip", "-json", "link", "show"))
        }

    before = links()
    resolver = hashlib.sha256(Path("/etc/resolv.conf").read_bytes()).hexdigest()
    node, uplink = None, None
    read_ready, write_ready = os.pipe()
    read_exit, write_exit = os.pipe()
    record = {
        "result": "failed",
        "kind": "disposable_rootless_node",
        "driver_sha256": digest(Path(__file__)),
        "slirp_version": command("slirp4netns", "--version").strip(),
        "slirp_sha256": digest(Path(shutil.which("slirp4netns"))),
    }
    try:
        with (
            (report_dir / "node.stderr").open("wb") as err,
            (report_dir / "uplink.log").open("wb") as uplink_log,
        ):
            node = subprocess.Popen(
                [
                    "unshare",
                    "--user",
                    "--map-root-user",
                    "--net",
                    "--mount",
                    sys.executable,
                    "-u",
                    str(script),
                    "--inside",
                    *arguments,
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=err,
                env=dict(os.environ, CELL_INTERNET_PARENT_NETNS=original),
            )
            if (
                not select.select([node.stdout], [], [], 10)[0]
                or node.stdout.readline() != b"CELL_NODE_WAITING\n"
            ):
                raise RuntimeError(
                    f"node did not start; inspect {report_dir / 'node.stderr'}"
                )
            uplink = subprocess.Popen(
                [
                    "slirp4netns",
                    "--configure",
                    "--mtu=1500",
                    "--disable-host-loopback",
                    "--disable-dns",
                    f"--ready-fd={write_ready}",
                    f"--exit-fd={read_exit}",
                    "--netns-type=path",
                    f"--userns-path=/proc/{node.pid}/ns/user",
                    f"/proc/{node.pid}/ns/net",
                    "wan0",
                ],
                pass_fds=(write_ready, read_exit),
                stdout=uplink_log,
                stderr=uplink_log,
            )
            os.close(write_ready)
            write_ready = None
            os.close(read_exit)
            read_exit = None
            if (
                not select.select([read_ready], [], [], 10)[0]
                or os.read(read_ready, 1) != b"1"
            ):
                raise RuntimeError(
                    f"internet uplink did not start; inspect {report_dir / 'uplink.log'}"
                )
            record["node_pid"] = node.pid
            node.stdin.write(b"UPLINK\n")
            node.stdin.flush()
            stdout, _ = node.communicate()
            (report_dir / "node.stdout").write_bytes(stdout)
            record["exit_code"] = node.returncode
            if node.returncode == 0:
                record["result"] = "pass"
                sys.stdout.buffer.write(stdout)
            else:
                sys.stderr.write(
                    (report_dir / "node.stderr").read_text(errors="replace")[-6000:]
                )
            return node.returncode
    finally:
        if node is not None:
            stop(node)
        if uplink is not None:
            stop(uplink)
        for fd in (read_ready, write_ready, read_exit, write_exit):
            if fd is not None:
                os.close(fd)
        for stream in () if node is None else (node.stdin, node.stdout):
            if stream and not stream.closed:
                stream.close()
        record["host_namespace_unchanged"] = (
            os.readlink("/proc/self/ns/net") == original
        )
        record["host_interfaces_unchanged"] = links() == before
        record["host_resolver_unchanged"] = (
            hashlib.sha256(Path("/etc/resolv.conf").read_bytes()).hexdigest()
            == resolver
        )
        if not all(
            record[k]
            for k in (
                "host_namespace_unchanged",
                "host_interfaces_unchanged",
                "host_resolver_unchanged",
            )
        ):
            record["result"] = "failed"
        (report_dir / "node.json").write_text(json.dumps(record, indent=2) + "\n")
        assert (
            record["host_namespace_unchanged"]
            and record["host_interfaces_unchanged"]
            and record["host_resolver_unchanged"]
        )


def configure_node(work):
    original = os.environ.get("CELL_INTERNET_PARENT_NETNS")
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError(
            "refusing to configure internet outside the disposable node namespace"
        )
    assert {
        v["ifname"] for v in json.loads(command("ip", "-json", "link", "show"))
    } == {"lo"}
    print("CELL_NODE_WAITING", flush=True)
    if sys.stdin.buffer.readline() != b"UPLINK\n":
        raise RuntimeError("internet uplink was not acknowledged")
    command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
    resolver = work / "node-resolv.conf"
    resolver.write_text("nameserver 1.1.1.1\noptions timeout:2 attempts:2\n")
    # unshare created a private mount namespace. This trusted plain-file bind
    # changes only this node's view, and never mounts a guest filesystem.
    command("mount", "--bind", resolver, "/etc/resolv.conf")
