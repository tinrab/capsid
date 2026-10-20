#!/usr/bin/env python3
"""Drive service deployment and scaling through real SSH with a client that has no VMM tools."""

import argparse
import http.client
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites
from ssh_fixture import SshFixture
from test_remote import transport_processes
from test_scaling import PROGRAM

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-ssh-scale-", default_dir="/var/tmp"))
    (root / "node").mkdir(mode=0o700)
    (root / "client-bin").mkdir(mode=0o700)
    node = CliSession(
        args.cell, root / "node", args.report_dir, args.diagnostic_unjailed, args.assets
    )
    client = root / "client-bin/cell"
    shutil.copyfile(args.cell, client)
    client.chmod(0o700)
    (root / "client-bin/ssh").symlink_to(shutil.which("ssh"))
    fixture = SshFixture(root / "ssh")
    env = dict(
        os.environ, CELL_CONFIG_DIR=str(root / "config"), PATH=str(root / "client-bin")
    )
    checks, identities, streams = [], {}, []
    child, clean = None, False
    preexisting = transport_processes()
    report = {
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(client),
        "driver_sha256": digest(Path(__file__)),
        "program_driver_sha256": digest(REPO / "scripts/test_scaling.py"),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "topology": "real loopback SSH server and a separate client environment on one host",
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def command(*argv):
        result = subprocess.run(
            [str(client), *map(str, argv)],
            env=env,
            capture_output=True,
            text=True,
            timeout=90,
        )
        assert result.returncode == 0, (
            argv,
            result.returncode,
            result.stdout,
            result.stderr,
        )
        return result.stdout

    def remote(*argv):
        return command("--context", "server", *argv)

    def remember():
        for path in list((node.root / "attempts").glob("*/status.json")) + list(
            (node.root / "publishers").glob("*/status.json")
        ):
            try:
                value = json.loads(path.read_bytes())
            except FileNotFoundError:
                continue
            records = (
                [value["process"]] if "process" in value else [value["supervisor"]]
            )
            if value.get("vmm", {}).get("kind") == "running":
                records.append(value["vmm"]["process"])
            for record in records:
                identities[(record["pid"], record["start_ticks"])] = record

    def inspect():
        remember()
        return json.loads(node.command("workload", "inspect", "web"))

    def scale(count, *options):
        return json.loads(
            remote("scale", "web", "--replicas", str(count), "--json", *options)
        )

    def settled(count):
        value = inspect()
        if len(value["replicas"]) != count:
            return None
        if not all(
            entry["instance"]
            and entry["replica"]["state"]["kind"] == "bound"
            and entry["instance"]["observed"].get("application_ready")
            for entry in value["replicas"]
        ):
            return None
        return value if len(value["publication"]["targets"]) == count else None

    try:
        node.start()
        fixture.start()
        command(
            "context",
            "add",
            "server",
            "--endpoint",
            "ssh://cell-test",
            "--remote-socket",
            node.socket_path,
            "--remote-cell",
            node.cell,
            "--ssh-config",
            fixture.client_config,
        )
        source = root / "caller-image"
        shutil.copytree(REPO / "fixtures/oci/hello", source)
        remote("image", "import", source, "--name", "app")
        port = unused_port()
        definition = root / "caller-service.toml"
        definition.write_text(
            'name="web"\nkind="service"\nimage="app"\nreplicas=1\negress="none"\n'
            f'entrypoint="/bin/sh"\ncommand=["-c",{json.dumps(PROGRAM)}]\npublish=["{port}:8080"]\n'
            '[environment]\nVALUE="remote"\n[resources]\ncpu=1\nmemory="128MiB"\nwritable="32MiB"\n'
            '[readiness]\nkind="http"\nport=8080\npath="/data"\ninterval_ms=100\ntimeout_ms=100\n'
            "[update]\ndrain_timeout_ms=30000\n"
        )
        first = json.loads(remote("deploy", definition, "--json"))
        first = node.wait(lambda: settled(1), timeout=40)
        publisher = first["publication"]["process"]
        source_pin = first["source"]
        original = first["replicas"][0]["instance"]
        assert not shutil.which("firecracker", path=env["PATH"])
        three = scale(3)
        three = node.wait(lambda: settled(3), timeout=40)
        assert three["replicas"][0]["instance"]["attempt"] == original["attempt"]
        assert len(json.loads(remote("workload", "inspect", "web"))["replicas"]) == 3
        assert (
            three["source"] == source_pin
            and three["publication"]["process"] == publisher
        )
        checked(
            "caller_definition_and_scale_command_control_three_real_server_replicas_without_local_vmm_tools"
        )

        for _ in range(3):
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            connection.request("GET", "/cgi-bin/stream")
            response = connection.getresponse()
            assert response.status == 200 and response.readline() == b"remote\n"
            boot = response.readline()
            assert response.readline() == b"tick\n"
            streams.append((connection, response, boot))
        assert len({boot for _, _, boot in streams}) == 3
        request = str(uuid.uuid4())
        child = subprocess.Popen(
            [
                str(client),
                "--context",
                "server",
                "scale",
                "web",
                "--replicas",
                "2",
                "--request-id",
                request,
                "--json",
            ],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        def draining():
            value = inspect()
            return (
                value
                if value["workload"]["desired_replicas"] == 2
                and any(
                    entry["replica"]["state"].get("phase", {}).get("kind") == "draining"
                    for entry in value["replicas"]
                )
                else None
            )

        before = node.wait(draining)
        assert child.poll() is None
        fixture.stop()
        output, error = child.communicate(timeout=15)
        assert child.returncode != 0, (output, error)
        assert inspect()["publication"]["process"] == publisher
        for _, response, _ in streams:
            assert response.readline() == b"tick\n"
        fixture.start()
        for connection, response, _ in streams:
            response.close()
            connection.close()
        streams.clear()
        replay = scale(2, "--request-id", request)
        replay = node.wait(lambda: settled(2), timeout=30)
        assert {entry["instance"]["id"] for entry in replay["replicas"]}.issubset(
            entry["instance"]["id"] for entry in three["replicas"]
        )
        assert replay["workload"]["generation"] == before["workload"]["generation"]
        assert replay["publication"]["process"] == publisher
        checked(
            "ssh_outage_during_scale_down_leaves_server_streams_and_intent_alive_and_same_request_finishes_without_duplicate_vms"
        )

        node.crash_daemon()
        node.start()
        scale(0)
        empty = node.wait(lambda: settled(0), timeout=30)
        assert (
            empty["publication"]["process"] == publisher
            and empty["source"] == source_pin
        )
        assert json.loads(remote("ps", "--json")) == []
        checked(
            "remote_scale_to_zero_after_controller_loss_preserves_publisher_and_revision_pin"
        )
        grown = scale(1)
        grown = node.wait(lambda: settled(1), timeout=40)
        assert (
            grown["source"] == source_pin
            and grown["publication"]["process"] == publisher
        )
        assert grown["replicas"][0]["instance"]["id"] not in {
            entry["instance"]["id"] for entry in three["replicas"]
        }
        assert remote(
            "exec",
            grown["replicas"][0]["instance"]["id"],
            "--",
            "/bin/cat",
            "/tmp/www/data",
        ).startswith("remote\n")
        checked(
            "remote_scale_up_after_zero_uses_new_incarnation_and_the_same_pinned_image"
        )
        remember()
        remote("workload", "rm", "web")
        node.wait(lambda: all(not process(record) for record in identities.values()))
        assert json.loads(remote("ps", "--json")) == []
        replacement = json.loads(remote("deploy", definition, "--json"))
        replacement = node.wait(lambda: settled(1), timeout=40)
        assert replacement["workload"]["id"] != first["workload"]["id"]
        assert replacement["source"]["request_id"] != source_pin["request_id"]
        old_receipt = scale(2, "--request-id", request)
        assert (
            old_receipt["workload"]["id"] == first["workload"]["id"]
            and old_receipt["workload"]["state"]["kind"] == "removed"
        )
        assert old_receipt["submission"]["replicas"] == 2
        current = inspect()
        assert (
            current["workload"]["id"] == replacement["workload"]["id"]
            and current["workload"]["desired_replicas"] == 1
        )
        assert (
            current["replicas"][0]["instance"]["attempt"]
            == replacement["replicas"][0]["instance"]["attempt"]
        )
        remember()
        remote("workload", "rm", "web")
        node.wait(lambda: all(not process(record) for record in identities.values()))
        checked(
            "historical_scale_receipt_remains_bound_to_removed_service_after_remote_name_reuse"
        )
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        if child and child.poll() is None:
            child.terminate()
            child.wait(timeout=15)
        if child:
            for stream in (child.stdout, child.stderr):
                if stream:
                    stream.close()
        for connection, response, _ in streams:
            response.close()
            connection.close()
        try:
            if node.daemon is None or node.daemon.poll() is not None:
                node.start()
            remember()
            for workload in json.loads(node.command("workload", "ls", "--json")):
                node.command("workload", "rm", workload["id"])
        except Exception:
            clean = False
            report["cleanup_error"] = traceback.format_exc()
        finally:
            node.stop_daemon()
            fixture.stop()
        deadline = time.monotonic() + 10
        while True:
            remaining = {
                key: record
                for key, record in transport_processes(root).items()
                if key not in preexisting
            }
            if not remaining or time.monotonic() >= deadline:
                break
            time.sleep(0.05)
        if remaining:
            clean = False
            report["transport_cleanup_error"] = list(remaining.values())
        if any(process(record) for record in identities.values()):
            clean = False
        if clean:
            checked(
                "all_recorded_server_processes_and_owned_ssh_transports_are_terminated"
            )
        report["observed_processes"] = list(identities.values())
        report["state_root"] = None if clean else str(root)
        report["result"] = (
            ("diagnostic_pass" if args.diagnostic_unjailed else "pass")
            if clean
            else "failed"
        )
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(f"RETAINED: {root}", file=sys.stderr)
    print(f"PASS: {len(checks)} remote scaling checks through SSH and real KVM")
    return 0


if __name__ == "__main__":
    sys.exit(main())
