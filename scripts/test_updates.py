#!/usr/bin/env python3
"""Exercise immutable service updates, pinned rollback, drain, and exclusive volumes."""

import http.client
import json
import shutil
import sqlite3
import threading
import uuid

from acceptance_arguments import IDENTITY_LAYOUT, LAYOUT, suite_parser
from acceptance_http import close_all, unused_port
from acceptance_http import fetch_ready as fetch
from acceptance_process import process
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, fault_injection
from manifest import write_manifest
from node_observer import NodeObserver
from registry_fixture import RegistryFixture
from service_programs import SERVER


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    args = parser.parse_args()
    faults = fault_injection(args.capsid)
    with suite(args) as report:
        registry = RegistryFixture(LAYOUT, IDENTITY_LAYOUT)
        report.defer(registry.close)
        root = report.state()
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.assets,
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        current = root / "test-bin/current"
        shutil.copyfile(args.capsid, current)
        current.chmod(0o700)
        flags = root / "faults"
        flags.mkdir(mode=0o700)
        clients = []

        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        @report.defer
        def release():
            close_all(clients)
            for flag in flags.iterdir():
                if not flag.name.endswith(".reached"):
                    flag.unlink()

        def inspect(name):
            return session.json("workload", "inspect", name)

        def definition(
            name,
            value,
            port,
            *,
            image=None,
            missing=False,
            volume=None,
            strategy="rolling",
            drain=15000,
        ):
            program = SERVER
            if volume:
                program = 'echo "$VALUE" >> /data/history; ' + program
            spec = {
                "name": name,
                "kind": "service",
                "image": image or f"{registry.authority}/test/app:latest",
                "entrypoint": "/bin/sh",
                "argv": ["-c", program],
                "published_ports": [f"{port}:8080"],
                "user": "0:0",
                "egress": "none",
                "restart": "never",
                "environment": {"VALUE": value},
                "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
                "readiness": {
                    "kind": "http",
                    "port": 8080,
                    "path": "/absent" if missing else "/data",
                    "interval_ms": 100,
                    "timeout_ms": 100,
                },
                "update": {
                    "strategy": strategy,
                    "ready_timeout_ms": 10000 if missing else 30000,
                    "drain_timeout_ms": drain,
                },
            }
            if volume:
                spec["mounts"] = [{"volume": volume, "target": "/data"}]
            return write_manifest(root, spec)

        def deploy(path, *argv):
            return session.json("deploy", path, *argv)

        def phase(name, wanted):
            value = inspect(name)
            if (value["workload"]["replicas"][0].get("rollout") or {}).get(
                "phase", {}
            ).get("kind") == wanted:
                return value
            return None

        def blocked_phase(name):
            value = inspect(name)
            rollout = value["workload"]["replicas"][0].get("rollout") or {}
            return value if rollout.get("phase", {}).get("blocked") else None

        def pause(name):
            flag = flags / name
            flag.with_suffix(".reached").unlink(missing_ok=True)
            flag.touch()
            return flag

        def unready_http(name):
            value = inspect(name)
            status = (value.get("candidate") or {}).get("observed", {}).get(
                "readiness"
            ) or {}
            if status.get("last_result") == {"kind": "http_status", "code": 404}:
                return value
            return None

        def stream(port):
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            connection.request("GET", "/cgi-bin/stream")
            response = connection.getresponse()
            assert response.status == 200 and response.read(5) == b"tick\n"
            clients.extend([response, connection])
            return response, connection

        def close_stream(pair):
            for client in pair:
                client.close()
                clients.remove(client)

        session.start()
        session.stop_daemon()
        session.capsid = current
        session.start()

        port = unused_port()
        initial_request = str(uuid.uuid4())
        first = deploy(definition("web", "v1", port), "--request-id", initial_request)
        session.wait(lambda: fetch(port) == b"v1\n")
        original = first["instance"]
        old_snapshot = json.loads(
            (root / "attempts" / original["attempt"] / "status.json").read_bytes()
        )
        publisher = first["publication"]["process"]
        held = stream(port)
        request = str(uuid.uuid4())
        accepted = deploy(definition("web", "v2", port), "-d", "--request-id", request)
        selected = accepted["submission"]
        assert accepted["workload"]["revision"] == selected["revision"]
        assert (
            accepted["workload"]["replicas"][0]["revision"] == first["revision"]["id"]
        )
        session.wait(lambda: fetch(port) == b"v2\n", timeout=40)
        during = session.wait(lambda: phase("web", "draining"))
        assert during["instance"]["id"] != original["id"]
        assert process(old_snapshot["runtime"]["process"])
        assert len(session.json("ps")) == 2
        assert held[0].read(5) == b"tick\n"
        session.crash_daemon()
        assert fetch(port) == b"v2\n" and held[0].read(5) == b"tick\n"
        session.start()
        assert inspect("web")["publication"]["process"] == publisher
        close_stream(held)
        changed = session.wait(lambda: phase("web", "succeeded"), timeout=30)
        assert changed["workload"]["revision"] == selected["revision"]
        assert not process(old_snapshot["supervisor"]) and not process(
            old_snapshot["runtime"]["process"]
        )
        assert not (root / "instances" / original["id"]).exists()
        report.check(
            "an update moves traffic to the ready VM and keeps the old one until its stream ends, also through a crash"
        )

        repeated = deploy(root / "web.toml", "--request-id", request)
        assert (
            repeated["submission"] == selected
            and repeated["instance"]["id"] == changed["instance"]["id"]
        )
        receipt = deploy(definition("web", "v1", port), "--request-id", initial_request)
        assert receipt["submission"]["revision"] == first["revision"]["id"]
        assert receipt["workload"]["revision"] == selected["revision"]
        assert fetch(port) == b"v2\n"
        report.check("a repeated deploy, also of an older revision, changes nothing")

        failed_path = definition("web", "broken", port, missing=True)
        deploy(failed_path, "-d")
        session.wait(lambda: unready_http("web"), timeout=15)
        assert fetch(port) == b"v2\n"
        assert (
            "rollout failed"
            in session.execute("deploy", failed_path, expected=FAILURE).stderr
        )
        failed = session.wait(lambda: phase("web", "failed"), timeout=30)
        assert (
            failed["workload"]["replicas"][0]["revision"]
            == changed["workload"]["replicas"][0]["revision"]
        )
        assert (
            failed["workload"]["revision"]
            != failed["workload"]["replicas"][0]["revision"]
        )
        assert failed["instance"]["id"] == changed["instance"]["id"]
        assert failed["candidate"]["observed"]["kind"] == "removed"
        assert failed["instance"]["attempt"] == changed["instance"]["attempt"]
        assert "release=broken" in session.command("logs", failed["candidate"]["id"])
        assert fetch(port) == b"v2\n"
        report.check(
            "an update that never gets ready removes its VM, and the old one serves on"
        )

        registry.selected = registry.other
        session.command("pull", registry.authority + "/test/app:latest")
        session.command("image", "prune", "--all")
        requests_before = len(registry.records)
        rollback_request = str(uuid.uuid4())
        rolled = session.json(
            "workload",
            "rollback",
            "web",
            first["revision"]["id"],
            "--request-id",
            rollback_request,
        )
        session.wait(lambda: fetch(port) == b"v1\n")
        assert rolled["workload"]["revision"] == first["revision"]["id"]
        assert (
            rolled["workload"]["replicas"][0]["run_request"]
            != first["workload"]["replicas"][0]["run_request"]
        )
        assert rolled["instance"]["spec"]["image"] == original["spec"]["image"]
        assert rolled["instance"]["id"] not in (
            original["id"],
            changed["instance"]["id"],
        )
        assert (
            session.command(
                "exec", rolled["instance"]["id"], "--", "/bin/cat", "/tmp/starts"
            )
            == "once\n"
        )
        assert len(registry.records) == requests_before
        assert (
            session.json(
                "workload",
                "rollback",
                "web",
                first["revision"]["id"],
                "--request-id",
                rollback_request,
            )["instance"]["id"]
            == rolled["instance"]["id"]
        )
        revisions = session.json("workload", "revisions", "web")
        report.check(
            "a rollback runs the revision's own image in a new VM, without the registry, after its tag moved",
            len(revisions) == 3,
        )

        registry.selected = registry.primary
        session.command("pull", registry.authority + "/test/app:latest")
        if faults:
            flag = pause("rollout_capacity")
            deploy(definition("web", "capacity", port), "-d")
            capacity = session.wait(lambda: blocked_phase("web"))
            assert capacity.get("candidate") is None and fetch(port) == b"v1\n"
            selected_capacity = capacity["workload"]["replicas"][0]["rollout"][
                "selection"
            ]
            session.crash_daemon()
            session.start()
            assert (
                inspect("web")["workload"]["replicas"][0]["rollout"]["selection"]
                == selected_capacity
            )
            assert len(session.json("ps")) == 1
            flag.unlink()
            session.wait(lambda: phase("web", "succeeded"), timeout=40)
            report.check(
                "an update without room says so, waits through a crash, and starts one VM once there is room",
                fetch(port) == b"capacity\n",
            )

            registry.manifest_gate = threading.Event()
            registry.index = registry.add_manifest(
                {
                    "schemaVersion": 2,
                    "mediaType": "application/vnd.oci.image.index.v1+json",
                    "manifests": [
                        {
                            "mediaType": registry.manifests[registry.other],
                            "digest": registry.other,
                            "size": len(registry.blobs[registry.other]),
                            "platform": {"os": "linux", "architecture": "amd64"},
                        }
                    ],
                }
            )
            deploy(
                definition(
                    "web",
                    "parent-gated",
                    port,
                    image=registry.authority + "/test/app:index",
                ),
                "-d",
            )
            session.wait(lambda: inspect("web").get("acquisition") is not None)
            flag = pause("rollout_before_create")
            registry.manifest_gate.set()
            prepared = session.wait(
                lambda: (
                    value
                    if (value := inspect("web"))["source"]["state"]["kind"] == "ready"
                    else None
                ),
                timeout=30,
            )
            assert prepared.get("candidate") is None
            pinned = prepared["source"]
            assert fetch(port) == b"capacity\n"
            session.command("image", "prune", "--all")
            session.crash_daemon()
            session.start()
            assert inspect("web").get("candidate") is None
            assert inspect("web")["source"] == pinned
            flag.unlink()
            session.wait(lambda: phase("web", "succeeded"), timeout=40)
            assert fetch(port) == b"parent-gated\n"
            assert (
                inspect("web")["instance"]["spec"]["image"] != original["spec"]["image"]
            )
            registry.manifest_gate = None
            report.check(
                "an update keeps the image it prepared through a prune and a crash before it makes its VM"
            )

            # Pin a revision that never gets a VM, cancel its launch, then use
            # that exact selection after the registry alias changes.
            flag = pause("rollout_before_create")
            uncreated_request = str(uuid.uuid4())
            uncreated_path = definition("web", "pinned-before-vm", port)
            uncreated = deploy(uncreated_path, "-d", "--request-id", uncreated_request)
            session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=30)
            selected_source = session.wait(
                lambda: (
                    value
                    if (value := inspect("web"))["source"]["state"]["kind"] == "ready"
                    else None
                ),
                timeout=30,
            )
            assert selected_source.get("candidate") is None
            original_launch = selected_source["workload"]["replicas"][0]["rollout"][
                "selection"
            ]["run_request"]
            pinned_source = selected_source["source"]
            session.command("stop", selected_source["instance"]["id"])
            session.wait(lambda: phase("web", "failed"), timeout=30)
            flag.unlink()
            assert inspect("web").get("candidate") is None
            assert inspect("web")["source"] == pinned_source
            session.command("start", selected_source["instance"]["id"])
            session.wait(lambda: fetch(port) is not None)
            registry.selected = registry.other
            session.command("pull", registry.authority + "/test/app:latest")
            session.command("image", "prune", "--all")
            session.crash_daemon()
            session.start()
            assert inspect("web")["source"] == pinned_source
            replay = deploy(uncreated_path, "-d", "--request-id", uncreated_request)
            assert (
                replay["submission"] == uncreated["submission"]
                and replay.get("candidate") is None
            )
            requests_before = len(registry.records)
            pinned_rollback = session.json(
                "workload", "rollback", "web", pinned_source["revision"]
            )
            assert (
                pinned_rollback["instance"]["spec"]["image"]
                == pinned_source["state"]["resolved"]["image"]
            )
            assert (
                pinned_rollback["instance"]["creation_input"]["manifest"]
                == pinned_source["state"]["manifest"]
            )
            assert (
                pinned_rollback["workload"]["replicas"][0]["run_request"]
                != original_launch
            )
            assert len(registry.records) == requests_before
            assert fetch(port) == b"pinned-before-vm\n"
            report.check(
                "a revision whose update was stopped before it had a VM can be rolled back to with its own image"
            )

            for index, checkpoint in enumerate(
                (
                    "rollout_accepted",
                    "rollout_created",
                    "rollout_ready",
                    "rollout_promoted",
                    "rollout_retiring",
                )
            ):
                flag = pause(checkpoint)
                value = f"checkpoint-{index}"
                accepted = deploy(definition("web", value, port, drain=0), "-d")
                session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=40)
                before = inspect("web")
                session.crash_daemon()
                session.start()
                after = inspect("web")
                assert (
                    after["workload"]["replicas"][0]["rollout"]["selection"]
                    == before["workload"]["replicas"][0]["rollout"]["selection"]
                )
                if before.get("candidate"):
                    assert (
                        after["candidate"]["attempt"] == before["candidate"]["attempt"]
                    )
                flag.unlink()
                session.wait(lambda: phase("web", "succeeded"), timeout=40)
                session.wait(lambda: fetch(port) == (value + "\n").encode())
                assert len(session.json("ps")) == 1
                flag.with_suffix(".reached").unlink()
            report.check(
                "a crash at each of the five steps of an update leaves one VM, of the new revision"
            )

            flag = pause("rollout_ready")
            accepted = deploy(definition("web", "cancelled", port), "-d")
            session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=40)
            before = inspect("web")
            session.command("stop", before["instance"]["id"])
            session.wait(lambda: phase("web", "failed"), timeout=30)
            flag.unlink()
            assert fetch(port) is None
            session.crash_daemon()
            session.start()
            assert inspect("web")["instance"]["observed"]["kind"] == "stopped"
            session.command("start", before["instance"]["id"])
            session.wait(lambda: fetch(port) is not None)
            report.check(
                "stopping the service cancels its update, and it stays stopped through a crash"
            )
        held = stream(port)
        deploy(definition("web", "forced-drain", port, drain=100), "-d")
        session.wait(lambda: phase("web", "succeeded"), timeout=40)
        # EOF is required; forced retirement can interrupt application output.
        held[0].read()
        close_stream(held)
        report.check(
            "the old VM and its streams end when the time to drain is over",
            fetch(port) == b"forced-drain\n",
        )
        if faults:
            flag = pause("rollout_created")
            deploy(definition("web", "removed-candidate", port), "-d")
            session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=40)
            before = inspect("web")
            removed = session.request(
                "POST",
                f"/v1/workloads/{first['workload']['id']}/remove",
                {"request_id": str(uuid.uuid4())},
            )
            assert removed["instance"]["desired"] == "stopped"
            assert removed["candidate"]["desired"] == "stopped"
            session.crash_daemon()
            session.start()
            flag.unlink()
        session.command("workload", "rm", first["workload"]["id"])
        if faults:
            deleted = inspect(first["workload"]["id"])
            assert deleted["instance"]["observed"]["kind"] == "removed"
            assert deleted["candidate"]["observed"]["kind"] == "removed"
            report.check(
                "removing a service during an update removes both VMs, also through a crash"
            )

        session.command("volume", "create", "data", "--size", "32MiB")
        port = unused_port()
        stateful = deploy(definition("writer", "one", port, volume="data"))
        initial_snapshot = json.loads(
            (
                root / "attempts" / stateful["instance"]["attempt"] / "status.json"
            ).read_bytes()
        )
        assert (
            "exclusive volumes and workspace writers require"
            in session.execute(
                "deploy",
                definition("writer", "two", port, volume="data"),
                expected=FAILURE,
            ).stderr
        )
        assert fetch(port) == b"one\n"
        if faults:
            flag = pause("rollout_before_create")
        accepted = deploy(
            definition(
                "writer", "two", port, volume="data", strategy="stop_before_start"
            ),
            "-d",
        )
        if faults:
            session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=30)
            assert inspect("writer").get("candidate") is None
            assert not process(initial_snapshot["supervisor"]) and not process(
                initial_snapshot["runtime"]["process"]
            )
            session.crash_daemon()
            session.start()
            assert inspect("writer").get("candidate") is None
            flag.unlink()
        stateful_changed = session.wait(
            lambda: phase("writer", "succeeded"), timeout=40
        )
        assert not process(initial_snapshot["supervisor"]) and not process(
            initial_snapshot["runtime"]["process"]
        )
        assert (
            session.command(
                "exec",
                stateful_changed["instance"]["id"],
                "--",
                "/bin/cat",
                "/data/history",
            )
            == "one\ntwo\n"
        )
        assert (
            stateful_changed["instance"]["spec"]["mounts"]
            == stateful["instance"]["spec"]["mounts"]
        )
        failed_path = definition(
            "writer",
            "broken",
            port,
            volume="data",
            strategy="stop_before_start",
            missing=True,
        )
        deploy(failed_path, "-d")
        session.wait(lambda: unready_http("writer"), timeout=15)
        assert (
            "rollout failed"
            in session.execute("deploy", failed_path, expected=FAILURE).stderr
        )
        failed_stateful = session.wait(lambda: phase("writer", "failed"), timeout=30)
        assert failed_stateful["instance"]["observed"]["kind"] == "stopped"
        assert failed_stateful["candidate"]["observed"]["kind"] == "removed"
        assert (
            "declarative workload"
            in session.execute("volume", "rm", "--yes", "data", expected=FAILURE).stderr
        )
        rolled = session.json(
            "workload", "rollback", "writer", stateful["revision"]["id"]
        )
        assert (
            session.command(
                "exec", rolled["instance"]["id"], "--", "/bin/cat", "/data/history"
            )
            == "one\ntwo\nbroken\none\n"
        )
        stateless = deploy(
            definition("writer", "stateless", port, strategy="stop_before_start")
        )
        session.command("scale", "writer", "--replicas", "2")
        session.wait(lambda: len(inspect("writer")["publication"]["targets"]) == 2)
        before = inspect("writer")
        assert before["workload"]["revision"] == stateless["revision"]["id"]
        assert all(
            not entry["instance"]["spec"].get("mounts", [])
            for entry in before["replicas"]
        )
        rejected_request = str(uuid.uuid4())
        rejected = session.execute(
            "workload",
            "rollback",
            "writer",
            stateful["revision"]["id"],
            "--request-id",
            rejected_request,
            "-d",
            expected=FAILURE,
        )
        assert (
            "exclusive volumes and workspace writers permit at most one replica"
            in rejected.stderr
        )
        assert inspect("writer")["workload"] == before["workload"]
        assert {
            entry["instance"]["attempt"] for entry in inspect("writer")["replicas"]
        } == {entry["instance"]["attempt"] for entry in before["replicas"]}
        with sqlite3.connect(root / "controller.db") as connection:
            assert (
                connection.execute(
                    "SELECT COUNT(*) FROM requests WHERE kind='workload' AND request=?",
                    (rejected_request,),
                ).fetchone()[0]
                == 0
            )
        session.command("scale", "writer", "--replicas", "1")
        single = session.json(
            "workload",
            "rollback",
            "writer",
            stateful["revision"]["id"],
            "--request-id",
            rejected_request,
        )
        assert (
            single["instance"]["spec"]["mounts"]
            == stateful["instance"]["spec"]["mounts"]
        )
        assert single["workload"]["desired_replicas"] == 1
        assert (
            session.command(
                "exec", single["instance"]["id"], "--", "/bin/cat", "/data/history"
            )
            == "one\ntwo\nbroken\none\none\n"
        )
        report.check(
            "a rollback to a revision with a volume is refused with two replicas, and the same request works with one"
        )
        session.command("workload", "rm", "writer")
        session.command("volume", "rm", "--yes", "data")
        report.check(
            "a service with a volume stops before its update starts, and keeps the volume and its data"
        )

        assert session.json("workload", "ls") == []
        assert session.json("ps") == []
        report.succeed()


if __name__ == "__main__":
    main()
