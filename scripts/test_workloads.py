#!/usr/bin/env python3
"""Prove declarative service identity, recovery, and cleanup through real CLI and KVM."""

import argparse
import http.client
import json
import shutil
import socket
import subprocess
import sys
import traceback
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import CONTROLLER_SCHEMA_VERSION, digest
from registry_fixture import RegistryFixture
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
SERVICE = 'echo "$VALUE"; echo once >> /tmp/deploy-starts; while :; do sleep 1; done'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--older", type=Path)
    parser.add_argument("--faults", action="store_true")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-wl-", default_dir="/var/tmp"))
    registry = RegistryFixture(
        REPO / "fixtures/oci/hello", REPO / "fixtures/oci/identity"
    )
    session = CliSession(
        args.cell,
        root,
        args.report_dir,
        args.diagnostic_unjailed,
        args.assets,
        daemon_args=("--registry-http-loopback", registry.authority),
    )
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    checks, identities = [], []
    clean = False
    report = {
        "result": "failed",
        "checks": checks,
        "driver_sha256": digest(Path(__file__)),
        "cell_sha256": digest(session.cell),
        "faults_injected": args.faults,
        "guest_assets": json.loads(args.assets.read_bytes()),
        "registry_manifest": registry.primary,
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def definition(name, *, image=None, command=SERVICE, volume=None, extra=""):
        path = root / f"{name}.toml"
        text = (
            f'name = "{name}"\nkind = "service"\nimage = {json.dumps(image or registry.authority + "/test/app:latest")}\n'
            f'entrypoint = "/bin/sh"\ncommand = ["-c", {json.dumps(command)}]\n'
            'egress = "none"\nrestart = "never"\n' + extra + "\n"
            '[environment]\nVALUE = "declared-environment"\n'
            '[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n'
        )
        if volume:
            text += f'[[mounts]]\nvolume = "{volume}"\ntarget = "/data"\n'
        path.write_text(text)
        return path

    def inspect(target):
        return json.loads(session.command("workload", "inspect", target))

    def deploy(path, *options):
        return json.loads(session.command("deploy", path, "--json", *options))

    def remember(instance):
        snapshot = json.loads(
            (root / "attempts" / instance["attempt"] / "status.json").read_bytes()
        )
        identities.extend([snapshot["supervisor"], snapshot["vmm"]["process"]])

    def running(name):
        value = inspect(name)
        if value["instance"] and value["instance"]["observed"]["kind"] == "running":
            return value
        return None

    def send(path, body):
        connection = session.send(path, body)
        try:
            response = connection.getresponse()
            value = json.loads(response.read())
            assert response.status == 200, value
            return value
        finally:
            connection.close()

    try:
        session.start()
        invalid = definition("invalid", extra="replicas = 17")
        assert "0..16" in session.execute("deploy", invalid, expected=1).stderr
        invalid.write_text(
            invalid.read_text().replace("replicas = 17", "health = '/ready'")
        )
        assert "unknown field" in session.execute("deploy", invalid, expected=1).stderr
        assert json.loads(session.command("workload", "ls", "--json")) == []
        assert registry.records == []
        checked("unsupported_configuration_fails_before_declaration_or_acquisition")

        path = definition("web")
        request = str(uuid.uuid4())
        first = deploy(path, "--request-id", request)
        workload = first["workload"]
        instance = first["instance"]
        remember(instance)
        instance_id = instance["id"]
        session.wait(
            lambda: "declared-environment" in session.command("logs", instance_id)
        )
        assert (
            session.command("exec", instance_id, "--", "/bin/cat", "/tmp/deploy-starts")
            == "once\n"
        )
        assert instance["spec"]["resources"] == {
            "vcpus": 1,
            "memory_mib": 128,
            "writable_mib": 32,
        }
        checked(
            "normal_deploy_acquires_oci_image_and_launches_one_real_service_with_declared_configuration"
        )

        registry.selected = registry.other
        requests_before = len(registry.records)
        path.write_text("# Equivalent parsed definition\n" + path.read_text())
        with ThreadPoolExecutor(max_workers=2) as pool:
            repeated = list(pool.map(lambda _: deploy(path), range(2)))
        assert all(
            item["workload"] == workload
            and item["instance"]["attempt"] == instance["attempt"]
            for item in repeated
        )
        assert len(registry.records) == requests_before
        assert len(json.loads(session.command("ps", "--json"))) == 1
        assert (
            session.command("exec", instance_id, "--", "/bin/cat", "/tmp/deploy-starts")
            == "once\n"
        )
        checked(
            "concurrent_equivalent_deploys_keep_revision_instance_attempt_and_original_tag_selection"
        )

        lost_request = str(uuid.uuid4())
        connection = session.send(
            "/v1/workloads",
            {"request_id": lost_request, "spec": first["revision"]["spec"]},
        )
        assert connection.getresponse().status == 200
        connection.close()  # Discard the accepted body; only retry may reveal its result.
        session.crash_daemon()
        session.start()
        after = deploy(path, "--request-id", lost_request)
        assert (
            after["workload"] == workload
            and after["instance"]["attempt"] == instance["attempt"]
        )
        checked(
            "lost_deploy_response_and_controller_restart_adopt_the_same_live_attempt"
        )

        changed = definition("web", extra='publish = ["9999:80"]')
        assert (
            "host bindings cannot change"
            in session.execute("deploy", changed, expected=1).stderr
        )
        assert inspect("web")["revision"] == first["revision"]
        assert len(json.loads(session.command("ps", "--json"))) == 1
        path = definition("web")
        checked(
            "host_binding_changes_are_rejected_without_replacing_the_running_revision"
        )

        session.command("stop", instance_id)
        session.crash_daemon()
        session.start()
        stopped = deploy(path)
        assert stopped["instance"]["observed"]["kind"] == "stopped"
        assert stopped["instance"]["attempt"] == instance["attempt"]
        session.command("start", instance_id)
        restarted = session.wait(lambda: running("web"))
        remember(restarted["instance"])
        assert restarted["instance"]["id"] == instance_id
        assert restarted["instance"]["attempt"] != instance["attempt"]
        session.wait(
            lambda: (
                session.command(
                    "exec", instance_id, "--", "/bin/cat", "/tmp/deploy-starts"
                )
                == "once\nonce\n"
            )
        )
        assert deploy(path)["instance"]["attempt"] == restarted["instance"]["attempt"]
        checked(
            "manual_stop_remains_stopped_across_reapply_and_recovery_and_explicit_start_preserves_disk"
        )

        removal = str(uuid.uuid4())
        removed = json.loads(
            session.command("workload", "rm", "web", "--request-id", removal, "--json")
        )
        assert removed["workload"]["state"]["kind"] == "removed"
        assert removed["instance"]["observed"]["kind"] == "removed"
        assert not (root / "instances" / instance_id).exists()
        assert all(not process(identity) for identity in identities)
        replacement = deploy(path)
        remember(replacement["instance"])
        assert replacement["workload"]["id"] != workload["id"]
        assert deploy(path, "--request-id", request)["workload"]["id"] == workload["id"]
        old_remove = json.loads(
            session.command("workload", "rm", "web", "--request-id", removal, "--json")
        )
        assert old_remove["workload"]["id"] == workload["id"]
        assert running("web")["workload"]["id"] == replacement["workload"]["id"]
        session.command("workload", "rm", "web")
        checked(
            "removal_confirms_owned_process_and_disk_cleanup_and_old_retries_cannot_touch_name_reuse"
        )

        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        http_path = definition(
            "http",
            command="exec /bin/busybox httpd -f -p 127.0.0.1:8080 -h /state",
            extra=f'publish = ["{port}:8080"]',
        )
        http_service = deploy(http_path)
        remember(http_service["instance"])

        def fetch():
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            try:
                connection.request("GET", "/hard-source")
                response = connection.getresponse()
                return response.status == 200 and response.read() == b"linked\n"
            finally:
                connection.close()

        session.wait(fetch)
        session.crash_daemon()
        session.start()
        session.wait(fetch)
        assert (
            inspect("http")["instance"]["attempt"]
            == http_service["instance"]["attempt"]
        )
        session.command("workload", "rm", "http")
        checked(
            "declarative_tcp_publication_serves_real_http_and_survives_controller_loss"
        )

        session.command("volume", "create", "data", "--size", "32MiB")
        volume_path = definition(
            "writer", volume="data", command="echo durable > /data/marker; " + SERVICE
        )
        writer = deploy(volume_path)
        remember(writer["instance"])
        volume = json.loads(session.command("volume", "inspect", "data"))
        assert volume["workloads"] == [writer["workload"]["id"]]
        assert (
            "declarative workload"
            in session.execute("volume", "rm", "data", expected=1).stderr
        )
        session.command("workload", "rm", "writer")
        reference = first["revision"]["spec"]["image"]
        assert (
            session.command(
                "run",
                "--rm",
                "--pull",
                "never",
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                "--mount",
                "volume=data,target=/data,mode=ro",
                "--entrypoint",
                "/bin/cat",
                reference,
                "--",
                "/data/marker",
            )
            == "durable\n"
        )
        checked(
            "declarations_pin_named_volume_identity_and_removal_preserves_its_committed_contents"
        )

        failed_path = definition(
            "unavailable", image="not-cached", volume="data", extra='pull = "never"'
        )
        assert "not cached" in session.execute("deploy", failed_path, expected=1).stderr
        failure = inspect("unavailable")
        assert failure["workload"]["replicas"][0]["state"]["kind"] == "failed"
        assert failure["instance"] is None
        assert (
            "declarative workload"
            in session.execute("volume", "rm", "data", expected=1).stderr
        )
        session.command("workload", "rm", "unavailable")
        session.command("volume", "rm", "data")
        checked(
            "failed_acquisition_retains_a_visible_declaration_and_storage_pins_until_explicit_removal"
        )

        if args.faults:
            registry.selected = registry.primary
            for checkpoint in (
                "workload_accepted",
                "workload_created",
                "workload_deleting",
                "workload_removed",
            ):
                flag = faults / checkpoint
                if checkpoint in ("workload_accepted", "workload_created"):
                    flag.touch()
                checkpoint_path = definition(checkpoint)
                identity = str(uuid.uuid4())
                accepted = deploy(checkpoint_path, "-d", "--request-id", identity)
                if checkpoint in ("workload_deleting", "workload_removed"):
                    value = session.wait(
                        lambda checkpoint=checkpoint: running(checkpoint)
                    )
                    remember(value["instance"])
                    if checkpoint == "workload_deleting":
                        session.command("stop", value["instance"]["id"])
                    flag.touch()
                    send(
                        f"/v1/workloads/{accepted['workload']['id']}/remove",
                        {"request_id": str(uuid.uuid4())},
                    )
                session.wait(lambda flag=flag: flag.with_suffix(".reached").exists())
                before = inspect(checkpoint)
                if (
                    before["instance"]
                    and before["instance"]["observed"]["kind"] == "running"
                ):
                    remember(before["instance"])
                if checkpoint == "workload_deleting":
                    assert (
                        "workload being removed"
                        in session.execute(
                            "start", before["instance"]["id"], expected=1
                        ).stderr
                    )
                assert session.health()
                session.crash_daemon()
                flag.unlink()
                session.start()
                if checkpoint in ("workload_accepted", "workload_created"):
                    value = deploy(checkpoint_path, "--request-id", identity)
                    remember(value["instance"])
                    assert value["workload"]["id"] == before["workload"]["id"]
                    assert value["revision"] == before["revision"]
                    if before["instance"]:
                        assert value["instance"]["id"] == before["instance"]["id"]
                        assert (
                            value["instance"]["attempt"]
                            == before["instance"]["attempt"]
                        )
                    assert (
                        session.command(
                            "exec",
                            value["instance"]["id"],
                            "--",
                            "/bin/cat",
                            "/tmp/deploy-starts",
                        )
                        == "once\n"
                    )
                    session.command("workload", "rm", value["workload"]["id"])
                else:
                    session.wait(
                        lambda accepted=accepted: (
                            inspect(accepted["workload"]["id"])["workload"]["state"][
                                "kind"
                            ]
                            == "removed"
                        )
                    )
                checked(
                    f"controller_crash_at_{checkpoint}_converges_without_duplicate_application_execution"
                )

            preparation = faults / "run_prepared"
            preparation.touch()
            queued = deploy(
                definition("queued", image=f"{registry.authority}/test/app:index"), "-d"
            )
            session.wait(lambda: preparation.with_suffix(".reached").exists())
            queued_id = queued["workload"]["id"]
            assert inspect(queued_id)["instance"] is None
            deletion = faults / "workload_deleting"
            deletion.with_suffix(".reached").unlink(missing_ok=True)
            deletion.touch()
            send(f"/v1/workloads/{queued_id}/remove", {"request_id": str(uuid.uuid4())})
            session.wait(lambda: deletion.with_suffix(".reached").exists())
            cancelled = inspect(queued_id)
            assert cancelled["source"]["state"]["kind"] == "ready"
            assert cancelled["workload"]["replicas"][0]["state"]["kind"] == "deleting"
            preparation.unlink()
            # Force several real reconciliation cycles while teardown is paused.
            assert (
                session.command(
                    "run",
                    "--rm",
                    "--pull",
                    "never",
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    32,
                    "--entrypoint",
                    "/bin/echo",
                    reference,
                    "--",
                    "controller-progress",
                )
                == "controller-progress\n"
            )
            assert inspect(queued_id)["instance"] is None
            session.crash_daemon()
            deletion.unlink()
            session.start()
            session.wait(
                lambda: inspect(queued_id)["workload"]["state"]["kind"] == "removed"
            )
            assert inspect(queued_id)["instance"] is None
            checked(
                "removal_atomically_cancels_a_prepared_run_before_instance_creation_even_when_teardown_is_paused"
            )

            flag = faults / "workload_accepted"
            flag.with_suffix(".reached").unlink(missing_ok=True)
            flag.touch()
            session.command("volume", "create", "pending", "--size", "32MiB")
            waiting = deploy(definition("pending", volume="pending"), "-d")
            session.wait(lambda: (faults / "workload_accepted.reached").exists())
            assert (
                "declarative workload"
                in session.execute("volume", "rm", "pending", expected=1).stderr
            )
            session.command("workload", "rm", waiting["workload"]["id"])
            flag.unlink()
            assert inspect(waiting["workload"]["id"])["instance"] is None
            session.command("volume", "rm", "pending")
            checked(
                "removing_a_durable_declaration_before_launch_releases_pins_without_creating_an_instance"
            )

        if args.older:
            guard = deploy(definition("version_guard"))
            remember(guard["instance"])
            session.stop_daemon()
            with (args.report_dir / "downgrade.log").open("wb") as log:
                result = subprocess.run(
                    [
                        str(args.older),
                        "--socket",
                        str(session.socket_path),
                        "daemon",
                        "--state-dir",
                        str(root),
                        *(
                            ["--diagnostic-unjailed"]
                            if args.diagnostic_unjailed
                            else []
                        ),
                    ],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    timeout=20,
                    check=False,
                )
            assert result.returncode != 0
            assert (
                f"unsupported database schema {CONTROLLER_SCHEMA_VERSION}"
                in (args.report_dir / "downgrade.log").read_text()
            )
            session.start()
            assert (
                inspect("version_guard")["instance"]["attempt"]
                == guard["instance"]["attempt"]
            )
            session.command("workload", "rm", "version_guard")
            report["older_cell_sha256"] = digest(args.older)
            checked(
                "real_older_controller_refuses_workload_schema_without_mutating_retained_state"
            )

        assert json.loads(session.command("workload", "ls", "--json")) == []
        assert json.loads(session.command("ps", "--json")) == []
        assert all(not process(identity) for identity in identities)
        report["observed_processes"] = identities
        clean = True
    finally:
        for flag in faults.iterdir():
            if not flag.name.endswith(".reached"):
                flag.unlink()
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for workload in json.loads(session.command("workload", "ls", "--json")):
                    session.command("workload", "rm", workload["id"])
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        except Exception:  # noqa: BLE001 - retain owned state if cleanup cannot be proved.
            clean = False
            traceback.print_exc()
        finally:
            session.stop_daemon()
            registry.close()
        if any(process(identity) for identity in identities):
            clean = False
        report["result"] = (
            ("diagnostic_pass" if args.diagnostic_unjailed else "pass")
            if clean
            else "failed"
        )
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(f"State retained at {root}", file=sys.stderr)
    print(f"PASS: {len(checks)} workload checks through real CLI and KVM")
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
