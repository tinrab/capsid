#!/usr/bin/env python3
"""Drive declarative local and enrolled-worker secret workloads using real OCI conversion and KVM."""

import argparse
import hashlib
import http.client
import json
import os
import shutil
import signal
import socket
import subprocess
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from cli_session import UnixHTTP
from node_observer import NodeObserver
from remote_node_probe import live

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--tools", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    cell = args.cell.resolve(strict=True)
    env = {
        **os.environ,
        "PATH": str(args.tools.resolve(strict=True)) + os.pathsep + os.environ["PATH"],
    }
    env.pop("CELL_GUEST_ASSETS", None)
    values = [("declarative-secret-" + uuid.uuid4().hex).encode() for _ in range(2)]
    checks, daemons, agents, remembered = [], [], [], {}
    result = {"result": "running", "actual_separate_kernel": False, "storage": "tmpfs"}

    with scratch.TemporaryDirectory(prefix="cw-", dir="/dev/shm") as temporary:
        root = Path(temporary)
        state, wa, wb = [root / name for name in ["s", "a", "b"]]
        sessions = [SimpleNamespace(root=node, daemon=None) for node in [state, wa, wb]]
        observers = [NodeObserver(session) for session in sessions]
        key = root / "host.key"
        active = None
        workload_ids = {}

        def wait(probe, timeout=90):
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                value = probe()
                if value:
                    return value
                time.sleep(0.1)
            raise AssertionError(
                "declarative secret workflow did not reach the expected state"
            )

        def cli(arguments, data=b"", success=True, endpoint=True):
            command = [
                str(cell),
                *(["--socket", str(state / "api.sock")] if endpoint else []),
                *map(str, arguments),
            ]
            completed = subprocess.run(
                command,
                input=data,
                capture_output=True,
                env=env,
                timeout=90,
                check=False,
            )
            assert all(
                value not in completed.stdout + completed.stderr for value in values
            )
            assert (completed.returncode == 0) is success, completed.stderr.decode(
                errors="replace"
            )
            return completed.stdout

        def start(selected):
            log = root / f"daemon-{len(daemons)}.log"
            command = [
                str(cell),
                "--socket",
                str(state / "api.sock"),
                "daemon",
                "--state-dir",
                str(state),
                "--diagnostic-unjailed",
                "--guest-assets",
                str(args.assets),
            ]
            if selected is not None:
                command.extend(["--secret-key-file", str(selected)])
            with log.open("wb") as output:
                child = subprocess.Popen(
                    command,
                    stdin=subprocess.DEVNULL,
                    stdout=output,
                    stderr=output,
                    env=env,
                )
            daemons.append(child)
            sessions[0].daemon = child

            def healthy():
                assert child.poll() is None, log.read_text()
                connection = UnixHTTP(state / "api.sock")
                try:
                    connection.request("GET", "/v1/health")
                    return connection.getresponse().status == 200
                except (OSError, http.client.HTTPException):
                    return False
                finally:
                    connection.close()

            wait(healthy, 20)
            return child

        def stop(child):
            child.terminate()
            assert child.wait(timeout=20) == 0

        def checked(name):
            checks.append(name)

        def reference(metadata):
            return f"{metadata['reference']['id']}:{metadata['reference']['revision']}"

        def definition(
            name,
            metadata,
            *,
            cluster=False,
            replicas=1,
            image="secret-base",
            collision=False,
        ):
            script = (
                'printf "%s" "$TOKEN" | /bin/busybox sha256sum > /tmp/secret-proof; '
                'printf "%s" "$NORMAL" > /tmp/ordinary-proof; while :; do /bin/busybox sleep 1; done'
            )
            path = root / f"{name}.toml"
            text = (
                f'name = "{name}"\nkind = "service"\nimage = {json.dumps(image)}\nreplicas = {replicas}\n'
                f'entrypoint = "/bin/sh"\ncommand = ["-c", {json.dumps(script)}]\negress = "none"\nrestart = "never"\n'
                '[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n'
                '[readiness]\nkind = "file"\npath = "/tmp/secret-proof"\n'
                '[environment]\nNORMAL = "kept"\n'
                + ('TOKEN = "collision"\n' if collision else "")
                + "[secret_environment]\nTOKEN = { id = "
                + json.dumps(metadata["reference"]["id"])
                + f", revision = {metadata['reference']['revision']}"
                + " }\n"
            )
            if cluster:
                text += '[placement]\nmode = "cluster"\n[placement.labels]\npool = "secret-test"\n'
            path.write_text(text)
            return path

        def inspect(name):
            return json.loads(cli(["workload", "inspect", name]))

        def instances(name, count, revision=None):
            current = inspect(name)
            active_entries = [
                entry
                for entry in current["replicas"]
                if entry["replica"]["state"]["kind"]
                not in {"removed", "retiring", "deleting"}
            ]
            if len(active_entries) != count:
                return None
            owned = [entry["instance"] for entry in active_entries if entry["instance"]]
            if len(owned) != count or any(
                item["observed"]["kind"] != "running"
                or not item["observed"].get("application_ready")
                for item in owned
            ):
                return None
            if revision is not None and any(
                entry["replica"]["revision"] != revision for entry in active_entries
            ):
                return None
            if any(
                entry["replica"]
                .get("rollout", {})
                .get("phase", {})
                .get("kind", "succeeded")
                != "succeeded"
                for entry in active_entries
            ):
                return None
            return owned if count else current

        def guest_proof(instance, expected):
            assert instance["spec"]["secret_environment"]["TOKEN"]["revision"] in {1, 2}
            assert "TOKEN" not in instance["spec"]["env"]
            assert (
                cli(["exec", instance["id"], "--", "/bin/cat", "/tmp/secret-proof"])
                .decode()
                .split()[0]
                == hashlib.sha256(expected).hexdigest()
            )
            assert (
                cli(["exec", instance["id"], "--", "/bin/cat", "/tmp/ordinary-proof"])
                == b"kept"
            )

        def scale(name, count):
            return json.loads(
                cli(["scale", name, "--replicas", str(count), "-d", "--json"])
            )

        def prepared_count():
            return len(list((state / "preparations").glob("*")))

        try:
            cli(["secret", "keygen", "--output", key], endpoint=False)
            active = start(key)
            first = json.loads(
                cli(["secret", "put", "credential", "--json"], values[0])
            )
            for label, content in [
                ("binary", b"invalid\0value"),
                ("oversize", b"x" * 4097),
            ]:
                metadata = json.loads(cli(["secret", "put", label, "--json"], content))
                path = definition(
                    "invalid-" + label, metadata, image="missing-image:latest"
                )
                before = prepared_count()
                cli(["deploy", path, "-d", "--json"], success=False)
                cli(["workload", "inspect", "invalid-" + label], success=False)
                assert prepared_count() == before
            missing = {"reference": {"id": str(uuid.uuid4()), "revision": 1}}
            path = definition("invalid-missing", missing, image="missing-image:latest")
            cli(["deploy", path, "-d", "--json"], success=False)
            cli(["workload", "inspect", "invalid-missing"], success=False)
            cli(
                [
                    "deploy",
                    definition("invalid-collision", first, collision=True),
                    "-d",
                ],
                success=False,
            )
            checked(
                "declarations_reject_missing_binary_oversize_and_colliding_bindings_before_workload_or_image_acquisition"
            )

            oci = root / "oci"
            shutil.copytree(REPO / "fixtures/oci/hello", oci)
            index = json.loads((oci / "index.json").read_bytes())
            descriptor = index["manifests"][0]
            manifest = json.loads(
                (oci / "blobs/sha256" / descriptor["digest"].split(":")[1]).read_bytes()
            )
            configuration = json.loads(
                (
                    oci / "blobs/sha256" / manifest["config"]["digest"].split(":")[1]
                ).read_bytes()
            )
            configuration["config"].setdefault("Env", []).extend(
                ["TOKEN=unmanaged-image-default", "NORMAL=image-default"]
            )

            def blob(value):
                data = json.dumps(value, separators=(",", ":")).encode()
                digest = hashlib.sha256(data).hexdigest()
                (oci / "blobs/sha256" / digest).write_bytes(data)
                return "sha256:" + digest, len(data)

            manifest["config"]["digest"], manifest["config"]["size"] = blob(
                configuration
            )
            descriptor["digest"], descriptor["size"] = blob(manifest)
            (oci / "index.json").write_text(json.dumps(index))
            cli(["image", "import", oci, "--name", "secret-base"])
            checked(
                "real_oci_conversion_preserves_nonsecret_defaults_without_receiving_managed_secret_values"
            )

            path = definition("secret-local", first)
            deployment = str(uuid.uuid4())
            submitted = json.loads(
                cli(["deploy", path, "-d", "--json", "--request-id", deployment])
            )
            workload_ids["secret-local"] = submitted["workload"]["id"]
            revision = submitted["workload"]["revision"]
            original = wait(lambda: instances("secret-local", 1, revision))[0]
            guest_proof(original, values[0])
            checked(
                "local_declarative_binding_replaces_image_default_and_preserves_an_ordinary_override"
            )
            second = json.loads(
                cli(
                    [
                        "secret",
                        "put",
                        "credential",
                        "--expect",
                        reference(first),
                        "--json",
                    ],
                    values[1],
                )
            )
            cli(["deploy", path, "-d", "--json", "--request-id", deployment])
            assert (
                wait(lambda: instances("secret-local", 1, revision))[0]["id"]
                == original["id"]
            )
            guest_proof(original, values[0])
            changed = definition("secret-local", second)
            cli(["deploy", changed, "-d", "--request-id", deployment], success=False)
            updated = json.loads(cli(["deploy", changed, "-d", "--json"]))
            newer = wait(
                lambda: instances("secret-local", 1, updated["workload"]["revision"])
            )[0]
            guest_proof(newer, values[1])
            assert newer["id"] != original["id"]
            cli(["workload", "rollback", "secret-local", revision, "-d", "--json"])
            rolled = wait(lambda: instances("secret-local", 1, revision))[0]
            guest_proof(rolled, values[0])
            checked(
                "reapply_pins_the_original_secret_and_explicit_reference_update_and_rollback_create_the_expected_revisions"
            )

            scale("secret-local", 0)
            wait(lambda: instances("secret-local", 0))
            stop(active)
            active = start(None)
            scale("secret-local", 1)

            def pending_local():
                entries = [
                    entry
                    for entry in inspect("secret-local")["replicas"]
                    if entry["replica"]["state"]["kind"]
                    not in {"removed", "retiring", "deleting"}
                    and entry["instance"]
                ]
                if not entries:
                    return None
                instance = entries[0]["instance"]
                assert instance["observed"]["kind"] != "failed", (
                    "missing local key terminally failed an accepted declarative attempt"
                )
                return (
                    instance
                    if instance["observed"]["kind"] == "pending"
                    and instance["observed"].get("stage") == "preparation"
                    else None
                )

            pending = wait(pending_local)
            assert not (
                state / "attempts" / pending["attempt"] / "launch.intent"
            ).exists()
            stop(active)
            active = start(key)
            resumed = wait(lambda: instances("secret-local", 1, revision))[0]
            assert (resumed["id"], resumed["attempt"]) == (
                pending["id"],
                pending["attempt"],
            )
            guest_proof(resumed, values[0])
            checked(
                "local_missing_key_keeps_the_accepted_attempt_pending_until_the_controller_restarts_with_its_key"
            )
            scale("secret-local", 0)
            wait(lambda: instances("secret-local", 0))

            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]
            cli(["cluster", "init", "--endpoint", f"127.0.0.1:{port}"])
            node_ids = []
            cpus = sorted(os.sched_getaffinity(0))
            for index, worker in enumerate([wa, wb]):
                grant = root / f"grant-{index}"
                cli(["cluster", "token", "--output", grant])
                member = json.loads(
                    cli(
                        [
                            "node",
                            "join",
                            "--state-dir",
                            worker,
                            "--enrollment-file",
                            grant,
                        ],
                        endpoint=False,
                    )
                )
                node_ids.append(member["node"])
                with (root / f"worker-{index}.log").open("wb") as output:
                    cpu = cpus[index % len(cpus)]
                    affinity = shutil.which("taskset")
                    assert affinity is not None
                    child = subprocess.Popen(
                        [
                            affinity,
                            "-c",
                            str(cpu),
                            str(cell),
                            "worker",
                            "--state-dir",
                            str(worker),
                            "--diagnostic-unjailed",
                            "--label",
                            "pool=secret-test",
                        ],
                        stdin=subprocess.DEVNULL,
                        stdout=output,
                        stderr=output,
                        env=env,
                    )
                agents.append(child)
                sessions[index + 1].daemon = child
            wait(
                lambda: (
                    len(
                        [
                            item
                            for item in json.loads(cli(["cluster", "nodes", "--json"]))
                            if item["availability"] == "online"
                        ]
                    )
                    == 2
                )
            )
            remote_file = definition("secret-cluster", first, cluster=True, replicas=2)
            submitted = json.loads(cli(["deploy", remote_file, "-d", "--json"]))
            workload_ids["secret-cluster"] = submitted["workload"]["id"]
            remote_revision = submitted["workload"]["revision"]
            remote = wait(lambda: instances("secret-cluster", 2, remote_revision))
            assert {instance["worker"] for instance in remote} == set(node_ids)
            for instance in remote:
                guest_proof(instance, values[0])
            checked(
                "two_declarative_replicas_transfer_the_image_over_mtls_and_receive_pinned_values_on_distinct_enrolled_workers"
            )
            scale("secret-cluster", 0)
            wait(lambda: instances("secret-cluster", 0))
            stop(active)
            active = start(None)
            scale("secret-cluster", 2)

            def pending_remote():
                entries = [
                    entry
                    for entry in inspect("secret-cluster")["replicas"]
                    if entry["replica"]["state"]["kind"]
                    not in {"removed", "retiring", "deleting"}
                    and entry["instance"]
                ]
                if len(entries) != 2:
                    return None
                owned = [entry["instance"] for entry in entries]
                assert all(
                    instance["observed"]["kind"] != "failed" for instance in owned
                )
                return (
                    owned
                    if all(
                        instance["observed"]["kind"] == "pending" for instance in owned
                    )
                    else None
                )

            pending = wait(pending_remote)
            for worker in [wa, wb]:
                wait(
                    lambda worker=worker: (
                        "secret launch"
                        in (
                            json.loads((worker / "agent-status.json").read_bytes()).get(
                                "execution_error"
                            )
                            or ""
                        )
                    )
                )
            stop(active)
            active = start(key)
            recovered = wait(lambda: instances("secret-cluster", 2, remote_revision))
            assert {(item["id"], item["attempt"]) for item in recovered} == {
                (item["id"], item["attempt"]) for item in pending
            }
            for instance in recovered:
                guest_proof(instance, values[0])
            checked(
                "cluster_scale_up_without_a_key_stays_pending_and_resumes_the_same_attempts_after_key_restoration"
            )
            key_bytes = key.read_bytes()
            for owned in [state, wa, wb]:
                for path in owned.rglob("*"):
                    if path.is_file():
                        with path.open("rb") as stream:
                            tail = b""
                            while data := stream.read(512 * 1024):
                                assert key_bytes not in tail + data and all(
                                    value not in tail + data for value in values
                                )
                                tail = (tail + data)[-128:]
            for path in [
                *root.glob("daemon-*.log"),
                *root.glob("worker-*.log"),
                *root.glob("*.toml"),
            ]:
                assert key_bytes not in path.read_bytes() and all(
                    value not in path.read_bytes() for value in values
                )
            checked(
                "declarations_controller_worker_image_builder_and_application_state_and_logs_exclude_values_and_host_key_bytes"
            )
            result["result"] = "pass"
        finally:
            error = traceback.format_exc() if result["result"] != "pass" else None
            cleanup_errors = []
            try:
                if active is None or active.poll() is not None:
                    active = start(key)
                for identity in workload_ids.values():
                    cli(["workload", "rm", identity, "--json"])
                wait(
                    lambda: all(
                        inspect(identity)["workload"]["state"]["kind"] == "removed"
                        for identity in workload_ids.values()
                    )
                )
            except Exception:  # noqa: BLE001 - finish scoped process cleanup before reporting
                cleanup_errors.append(traceback.format_exc())
            for child in [*agents, *daemons]:
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait(timeout=5)
            for observer in observers:
                for identity in observer.stop():
                    remembered[(identity["pid"], identity["start_ticks"])] = identity
            for identity in remembered.values():
                if live(identity):
                    os.kill(identity["pid"], signal.SIGKILL)
            wait(lambda: all(not live(identity) for identity in remembered.values()))
            result.update(
                {
                    "checks": checks,
                    "processes_ended": list(remembered.values()),
                    "daemons_ended": [
                        {"pid": child.pid, "exit_code": child.returncode}
                        for child in daemons
                    ],
                    "agents_ended": [
                        {"pid": child.pid, "exit_code": child.returncode}
                        for child in agents
                    ],
                    "error": error,
                    "cleanup_errors": cleanup_errors,
                }
            )
            if cleanup_errors or result["result"] != "pass":
                result["result"] = "fail"
            args.report.write_text(json.dumps(result, indent=2) + "\n")
    assert not root.exists()
    result["scratch_removed"] = True
    args.report.write_text(json.dumps(result, indent=2) + "\n")
    assert result["result"] == "pass", result.get("error")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
