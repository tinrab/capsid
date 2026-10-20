#!/usr/bin/env python3
"""Exercise encrypted state and external key restoration in private RAM-backed storage."""

import argparse
import fcntl
import hashlib
import http.client
import json
import os
import shutil
import signal
import sqlite3
import stat
import subprocess
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from cli_session import UnixHTTP
from node_observer import NodeObserver
from remote_node_probe import live

REPO = Path(__file__).resolve().parent.parent


def reference(metadata):
    value = metadata["reference"]
    return f"{value['id']}:{value['revision']}"


def manifest(root):
    result = {}
    for path in root.rglob("*"):
        assert not path.is_symlink()
        mode = path.stat().st_mode
        if stat.S_ISREG(mode) and path.name not in {"daemon.lock", "recovery.json"}:
            result[str(path.relative_to(root))] = {
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "mode": mode & 0o777,
            }
        else:
            assert (
                stat.S_ISDIR(mode)
                or stat.S_ISSOCK(mode)
                or path.name in {"daemon.lock", "recovery.json"}
            )
    return result


def copy_state(source, destination):
    for path in source.rglob("*"):
        assert not path.is_symlink()
        target = destination / path.relative_to(source)
        mode = path.stat().st_mode
        if stat.S_ISDIR(mode):
            target.mkdir(mode=mode & 0o777, parents=True, exist_ok=True)
        elif stat.S_ISREG(mode) and path.name not in {"daemon.lock", "recovery.json"}:
            target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            shutil.copy2(path, target)


def catalogue(root):
    with sqlite3.connect(
        (root / "controller.db").as_uri() + "?mode=ro", uri=True
    ) as database:
        return {
            table: list(database.execute(f"SELECT * FROM {table} ORDER BY 1,2"))
            for table in [
                "managed_secret_key",
                "managed_secrets",
                "managed_secret_revisions",
                "managed_secret_requests",
            ]
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--tools", type=Path, required=True)
    parser.add_argument("--verifier", type=Path, required=True)
    args = parser.parse_args()
    cell, verifier = args.cell.resolve(strict=True), args.verifier.resolve(strict=True)
    runtime = Path("/run/user") / str(os.getuid())
    assert runtime.stat().st_uid == os.getuid()
    assert runtime.stat().st_dev != Path("/dev/shm").stat().st_dev
    checks, processes, remembered = [], [], {}
    values = [("secret-restore-" + uuid.uuid4().hex).encode() for _ in range(3)]
    values.append(os.urandom(65536))
    env = {
        **os.environ,
        "PATH": str(args.tools.resolve(strict=True)) + os.pathsep + os.environ["PATH"],
    }
    env.pop("CELL_GUEST_ASSETS", None)

    def wait(probe, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            result = probe()
            if result:
                return result
            time.sleep(0.05)
        raise AssertionError(
            "secret restore acceptance did not reach the expected state"
        )

    def checked(name):
        checks.append(name)

    with (
        scratch.TemporaryDirectory(prefix="cr-", dir="/dev/shm") as temporary,
        scratch.TemporaryDirectory(prefix="cell-key-copy-", dir=runtime) as separate,
    ):
        root, separate = Path(temporary), Path(separate)
        source, snapshot, target = [root / name for name in ["s", "b", "d"]]
        keys = root / "keys"
        keys.mkdir(mode=0o700)
        original_key, restored_key = keys / "source.key", keys / "restored.key"
        backup_key = separate / "host.key"
        active = None
        session = SimpleNamespace(root=target, daemon=None)
        observer = NodeObserver(session)

        def cli(node, arguments, data=b"", success=True):
            result = subprocess.run(
                [str(cell), "--socket", str(node / "api.sock"), *arguments],
                input=data,
                capture_output=True,
                env=env,
                timeout=40,
                check=False,
            )
            assert all(value not in result.stdout + result.stderr for value in values)
            assert (result.returncode == 0) is success, result.stderr.decode(
                errors="replace"
            )
            return result.stdout

        def start(node, selected, failure=False):
            node.mkdir(mode=0o700, exist_ok=True)
            command = [
                str(cell),
                "--socket",
                str(node / "api.sock"),
                "daemon",
                "--state-dir",
                str(node),
                "--diagnostic-unjailed",
            ]
            if selected is not None:
                command.extend(["--secret-key-file", str(selected)])
            log = root / f"daemon-{len(processes)}.log"
            with log.open("wb") as stream:
                child = subprocess.Popen(
                    command,
                    stdin=subprocess.DEVNULL,
                    stdout=stream,
                    stderr=stream,
                    env=env,
                )
            processes.append(child)
            if failure:
                assert child.wait(timeout=15) != 0
                assert all(value not in log.read_bytes() for value in values)
                return child

            def healthy():
                assert child.poll() is None, log.read_text()
                connection = UnixHTTP(node / "api.sock")
                try:
                    connection.request("GET", "/v1/health")
                    response = connection.getresponse()
                    return response.status == 200
                except (OSError, http.client.HTTPException):
                    return False
                finally:
                    connection.close()

            wait(healthy)
            if node == target:
                session.daemon = child
            return child

        def stop(child):
            child.terminate()
            assert child.wait(timeout=15) == 0

        def verify(node, selected, metadata, expected, success=True):
            result = subprocess.run(
                [str(verifier), str(node), str(selected), reference(metadata)],
                input=expected,
                capture_output=True,
                env=env,
                timeout=20,
                check=False,
            )
            assert all(value not in result.stdout + result.stderr for value in values)
            assert (result.returncode == 0) is success
            if success:
                assert result.stdout == b"verified\n"

        def inventory(node):
            result = subprocess.run(
                [str(cell), "recovery", "inspect", "--state-dir", str(node)],
                capture_output=True,
                env=env,
                timeout=15,
                check=True,
            )
            report = json.loads(result.stdout)
            assert report["quiescent"] and not report["blockers"]
            return report

        def scan(owned):
            for path in owned.rglob("*"):
                if path.is_file():
                    data = path.read_bytes()
                    assert all(value not in data for value in values)
                    assert key_bytes not in data

        try:
            subprocess.run(
                [str(cell), "secret", "keygen", "--output", str(original_key)],
                capture_output=True,
                env=env,
                check=True,
            )
            key_bytes = original_key.read_bytes()
            active = start(source, original_key)
            create, update, binary_request = [str(uuid.uuid4()) for _ in range(3)]
            put_first = ["secret", "put", "database", "--request-id", create, "--json"]
            first = json.loads(cli(source, put_first, values[0]))
            put_second = [
                "secret",
                "put",
                "database",
                "--expect",
                reference(first),
                "--request-id",
                update,
                "--json",
            ]
            second = json.loads(cli(source, put_second, values[1]))
            binary_put = [
                "secret",
                "put",
                "binary",
                "--request-id",
                binary_request,
                "--json",
            ]
            binary = json.loads(cli(source, binary_put, values[3]))
            stop(active)
            active = None
            inventory(source)
            encrypted = catalogue(source)
            snapshot.mkdir(mode=0o700)
            lock_path = source / "daemon.lock"
            source_inode = lock_path.stat().st_ino
            with lock_path.open("rb+") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                start(source, original_key, failure=True)
                copy_state(source, snapshot)
                expected = manifest(source)
                assert manifest(snapshot) == expected
                shutil.copyfile(original_key, backup_key)
                backup_key.chmod(0o600)
                assert backup_key.read_bytes() == key_bytes
                assert (backup_key.stat().st_dev, backup_key.stat().st_ino) != (
                    original_key.stat().st_dev,
                    original_key.stat().st_ino,
                )
                assert lock_path.stat().st_ino == source_inode
            scan(snapshot)
            checked(
                "cold_copy_preserves_all_encrypted_records_receipts_and_a_separate_protected_key_backup"
            )

            active = start(source, original_key)
            third = json.loads(
                cli(
                    source,
                    [
                        "secret",
                        "put",
                        "database",
                        "--expect",
                        reference(second),
                        "--json",
                    ],
                    values[2],
                )
            )
            assert third["reference"]["revision"] == 3
            stop(active)
            active = None
            (source / "recovery.json").write_text(
                '{"reason":"source fenced during secret restore acceptance"}\n'
            )
            original_key.unlink()
            start(source, backup_key, failure=True)
            assert inventory(source)["fenced"]
            checked(
                "later_source_revision_is_excluded_from_the_snapshot_and_the_key_lost_source_is_fenced"
            )

            target.mkdir(mode=0o700)
            target_lock = target / "daemon.lock"
            target_lock.touch(mode=0o600)
            target_inode = target_lock.stat().st_ino
            fence = target / "recovery.json"
            fence.write_text(
                '{"reason":"restoring encrypted records and external key"}\n'
            )
            with target_lock.open("rb+") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                copy_state(snapshot, target)
                assert manifest(target) == expected
                assert target_lock.stat().st_ino == target_inode
                shutil.copyfile(backup_key, restored_key)
                restored_key.chmod(0o600)
                assert restored_key.read_bytes() == key_bytes
                for metadata, value in [
                    (first, values[0]),
                    (second, values[1]),
                    (binary, values[3]),
                ]:
                    verify(target, restored_key, metadata, value)
                verify(target, restored_key, third, values[2], success=False)
            assert inventory(target)["fenced"]
            start(target, restored_key, failure=True)
            assert fence.exists() and catalogue(target) == encrypted
            checked(
                "new_path_restore_preserves_lock_inode_fence_immutable_revisions_and_exact_64k_binary_value"
            )

            fence.unlink()
            missing = keys / "missing.key"
            start(target, missing, failure=True)
            wrong = keys / "regenerated.key"
            subprocess.run(
                [str(cell), "secret", "keygen", "--output", str(wrong)],
                env=env,
                capture_output=True,
                check=True,
            )
            start(target, wrong, failure=True)
            assert catalogue(target) == encrypted and wrong.read_bytes() != key_bytes
            restored_key.chmod(0o644)
            start(target, restored_key, failure=True)
            restored_key.chmod(0o600)
            assert catalogue(target) == encrypted
            checked(
                "missing_regenerated_and_unsafe_keys_fail_without_replacing_encrypted_catalogue_or_receipts"
            )

            active = start(target, None)
            assert json.loads(cli(target, ["secret", "inspect", "database"])) == second
            cli(target, ["secret", "put", "other"], values[2], success=False)
            stop(active)
            active = None
            assert catalogue(target) == encrypted
            checked("keyless_metadata_access_cannot_modify_restored_encrypted_secrets")

            active = start(target, restored_key)
            assert json.loads(cli(target, put_first, values[0])) == first
            assert json.loads(cli(target, put_second, values[1])) == second
            assert json.loads(cli(target, binary_put, values[3])) == binary
            assert json.loads(cli(target, ["secret", "inspect", "database"])) == second
            cli(target, put_first, values[2], success=False)
            stop(active)
            active = None
            checked(
                "correct_key_restores_original_create_update_and_binary_request_replay_without_rewinding_the_head"
            )

            with target_lock.open("rb+") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                for suffix in ["", "-wal", "-shm"]:
                    (target / ("controller.db" + suffix)).unlink(missing_ok=True)
                verify(target, restored_key, first, values[0])
                verify(target, restored_key, second, values[1])
                verify(target, restored_key, binary, values[3])
            assert catalogue(target) == encrypted
            checked(
                "accepted_history_rebuilds_a_lost_projection_with_the_same_encrypted_values_key_binding_and_receipts"
            )

            active = start(target, restored_key)
            script = (
                'printf "%s" "$TOKEN" | /bin/busybox sha256sum > /tmp/restored-secret; '
                "while :; do /bin/busybox sleep 1; done"
            )
            cli(
                target,
                [
                    "run",
                    "-d",
                    "--prepared",
                    str(REPO / "fixtures/hello/prepared.json"),
                    "--egress",
                    "none",
                    "--name",
                    "restored-secret",
                    "--secret-env",
                    "TOKEN=" + reference(first),
                    "--readiness-file",
                    "/tmp/restored-secret",
                    "--",
                    "/bin/sh",
                    "-c",
                    script,
                ],
            )
            instance = json.loads(cli(target, ["inspect", "restored-secret"]))
            assert instance["spec"]["secret_environment"]["TOKEN"] == first["reference"]
            assert (
                cli(
                    target,
                    [
                        "exec",
                        "restored-secret",
                        "--",
                        "/bin/cat",
                        "/tmp/restored-secret",
                    ],
                )
                .decode()
                .split()[0]
                == hashlib.sha256(values[0]).hexdigest()
            )
            status = json.loads(
                (target / "attempts" / instance["attempt"] / "status.json").read_bytes()
            )
            for identity in [status["supervisor"], status["vmm"]["process"]]:
                assert live(identity)
                remembered[(identity["pid"], identity["start_ticks"])] = identity
                assert (
                    key_bytes
                    not in Path(f"/proc/{identity['pid']}/cmdline").read_bytes()
                )
                assert (
                    key_bytes
                    not in Path(f"/proc/{identity['pid']}/environ").read_bytes()
                )
            scan(source)
            scan(target)
            scan(snapshot)
            for log in root.glob("daemon-*.log"):
                assert key_bytes not in log.read_bytes() and all(
                    value not in log.read_bytes() for value in values
                )
            checked(
                "actual_restored_key_and_history_launch_a_kvm_guest_with_the_original_pinned_revision_without_plaintext_in_retained_state"
            )
            cli(target, ["stop", "restored-secret"])
            cli(target, ["rm", "restored-secret"])
            stop(active)
            active = None
            assert inventory(target)["quiescent"]
            assert (source / "recovery.json").exists()
        finally:
            if active is not None and active.poll() is None:
                try:
                    cli(target, ["stop", "restored-secret"])
                except (AssertionError, subprocess.TimeoutExpired):
                    pass
            for child in processes:
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait(timeout=5)
            for identity in observer.stop():
                remembered[(identity["pid"], identity["start_ticks"])] = identity
            for identity in remembered.values():
                if live(identity):
                    os.kill(identity["pid"], signal.SIGKILL)
            wait(lambda: all(not live(identity) for identity in remembered.values()))
            assert all(child.poll() is not None for child in processes)
        checked(
            "all_owned_daemons_supervisors_vmm_and_helpers_end_before_ram_state_and_key_copies_are_removed"
        )
    assert not root.exists() and not separate.exists()
    print(
        json.dumps(
            {
                "result": "pass",
                "checks": checks,
                "processes_ended": list(remembered.values()),
                "daemons_ended": [
                    {"pid": child.pid, "exit_code": child.returncode}
                    for child in processes
                ],
                "scratch_removed": True,
                "snapshot_files": len(expected),
                "source_lock_inode_preserved": True,
                "target_lock_inode_preserved": True,
                "guest_attempt": instance["attempt"],
                "scope": "functional encrypted catalogue and separate external-key cold restore in RAM at new paths, with accepted-history recovery and real KVM after restore; no existing-guest data restore, installed archive, cross-host or physical-storage durability qualification",
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
