#!/usr/bin/env python3
"""Exercise cluster authorization boundaries while a real worker VM stays live."""

import argparse
import datetime
import hashlib
import http.client
import json
import os
import shutil
import signal
import socket
import sqlite3
import ssl
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from node_observer import NodeObserver
from release_bundle import digest, unpack

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--cell", type=Path)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, output / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-auth-", default_dir="/var/tmp"))
    package = root / "package"
    unpack(args.archive.resolve(), package)
    os.environ.update(
        PATH=str(package / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "client"),
    )
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        args.cell.resolve() if args.cell else package / "bin/cell",
        state,
        output,
        True,
        package / "share/cell/guests/builder.json",
    )
    workers = [SimpleNamespace(root=root / f"w{i}", daemon=None) for i in range(2)]
    observers = [NodeObserver(owner) for owner in [session, *workers]]
    agents, held = [], []
    report = {
        "result": "failed",
        "checks": [],
        "requests": [],
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "state_root": str(root),
        "actual_separate_machine": False,
        "cell_override": args.cell is not None,
        "scope": "one Linux kernel; actual CLI, TLS, two agents, and Firecracker; diagnostic unjailed",
        "fixture_injection": "CA-signed expired, unregistered, and registered proxy credentials in private disposable cluster only",
    }

    def wait(predicate, timeout=40):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if value := predicate():
                return value
            time.sleep(0.05)
        raise TimeoutError("expected cluster authorization test state did not arrive")

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def command(*argv):
        result = subprocess.run(
            [str(session.cell), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=40,
            check=False,
            env=session.environment,
        )
        assert result.returncode == 0, (result.stdout, result.stderr)
        return json.loads(result.stdout)

    def private(path, value):
        path.write_text(value)
        path.chmod(0o600)
        return path

    def openssl(*argv):
        result = subprocess.run(
            ["openssl", *map(str, argv)], capture_output=True, timeout=20, check=False
        )
        assert result.returncode == 0, result.stderr.decode(errors="replace")
        return result

    def nodes():
        return json.loads(session.command("cluster", "nodes", "--json"))

    def node(index):
        return next(n for n in nodes() if n["id"] == ids[index])

    def owner_session(index):
        value = node(index)
        return {
            "node": value["id"],
            "agent": value["agent"],
            "controller_epoch": value["controller_epoch"],
        }

    def start_agent(index):
        worker = workers[index]
        with (output / f"worker-{index}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    str(session.cell),
                    "worker",
                    "--state-dir",
                    str(worker.root),
                    "--diagnostic-unjailed",
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                env=session.environment,
            )
        worker.daemon = child
        agents.append(child)

        def online():
            assert child.poll() is None, f"worker {index} exited"
            value = node(index)
            return value if value["availability"] == "online" else None

        wait(online)

    def context(credential=None):
        ctx = ssl.create_default_context(cadata=info["ca_certificate"])
        if credential:
            ctx.load_cert_chain(credential["certificate"], credential["key"])
        return ctx

    def request(label, method, path, body=None, credential=None):
        connection = http.client.HTTPSConnection(
            host, port, context=context(credential), timeout=5
        )
        try:
            connection.request(
                method,
                path,
                json.dumps(body) if body is not None else None,
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            data = response.read(2 * 1024 * 1024)
            report["requests"].append(
                {
                    "case": label,
                    "method": method,
                    "path": path,
                    "status": response.status,
                }
            )
            return response.status, data
        finally:
            connection.close()

    def denied(
        label, path, body, credential=None, marker=None, method="POST", statuses=(403,)
    ):
        status, data = request(label, method, path, body, credential)
        assert status in statuses, (label, status, data[:300])
        if marker:
            assert marker.encode() in data, (label, status, data[:300])

    def payloads(selected, index=1):
        return [
            (
                "/worker/v1/heartbeat",
                {
                    "protocol": 1,
                    "session": selected,
                    "sequence": 999999,
                    "report": node(index)["report"],
                },
            ),
            (
                "/worker/v1/disconnect",
                {"protocol": 1, "session": selected, "sequence": 999999},
            ),
            (
                "/worker/v1/execution",
                {
                    "session": selected,
                    "receipt": None,
                    "observation": None,
                    "image": original["id"],
                },
            ),
            (
                "/worker/v1/artifact",
                {
                    "session": selected,
                    "instance": original["id"],
                    "image": image,
                    "digest": content,
                    "offset": 0,
                },
            ),
            ("/worker/v1/attachments", {"session": selected}),
            (
                "/worker/v1/direct-attachment",
                {
                    "session": selected,
                    "ticket": str(uuid.uuid4()),
                    "certificate_sha256": "0" * 64,
                    "action": "claim",
                },
            ),
            (
                "/worker/v1/attachment",
                {
                    "session": selected,
                    "ticket": str(uuid.uuid4()),
                    "failure": {"busy": False, "message": "unauthorized fixture claim"},
                },
            ),
        ]

    def unchanged():
        current = session.inspect("kept")
        assert (current["id"], current["attempt"], current["worker"]) == (
            original["id"],
            original["attempt"],
            ids[1],
        )
        snapshot = json.loads(status_path.read_bytes())
        assert snapshot["vmm"]["process"] == vmm and process(vmm)
        assert (
            session.command("exec", "kept", "--", "/bin/cat", "/tmp/launches")
            == "launch\n"
        )
        assert node(1)["availability"] == "online" and agents[1].poll() is None

    def signed(
        label, role="worker", registered=False, expired=False, self_signed=False
    ):
        key, csr, cert = (
            root / (label + suffix) for suffix in [".key", ".csr", ".pem"]
        )
        openssl(
            "genpkey",
            "-algorithm",
            "EC",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-out",
            key,
        )
        key.chmod(0o600)
        openssl(
            "req",
            "-new",
            "-key",
            key,
            "-subj",
            "/CN=authorization-fixture",
            "-out",
            csr,
        )
        fixture_node = str(uuid.uuid4()) if role == "proxy" else ids[0]
        extensions = private(
            root / (label + ".ext"),
            "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
            f"extendedKeyUsage=clientAuth\nsubjectAltName=URI:spiffe://cell/{info['id']}/{role}/{fixture_node}\n",
        )
        end = datetime.datetime.now(datetime.UTC) + datetime.timedelta(minutes=10)
        argv = [
            "x509",
            "-req",
            "-in",
            csr,
            "-set_serial",
            str(uuid.uuid4().int),
            "-extfile",
            extensions,
            "-out",
            cert,
        ]
        if self_signed:
            argv += ["-signkey", key, "-days", "1"]
        else:
            argv += ["-CA", ca, "-CAkey", ca_key]
            if expired:
                past = datetime.datetime.now(datetime.UTC) - datetime.timedelta(
                    minutes=3
                )
                end = past + datetime.timedelta(minutes=1)
                argv += [
                    "-not_before",
                    past.strftime("%Y%m%d%H%M%SZ"),
                    "-not_after",
                    end.strftime("%Y%m%d%H%M%SZ"),
                ]
            else:
                argv += ["-days", "1"]
        openssl(*argv)
        cert.chmod(0o600)
        fingerprint = hashlib.sha256(
            ssl.PEM_cert_to_DER_cert(cert.read_text())
        ).hexdigest()
        if registered:
            record = {
                "member": {
                    "cluster": info["id"],
                    "node": fixture_node,
                    "role": role,
                    "expires_at": int(end.timestamp()),
                    "certificate_sha256": fingerprint,
                },
                "certificate": cert.read_text(),
            }
            with sqlite3.connect(state / "cluster/registry.db") as db:
                if role == "proxy":
                    db.execute("INSERT INTO nodes VALUES(?,?,0)", (fixture_node, role))
                db.execute(
                    "INSERT INTO certificates VALUES(?,?,?,?,?,?)",
                    (
                        fingerprint,
                        fixture_node,
                        f"fixture:{label}",
                        "fixture",
                        int(end.timestamp()),
                        json.dumps(record),
                    ),
                )
                assert (
                    db.execute(
                        "SELECT role FROM nodes WHERE id=?", (fixture_node,)
                    ).fetchone()[0]
                    == role
                )
        return {"certificate": cert, "key": key}

    try:
        session.start()
        port = unused_port()
        host = "127.0.0.1"
        info = json.loads(
            session.command("cluster", "init", "--endpoint", f"{host}:{port}")
        )
        ids, credentials = [], []
        for index, worker in enumerate(workers):
            grant = root / f"grant-{index}.json"
            session.command("cluster", "token", "--output", grant)
            ids.append(
                command(
                    "node",
                    "join",
                    "--state-dir",
                    worker.root,
                    "--enrollment-file",
                    grant,
                )["node"]
            )
            start_agent(index)
            membership = json.loads((worker.root / "membership.json").read_bytes())
            credentials.append(
                {
                    "certificate": private(
                        root / f"worker-{index}.pem",
                        membership["certificate"]["certificate"],
                    ),
                    "key": private(root / f"worker-{index}.key", membership["key"]),
                }
            )
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        session.command(
            "run",
            "-d",
            "--node",
            ids[1],
            "--name",
            "kept",
            "--entrypoint",
            "/bin/sh",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "base",
            "--",
            "-c",
            "echo launch >> /tmp/launches; exec /bin/busybox sleep 3600",
        )
        original = session.inspect("kept")
        status_path = workers[1].root / "attempts" / original["attempt"] / "status.json"
        vmm = json.loads(status_path.read_bytes())["vmm"]["process"]
        image = original["spec"]["image"]
        content = next(
            p.name
            for p in (state / "images" / image).iterdir()
            if len(p.name) == 64 and all(c in "0123456789abcdef" for c in p.name)
        )
        unchanged()
        for credential in credentials:
            status, body = request(
                "valid_worker_identity",
                "GET",
                "/worker/v1/identity",
                credential=credential,
            )
            assert status == 200 and json.loads(body)["role"] == "worker"
        checked(
            "two_enrolled_workers_and_the_original_vm_are_live_before_authorization_probes"
        )

        selected = owner_session(1)
        denied(
            "anonymous_identity",
            "/worker/v1/identity",
            None,
            method="GET",
            marker="certificate is required",
        )
        for path, body in payloads(selected):
            denied("anonymous", path, body, marker="certificate is required")
        checked(
            "anonymous_clients_cannot_read_identity_execution_artifacts_or_attachment_channels"
        )

        for method, path, body in [
            ("POST", "/v1/cluster/tokens", {"role": "worker", "ttl_seconds": 60}),
            ("GET", "/v1/cluster/relays", None),
            ("GET", f"/v1/cluster/nodes/{selected['node']}/proxy-ownership", None),
            (
                "POST",
                f"/v1/cluster/nodes/{selected['node']}/fence-proxy",
                {
                    "expected_sha256": "0" * 64,
                    "evidence": "not administrator authority",
                },
            ),
            ("POST", "/v1/instances", {}),
            ("GET", "/v1/instances", None),
            ("POST", "/v1/workloads", {}),
            ("GET", "/v1/workloads", None),
            ("POST", f"/v1/instances/{original['id']}/stop", {}),
        ]:
            denied(
                "worker_is_not_administrator",
                path,
                body,
                credentials[0],
                marker="not authorized",
                method=method,
            )
        unchanged()
        checked(
            "a_valid_worker_certificate_cannot_access_administrator_routes_on_the_tcp_listener"
        )

        relay_poll = {
            "version": 1,
            "agent": selected["agent"],
            "sequence": 1,
            "last_controller_epoch": 0,
            "endpoint": "127.0.0.1:45555",
            "workers": {},
        }
        denied(
            "anonymous_relay_registration",
            "/proxy/v1/relay",
            relay_poll,
            marker="certificate is required",
        )
        denied(
            "worker_cannot_register_relay",
            "/proxy/v1/relay",
            relay_poll,
            credentials[0],
            marker="identity is unknown",
        )

        for path, body in payloads(selected):
            denied(
                "cross_worker_session",
                path,
                body,
                credentials[0],
                marker="session is superseded",
                statuses=(409, 503),
            )
        own = owner_session(0)
        denied(
            "cross_worker_artifact",
            "/worker/v1/artifact",
            {
                "session": own,
                "instance": original["id"],
                "image": image,
                "digest": content,
                "offset": 0,
            },
            credentials[0],
            marker="assigned worker image",
        )
        status, body = request(
            "cross_worker_manifest",
            "POST",
            "/worker/v1/execution",
            {
                "session": own,
                "receipt": None,
                "observation": None,
                "image": original["id"],
            },
            credentials[0],
        )
        assert status == 403 and b"image request belongs to another worker" in body, (
            status,
            body[:300],
        )
        unchanged()
        checked(
            "cross_worker_sessions_cannot_mutate_observations_claim_channels_or_fetch_another_workers_image"
        )

        identity = json.loads((state / "cluster/identity.json").read_bytes())
        ca = private(root / "ca.pem", info["ca_certificate"])
        ca_key = private(root / "ca.key", identity["ca_key"])
        for label, credential in [
            ("unregistered", signed("unregistered")),
            ("registered_proxy", signed("proxy", role="proxy", registered=True)),
        ]:
            denied(
                label,
                "/worker/v1/identity",
                None,
                credential,
                method="GET",
                marker="identity is unknown",
            )
            for path, body in payloads(own):
                denied(label, path, body, credential, marker="identity is unknown")
            denied(
                label,
                "/worker/v1/connect",
                {
                    "protocol": 1,
                    "agent": own["agent"],
                    "boot_id": Path("/proc/sys/kernel/random/boot_id")
                    .read_text()
                    .strip(),
                    "last_controller_epoch": own["controller_epoch"],
                },
                credential,
                marker="identity is unknown",
            )
        unchanged()
        checked(
            "ca_trust_alone_and_a_registered_proxy_role_do_not_grant_worker_authority"
        )

        for label, credential in [
            (
                "expired_registered_worker",
                signed("expired", registered=True, expired=True),
            ),
            ("untrusted_ca", signed("untrusted", self_signed=True)),
        ]:
            try:
                request(label, "GET", "/worker/v1/identity", credential=credential)
            except ssl.SSLError as error:
                expected = (
                    "CERTIFICATE_EXPIRED"
                    if label == "expired_registered_worker"
                    else "UNKNOWN_CA"
                )
                assert expected in error.reason, str(error)
                report["requests"].append(
                    {"case": label, "tls_rejected": True, "reason": str(error)}
                )
            else:
                raise AssertionError(
                    f"{label} reached HTTP instead of failing TLS validation"
                )
        unchanged()
        checked(
            "actually_expired_registered_and_untrusted_certificates_fail_tls_before_http_authorization"
        )

        for path in [
            "/worker/v1/connect",
            "/worker/v1/heartbeat",
            "/worker/v1/disconnect",
            "/worker/v1/execution",
            "/worker/v1/artifact",
            "/worker/v1/attachments",
        ]:
            denied(
                "malformed_body",
                path,
                {"unexpected": True},
                credentials[0],
                statuses=(400, 503),
            )
        for path, limit in [
            ("/worker/v1/heartbeat", 32768),
            ("/worker/v1/execution", 1048576),
        ]:
            denied(
                "oversized_body",
                path,
                {"padding": "x" * limit},
                credentials[0],
                marker="exceeds its size limit",
                statuses=(503,),
            )
        unchanged()
        checked(
            "malformed_and_oversized_authenticated_messages_do_not_change_the_live_session_or_vm"
        )

        started = time.monotonic()
        for _ in range(4):
            stream = context(credentials[0]).wrap_socket(
                socket.create_connection((host, port), timeout=5), server_hostname=host
            )
            stream.sendall(
                b"POST /worker/v1/heartbeat HTTP/1.1\r\nHost: cell\r\nContent-Length: 32768\r\n\r\n{"
            )
            held.append(stream)
        for _ in range(4):
            held.append(socket.create_connection((host, port), timeout=5))
        unchanged()
        for stream in held:
            stream.settimeout(max(1, 14 - (time.monotonic() - started)))
            assert stream.recv(1) == b"", "slow connection survived the server deadline"
            stream.close()
        held.clear()
        report["slow_client_deadline_seconds"] = time.monotonic() - started
        assert report["slow_client_deadline_seconds"] < 15
        unchanged()
        checked(
            "stalled_tls_and_http_clients_expire_without_blocking_other_worker_heartbeats_or_exec"
        )

        session.command("cluster", "revoke", ids[0])
        assert agents[0].wait(timeout=20) == 1
        assert node(0)["availability"] == "revoked"
        denied(
            "revoked_identity",
            "/worker/v1/identity",
            None,
            credentials[0],
            method="GET",
            marker="identity is unknown",
        )
        for path, body in payloads(own):
            denied("revoked", path, body, credentials[0], marker="identity is unknown")
        denied(
            "revoked_renewal",
            "/worker/v1/renew",
            {
                "request_id": str(uuid.uuid4()),
                "csr": [],
            },
            credentials[0],
            marker="identity is unknown",
        )
        session.crash_daemon()
        assert process(vmm)
        session.start()
        wait(lambda: node(1)["availability"] == "online")
        denied(
            "revocation_survives_controller_restart",
            "/worker/v1/identity",
            None,
            credentials[0],
            method="GET",
            marker="identity is unknown",
        )
        unchanged()
        session.command("stop", "kept")
        session.command("rm", "kept")
        wait(lambda: not process(vmm))
        checked(
            "revoked_credentials_remain_denied_after_controller_loss_and_the_unaffected_worker_finishes_cleanup"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain failure evidence before cleanup
        report["error"] = traceback.format_exc()
    finally:
        try:
            for stream in held:
                stream.close()
            for child in agents:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
            session.stop_daemon()
            for owner in [session, *workers]:
                for path in (owner.root / "attempts").glob("*/status.json"):
                    value = json.loads(path.read_bytes())
                    if value.get("vmm", {}).get("kind") == "running" and process(
                        value["vmm"]["process"]
                    ):
                        os.kill(value["vmm"]["process"]["pid"], signal.SIGTERM)
            report["processes"] = [
                identity for observer in observers for identity in observer.stop()
            ]
            wait(
                lambda: all(not process(identity) for identity in report["processes"]),
                timeout=30,
            )
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - preserve uncertain owned resources
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
