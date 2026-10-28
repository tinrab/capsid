#!/usr/bin/env python3
"""Exercise direct mTLS service ingress across real enrolled workers and Firecracker."""

import argparse
import datetime
import http.client
import json
import os
import shutil
import socket
import ssl
import struct
import subprocess
import tarfile
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_http import fetch as fetch_from
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from node_observer import NodeObserver
from release_bundle import digest, unpack
from test_updates import SERVER

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--cell", type=Path)
    parser.add_argument(
        "--assets",
        type=Path,
        help="override archived guests with a freshly built bundle",
    )
    parser.add_argument("--older", type=Path)
    parser.add_argument(
        "--same-version",
        action="store_true",
        help="exercise ingress with the candidate throughout; archive supplies fixture assets only",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    parser.add_argument(
        "--pause-before-probes", action="store_true", help=argparse.SUPPRESS
    )
    args = parser.parse_args()
    if args.same_version and args.older:
        parser.error("--same-version cannot be combined with --older")
    report_dir = args.report_dir.resolve()
    report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-ingress-", default_dir="/var/tmp"))
    package = root / "package"
    unpack(args.archive.resolve(), package)
    cell = root / "candidate-cell"
    shutil.copyfile(args.cell.resolve() if args.cell else package / "bin/cell", cell)
    cell.chmod(0o700)
    older = package / "bin/cell"
    if args.same_version:
        older = cell
    if args.older:
        with tarfile.open(args.older) as archive:
            manifest = json.load(archive.extractfile("release.json"))
            older = root / "older-cell"
            older.write_bytes(archive.extractfile("bin/cell").read())
        assert digest(older) == manifest["files"]["bin/cell"]["sha256"]
        older.chmod(0o700)
    os.environ.update(
        PATH=str(package / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "client"),
    )
    state = root / "s"
    state.mkdir(mode=0o700)
    guest_assets = (
        args.assets.resolve()
        if args.assets
        else package / "share/cell/guests/builder.json"
    )
    session = CliSession(
        older,
        state,
        report_dir,
        True,
        guest_assets,
    )
    workers = [SimpleNamespace(root=root / f"w{i}", daemon=None) for i in range(2)]
    proxy = SimpleNamespace(root=root / "proxy", daemon=None)
    observers = [NodeObserver(s) for s in [session, *workers, proxy]]
    agents, streams = [], []
    cpus = sorted(os.sched_getaffinity(0))
    endpoints = [
        f"127.0.0.{index + 2}:{unused_port()}" for index in range(len(workers))
    ]
    proxy_address, proxy_port = "127.0.0.4", unused_port()
    port = unused_port()
    report = {
        "result": "failed",
        "checks": [],
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(cell),
        "driver_sha256": digest(Path(__file__)),
        "guest_assets": json.loads(guest_assets.read_bytes()),
        "cell_override": args.cell is not None,
        "older_archive_sha256": None
        if args.same_version
        else digest(args.older or args.archive),
        "baseline_mode": "same_version" if args.same_version else "archive_upgrade",
        "baseline_cell_sha256": digest(older),
        "state_root": str(root),
        "actual_separate_machine": False,
        "scope": "one Linux kernel and routing table; workers and proxy on distinct loopback addresses; actual direct and proxy-to-worker mTLS and Firecracker; diagnostic unjailed",
        "worker_ingress_endpoints": endpoints,
        "proxy_endpoint": f"{proxy_address}:{proxy_port}",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def wait(predicate, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.1)
        raise TimeoutError("expected cluster placement state did not arrive")

    def run(*argv):
        result = subprocess.run(
            [str(cell), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        assert result.returncode == 0, (result.stdout, result.stderr)
        return json.loads(result.stdout)

    def enroll(index):
        grant = root / f"grant-{index}.json"
        session.command("cluster", "token", "--output", grant)
        return run(
            "node",
            "join",
            "--state-dir",
            workers[index].root,
            "--enrollment-file",
            grant,
        )["node"]

    def start_agent(index, label="compute", ingress=True, legacy=False):
        worker = workers[index]
        with (report_dir / f"worker-{index}-{len(agents)}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    "taskset",
                    "-c",
                    ",".join(map(str, cpus[:2])),
                    str(older if legacy else cell),
                    "worker",
                    "--state-dir",
                    str(worker.root),
                    "--diagnostic-unjailed",
                    "--label",
                    f"pool={label}",
                    *(["--ingress-endpoint", endpoints[index]] if ingress else []),
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        worker.daemon = child
        agents.append(child)

        def online():
            assert child.poll() is None, f"worker {index} exited"
            nodes = json.loads(session.command("cluster", "nodes", "--json"))
            if not (worker.root / "agent-status.json").exists():
                return False
            saved = json.loads((worker.root / "agent-status.json").read_bytes())
            return saved["process"]["pid"] == child.pid and any(
                n["id"] == ids[index]
                and n["availability"] == "online"
                and n["agent"]
                == json.loads((worker.root / "agent-status.json").read_bytes())["agent"]
                for n in nodes
            )

        wait(online)
        return child

    def inspect(name="web"):
        return json.loads(session.command("workload", "inspect", name))

    def running(count, name="web"):
        current = inspect(name)
        active = [
            r
            for r in current["replicas"]
            if r["replica"]["state"]["kind"] not in ("removed", "retiring", "deleting")
        ]
        instances = [
            r["instance"]
            for r in active
            if r["instance"] and r["instance"]["observed"]["kind"] == "running"
        ]
        return instances if len(active) == count and len(instances) == count else None

    def snapshot(instance):
        index = ids.index(instance["worker"])
        return json.loads(
            (
                workers[index].root / "attempts" / instance["attempt"] / "status.json"
            ).read_bytes()
        )

    def definition(value):
        file = root / f"web-{value}.toml"
        file.write_text(
            f'name = "web"\nkind = "service"\nimage = "base"\nreplicas = 1\nuser = "0:0"\negress = "none"\nentrypoint = "/bin/sh"\ncommand = ["-c", {json.dumps(SERVER)}]\npublish = ["127.0.0.1:{port}:8080"]\n[environment]\nVALUE = "{value}"\n[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n[placement]\nmode = "cluster"\n[placement.labels]\npool = "compute"\n[update]\nready_timeout_ms = 120000\ndrain_timeout_ms = 10000\n'
        )
        return file

    def publisher():
        return json.loads((directory / "status.json").read_bytes())

    def new_stream():
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        connection.request("GET", "/cgi-bin/stream")
        response = connection.getresponse()
        assert response.status == 200 and response.read(5) == b"tick\n"
        streams.extend([connection, response])
        return connection, response

    def context(config, credential):
        context = ssl.create_default_context(cadata=config["cluster"]["ca_certificate"])
        context.set_alpn_protocols(["cell-service-ingress-v1"])
        certificate, key = root / "client.pem", root / "key.pem"
        certificate.write_text(credential["certificate"])
        certificate.chmod(0o600)
        key.write_text(credential["key"])
        key.chmod(0o600)
        context.load_cert_chain(certificate, key)
        return context

    def direct(config, credential):
        address, number = config["ingress"]["endpoint"].rsplit(":", 1)
        return context(config, credential).wrap_socket(
            socket.create_connection((address, int(number)), timeout=3),
            server_hostname=f"worker-{config['node']}.cell.invalid",
        )

    def exact(stream, count):
        chunks = bytearray()
        while len(chunks) < count:
            part = stream.recv(count - len(chunks))
            if not part:
                raise EOFError("framed ingress stream ended")
            chunks.extend(part)
        return bytes(chunks)

    def send_data(stream, data):
        assert len(data) <= 16384
        stream.sendall(struct.pack(">I", len(data)) + data)

    def read_data(stream):
        count = struct.unpack(">I", exact(stream, 4))[0]
        assert count <= 16384, "oversized guest TCP data frame"
        return exact(stream, count) if count else b""

    def direct_request(config):
        stream = direct(config, config["ports"]["8080"])
        try:
            send_data(
                stream,
                b"GET /data HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            send_data(stream, b"")
            response = bytearray()
            while data := read_data(stream):
                response.extend(data)
            stream.sendall(b"DONE")
            assert exact(stream, 4) == b"DONE"
            return bytes(response)
        finally:
            stream.close()

    def direct_ready(config):
        try:
            return b"200" in direct_request(config)[:64]
        except (ssl.SSLError, ConnectionError, EOFError):
            return False

    def reject(config, credential):
        stream = None
        try:
            stream = direct(config, credential)
            send_data(
                stream,
                b"GET /data HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            assert read_data(stream) == b"", (
                "unauthorized ingress returned application data"
            )
        except (ssl.SSLError, ConnectionError, EOFError):
            pass
        finally:
            if stream is not None:
                stream.close()

    def signed(config, *, guest_port=8080, attempt=None, seconds=60):
        key = root / "scoped-key.pem"
        key.write_text(config["ports"]["8080"]["key"])
        key.chmod(0o600)
        identity = json.loads((state / "cluster/identity.json").read_bytes())
        ca, ca_key = root / "ca.pem", root / "ca-key.pem"
        ca.write_text(config["cluster"]["ca_certificate"])
        ca.chmod(0o600)
        ca_key.write_text(identity["ca_key"])
        ca_key.chmod(0o600)
        csr, certificate, extensions = (
            root / "request.csr",
            root / "scoped.pem",
            root / "extensions",
        )
        target = config["target"]
        uri = f"spiffe://cell/{config['cluster']['id']}/ingress/{config['node']}/{config['workload']}/{target['revision']}/{target['instance']}/{attempt or target['attempt']}/{guest_port}"
        extensions.write_text(
            f"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\nsubjectAltName=URI:{uri}\n"
        )
        current = datetime.datetime.now(datetime.UTC)
        for command in (
            ["req", "-new", "-key", key, "-subj", "/CN=scoped-fixture", "-out", csr],
            [
                "x509",
                "-req",
                "-in",
                csr,
                "-CA",
                ca,
                "-CAkey",
                ca_key,
                "-set_serial",
                str(uuid.uuid4().int),
                "-not_before",
                (current - datetime.timedelta(seconds=10)).strftime("%Y%m%d%H%M%SZ"),
                "-not_after",
                (current + datetime.timedelta(seconds=seconds)).strftime(
                    "%Y%m%d%H%M%SZ"
                ),
                "-extfile",
                extensions,
                "-out",
                certificate,
            ],
        ):
            result = subprocess.run(
                ["openssl", *map(str, command)],
                capture_output=True,
                timeout=20,
                check=False,
            )
            assert result.returncode == 0, result.stderr.decode(errors="replace")
        return {"certificate": certificate.read_text(), "key": key.read_text()}

    try:
        assert len(cpus) >= 2, "native rolling exercise needs two host CPUs"
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        ids = [enroll(i) for i in range(2)]
        legacy = start_agent(0, ingress=False, legacy=True)
        before = json.loads((workers[0].root / "membership.json").read_bytes())[
            "certificate"
        ]["member"]
        session.stop_daemon()
        session.cell = cell
        session.start()
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        file = definition("v1")
        session.command("deploy", file, "-d")
        wait(lambda: any(r["replica"].get("blocked") for r in inspect()["replicas"]))
        assert not any(r["instance"] for r in inspect()["replicas"])
        checked(
            "published_cluster_service_waits_for_a_worker_with_direct_ingress_without_binding_an_application"
        )
        legacy.terminate()
        legacy.wait(timeout=20)
        start_agent(0)
        first = wait(lambda: running(1))[0]
        workload = inspect()["workload"]["id"]
        directory = state / "publishers" / workload
        wait(lambda: fetch(port) == b"v1\n")
        after = json.loads((workers[0].root / "membership.json").read_bytes())[
            "certificate"
        ]["member"]
        assert before["node"] == after["node"]
        report["worker_certificate_renewed"] = (
            before["certificate_sha256"] != after["certificate_sha256"]
        )
        assert not (state / "attempts" / first["attempt"]).exists()
        assert not (workers[0].root / "controller.db").exists()
        producer = publisher()["process"]
        checked(
            "agent_renewal_adds_its_scoped_server_identity_and_the_independent_publisher_serves_http_from_the_worker_vm"
            if report["worker_certificate_renewed"]
            else "existing_worker_server_identity_supports_enabled_ingress_and_the_independent_publisher_serves_http_from_the_worker_vm"
        )
        start_agent(1)
        session.command("scale", "web", "--replicas", 2, "-d")
        current = wait(lambda: running(2))
        assert {i["worker"] for i in current} == set(ids)
        for instance in current:
            session.command(
                "exec",
                instance["id"],
                "--",
                "/bin/sh",
                "-c",
                f"echo {instance['worker']} > /tmp/www/data",
            )
        wait(lambda: len(publisher()["targets"]) == 2)
        assert {fetch(port) for _ in range(8)} == {
            (node + "\n").encode() for node in ids
        }
        checked(
            "manual_scale_spreads_two_remote_replicas_behind_one_stable_round_robin_listener"
        )
        grant = root / "proxy-grant.json"
        session.command("cluster", "token", "--role", "proxy", "--output", grant)
        run("proxy", "join", "--state-dir", proxy.root, "--enrollment-file", grant)
        with (report_dir / "proxy.log").open("wb") as log:
            proxy.daemon = subprocess.Popen(
                [
                    str(cell),
                    "proxy",
                    "serve",
                    "--state-dir",
                    str(proxy.root),
                    "--service",
                    "web",
                    "--publish",
                    f"{proxy_address}:{proxy_port}:8080",
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        agents.append(proxy.daemon)

        def proxy_response():
            assert proxy.daemon.poll() is None, (
                "enrolled proxy exited; inspect proxy.log"
            )
            try:
                return fetch_from(proxy_port, "/data", address=proxy_address)
            except (OSError, http.client.HTTPException):
                return None

        wait(proxy_response)
        assert {proxy_response() for _ in range(8)} == {
            (node + "\n").encode() for node in ids
        }
        checked(
            "enrolled_proxy_on_a_distinct_loopback_address_routes_to_both_workers_using_mtls"
        )
        connection, response = new_stream()
        vmms = [snapshot(i)["vmm"]["process"] for i in current]
        session.crash_daemon()
        assert response.read(5) == b"tick\n"
        assert fetch(port) in {(node + "\n").encode() for node in ids}
        assert proxy_response() in {(node + "\n").encode() for node in ids}
        assert all(process(p) for p in vmms) and process(producer)
        session.start()
        wait(
            lambda: all(
                n["availability"] == "online"
                for n in json.loads(session.command("cluster", "nodes", "--json"))
                if n["id"] in ids
            )
        )
        assert publisher()["process"] == producer and response.read(5) == b"tick\n"
        response.close()
        connection.close()
        streams.remove(response)
        streams.remove(connection)
        checked(
            "controller_sigkill_and_restart_preserve_new_http_requests_existing_streams_the_publisher_and_actual_vms"
        )
        proxy.daemon.terminate()
        proxy.daemon.wait(timeout=30)
        run("proxy", "release", "--state-dir", proxy.root)
        checked(
            "proxy_cached_routes_serve_during_controller_outage_and_release_without_losing_worker_execution"
        )
        selected = current[0]
        config = json.loads(
            (directory / "ingress" / f"{selected['attempt']}.json").read_bytes()
        )
        member = json.loads(
            (
                workers[ids.index(selected["worker"])].root / "membership.json"
            ).read_bytes()
        )
        if args.pause_before_probes:
            (report_dir / "debug.json").write_text(
                json.dumps(
                    {
                        "state_root": str(root),
                        "config_path": str(
                            directory / "ingress" / f"{selected['attempt']}.json"
                        ),
                        "worker_root": str(workers[ids.index(selected["worker"])].root),
                        "source_socket": str(session.socket_path),
                        "port": port,
                    }
                )
            )
            wait(lambda: (report_dir / "continue").exists(), timeout=180)
        assert b"200" in direct_request(config)[:64]
        reject(
            config,
            {"certificate": member["certificate"]["certificate"], "key": member["key"]},
        )
        reject(config, signed(config, guest_port=8081))
        reject(config, signed(config, attempt=str(uuid.uuid4())))
        checked(
            "worker_identity_undeclared_ports_and_stale_attempt_grants_cannot_receive_application_bytes"
        )
        held = []
        try:
            for _ in range(17):
                try:
                    stream = direct(config, config["ports"]["8080"])
                except (ssl.SSLError, ConnectionError):
                    break
                held.append(stream)
                streams.append(stream)
            assert 0 < len(held) <= 16, (
                "worker admitted more than its documented data connection limit"
            )
            report["data_connections_held"] = len(held)
            reject(config, config["ports"]["8080"])
            started = time.monotonic()
            session.command("exec", selected["id"], "--", "/bin/busybox", "true")
            assert time.monotonic() - started < 10
        finally:
            for stream in held:
                stream.close()
                streams.remove(stream)
        wait(lambda: direct_ready(config), timeout=10)
        checked(
            "a_saturated_worker_data_listener_rejects_excess_connections_without_blocking_exec_and_reclaims_admission_after_disconnect"
        )
        short = signed(config, seconds=5)
        stream = direct(config, short)
        streams.append(stream)
        send_data(
            stream,
            b"GET /cgi-bin/stream HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        received = bytearray()
        deadline = time.monotonic() + 7
        while time.monotonic() < deadline:
            data = read_data(stream)
            assert data, "admitted stream ended during certificate refresh window"
            received.extend(data)
        assert b"tick\n" in received, bytes(received[:512])
        reject(config, short)
        assert b"tick\n" in read_data(stream)
        stream.close()
        streams.remove(stream)
        checked(
            "an_admitted_stream_survives_its_admission_certificate_expiry_while_new_channels_are_rejected"
        )
        connection, response = new_stream()
        old_targets = publisher()["targets"]
        original_generation = publisher()["generation"]
        session.command("deploy", definition("v2"), "-d")
        wait(lambda: fetch(port) == b"v2\n")
        assert publisher()["generation"] > original_generation
        assert response.read(5) == b"tick\n"
        response.close()
        connection.close()
        streams.remove(response)
        streams.remove(connection)
        wait(
            lambda: all(t not in publisher()["targets"] for t in old_targets),
            timeout=120,
        )
        wait(lambda: len(publisher()["targets"]) == 1, timeout=120)
        assert publisher()["process"] == producer
        checked(
            "rolling_revision_replacement_advances_routes_preserves_captured_old_streams_and_keeps_the_listener"
        )
        session.command("scale", "web", "--replicas", 0, "-d")
        wait(lambda: not publisher()["targets"])
        wait(
            lambda: all(
                r["replica"]["state"]["kind"] == "removed"
                for r in inspect()["replicas"]
            ),
            timeout=120,
        )
        assert publisher()["bound"] and fetch(port) is None
        session.command("workload", "rm", "web")
        wait(lambda: not process(producer))
        assert all(
            not list((w.root / "instances").glob("*/private.ext4")) for w in workers
        )
        assert not list((directory / "ingress").glob("*.json"))
        checked(
            "scale_to_zero_withdraws_routes_and_workload_removal_collects_workers_disks_and_the_stable_listener"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain native failure evidence
        report["error"] = traceback.format_exc()
    finally:
        try:
            for stream in streams:
                stream.close()
            for child in agents:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=30)
            session.stop_daemon()
            for directory in (state / "publishers").glob("*"):
                (directory / "stop.json").write_text(
                    json.dumps({"version": 1, "workload": directory.name})
                )
            for worker in workers:
                for file in (worker.root / "attempts").glob("*/status.json"):
                    saved = json.loads(file.read_bytes())
                    if saved.get("vmm", {}).get("kind") == "running" and process(
                        saved["vmm"]["process"]
                    ):
                        os.kill(saved["vmm"]["process"]["pid"], 15)
            wait(
                lambda: all(
                    not process(json.loads(file.read_bytes())["supervisor"])
                    for worker in workers
                    for file in (worker.root / "attempts").glob("*/status.json")
                ),
                timeout=30,
            )
            wait(
                lambda: all(
                    not process(json.loads(file.read_bytes())["process"])
                    for file in (state / "publishers").glob("*/status.json")
                ),
                timeout=30,
            )
            report["processes"] = [p for observer in observers for p in observer.stop()]
            assert all(not process(p) for p in report["processes"])
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - retain native failure evidence
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (report_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "failed")))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
