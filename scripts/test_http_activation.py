#!/usr/bin/env python3
"""Run an HTTP API from a committed Python image through bounded activation,
scaling, draining and recovery."""

import concurrent.futures
import copy
import http.client
import json
import shutil
import socket
import threading
import time
from pathlib import Path

from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_http import unused_port
from acceptance_process import kill, terminal, terminate_owned
from acceptance_suite import REPO, suite
from cli_session import CliSession
from committed_image import (
    WHEEL_SHA256,
    Fixture,
    ResourceLimits,
    commit,
    image_disk,
    import_python,
    write_definition,
)
from guest_images import digest
from node_observer import NodeObserver
from registry_fixture import RegistryFixture

SERVER = """import hashlib, http.server, json, os, pathlib, sys, threading, time
sys.path.insert(0, '/work/deps')
import six
assert six.__version__ == '1.17.0'
assert os.environ.get('SOURCE_TOKEN') is None
identity = pathlib.Path('/etc/machine-id').read_text().strip()
lock = threading.Lock()
counter = 0
class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    def do_GET(self):
        global counter
        with lock:
            counter += 1
            count = counter
            with pathlib.Path('/work/requests.log').open('a') as f:
                f.write(self.path + '\\n'); f.flush()
        if self.path == '/fail':
            self.connection.shutdown(2)
            self.connection.close()
            self.close_connection = True
            return
        if self.path == '/socket':
            self.send_response(101)
            self.send_header('Connection', 'Upgrade')
            self.send_header('Upgrade', 'echo')
            self.end_headers(); self.wfile.flush()
            while data := self.connection.recv(1024): self.connection.sendall(data)
            self.close_connection = True
            return
        if self.path.startswith('/stream/'):
            self.send_response(200)
            self.send_header('Transfer-Encoding', 'chunked')
            self.send_header('X-Capsid-Machine', identity)
            self.end_headers()
            self.wfile.write(b'6\\r\\nbegin\\n\\r\\n'); self.wfile.flush()
            while not pathlib.Path('/tmp/release-stream').exists(): time.sleep(0.05)
            self.wfile.write(b'4\\r\\nend\\n\\r\\n0\\r\\n\\r\\n'); self.wfile.flush()
            return
        body = json.dumps({'request': self.path, 'machine_id': identity, 'count': count,
            'dependency': six.__version__, 'revision': os.environ.get('APP_REVISION', 'v1')}).encode()
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        if self.path.startswith('/hold/'):
            while not pathlib.Path('/tmp/release-batch').exists(): time.sleep(0.05)
        self.wfile.write(body); self.wfile.flush()
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
        reply = json.dumps({'bytes':len(body),'sha256':hashlib.sha256(body).hexdigest()}).encode()
        self.send_response(200); self.send_header('Content-Length', str(len(reply)))
        self.end_headers(); self.wfile.write(reply)
    def log_message(self, *args): pass
server = http.server.ThreadingHTTPServer(('127.0.0.1', 8080), Handler)
pathlib.Path('/tmp/ready').touch()
server.serve_forever()
"""


def main():
    parser = suite_parser(
        __doc__,
        "capsid",
        "assets",
        "wheel",
        "diagnostic-unjailed",
        python_layout=PYTHON_LAYOUT,
    )
    parser.add_argument("--faults", action="store_true")
    args = parser.parse_args()
    with suite(
        args,
        "ha",
        timing_note="Readiness is observed through the control API at 50 ms intervals; API observations can lag a completed small response. Response completion uses the client body-read timestamp.",
        faults=args.faults,
        native_mode="diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
    ) as report:
        assert digest(args.wheel) == WHEEL_SHA256
        assert shutil.disk_usage(REPO).free >= 20 * 1024**3
        root, output = report.root, report.directory
        (output / "driver.py").write_bytes(Path(__file__).read_bytes())
        report["root"] = str(root)
        results = report["results"] = []
        transitions = report["transitions"] = []
        wake_timings = report["wake_timings"] = []
        report["assets_sha256"] = digest(args.assets)
        report["dependency_sha256"] = digest(args.wheel)
        report["helper_sha256"] = {
            name: digest(REPO / "scripts" / name)
            for name in (
                "committed_image.py",
                "cli_session.py",
                "node_observer.py",
                "acceptance_process.py",
                "acceptance_http.py",
                "registry_fixture.py",
                "host_prerequisites.py",
            )
        }
        registry = RegistryFixture(REPO / "fixtures/oci/hello")
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        lab = Fixture(session)
        observer = NodeObserver(session)
        limits = ResourceLimits()
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=16)
        port = unused_port()
        capacity = root / "faults/service_capacity_busy"
        draining = root / "faults/scale_draining"

        @report.defer
        def stop_everything():
            identities = observer.stop()
            forced, remaining = terminate_owned(identities)
            pool.shutdown(wait=True, cancel_futures=True)
            limits.stop()
            report.update(
                processes=identities,
                forced_cleanup=forced,
                all_processes_terminal=not remaining,
                peak_vmm_count=limits.peak_vmm_count,
                minimum_disk_free_bytes=limits.minimum_disk_free_bytes,
                disk_free_bytes=shutil.disk_usage(REPO).free,
            )
            assert not forced and not remaining, "owned processes outlived cleanup"
            assert limits.valid(), "VMM count or free storage left local limits"

        report.defer(registry.close)

        @report.defer
        def remove_everything():
            if session.daemon is None or session.daemon.poll() is not None:
                return
            try:
                capacity.unlink(missing_ok=True)
                draining.unlink(missing_ok=True)
                for workload in lab.request("GET", "/v1/workloads"):
                    session.command(
                        "--json", "workload", "rm", workload["id"], timeout=90
                    )
                for instance in session.json("ps"):
                    if instance["observed"]["kind"] != "removed":
                        session.command("stop", instance["id"], timeout=45)
                        session.command("rm", instance["id"], timeout=45)
                session.wait(lambda: terminal(root), timeout=45)
            finally:
                session.stop_daemon()

        def inspect():
            value = lab.request("GET", "/v1/workloads/api")
            count = value["workload"]["desired_replicas"]
            if not transitions or transitions[-1]["replicas"] != count:
                transitions.append({"replicas": count, "at": time.monotonic()})
            return value

        def wait(predicate, timeout=90):
            return session.wait(lambda: predicate(inspect()), timeout=timeout)

        def ready(value):
            return [
                entry["instance"]
                for entry in value["replicas"]
                if entry["instance"]
                and entry["replica"]["state"]["kind"] == "bound"
                and entry["instance"]["observed"]["kind"] == "running"
                and entry["instance"]["observed"].get("application_ready")
            ]

        # A ready replica takes requests once the publisher applies a route naming it.
        def routed(value):
            targets = {
                target["attempt"] for target in value["publication"].get("targets", [])
            }
            return [
                instance for instance in ready(value) if instance["attempt"] in targets
            ]

        def metrics(value):
            return value["publication"]["http"]

        def no_vms():
            return terminal(root, ["attempts", "preparations", "management"])

        def asleep(value):
            return (
                value
                if value["autoscale"]["http_lifecycle"]["kind"] == "asleep" and no_vms()
                else None
            )

        def request(
            path,
            *,
            connection=None,
            method="GET",
            body=None,
            headers=None,
            chunked=False,
        ):
            client = connection or http_client()
            started = time.monotonic()
            stopped = threading.Event()
            observed = threading.Event()
            sample = {}
            status = None
            finished = None
            watcher = None
            if path in {
                "/first",
                "/second",
                "/resumed",
                "/during-final-retirement",
                "/removed-pending",
                "/",
            }:

                def observe_ready():
                    while not stopped.is_set():
                        try:
                            value = lab.request("GET", "/v1/workloads/api")
                            sample["workload"] = value["workload"]["id"]
                            publication = value.get("publication")
                            instances = ready(value)
                            if (
                                publication
                                and publication["bound"]
                                and publication["targets"]
                                and instances
                            ):
                                sample.update(
                                    ready_observed_at=time.monotonic(),
                                    revision=value["workload"]["revision"],
                                    instances=[
                                        instance["id"] for instance in instances
                                    ],
                                    route_generation=publication["generation"],
                                    sampled_at=publication.get("sampled_at"),
                                )
                                observed.set()
                                return
                        except (OSError, http.client.HTTPException, AssertionError):
                            pass
                        stopped.wait(0.05)

                watcher = threading.Thread(
                    target=observe_ready, name="http-readiness-observer", daemon=True
                )
                watcher.start()
            try:
                client.request(
                    method,
                    path,
                    body=body,
                    headers=headers or {},
                    encode_chunked=chunked,
                )
                response = client.getresponse()
                data = response.read()
                finished = time.monotonic()
                status = response.status
                if watcher and status == 200:
                    assert observed.wait(timeout=2), (
                        "no routed ready worker observed for completed wake"
                    )
                return status, data
            finally:
                if watcher:
                    stopped.set()
                    watcher.join(timeout=6)
                    assert not watcher.is_alive(), "readiness observer did not stop"
                    wake_timings.append(
                        {
                            "path": path,
                            "started_at": started,
                            "status": status,
                            "ready_seconds": sample["ready_observed_at"] - started
                            if observed.is_set()
                            else None,
                            "response_seconds": finished - started
                            if finished is not None
                            else None,
                            "response_completed_at": finished,
                            "ready": sample,
                            "sample_interval_seconds": 0.05,
                        }
                    )
                if connection is None:
                    client.close()

        def http_client():
            return http.client.HTTPConnection("127.0.0.1", port, timeout=90)

        def completed(future):
            status, data = future.result(timeout=90)
            if status != 200:
                if status == 502:
                    wait(
                        lambda value: (
                            metrics(value)["failures"].get("upstream_failed", 0) > 0
                        ),
                        timeout=5,
                    )
                failure = inspect()
                report["failed_http"] = {"status": status, "inspection": failure}
                report["failed_http"]["guest_probe"] = {}
                for instance in ready(failure):
                    try:
                        probe = lab.exec(
                            instance,
                            "/usr/local/bin/python3",
                            "-c",
                            "import http.client; c=http.client.HTTPConnection('127.0.0.1',8080,timeout=3); c.request('GET','/diagnostic'); r=c.getresponse(); print(r.status,r.read())",
                        )
                        report["failed_http"]["guest_probe"][instance["id"]] = probe
                    except (RuntimeError, AssertionError) as error:
                        report["failed_http"]["guest_probe"][instance["id"]] = str(
                            error
                        )
                report["failed_http"]["application_logs"] = {
                    instance["id"]: session.command("logs", instance["id"], timeout=10)
                    for instance in ready(failure)
                }
            assert status == 200, (status, data)
            result = json.loads(data)
            assert result["dependency"] == "1.17.0"
            results.append(result)
            return result

        def deploy(spec):
            spec = copy.deepcopy(spec)
            source = spec["autoscale"].pop("source")
            path = write_definition(root, spec)
            with path.open("a") as file:
                file.write("\n[autoscale.source]\n")
                file.writelines(
                    f"{key} = {json.dumps(value)}\n" for key, value in source.items()
                )
            return session.json("deploy", path, "--detach")

        def remove(target):
            session.command("--json", "workload", "rm", target, timeout=90)
            session.wait(
                lambda: (
                    lab.request("GET", f"/v1/workloads/{target}")["workload"]["state"][
                        "kind"
                    ]
                    == "removed"
                ),
                timeout=60,
            )
            session.wait(lambda: terminal(root), timeout=45)

        session.start()
        import_python(session, args.python_layout)
        project = root / "project"
        project.mkdir()
        (project / "server.py").write_text(SERVER)
        source = lab.python_source(project, args.wheel)
        committed = commit(session, source["id"], "api-python")
        report["committed"] = committed
        disk = image_disk(root, committed["state"]["image"]["id"])
        report["image_disk_before"] = digest(disk)
        lab.remove(source)
        session.wait(lambda: terminal(root), timeout=45)
        report.check(
            "the committed image's source is removed before HTTP service deployment"
        )
        spec = {
            "name": "api",
            "kind": "service",
            "image": "api-python",
            "replicas": 0,
            "egress": "none",
            "argv": ["/usr/local/bin/python3", "/work/project/server.py"],
            "published_ports": [f"{port}:8080"],
            "environment": {"APP_REVISION": "v1"},
            "resources": {"vcpus": 1, "memory_mib": 512, "writable_mib": 128},
            "readiness": {"kind": "file", "path": "/tmp/ready"},
            "update": {"ready_timeout_ms": 60000, "drain_timeout_ms": 1000},
            "http": {
                "max_waiting": 4,
                "max_active": 8,
                "body_bytes": 65536,
                "buffer_bytes": 1048576,
                "activation_timeout_ms": 20000,
                "upstream_timeout_ms": 3000,
                "response_timeout_ms": 90000,
            },
            "autoscale": {
                "min_replicas": 0,
                "max_replicas": 2,
                "scale_up_window_ms": 1000,
                "scale_down_window_ms": 4000,
                "source": {"kind": "http", "concurrency_per_replica": 1},
            },
        }
        initial = deploy(spec)
        target = initial["workload"]["id"]
        original_revision = initial["workload"]["revision"]
        wait(
            lambda value: (
                asleep(value) and value["publication"]["bound"] and metrics(value)
            )
        )
        report["initial"] = inspect()
        report.check(
            "zero HTTP replicas retain a bound listener without an application reporter"
        )
        if args.faults:
            capacity.parent.mkdir(exist_ok=True)
            capacity.touch()
        if args.faults:
            turned_away = pool.submit(request, "/no-room")
            pending = wait(
                lambda value: (
                    value
                    if value["workload"]["desired_replicas"] == 1
                    and value["replicas"][0]["replica"].get("blocked")
                    else None
                )
            )
            assert turned_away.result(timeout=10) == (503, b"no_room")
            report.check("a request is turned away at once when no worker has room")
            launch = pending["replicas"][0]["replica"]["run_request"]
            decision = pending["autoscale"]["last_decision"]["request_id"]
            session.crash_daemon()
            session.start()
            recovered = wait(
                lambda value: (
                    value if value["replicas"][0]["replica"].get("blocked") else None
                )
            )
            report.check(
                "capacity-blocked activation survives controller restart with one launch and no instance",
                recovered["replicas"][0]["replica"]["run_request"] == launch
                and recovered["replicas"][0]["instance"] is None
                and recovered["autoscale"]["last_decision"]["request_id"] == decision,
            )
            report["capacity_wait"] = recovered
            capacity.unlink()
            wait(lambda value: not metrics(value)["admission"]["full"])
        first_result = completed(pool.submit(request, "/first"))
        report["first_response_seconds"] = next(
            timing["response_seconds"]
            for timing in wake_timings
            if timing["path"] == "/first"
        )
        report["first_ready_seconds"] = next(
            timing["ready_seconds"]
            for timing in wake_timings
            if timing["path"] == "/first"
        )
        report["first_ready"] = inspect()
        report.check(
            "the original request wakes one worker and receives its prepared application response",
            first_result["request"] == "/first",
        )
        held = [pool.submit(request, f"/hold/{index}") for index in range(4)]
        scaled = wait(lambda value: value if len(routed(value)) == 2 else None)
        held.extend(pool.submit(request, f"/hold/{index}") for index in range(4, 8))
        wait(lambda value: sum(metrics(value)["active"].values()) == 8)
        report["scaled"] = inspect()
        report.check(
            "concurrent HTTP requests scale to two and enforce the active upstream limit"
        )
        cancelled = socket.create_connection(("127.0.0.1", port), timeout=3)
        cancelled.sendall(b"GET /cancelled HTTP/1.1\r\nHost: local\r\n\r\n")
        wait(lambda value: metrics(value)["waiting"] == 1)
        cancelled.close()
        wait(lambda value: metrics(value)["waiting"] == 0)
        report.check("a disconnected waiting client releases request demand")
        waiting = [pool.submit(request, f"/expired/{index}") for index in range(4)]
        wait(lambda value: metrics(value)["waiting"] == 4)
        status, _ = request("/overflow")
        assert status == 503, status
        assert all(future.result(timeout=30)[0] == 504 for future in waiting)
        report.check(
            "a full request queue returns 503 and waiting deadlines return 504"
        )
        for instance in ready(scaled):
            lab.exec(instance, "/bin/touch", "/tmp/release-batch")
        batch = [completed(future) for future in held]
        report.check(
            "both prepared replicas complete distinct requests without dependency installation",
            len({result["machine_id"] for result in batch}) == 2,
        )
        # The highest ordinal is selected by ordinary service scale-in. Hold its stream.
        current = wait(lambda value: value if len(ready(value)) == 2 else None)
        highest = max(
            current["replicas"], key=lambda entry: entry["replica"]["ordinal"]
        )["instance"]
        highest_machine = lab.exec(highest, "/bin/cat", "/etc/machine-id").strip()
        stream_client = None
        for index in range(2):
            stream_client = http_client()
            stream_client.request("GET", f"/stream/{index}")
            response = stream_client.getresponse()
            assert response.read(6) == b"begin\n"
            if response.getheader("X-Capsid-Machine") == highest_machine:
                break
            stream_client.close()
        assert response.getheader("X-Capsid-Machine") == highest_machine
        client = http_client()
        status, body = request("/keepalive-1", connection=client)
        assert status == 200
        descriptor = client.sock.fileno()
        status, body = request("/keepalive-2", connection=client)
        assert status == 200 and client.sock.fileno() == descriptor
        wait(
            lambda value: (
                sum(metrics(value)["active"].values()) == 1
                and metrics(value)["waiting"] == 0
            )
        )
        report.check("keep-alive reuses a connection without retaining active demand")
        client.close()
        status, body = request(
            "/echo", method="POST", body=iter([b"abc", b"def"]), chunked=True
        )
        assert status == 200 and json.loads(body)["bytes"] == 6
        status, _ = request(
            "/oversized", method="POST", headers={"Content-Length": "65537"}
        )
        assert status == 413
        report.check(
            "chunked uploads forward correctly and oversized bodies are rejected"
        )
        for raw, expected in [
            (b"GET / HTTP/1.0\r\n\r\n", b"505"),
            (
                b"CONNECT local:80 HTTP/1.1\r\nHost: local\r\n\r\n",
                b"501",
            ),
        ]:
            with socket.create_connection(("127.0.0.1", port), timeout=3) as connection:
                connection.sendall(raw)
                assert expected in connection.recv(4096).split(b"\r\n", 1)[0]
        report.check("unsupported HTTP versions and methods return explicit errors")
        with socket.create_connection(("127.0.0.1", port), timeout=5) as upgraded:
            upgraded.sendall(
                b"GET /socket HTTP/1.1\r\nHost: local\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n"
            )
            head = b""
            while b"\r\n\r\n" not in head:
                head += upgraded.recv(4096)
            assert b" 101 " in head.split(b"\r\n", 1)[0], head
            # One response is still streaming.
            wait(lambda value: sum(metrics(value)["active"].values()) == 2)
            for message in (b"one", b"two"):
                upgraded.sendall(message)
                assert upgraded.recv(1024) == message
        wait(lambda value: sum(metrics(value)["active"].values()) == 1)
        report.check(
            "an upgraded connection carries bytes both ways and counts as active"
        )
        status, _ = request("/fail")
        assert status == 502
        logs = "".join(
            lab.exec(instance, "/bin/cat", "/work/requests.log")
            for instance in ready(inspect())
        )
        report.check(
            "a failed upstream request is never replayed",
            logs.splitlines().count("/fail") == 1
            and "/expired/" not in logs
            and "/cancelled" not in logs,
        )
        retired = wait(
            lambda value: (
                value
                if value["workload"]["desired_replicas"] == 1
                and any(
                    entry["replica"]["state"]["kind"] == "retiring"
                    for entry in value["replicas"]
                )
                else None
            )
        )
        operation = next(
            entry["replica"]["state"]
            for entry in retired["replicas"]
            if entry["replica"]["state"]["kind"] == "retiring"
        )
        session.crash_daemon()
        status, _ = request("/controller-down")
        assert status == 200
        session.start()
        recovered = inspect()
        assert any(
            entry["replica"]["state"] == operation for entry in recovered["replicas"]
        )
        report["draining"] = recovered
        report.check(
            "controller restart preserves a draining stream while ready traffic continues"
        )
        lab.exec(highest, "/bin/touch", "/tmp/release-stream")
        assert response.read() == b"end\n"
        stream_client.close()
        report["first_sleep"] = wait(asleep)
        report.check(
            "the complete response drains before final VM termination and disk cleanup"
        )
        assert [entry["replicas"] for entry in transitions][:5] == [0, 1, 2, 1, 0]
        updated_spec = copy.deepcopy(spec)
        updated_spec["environment"]["APP_REVISION"] = "v2"
        updated = deploy(updated_spec)
        assert updated["workload"]["desired_replicas"] == 0 and no_vms()
        session.command("--json", "image", "prune", "--all", timeout=120)
        second = completed(pool.submit(request, "/second"))
        report["second_response_seconds"] = next(
            timing["response_seconds"]
            for timing in wake_timings
            if timing["path"] == "/second"
        )
        report["second_ready_seconds"] = next(
            timing["ready_seconds"]
            for timing in wake_timings
            if timing["path"] == "/second"
        )
        report["second_ready"] = inspect()
        report.check(
            "an asleep update wakes a fresh replica from its retained image after cache pruning",
            second["revision"] == "v2"
            and second["count"] == 1
            and second["machine_id"] not in {result["machine_id"] for result in batch},
        )
        assert [entry["replicas"] for entry in transitions][:6] == [0, 1, 2, 1, 0, 1]
        wait(asleep)
        session.command("--json", "scale", "api", "--replicas", 0)
        wait(lambda value: not metrics(value)["admission"]["hold"])
        status, _ = request("/paused")
        report.check(
            "manual zero returns unavailable and cannot be resumed by traffic",
            status == 503 and no_vms(),
        )
        session.command("--json", "workload", "rollback", "api", original_revision)
        assert inspect()["workload"]["desired_replicas"] == 0
        session.command("--json", "workload", "autoscale", "resume", "api")
        wait(lambda value: metrics(value)["admission"]["hold"])
        resumed = completed(pool.submit(request, "/resumed"))
        report.check(
            "explicit resume wakes the historical pinned revision after rollback",
            resumed["revision"] == "v1",
        )
        report["image_disk_after"] = digest(disk)
        report.check(
            "replica work leaves the committed image's disk unchanged",
            report["image_disk_after"] == report["image_disk_before"],
        )
        before_recovery = inspect()
        old_publisher = before_recovery["publication"]["process"]
        loss_client = http_client()
        loss_client.request("GET", "/stream/publisher-loss")
        loss_response = loss_client.getresponse()
        assert loss_response.read(6) == b"begin\n"
        assert kill(old_publisher)
        try:
            loss_response.read()
            raise AssertionError(
                "publisher loss unexpectedly completed a held response"
            )
        except (http.client.HTTPException, ConnectionError):
            pass
        finally:
            loss_client.close()
        replacement = wait(
            lambda value: (
                value
                if value["publication"]["bound"]
                and value["publication"]["process"] != old_publisher
                else None
            )
        )
        status, data = request("/publisher-recovered")
        assert status == 200 and json.loads(data)["machine_id"] == resumed["machine_id"]
        report["publisher_recovery"] = {"before": before_recovery, "after": replacement}
        report.check(
            "publisher death closes its response and replacement preserves the worker attempt",
            replacement["replicas"][0]["instance"]["attempt"]
            == before_recovery["replicas"][0]["instance"]["attempt"],
        )
        if args.faults:
            draining.touch()
            retiring = wait(
                lambda value: (
                    value
                    if value["workload"]["desired_replicas"] == 0
                    and value["autoscale"]["http_lifecycle"]["kind"] == "draining"
                    and not value["publication"]["targets"]
                    and any(
                        entry["replica"]["state"].get("phase", {}).get("kind")
                        == "draining"
                        for entry in value["replicas"]
                    )
                    else None
                )
            )
            demand = pool.submit(request, "/during-final-retirement")
            wait(lambda value: metrics(value)["waiting"] == 1)
            session.crash_daemon()
            session.start()
            recovered = inspect()
            assert (
                recovered["replicas"][0]["replica"]["state"]
                == retiring["replicas"][0]["replica"]["state"]
            )
            draining.unlink()
            result = completed(demand)
            report["retirement_recovery"] = recovered
            report.check(
                "new demand during final retirement survives recovery and waits for a fresh attempt",
                result["machine_id"] != resumed["machine_id"],
            )
            wait(asleep)
            capacity.touch()
            pending_request = pool.submit(request, "/removed-pending")
            pending = wait(
                lambda value: (
                    value
                    if value["workload"]["desired_replicas"] == 1
                    and value["replicas"][0]["replica"].get("blocked")
                    else None
                )
            )
            report["removed_activation"] = pending
            remove(target)
            capacity.unlink()
            try:
                status, _ = pending_request.result(timeout=5)
                assert status == 503
            except (http.client.HTTPException, ConnectionError):
                pass
            report.check(
                "removal fences a capacity-blocked activation and ends its waiting client",
                terminal(root),
            )
        else:
            remove(target)

        def refused():
            try:
                socket.create_connection(("127.0.0.1", port), timeout=3).close()
            except ConnectionRefusedError:
                return True
            return False

        session.wait(refused, timeout=30)
        report.check("workload removal releases the listener after cleanup")
        image_spec = copy.deepcopy(spec)
        image_spec["image"] = f"{registry.authority}/test/app:latest"
        image_spec["entrypoint"] = "/bin/sh"
        image_spec["argv"] = [
            "-c",
            "mkdir -p /www; printf image-http > /www/index.html; touch /tmp/ready; exec /bin/busybox httpd -f -p 8080 -h /www",
        ]
        image_spec["http"]["activation_timeout_ms"] = 60000
        image_initial = deploy(image_spec)
        assert image_initial["source"]["state"]["kind"] == "deferred"
        wait(
            lambda value: (
                value["publication"]["bound"] and metrics(value)["admission"]["hold"]
            )
        )
        status, body = request("/")
        assert status == 200 and body == b"image-http"
        image_first = inspect()
        wait(asleep)
        session.command("--json", "image", "prune", "--all", timeout=120)
        status, body = request("/")
        assert status == 200 and body == b"image-http"
        image_second = inspect()
        report.check(
            "ordinary image HTTP services acquire lazily and wake again from their retained image selection",
            image_first["source"] == image_second["source"]
            and image_first["replicas"][0]["instance"]["id"]
            != image_second["replicas"][0]["instance"]["id"],
        )
        report["image_workflow"] = {
            "initial": image_initial,
            "first": image_first,
            "second": image_second,
        }
        remove(image_initial["workload"]["id"])
        report.check(
            "all HTTP source types finish without retaining application VMMs",
            terminal(root),
        )
        report.succeed()
        print(output, flush=True)


if __name__ == "__main__":
    main()
