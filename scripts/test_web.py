#!/usr/bin/env python3
"""Serve web endpoints declared with `@app.web` in real Firecracker guests.

The suite writes a small project that imports the SDK from `sdk/python` and
drives it against a disposable daemon: `app.run()` deploys an endpoint as a
service with two replicas, the endpoint calls an app function as child jobs
of its sandbox, the endpoint keeps answering after one replica
stops, the service is gone when the block exits, `app.deploy()` leaves it
running after the script ends, `App.lookup` finds its URL from another
process, and a redeploy with changed code serves the new code at the same URL.
`--packages` instead has the endpoint call a function with pip packages, whose
child job starts from the app's package template; building it needs public
egress, so run it in the test VM.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

from acceptance_network import stop
from cli_session import CliSession
from smoke import prerequisites
from test_functions import start_cluster
from test_templates import terminal

REPO = Path(__file__).resolve().parent.parent
PYTHON = f"{sys.version_info.major}.{sys.version_info.minor}"

SITE = """
import http.server
import json
import os

import capsid

# The sandbox imports this module too, where none of the variables is set.
CLUSTER = bool(os.environ.get("TEST_CLUSTER"))
app = capsid.App(
    "site",
    cluster=CLUSTER,
    labels={{"pool": "functions"}} if CLUSTER else None,
    cli=capsid.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")),
)
IMAGE = os.environ.get("TEST_IMAGE", "")
VERSION = "{version}"
# The code bundle carries the marker into the sandbox, where the caller's
# environment does not reach.
PACKAGES = os.path.exists(os.path.join(os.path.dirname(__file__), "packages.flag"))


@app.function(image=IMAGE, memory_mib=256, writable_mib=256)
def square(x):
    return {{"value": x * x, "instance": capsid.identity()["instance"]}}


if PACKAGES:

    @app.function(
        image=IMAGE, packages=["six==1.17.0"], memory_mib=256, writable_mib=512
    )
    def packaged():
        import six

        return {{"version": six.__version__, "instance": capsid.identity()["instance"]}}


@app.web(
    image=IMAGE,
    port=8000,
    path="/health",
    replicas=2,
    memory_mib=256,
    writable_mib=256,
    children=2,
)
def serve():
    instance = capsid.identity()["instance"]

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            reply = {{"version": VERSION, "instance": instance}}
            status = 200
            try:
                if self.path.startswith("/square"):
                    reply["one"] = square.remote(7)
                    reply["many"] = list(square.map([1, 2, 3]))
                if self.path.startswith("/packaged"):
                    reply["packaged"] = packaged.remote()
            except Exception as error:
                status, reply["error"] = 500, repr(error)
            body = json.dumps(reply).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    http.server.ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
"""

RUN = """
import json
import os
import subprocess
import time
import urllib.request

import site_app


def get(url):
    with urllib.request.urlopen(url, timeout=5) as reply:
        return json.loads(reply.read())


with site_app.app.run():
    url = site_app.serve.url
    seen = {get(url)["instance"] for _ in range(30)}
    workload = site_app.app.cli.json("workload", "inspect", site_app.serve.workload)
    instances = [entry["instance"] for entry in workload["replicas"] if entry["instance"]]
    replicas = [instance["id"] for instance in instances]
    workers = [instance.get("worker") for instance in instances]
    with urllib.request.urlopen(url + "/square", timeout=600) as reply:
        squared = json.loads(reply.read())
    site_app.app.cli.output("stop", replicas[0], timeout=60)
    after = []
    for _ in range(20):
        try:
            after.append(get(url)["version"])
        except OSError:
            after.append(None)
        time.sleep(0.1)
print(
    json.dumps(
        {
            "url": url,
            "seen": sorted(seen),
            "replicas": replicas,
            "workers": workers,
            "squared": squared,
            "after": after,
        }
    )
)
"""

PACKAGED = """
import json
import urllib.error
import urllib.request

import site_app

with site_app.app.run():
    url = site_app.serve.url
    try:
        with urllib.request.urlopen(url + "/packaged", timeout=900) as reply:
            packaged = json.loads(reply.read())["packaged"]
    except urllib.error.HTTPError as error:
        raise SystemExit(f"/packaged answered {error.code}: {error.read().decode()}")
    workload = site_app.app.cli.json("workload", "inspect", site_app.serve.workload)
    replicas = [e["instance"]["id"] for e in workload["replicas"] if e["instance"]]
print(json.dumps({"packaged": packaged, "replicas": replicas}))
"""

DEPLOY = """
import json

import site_app

print(json.dumps(site_app.app.deploy()))
"""

LOOKUP = """
import json
import os

import capsid

cli = capsid.Cli(socket=os.environ["TEST_CAPSID_SOCKET"])
print(json.dumps(capsid.App.lookup("site", cli=cli)))
"""


def get(url):
    with urllib.request.urlopen(url, timeout=5) as reply:
        return json.loads(reply.read())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capsid", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--image", default=f"docker.io/library/python:{PYTHON}-slim")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument(
        "--cluster",
        action="store_true",
        help="make the daemon a controller with two workers that serve the endpoint",
    )
    parser.add_argument(
        "--packages",
        action="store_true",
        help="call a function with pip packages from the endpoint; needs public egress",
    )
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED: " + reason, file=sys.stderr)
        return 77
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(tempfile.mkdtemp(prefix="cwb", dir="/var/tmp"))
    session = CliSession(
        args.capsid.resolve(),
        root,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    checks = []
    report = {"ok": False, "checks": checks, "image": args.image}
    project = root / "project"
    workers = []

    def check(name, condition=True):
        assert condition, name
        checks.append(name)
        print("PASS", name, flush=True)

    def write_site(version):
        (project / "site_app.py").write_text(SITE.format(version=version))

    def script(name, source):
        (project / f"{name}.py").write_text(source)
        environment = {
            **os.environ,
            "CAPSID": str(session.capsid),
            "PYTHONPATH": str(REPO / "sdk/python"),
            "TEST_CAPSID_SOCKET": str(session.socket_path),
            "TEST_IMAGE": args.image,
            **({"TEST_CLUSTER": "1"} if args.cluster else {}),
        }
        result = subprocess.run(
            [sys.executable, f"{name}.py"],
            cwd=project,
            env=environment,
            capture_output=True,
            text=True,
            timeout=1200,
            check=False,
        )
        (output / f"{name}.log").write_text(result.stdout + result.stderr)
        assert result.returncode == 0, result.stderr[-4000:]
        return json.loads(result.stdout.strip().splitlines()[-1])

    def workloads():
        return [
            workload["name"]
            for workload in session.json("workload", "ls")
            if workload["state"]["kind"] == "active"
        ]

    try:
        session.start()
        session.command("pull", args.image, timeout=900)
        if args.cluster:
            nodes = start_cluster(
                session, root, output, args.assets.resolve(), workers, ingress=True
            )
            report["nodes"] = nodes
        project.mkdir()
        write_site("v1")
        if args.packages:
            (project / "packages.flag").write_text("")
            ran = script("packaged", PACKAGED)
            report["packaged"] = ran
            check(
                "an endpoint calls a function with packages as a child from its template",
                ran["packaged"]["version"] == "1.17.0"
                and ran["packaged"]["instance"] not in ran["replicas"],
            )
            session.wait(lambda: "site-serve" not in workloads(), 120)
            check("the service is gone after app.run() exits")
            report["ok"] = True
            return 0

        started = time.monotonic()
        ran = script("run", RUN)
        report["run"] = {**ran, "seconds": round(time.monotonic() - started, 3)}
        check("app.run() serves the endpoint at its URL", len(ran["seen"]) >= 1)
        if args.cluster:
            check(
                "the replicas run on the cluster's workers",
                all(worker in report["nodes"] for worker in ran["workers"]),
            )
        squared = ran["squared"]
        check(
            "an endpoint calls an app function and maps over it as child jobs",
            squared["one"]["value"] == 49
            and [item["value"] for item in squared["many"]] == [1, 4, 9]
            and squared["one"]["instance"] not in ran["replicas"],
        )
        check(
            "requests reach both replicas",
            len(ran["seen"]) == 2 and set(ran["seen"]) == set(ran["replicas"]),
        )
        check(
            "the endpoint answers after one replica stops",
            all(version == "v1" for version in ran["after"][-10:]),
        )
        session.wait(lambda: "site-serve" not in workloads(), 120)
        check("the service is gone after app.run() exits")

        deployed = script("deploy", DEPLOY)
        url = deployed["serve"]
        check(
            "app.deploy() leaves the endpoint serving after the script exits",
            get(url)["version"] == "v1",
        )
        check(
            "App.lookup finds the URL from another process",
            script("lookup", LOOKUP) == {"serve": url},
        )

        write_site("v2")
        redeployed = script("deploy", DEPLOY)
        versions = {get(url)["version"] for _ in range(10)}
        report["redeploy"] = {"url": redeployed["serve"], "versions": sorted(versions)}
        check(
            "a redeploy with changed code serves the new code at the same URL",
            redeployed["serve"] == url and versions == {"v2"},
        )

        session.command("workload", "rm", "site-serve", timeout=120)
        session.wait(lambda: session.json("ps") == [], 120)
        session.wait(lambda: terminal(root), 60)
        check("no endpoint outlives the suite")
        report["ok"] = True
    finally:
        for worker in workers:
            stop(worker)
        session.stop_daemon()
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        if report["ok"]:
            shutil.rmtree(root)
    return 0


if __name__ == "__main__":
    sys.exit(main())
