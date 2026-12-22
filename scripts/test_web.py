#!/usr/bin/env python3
"""Serve web endpoints declared with `@app.endpoint` in real Firecracker guests.

The suite writes a small project that imports the SDK from `sdk/python` and
drives it against a disposable daemon with an edge: `app.run()` deploys an
endpoint as a service with two replicas behind a route, the endpoint calls a
function of the app, it keeps answering after one replica stops, the service is
gone when the block exits, `app.deploy()` leaves it running after the script
ends, `App.lookup` finds its URL from another process, and a redeploy with
changed code serves the new code at the same URL.
`--packages` instead has the endpoint call a function with pip packages, which
starts from the image the app commits with them; building it needs public
egress, so run it in the test VM.
"""

import json
import urllib.request

from acceptance_arguments import suite_parser
from acceptance_http import free_endpoint
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster
from node_observer import NodeObserver
from sdk_project import SdkProject

SITE = """
import http.server
import json
import os

import capsid

# The sandbox imports this module too, where none of the variables is set.
CLUSTER = bool(os.environ.get("TEST_CLUSTER"))
app = capsid.App(
    "site",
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
        image=capsid.Image(IMAGE).pip("six==1.17.0"), memory_mib=256, writable_mib=512
    )
    def packaged():
        import six

        return {{"version": six.__version__, "instance": capsid.identity()["instance"]}}


@app.endpoint(
    image=IMAGE,
    port=8000,
    path="/health",
    host="127.0.0.1",
    public=True,
    min=2,
    memory_mib=256,
    writable_mib=256,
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
    parser = suite_parser(__doc__, "capsid", "assets", "image", "cluster")
    parser.add_argument(
        "--packages",
        action="store_true",
        help="call a function with pip packages from the endpoint; needs public egress",
    )
    args = parser.parse_args()
    with suite(args, image=args.image) as report:
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            daemon_args=("--edge", free_endpoint()),
        )
        if args.cluster:
            workers = Cluster(report, session, 2, cpus=None)
        else:
            report.defer(NodeObserver(session).close)
            report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        project = SdkProject(
            report,
            session,
            args.image,
            {
                "site_app.py": SITE.format(version="v1"),
                "run.py": RUN,
                "packaged.py": PACKAGED,
                "deploy.py": DEPLOY,
                "lookup.py": LOOKUP,
            },
        )
        if args.cluster:
            project.environment["TEST_CLUSTER"] = "1"

        def served():
            return any(
                workload["name"].startswith("site-serve")
                for workload in session.json("workload", "ls")
                if workload["state"]["kind"] == "active"
            )

        session.start()
        session.command("pull", args.image, timeout=900)
        if args.cluster:
            nodes = workers.up(
                labels=["pool=functions"], arguments=["--guest-assets", args.assets]
            )
        if args.packages:
            project.write("packages.flag", "")
            ran = project.json("packaged.py")
            report["packaged"] = ran
            report.check(
                "an endpoint calls a function with packages, which starts from their image",
                ran["packaged"]["version"] == "1.17.0"
                and ran["packaged"]["instance"] not in ran["replicas"],
            )
            session.wait(lambda: not served(), 120)
            report.check("the service is gone after app.run() exits")
            report.succeed()
            return

        ran = project.json("run.py")
        report["run"] = ran
        report.check("app.run() serves the endpoint at its URL", len(ran["seen"]) >= 1)
        if args.cluster:
            report.check(
                "the replicas run on the cluster's workers",
                all(worker in nodes for worker in ran["workers"]),
            )
        squared = ran["squared"]
        report.check(
            "an endpoint calls a function of its app and maps over it",
            squared["one"]["value"] == 49
            and [item["value"] for item in squared["many"]] == [1, 4, 9]
            and squared["one"]["instance"] not in ran["replicas"],
        )
        report.check(
            "requests reach both replicas",
            len(ran["seen"]) == 2 and set(ran["seen"]) == set(ran["replicas"]),
        )
        report.check(
            "the endpoint answers after one replica stops",
            all(version == "v1" for version in ran["after"][-10:]),
        )
        session.wait(lambda: not served(), 120)
        report.check("the service is gone after app.run() exits")

        deployed = project.json("deploy.py")
        url = deployed["serve"]
        report.check(
            "app.deploy() leaves the endpoint serving after the script exits",
            get(url)["version"] == "v1",
        )
        report.check(
            "App.lookup finds the URL from another process",
            project.json("lookup.py") == {"serve": url},
        )

        project.write("site_app.py", SITE.format(version="v2"))
        redeployed = project.json("deploy.py")
        versions = {get(url)["version"] for _ in range(10)}
        report["redeploy"] = {"url": redeployed["serve"], "versions": sorted(versions)}
        report.check(
            "a redeploy with changed code serves the new code at the same URL",
            redeployed["serve"] == url and versions == {"v2"},
        )
        report.succeed()


if __name__ == "__main__":
    main()
