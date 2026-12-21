#!/usr/bin/env python3
"""Scripts: JavaScript handlers in V8 isolates, served by managed script hosts.

The suite runs a controller with an edge and one enrolled worker.
It checks that the project has no script host until its first script, that
the leader then runs one from the image in the guest assets and the host
loads the version, and that `capsid script host` raises its replicas.
It deploys `examples/scripts/hello`, and checks that an edge route with
`--script` reaches the script and another route reaches another script,
that `capsid script fetch` reaches it by name, that vars and secrets reach
`env`, that `routes` in script.toml is refused, that a broken version fails
without replacing the active one, that rollback and redeploy switch versions,
that CPU and memory limits stop an invocation and the next one runs, that
fetch follows the host's egress policy, that a cron slot runs on one host
only, that logs carry one record per invocation, that a request in flight
keeps its version, that a secret stays out of logs and inspection, and
that a script reads and writes a bucket that its `[buckets]` table binds,
and claims, appends to, and reads a ledger that its `[ledgers]` table binds.
A script written in TypeScript against `@capsidjs/script` deploys once `tsc`
compiles it. A script calls the project API through `env.CAPSID` with only the roles
granted to it, starts a job sandbox within its `[sandboxes]` budget and reads
its output, and its `event` handler receives the project's instance events.
A kind's script reconciles the objects that a member granted only the kind
applies in a project below: the schema refuses a bad spec, and the script
writes a status, holds a finalizer, and starts sandboxes the object owns;
removing the object waits for the script, and the sandboxes go with it.
A service granted a role calls the project API from its sandbox through the
guest API, and its grants go with it; a kind that names a workload is
reconciled by that workload's sandbox through the Python SDK's `operator`.
A script stores a 64 MiB upload in a bucket and serves it again through a route,
without holding it whole, and `examples/scripts/assistant` sends what a Python
method yields as server-sent events while the method runs, keeps the answer,
and has its call cancelled when the client leaves.
A second project gets a host of its own that serves only its scripts, deploys
a script that the first pushed to a registry under the same version ID, and
purging the project removes them.
Draining the controller moves the hosts to the worker, where a host loads a
version larger than 32 KiB with a secret and runs its cron, through guest
calls the worker forwards to the controller.
Last, the host goes with the project's last script.
"""

import contextlib
import hashlib
import http.client
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from uuid import uuid4

from acceptance_arguments import LAYOUT, PYTHON_LAYOUT, suite_parser
from acceptance_http import unused_port
from acceptance_suite import REPO, suite
from cli_session import CliSession
from cluster_fixture import enroll
from registry_fixture import RegistryFixture

EXAMPLE = REPO / "examples/scripts/hello"
ASSISTANT = REPO / "examples/scripts/assistant"
TYPED = REPO / "examples/scripts/typed"


def main():
    parser = suite_parser(
        __doc__,
        "capsid",
        "assets",
        python_layout=PYTHON_LAYOUT,
    )
    args = parser.parse_args()
    with suite(args, "csc") as report:
        base, output = report.root, report.directory
        root = base / "state"
        root.mkdir(mode=0o700)
        key = base / "seal.key"
        edge = unused_port()
        api = f"127.0.0.1:{unused_port()}"
        registry = RegistryFixture(LAYOUT)
        report.defer(registry.close)
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.assets.resolve(),
            daemon_args=[
                "--seal-file",
                key,
                "--edge",
                f"127.0.0.1:{edge}",
                "--api-listen",
                api,
                "--registry-http-loopback",
                registry.authority,
            ],
        )
        report.defer(session.stop_daemon)
        worker = None

        @report.defer
        def stop_worker():
            if worker is not None and worker.poll() is None:
                worker.terminate()
                try:
                    worker.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    worker.kill()

        # A failed run removes the projects' scripts, and so their hosts, whose
        # supervisors outlive the daemon.
        @report.defer
        def stop_instances():
            if session.daemon is None or session.daemon.poll() is not None:
                return
            for instance in session.json("--all-projects", "ps", expected=None) or []:
                if not report.passed:
                    (output / f"{instance['id']}.json").write_text(
                        json.dumps(instance, indent=2)
                    )
                    logs = session.execute(
                        "--all-projects", "logs", instance["id"], expected=None
                    )
                    (output / f"{instance['id']}.log").write_text(
                        logs.stdout + logs.stderr
                    )
            for project in session.json("project", "ls", expected=None) or []:
                scoped = ("--project", project["path"])
                for listed in (
                    session.json(*scoped, "script", "ls", expected=None) or []
                ):
                    session.execute(
                        *scoped, "script", "rm", listed["name"], expected=None
                    )
            session.wait(
                lambda: session.json("--all-projects", "ps", expected=None) == [],
                timeout=180,
            )

        subprocess.run(
            [session.capsid, "keyring", "keygen", "--output", key],
            capture_output=True,
            check=True,
            timeout=10,
        )

        def scoped(project):
            return ["--project", project] if project else []

        def background(*argv, stderr=subprocess.PIPE):
            return subprocess.Popen(
                [str(session.capsid), "--socket", str(session.socket_path), *argv],
                stdout=subprocess.PIPE,
                stderr=stderr,
                text=True,
                env=session.environment,
            )

        def host(project=None, *settings):
            """The project's script host, after changing `settings`."""
            return session.json(
                *scoped(project), "script", "host", *settings, timeout=60
            )

        def serving(project=None, count=1, node=None):
            """The host's serving instances, once there are `count`."""

            def ready():
                found = [
                    instance
                    for instance in host(project).get("instances", [])
                    if instance["observed"].get("application_ready")
                    and (node is None or instance["worker"] == node)
                ]
                return found if len(found) >= count else None

            return session.wait(ready, timeout=300)

        def script(name, source, *, settings="", project=None):
            directory = base / "scripts" / (project or "default") / name
            if directory.exists():
                shutil.rmtree(directory)
            directory.mkdir(parents=True)
            (directory / "script.toml").write_text(f'name = "{name}"\n{settings}')
            (directory / "index.js").write_text(source)
            return directory

        def deploy(directory, *, project=None, expected=0):
            return session.execute(
                *scoped(project),
                "--json",
                "script",
                "deploy",
                directory,
                "--timeout",
                "300s",
                expected=expected,
                timeout=360,
            )

        def fetch(name, path="/", *, project=None, expected=0):
            return session.execute(
                *scoped(project),
                "script",
                "fetch",
                name,
                path,
                expected=expected,
                timeout=60,
            )

        def known(name, project=None):
            def served():
                reply = fetch(name, project=project, expected=None).stdout
                return (
                    f"script {name} not found" not in reply
                    and "no version" not in reply
                )

            session.wait(served, timeout=10)

        def routed(route, path="/"):
            """The status and body of a request through the edge."""
            request = urllib.request.Request(f"http://127.0.0.1:{edge}{path}")
            request.add_header("Host", route["host"])
            request.add_header("Authorization", f"Bearer {api_key}")
            try:
                with urllib.request.urlopen(request, timeout=30) as response:
                    return response.status, response.read().decode()
            except urllib.error.HTTPError as error:
                return error.code, error.read().decode()

        def records(name):
            lines = session.command("script", "logs", name, timeout=60).splitlines()
            return [json.loads(line) for line in lines if line.strip()]

        session.start()
        worker, _ = enroll(session, base, base / "worker", output)
        controller = session.json("whoami")["controller"]
        remote = next(
            node["id"]
            for node in session.json("cluster", "nodes")
            if node["id"] != controller
        )

        before = host()
        report.check(
            "a project without scripts has no script host",
            "workload" not in before and before["settings"]["replicas"] == 1,
        )
        early = script(
            "early", "export default { fetch() { return new Response('early'); } };"
        )
        loaded = json.loads(deploy(early).stdout)
        report.check(
            "the first script brings up the project's script host, which loads it",
            loaded["state"] == "ready" and "workload" in host(),
        )
        report.check(
            "a project's script host is no workload of the user's",
            session.execute("workload", "rm", "script-host", expected=None).returncode
            != 0,
        )

        host(None, "--replicas", 2)
        hosts = serving(count=2)
        report.check("capsid script host raises the host's replicas", len(hosts) == 2)
        api_key = session.json("key", "create", "scripts-app")["secret"]

        session.json("secret", "put", "script-token", input="secret-value", timeout=30)
        settings = EXAMPLE.joinpath("script.toml").read_text()
        settings = settings.replace(
            "[vars]", '[secrets]\nTOKEN = "script-token"\n\n[vars]'
        )
        hello = base / "hello"
        shutil.copytree(EXAMPLE, hello)
        (hello / "script.toml").write_text(settings)
        (hello / "token.js").write_text(
            "export const token = (env) => env.TOKEN === 'secret-value';\n"
        )
        index = (hello / "index.js").read_text()
        (hello / "index.js").write_text(
            index.replace(
                'if (url.pathname === "/upstream") {',
                'if (url.pathname === "/token") {\n'
                "      return new Response(String(token(env)));\n"
                "    }\n"
                '    if (url.pathname === "/upstream") {',
            ).replace(
                'import languages from "./languages.json";',
                'import languages from "./languages.json";\n'
                'import { token } from "./token.js";',
            )
        )
        first = json.loads(deploy(hello).stdout)
        report.check("the example deploys and becomes ready", first["state"] == "ready")

        hello_route = session.json("route", "put", "hello", "--script", "hello")
        # Hosts reread the scripts every second, and edges their table, so a
        # deploy and a route reach them shortly after they settle.
        status, body = session.wait(
            lambda: (
                (reply := routed(hello_route, "/?name=capsid&lang=sl"))[0] == 200
                and reply
            ),
            timeout=60,
        )
        report.check(
            "an edge route with --script reaches the script",
            json.loads(body)["message"] == "Živjo, capsid!",
        )
        # The CLI asks the first host, which may not have read the scripts yet.
        named = session.wait(
            lambda: (
                (reply := fetch("hello", "/?name=you", expected=None)).returncode == 0
                and reply
            ),
            timeout=60,
        )
        report.check(
            "fetch by name reaches the script and its vars",
            json.loads(named.stdout)["message"] == "Hello, you!",
        )
        report.check("a secret reaches env", fetch("hello", "/token").stdout == "true")
        exposed = [
            session.command("script", "logs", "hello", timeout=60),
            json.dumps(session.json("script", "inspect", "hello")),
            json.dumps(session.json("inspect", hosts[0]["id"])),
        ]
        report.check(
            "a secret never appears in logs or inspection",
            all("secret-value" not in text for text in exposed),
        )
        egress = session.execute(
            "script",
            "fetch",
            "hello",
            "/upstream?url=http://192.0.2.1/",
            expected=None,
            timeout=120,
        )
        report.check(
            "fetch follows the host's egress policy",
            egress.returncode != 0
            and ("500" in egress.stderr or "504" in egress.stderr),
        )

        session.command("bucket", "create", "assets")
        stored = script(
            "stored",
            """export default {
                async fetch(request, env) {
                    const put = await env.FILES.put("notes/a.txt", "hello", {
                        httpMetadata: { contentType: "text/plain" },
                        customMetadata: { author: "script" },
                    });
                    const again = await env.FILES.put("notes/a.txt", "other", {
                        onlyIf: { etagDoesNotMatch: put.etag },
                    });
                    const got = await env.FILES.get("notes/a.txt", {
                        range: { offset: 1, length: 3 },
                    });
                    const listed = await env.FILES.list({ prefix: "notes/" });
                    await env.FILES.put("notes/b.txt", "gone");
                    await env.FILES.delete("notes/b.txt");
                    return Response.json({
                        size: put.size,
                        refused: again === null,
                        range: await got.text(),
                        metadata: got.customMetadata.author,
                        type: got.httpMetadata.contentType,
                        keys: listed.objects.map((object) => object.key),
                        missing: (await env.FILES.head("notes/b.txt")) === null,
                    });
                },
            };""",
            settings='[buckets]\nFILES = "assets"\n',
        )
        deploy(stored)
        known("stored")
        answered = json.loads(fetch("stored").stdout)
        report.check(
            "a script reads and writes a bucket it binds through env",
            answered
            == {
                "size": 5,
                "refused": True,
                "range": "ell",
                "metadata": "script",
                "type": "text/plain",
                "keys": ["notes/a.txt"],
                "missing": True,
            },
        )
        written = session.execute("bucket", "get", "assets", "notes/a.txt", "-")
        kept = session.execute("bucket", "rm", "assets", expected=None)
        report.check(
            "the script's object is the bucket's, and the binding keeps the bucket",
            written.stdout == "hello" and kept.returncode != 0,
        )

        ledgered(report, session, script, deploy, known, fetch)
        typed(report, deploy, known, fetch, base)
        operator(report, session, script, deploy, known, fetch, args)
        counter(report, session, script, deploy, known, fetch, base)
        workload_caller(report, session, base)
        python_operator(report, session, base)
        streams(report, session, script, deploy, known, edge, api_key)

        refused = deploy(
            script(
                "listed",
                "export default {};",
                settings='routes = [{ path = "/" }]\n',
            ),
            expected=None,
        )
        report.check(
            "script.toml takes no routes; edge routes reach scripts",
            refused.returncode != 0 and "routes" in refused.stderr,
        )

        deploy(
            script(
                "scoped",
                "export default { fetch() { return new Response('scoped'); } };",
            )
        )
        scoped_route = session.json(
            "route",
            "put",
            "scoped",
            "--script",
            "scoped",
            "--host",
            hello_route["host"],
            "--path",
            "/scoped",
        )
        session.wait(
            lambda: routed(scoped_route, "/scoped/x") == (200, "scoped"), timeout=60
        )
        report.check(
            "the edge sends each route's requests to its own script",
            routed(scoped_route, "/scopedx")[0] == 200
            and json.loads(routed(hello_route, "/scopedx")[1])["message"]
            == "Hello, world!",
        )

        broken = script(
            "hello",
            "export default { fetch() { return new Response('two'); } };\nsyntax error(",
        )
        result = deploy(broken, expected=None)
        inspection = session.json("script", "inspect", "hello")
        failed = [v for v in inspection["versions"] if v["state"] == "failed"]
        report.check(
            "a version that does not load fails and the active one stays",
            result.returncode != 0
            and len(failed) == 1
            and "SyntaxError" in failed[0]["error"]
            and inspection["script"]["active"] == first["id"],
        )

        second_source = script(
            "hello",
            "export default { fetch() { return new Response('two'); } };",
        )
        second = json.loads(deploy(second_source).stdout)
        session.wait(lambda: fetch("hello").stdout == "two", timeout=30)
        report.check("a new version replaces the active one", second["number"] == 3)

        session.json("script", "rollback", "hello")
        session.wait(lambda: fetch("hello", "/token").stdout == "true", timeout=30)
        report.check("rollback returns to the previous ready version")

        redeployed = json.loads(deploy(second_source).stdout)
        session.wait(lambda: fetch("hello").stdout == "two", timeout=30)
        report.check(
            "redeploying an existing version activates it without a new number",
            redeployed["number"] == second["number"],
        )

        slow = script(
            "slow",
            """export default {
                async fetch(request, env) {
                    await env.FILES.put("slow/arrived", "");
                    await new Promise((resolve) => setTimeout(resolve, 15000));
                    return new Response("first");
                },
            };""",
            settings='[buckets]\nFILES = "assets"\n',
        )
        deploy(slow)
        known("slow")
        pending = background("script", "fetch", "slow", "/")
        session.wait(
            lambda: session.json("bucket", "objects", "assets", "--prefix", "slow/")[
                "objects"
            ],
            timeout=30,
        )
        deploy(
            script(
                "slow",
                "export default { fetch() { return new Response('second'); } };",
            )
        )
        session.wait(lambda: fetch("slow").stdout == "second", timeout=30)
        stdout, _ = pending.communicate(timeout=60)
        report.check(
            "a request in flight keeps its version after a deploy",
            pending.returncode == 0 and stdout == "first",
        )

        limited = script(
            "limited",
            """export default {
                fetch(request) {
                    const path = new URL(request.url).pathname;
                    if (path === "/spin") { for (;;) {} }
                    if (path === "/grow") {
                        const kept = [];
                        for (let i = 0; ; i++) kept.push({ i, text: "x".repeat(64) + i });
                    }
                    if (path === "/throw") throw new Error("thrown on purpose");
                    return new Response("fine");
                },
            };""",
            # Enough CPU time to reach the memory limit on a busy host.
            settings="[limits]\ncpu_ms = 1000\nmemory_mib = 32\n",
        )
        deploy(limited)
        known("limited")
        spin = fetch("limited", "/spin", expected=None)
        grow = fetch("limited", "/grow", expected=None)
        thrown = fetch("limited", "/throw", expected=None)
        report.check(
            "CPU and memory limits stop an invocation and the next one runs",
            spin.returncode != 0
            and "CPU limit" in spin.stdout
            and grow.returncode != 0
            and "memory limit" in grow.stdout
            and fetch("limited").stdout == "fine",
        )
        report.check(
            "an exception answers 500 without its message",
            thrown.returncode != 0
            and "500" in thrown.stderr
            and "thrown on purpose" not in thrown.stdout,
        )

        def every_outcome():
            found = records("limited")
            kinds = {record["outcome"] for record in found}
            return (
                kinds >= {"exceeded_cpu", "exceeded_memory", "exception", "ok"}
                and found
            )

        outcomes = session.wait(every_outcome, timeout=30)
        exception = next(r for r in outcomes if r["outcome"] == "exception")
        report.check(
            "logs hold one record per invocation with the exception",
            "thrown on purpose" in exception["error"],
        )

        follower = background(
            "script", "logs", "limited", "--follow", stderr=subprocess.DEVNULL
        )
        try:
            # The earlier records print first; a new invocation follows them.
            for _ in outcomes:
                follower.stdout.readline()
            fetch("limited")
            followed = json.loads(follower.stdout.readline())
        finally:
            follower.terminate()
            follower.wait(timeout=15)
        report.check(
            "logs --follow prints records as the hosts write them",
            followed["script"] == "limited" and followed["outcome"] == "ok",
        )

        cron = script(
            "ticker",
            """export default {
                async scheduled(event) { console.log("tick", event.scheduledTime); },
            };""",
            settings='crons = ["* * * * *"]\n',
        )
        deploy(cron)
        ticks = session.wait(
            lambda: [r for r in records("ticker") if r["event"] == "scheduled"] or None,
            timeout=150,
        )
        # Give a second host time to run the same slot if it would.
        time.sleep(5)
        slots = [r["logs"][0]["message"] for r in records("ticker") if r.get("logs")]
        report.check(
            "a cron slot runs once across hosts",
            ticks and len(slots) == len(set(slots)),
        )

        # The other project's profile is a small plan: scripts get 10 ms of CPU
        # unless they ask for more, and at most 50 ms.
        session.command(
            "profile",
            "set",
            "scripts-plan",
            "--ceiling",
            "script_cpu_ms=50",
            "--default",
            "script_cpu_ms=10",
        )
        session.command("project", "create", "other", "--profile", "scripts-plan")
        other = script(
            "hello",
            "export default { fetch() { return new Response('other'); } };",
            project="other",
        )
        deploy(other, project="other")
        known("hello", project="other")
        others = serving("other")
        report.check(
            "each project's host serves only its own scripts",
            fetch("hello", project="other").stdout == "other"
            and fetch("hello").stdout == "two"
            and fetch("scoped", project="other", expected=None).returncode != 0
            and not {instance["id"] for instance in others}
            & {instance["id"] for instance in host()["instances"]},
        )

        packaged = script(
            "packaged",
            'import { greeting } from "./lib/text.js";\n'
            'import data from "./data.json";\n'
            "export default { fetch() { return new Response(greeting + data.n); } };",
        )
        (packaged / "lib").mkdir()
        (packaged / "lib/text.js").write_text('export const greeting = "packaged ";\n')
        (packaged / "data.json").write_text('{"n": 7}\n')
        pushed_version = json.loads(deploy(packaged).stdout)
        reference = f"{registry.authority}/scripts/packaged:v1"
        pushed = session.json("script", "push", "packaged", reference, timeout=120)
        manifest = json.loads(registry.blobs[pushed["manifest"]])
        report["script_manifest"] = manifest
        pulled_version = json.loads(deploy(reference, project="other").stdout)
        known("packaged", project="other")
        report.check(
            "a script pushed to a registry deploys into another project as the same version",
            manifest["artifactType"] == "application/vnd.capsid.script.v1"
            and pulled_version["id"] == pushed_version["id"]
            and fetch("packaged", project="other").stdout == "packaged 7",
        )

        versions = session.json("--project", "other", "script", "inspect", "hello")[
            "versions"
        ]
        greedy = script(
            "greedy",
            "export default { fetch() { return new Response('greedy'); } };",
            settings="[limits]\ncpu_ms = 100\n",
            project="other",
        )
        refused = deploy(greedy, project="other", expected=None)
        report.check(
            "a version takes its profile's default and is refused above the ceiling",
            versions[-1]["limits"]["cpu_ms"] == 10
            and refused.returncode != 0
            and "limits script_cpu_ms to 50" in refused.stderr,
        )

        # The host reports invocations every minute and the controller samples
        # usage every minute, so a used-up budget refuses within a few.
        session.command(
            "profile", "set", "scripts-plan", "--budget", "script_invocations=2/day"
        )
        for _ in range(3):
            fetch("hello", project="other")

        # The budget refuses once the reports the controller holds reach it, which
        # may be before the host reports the last fetches. A busy worker may
        # refuse a fetch too.
        def out_of_budget():
            reply = fetch("hello", project="other", expected=None)
            return "used its budget of 2 script_invocations" in reply.stdout

        session.wait(out_of_budget, timeout=240)
        usage = session.json("--project", "other", "usage")
        invocations = sum(
            total["milli"] for total in usage if total["meter"] == "script_invocations"
        )

        def outcomes():
            logs = session.command("--project", "other", "script", "logs", "hello")
            return {
                json.loads(line)["outcome"]
                for line in logs.splitlines()
                if line.strip()
            }

        assert invocations >= 2000, usage
        session.wait(lambda: "budget" in outcomes(), timeout=30)
        report.check("script meters count invocations and a used-up budget answers 429")
        session.command("profile", "set", "scripts-plan", "--clear-budgets")
        session.wait(
            lambda: fetch("hello", project="other", expected=None).returncode == 0,
            timeout=30,
        )

        session.command("project", "rm", "other", "--purge", "--wait", timeout=900)
        session.refused("project", "inspect", "other", contains="not found")
        session.command("project", "create", "other")
        report.check(
            "purging a project removes its scripts",
            session.json("--project", "other", "script", "ls") == [],
        )

        session.json("script", "rm", "ticker")
        report.check(
            "a removed script leaves the list",
            "ticker" not in {s["name"] for s in session.json("script", "ls")},
        )
        session.json("script", "rm", "scoped")
        report.check(
            "a route to a removed script answers no more",
            session.wait(lambda: routed(scoped_route, "/scoped")[0] != 200, timeout=60),
        )
        session.command("route", "rm", "scoped")

        # Draining the controller moves the hosts to the worker, surge first.
        session.command("cluster", "drain", controller, "-d")
        serving(count=2, node=remote)
        session.wait(
            lambda: all(
                instance["worker"] == remote
                for instance in host()["instances"]
                if instance["observed"].get("kind") == "running"
            ),
            timeout=300,
        )
        # Reaching a worker's port needs an attachment relay, so the check
        # reads the scheduled handler's record instead of fetching.
        large = script(
            "large",
            """import blob from "./blob.txt";
            export default {
                scheduled(event, env) {
                    console.log(blob.length, env.TOKEN === "secret-value");
                },
            };""",
            settings='crons = ["* * * * *"]\n[secrets]\nTOKEN = "script-token"\n',
        )
        (large / "blob.txt").write_text("x" * 600_000)
        loaded = json.loads(deploy(large).stdout)
        ran = session.wait(
            lambda: [r for r in records("large") if r.get("logs")] or None,
            timeout=150,
        )
        report.check(
            "a host on a worker loads a large version with its secret and runs its cron",
            loaded["state"] == "ready"
            and ran[0]["outcome"] == "ok"
            and ran[0]["logs"][0]["message"] == "600000 true",
        )
        session.command("cluster", "resume", controller)

        for name in (
            "hello",
            "early",
            "slow",
            "limited",
            "large",
            "packaged",
            "stored",
            "typed",
            "ledgered",
        ):
            session.json("script", "rm", name)
        session.json("bucket", "rm", "assets")
        session.json("ledger", "rm", "journal")
        session.json("ledger", "rm", "audit")
        session.command("route", "rm", "hello")
        session.wait(lambda: session.json("ps") == [], timeout=180)
        report.check(
            "the script host goes with the project's last script",
            "workload" not in host(),
        )
        report.succeed()


OPERATOR = """export default {
    async fetch(request, env) {
        const path = new URL(request.url).pathname;
        const json = { "content-type": "application/json" };
        const job = (name) => ({
            name,
            kind: "job",
            image: "python",
            egress: "none",
            argv: ["python3", "-c", "print('from a script sandbox')"],
            resources: { vcpus: 1, memory_mib: 256, writable_mib: 64 },
        });
        if (path === "/whoami") return env.CAPSID.fetch("/v1/whoami");
        if (path === "/secrets") {
            return new Response(String((await env.CAPSID.fetch("/v1/secrets")).status));
        }
        if (path === "/customer") {
            const created = await env.CAPSID.fetch("/v1/projects", {
                method: "POST",
                headers: json,
                body: JSON.stringify({ request_id: crypto.randomUUID(), path: "default/acme" }),
            });
            return new Response(String(created.status));
        }
        if (path === "/start") {
            const child = await env.SANDBOXES.create("probe", job("probe"));
            return Response.json({ name: child.name });
        }
        if (path === "/probe") {
            const child = await env.SANDBOXES.get("probe", { waitMs: 20000 });
            const finished = child.job?.state?.kind === "finished";
            const logs = finished ? (await env.SANDBOXES.logs("probe")).text : "";
            return Response.json({ finished, logs });
        }
        if (path === "/over") {
            try {
                await env.SANDBOXES.create("extra", job("extra"));
                return new Response("created");
            } catch (error) {
                return new Response(error.message);
            }
        }
        if (path === "/remove") {
            await env.SANDBOXES.remove("probe");
            return new Response("removed");
        }
        if (path === "/list") {
            return Response.json((await env.SANDBOXES.list()).map((child) => child.name));
        }
        return new Response("unknown", { status: 404 });
    },
};
"""

OPERATOR_SETTINGS = """
[sandboxes]
max = 1
vcpus = 1
memory_mib = 512
images = ["python"]
"""

WATCHER = """export default {
    async event(event, env) {
        if (event.kind !== "instance" || event.name !== "pinged") return;
        await env.FILES.put(`events/${event.sequence}`, event.state);
    },
};
"""

WATCHER_SETTINGS = """
events = ["instance"]

[buckets]
FILES = "assets"
"""


def ledgered(report, session, script, deploy, known, fetch):
    """A script claims a ledger its `[ledgers]` table binds, appends under the
    claim, reads the entries back, and a read-only binding refuses a write."""
    session.command("ledger", "create", "journal")
    session.command("ledger", "create", "audit")
    source = script(
        "ledgered",
        """export default {
            async fetch(request, env) {
                const { epoch } = await env.JOURNAL.claim();
                const appended = await env.JOURNAL.append(["one", "two"], { epoch });
                const page = await env.JOURNAL.read({ from: appended.start });
                const tail = await env.JOURNAL.tail({ linearizable: true });
                let refused = "";
                try {
                    await env.WATCHED.append("three");
                } catch (error) {
                    refused = String(error);
                }
                await env.JOURNAL.release({ epoch });
                return Response.json({
                    entries: page.entries.map((entry) => new TextDecoder().decode(entry.data)),
                    epoch: page.entries[0].epoch === epoch,
                    tail: tail.next === appended.end + 1,
                    refused: refused !== "",
                });
            },
        };""",
        settings='[ledgers]\nJOURNAL = "journal"\nWATCHED = "audit:read"\n',
    )
    deploy(source)
    known("ledgered")

    last = {}

    def answered():
        # The script host's worker calls the ledger once its route arrives.
        reply = fetch("ledgered", expected=None)
        last["reply"] = reply.stdout + reply.stderr
        return reply.returncode == 0 and json.loads(reply.stdout)

    try:
        reply = session.wait(answered, timeout=60, interval=1)
    except TimeoutError:
        print(f"the script last answered: {last.get('reply')}", file=sys.stderr)
        logs = session.execute("script", "logs", "ledgered", expected=None)
        print(f"its logs: {logs.stdout}{logs.stderr}", file=sys.stderr)
        reply = None
    report.check(
        "a script claims a ledger it binds, appends, and reads the entries back",
        reply
        == {"entries": ["one", "two"], "epoch": True, "tail": True, "refused": True},
    )
    read = session.command("--json", "ledger", "read", "journal")
    kinds = [json.loads(line)["kind"] for line in read.splitlines() if line.strip()]
    kept = session.execute("ledger", "rm", "journal", expected=None)
    report.check(
        "the entries are the ledger's, and the binding keeps the ledger",
        kinds[-4:] == ["claim", "data", "data", "release"] and kept.returncode != 0,
    )


def typed(report, deploy, known, fetch, base):
    """A script written in TypeScript deploys once `tsc` compiles it."""
    copy = base / "typed"
    shutil.copytree(TYPED, copy, ignore=shutil.ignore_patterns("node_modules", "dist"))
    # It compiles in place, where `@capsidjs/script` resolves, into the copy.
    compiler = TYPED / "node_modules/.bin/tsc"
    built = subprocess.run(
        [compiler, "-p", TYPED, "--outDir", copy / "dist"],
        capture_output=True,
        text=True,
        check=False,
    )
    if built.returncode != 0:
        report.check(f"tsc compiles {TYPED.name}: {built.stdout}{built.stderr}", False)
        return
    deploy(copy)
    known("typed")
    answer = json.loads(fetch("typed", "/?name=capsid").stdout)
    report.check(
        "a script written in TypeScript runs with its typed env",
        answer == {"message": "Hello, capsid!", "script": "script/typed"},
    )


def operator(report, session, script, deploy, known, fetch, args):
    """Scripts act on the cluster with their own roles, sandboxes, and events."""
    session.command(
        "image", "import", args.python_layout.resolve(), "--name", "python",
        timeout=600,
    )  # fmt: skip
    deploy(script("operator", OPERATOR, settings=OPERATOR_SETTINGS))
    known("operator")
    whoami = json.loads(fetch("operator", "/whoami").stdout)
    before = fetch("operator", "/secrets").stdout
    session.command("access", "grant", "admin", "--to", "script/operator")
    granted = fetch("operator", "/secrets").stdout
    created = fetch("operator", "/customer").stdout
    customer = session.execute("project", "inspect", "default/acme", expected=None)
    session.command("access", "revoke", "admin", "--from", "script/operator")
    after = fetch("operator", "/secrets").stdout
    report.check(
        "a script calls the project API with only the roles granted to it",
        whoami["principal"]["kind"] == "script"
        and whoami["principal"]["name"] == "operator"
        and (before, granted, after) == ("403", "200", "403")
        and created in ("200", "201")
        and customer.returncode == 0,
    )

    started = json.loads(fetch("operator", "/start").stdout)
    over = fetch("operator", "/over").stdout
    probe = session.wait(
        lambda: (
            (reply := json.loads(fetch("operator", "/probe").stdout))["finished"]
            and reply
        ),
        timeout=300,
        interval=1,
    )
    fetch("operator", "/remove")
    removed = session.wait(
        lambda: json.loads(fetch("operator", "/list").stdout) == [],
        timeout=120,
        interval=1,
    )
    report.check(
        "a script starts a sandbox within its budget and reads its output",
        started["name"] == "probe"
        and "budget" in over
        and "from a script sandbox" in probe["logs"]
        and removed,
    )

    deploy(script("watcher", WATCHER, settings=WATCHER_SETTINGS))
    known("watcher")
    session.command(
        "run", "--rm", "--name", "pinged", "--memory-mib", "256", "python", "--",
        "python3", "-c", "print('ping')", timeout=300,
    )  # fmt: skip

    def seen():
        listed = session.json("bucket", "objects", "assets", "--prefix", "events/")
        states = [
            session.execute("bucket", "get", "assets", entry["key"], "-").stdout
            for entry in listed.get("objects", [])
        ]
        return states or None

    states = session.wait(seen, timeout=120, interval=1)
    report.check(
        "a script's event handler receives the project's instance events",
        bool(states),
    )
    for name in ("operator", "watcher"):
        session.json("script", "rm", name)
    session.command("project", "rm", "default/acme", expected=None)


COUNTER = """export default {
    async reconcile(object, env, ctx) {
        const job = (name) => ({
            name,
            kind: "job",
            image: "python",
            egress: "none",
            argv: ["python3", "-c", `print(${object.spec.count})`],
            resources: { vcpus: 1, memory_mib: 256, writable_mib: 64 },
        });
        const exists = async (name) => {
            try {
                await env.SANDBOXES.get(name);
                return true;
            } catch {
                return false;
            }
        };
        // The script removes one sandbox itself; the other goes with the
        // object, as the sandbox the object owns.
        const counted = `counter-${object.name}`;
        const kept = `${counted}-kept`;
        if (object.removing_since !== null) {
            if (await exists(counted)) {
                await env.SANDBOXES.remove(counted);
                return { after_ms: 1000 };
            }
            ctx.release("counter");
            return;
        }
        ctx.finalize("counter");
        for (const name of [counted, kept]) {
            if (!(await exists(name))) {
                await env.SANDBOXES.create(name, job(name), { owner: object.id });
            }
        }
        ctx.status({ ready: true, observed_generation: object.generation });
    },
    async fetch(request, env) {
        return Response.json((await env.SANDBOXES.list()).map((child) => child.name));
    },
};
"""

COUNTER_SETTINGS = """
[sandboxes]
max = 2
vcpus = 2
memory_mib = 512
images = ["python"]
"""

COUNTER_KIND = """name = "counter"
script = "counter"

[schema]
type = "object"
required = ["count"]
properties.count = { type = "integer", minimum = 0 }
"""


def counter(report, session, script, deploy, known, fetch, base):
    """A kind's script reconciles the objects that members below apply."""
    deploy(script("counter", COUNTER, settings=COUNTER_SETTINGS))
    known("counter")
    kind = base / "counter.toml"
    kind.write_text(COUNTER_KIND)
    session.command("kind", "deploy", kind)
    session.command("project", "create", "default/tenant")
    session.command(
        "role", "create", "counter-writer",
        "--action", "object.read", "--action", "object.write",
    )  # fmt: skip
    credentials = base / "counter-writer.json"
    session.command(
        "token", "create", "counter-writer", "--role", "counter-writer",
        "--on", "kind/counter", "--credentials", credentials,
    )  # fmt: skip
    member = session.with_credentials(credentials)
    session.wait(
        lambda: member.execute("whoami", expected=None).returncode == 0, timeout=30
    )
    below = ("--project", "default/tenant")

    def apply(name, count):
        path = base / f"{name}.toml"
        path.write_text(
            f'kind = "counter"\nname = "{name}"\n\n[spec]\ncount = {count}\n'
        )
        return member.execute(*below, "object", "apply", path, expected=None)

    bad = apply("bad", '"three"')
    applied = apply("one", 3)
    declared = member.execute("kind", "deploy", kind, expected=None)
    report.check(
        "a member granted a kind applies its objects below, and its schema refuses bad ones",
        applied.returncode == 0
        and bad.returncode != 0
        and "count" in bad.stderr
        and declared.returncode != 0,
    )

    def sandboxes():
        return json.loads(fetch("counter").stdout)

    def reconciled():
        found = member.json(*below, "object", "get", "counter", "one")
        return found if found.get("status", {}).get("ready") else None

    found = session.wait(reconciled, timeout=300, interval=1)
    report.check(
        "the kind's script reconciles the object with a status, a finalizer, and sandboxes",
        found["status"]["observed_generation"] == found["generation"]
        and found["finalizers"] == ["counter"]
        and sorted(sandboxes()) == ["counter-one", "counter-one-kept"],
    )

    member.command(*below, "object", "rm", "counter", "one")
    held = member.json(*below, "object", "get", "counter", "one")
    gone = session.wait(
        lambda: (
            member.execute(
                *below, "object", "get", "counter", "one", expected=None
            ).returncode
            != 0
        ),
        timeout=300,
        interval=1,
    )
    swept = session.wait(lambda: sandboxes() == [], timeout=120, interval=1)
    report.check(
        "an object waits for its script to let it go, and what it owned goes with it",
        held.get("removing_since") is not None and gone and swept,
    )
    session.command("kind", "rm", "counter")
    session.json("script", "rm", "counter")
    session.command("project", "rm", "default/tenant", expected=None)


CALLER = """name = "api-caller"
kind = "service"
image = "python"
egress = "none"
argv = ["python3", "-c", "import time; time.sleep(3600)"]

[resources]
vcpus = 1
memory_mib = 256
writable_mib = 64
"""

# Sends one request to the project API through the guest API, and prints its
# status and body.
CALL = """
import http.client, os, socket, sys

class Guest(http.client.HTTPConnection):
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.connect("/run/capsid/capsid.sock")

guest = Guest("guest") if os.path.exists("/run/capsid/capsid.sock") else (
    http.client.HTTPConnection("127.0.0.1", 7377)
)
body = sys.argv[3] if len(sys.argv) > 3 else None
guest.request(sys.argv[1], "/v1/api" + sys.argv[2], body=body,
              headers={"content-type": "application/json"})
response = guest.getresponse()
print(response.status)
print(response.read().decode())
"""


def workload_caller(report, session, base):
    """A workload's sandboxes call the project API with the workload's roles."""
    manifest = base / "api-caller.toml"
    manifest.write_text(CALLER)
    session.command("deploy", manifest, timeout=300)

    def replica():
        replicas = session.json("workload", "inspect", "api-caller")["replicas"]
        instance = (replicas[0].get("instance") or {}) if replicas else {}
        return (
            instance.get("id")
            if instance.get("observed", {}).get("kind") == "running"
            else None
        )

    instance = session.wait(replica, timeout=300, interval=1)

    def call(method, path, body=None):
        argv = ["exec", instance, "--", "python3", "-c", CALL, method, path]
        lines = session.command(*argv, *([body] if body else []), timeout=60).split(
            "\n", 1
        )
        return int(lines[0]), lines[1] if len(lines) > 1 else ""

    def create(path):
        return call(
            "POST", "/projects", json.dumps({"request_id": str(uuid4()), "path": path})
        )

    whoami = json.loads(call("GET", "/whoami")[1])
    before = create("default/made-before")[0]
    session.command("access", "grant", "admin", "--to", "workload/api-caller")
    after = create("default/made-by-workload")[0]
    report.check(
        "a workload's sandbox calls the project API with only its workload's roles",
        whoami["principal"]["kind"] == "guest"
        and whoami["principal"].get("workload") is not None
        and before == 403
        and after in (200, 201),
    )

    session.command("workload", "rm", "api-caller", timeout=300)
    grants = session.json("access", "ls")
    report.check(
        "a workload's grants go with the workload",
        all(grant["subject"]["kind"] != "workload" for grant in grants),
    )
    session.command("project", "rm", "default/made-by-workload", expected=None)


PYTHON_OPERATOR = """
import sys

sys.path.insert(0, "/opt/sdk")
import capsid


def reconcile(found, ctx):
    if found["removing_since"] is not None:
        ctx.release("counter")
        return None
    ctx.finalize("counter")
    ctx.status({"ready": True, "observed_generation": found["generation"]})
    return None


capsid.operator("pycounter", reconcile)
"""

PYTHON_COUNTER_KIND = """name = "pycounter"
workload = "counter-operator"

[schema]
type = "object"
"""


def python_operator(report, session, base):
    """A kind that names a workload is reconciled by its sandbox in Python."""
    sdk = session.json("bundle", "import", REPO / "sdk/python")["id"]
    manifest = base / "counter-operator.toml"
    manifest.write_text(
        'name = "counter-operator"\nkind = "service"\nimage = "python"\n'
        'egress = "none"\n'
        f"argv = {json.dumps(['python3', '-u', '-c', PYTHON_OPERATOR])}\n\n"
        "[resources]\nvcpus = 1\nmemory_mib = 256\nwritable_mib = 64\n\n"
        f'[[bundles]]\nbundle = "{sdk}"\ntarget = "/opt/sdk"\n'
    )
    session.command("deploy", manifest, timeout=300)
    kind = base / "pycounter.toml"
    kind.write_text(PYTHON_COUNTER_KIND)
    session.command("kind", "deploy", kind)
    applied = base / "pycounter-one.toml"
    applied.write_text('kind = "pycounter"\nname = "one"\n\n[spec]\n')
    session.command("object", "apply", applied)

    def reconciled():
        found = session.json("object", "get", "pycounter", "one")
        return found if found.get("status", {}).get("ready") else None

    found = session.wait(reconciled, timeout=300, interval=1)
    session.command("object", "rm", "pycounter", "one")
    gone = session.wait(
        lambda: (
            session.execute(
                "object", "get", "pycounter", "one", expected=None
            ).returncode
            != 0
        ),
        timeout=60,
        interval=1,
    )
    report.check(
        "a kind that names a workload is reconciled by its sandbox through the Python SDK",
        found["finalizers"] == ["counter"] and gone,
    )
    session.command("kind", "rm", "pycounter")
    session.command("workload", "rm", "counter-operator", timeout=300)


KEEPER = """export default {
    async fetch(request, env) {
        if (request.method === "PUT") {
            const { size } = await env.FILES.put("large", request.body);
            return Response.json({ size });
        }
        const object = await env.FILES.get("large");
        return new Response(object.body, {
            headers: { "content-length": String(object.size) },
        });
    },
};
"""

LARGE_BYTES = 64 << 20

CHAT = """
import os
import time

import capsid

app = capsid.App("chat", cli=capsid.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")))


@app.cls(image="python", memory_mib=256, writable_mib=256)
class Chat:
    @capsid.method
    def tell(self, question):
        for number in range(3 if question == "short" else 99):
            yield f"{question}{number} "
            time.sleep(1)


if __name__ == "__main__":
    app.deploy()
"""


def streams(report, session, script, deploy, known, edge, api_key):
    """Bodies pass through scripts in pieces, both ways."""

    @contextlib.contextmanager
    def ask(route, method, path="/", body=None):
        client = http.client.HTTPConnection("127.0.0.1", edge, timeout=120)
        headers = {"Host": route["host"], "Authorization": f"Bearer {api_key}"}
        # An answer that comes before the whole body was sent cuts the upload
        # short; the answer says why.
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):
            client.request(method, path, body=body, headers=headers)
        response = client.getresponse()
        try:
            yield response
        finally:
            # Both hold the connection.
            response.close()
            client.close()

    # An edge that doesn't know the route yet answers 404 or 503 itself.
    def routed(route):
        with ask(route, "GET") as response:
            return response.status not in (404, 503)

    def missing(route):
        with ask(route, "GET", "/none") as response:
            return response.read() == b"no such answer\n"

    # A debug build on a busy host takes a while to move the upload.
    settings = '[buckets]\nFILES = "assets"\n[limits]\nwall_ms = 300000\n'
    deploy(script("keeper", KEEPER, settings=settings))
    known("keeper")
    keeper = session.json("route", "put", "keeper", "--script", "keeper", "--body", 64)
    session.wait(lambda: routed(keeper), timeout=60)
    large = os.urandom(1 << 20) * (LARGE_BYTES >> 20)
    digest = hashlib.sha256(large).hexdigest()
    with ask(keeper, "PUT", body=large) as response:
        stored = (response.status, json.loads(response.read()))
    head = session.json("bucket", "objects", "assets", "--prefix", "large")["objects"]
    served = hashlib.sha256()
    with ask(keeper, "GET") as response:
        length = int(response.headers["content-length"])
        while piece := response.read(1 << 20):
            served.update(piece)
    report.check(
        "a script stores an upload of 64 MiB and serves it again",
        stored == (200, {"size": LARGE_BYTES})
        and head[0]["digest"] == f"sha256:{digest}"
        and length == LARGE_BYTES
        and served.hexdigest() == digest,
    )

    program = report.root / "chat.py"
    program.write_text(CHAT)
    deployed = subprocess.run(
        [sys.executable, str(program)],
        env={
            **os.environ,
            "CAPSID": str(session.capsid),
            "PYTHONPATH": str(REPO / "sdk/python"),
            "TEST_CAPSID_SOCKET": str(session.socket_path),
        },
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    assert deployed.returncode == 0, deployed.stderr[-4000:]
    session.command("bucket", "create", "answers")
    deploy(ASSISTANT)
    known("assistant")
    assistant = session.json("route", "put", "assistant", "--script", "assistant")
    session.wait(lambda: missing(assistant), timeout=60)

    def event(response):
        """The name and value of the next event, or None after the last."""
        name = response.readline().decode()
        if not name:
            return None
        value = response.readline().decode().removeprefix("data: ")
        response.readline()
        return name.strip().removeprefix("event: "), json.loads(value)

    arrived = []
    with ask(assistant, "POST", body=json.dumps({"question": "short"})) as response:
        while (found := event(response)) is not None:
            arrived.append((time.monotonic(), *found))
    report["events"] = arrived
    words = [value for _, name, value in arrived if name == "text"]
    times = [at for at, name, _ in arrived if name == "text"]
    report.check(
        "a script sends what a method yields as events while the method runs",
        words == ["short0 ", "short1 ", "short2 "]
        and times[-1] - times[0] > 1
        and arrived[-1][1] == "end",
    )
    answer = arrived[0][2]["id"]
    kept = session.wait(
        lambda: (
            (
                reply := session.execute(
                    "script", "fetch", "assistant", f"/{answer}", expected=None
                )
            ).returncode
            == 0
            and reply.stdout
        ),
        timeout=30,
    )
    report.check("the script keeps the whole answer afterwards", kept == "".join(words))

    def calls():
        return session.json("function", "inspect", "chat-chat")["calls"]

    known_calls = {call["id"] for call in calls()}
    with ask(assistant, "POST", body=json.dumps({"question": "long"})) as response:
        while event(response)[0] != "text":
            pass
        [call] = [entry["id"] for entry in calls() if entry["id"] not in known_calls]

    def left():
        states = [entry["state"] for entry in calls() if entry["id"] == call]
        return not states or (
            states[0]["kind"] == "finished"
            and states[0]["outcome"]["kind"] == "cancelled"
        )

    session.wait(left, timeout=15)

    def recorded():
        lines = session.command("script", "logs", "assistant", timeout=60).splitlines()
        return "cancelled" in {json.loads(line)["outcome"] for line in lines if line}

    session.wait(recorded, timeout=15)
    report.check("a client that leaves a script's stream cancels the call behind it")

    for name in ("keeper", "assistant"):
        session.command("route", "rm", name)
        session.json("script", "rm", name)
    session.command("function", "rm", "chat-chat")
    session.json("bucket", "rm", "answers")


if __name__ == "__main__":
    main()
