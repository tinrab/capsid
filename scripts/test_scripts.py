#!/usr/bin/env python3
"""Scripts: JavaScript handlers in V8 isolates, served by script hosts.

The suite pushes the `capsid-isolate` fixture that `just fixtures` builds as a
bundle, and runs two script hosts on the Python image in the default project,
one of them on a published port.
It deploys `examples/scripts/hello`, and checks that a deploy waits for a host
to load the version, that requests reach the script by route through the
published port and by name through `capsid script fetch`, that vars and
secrets reach `env`, that a broken version fails without replacing the active
one, that rollback and redeploy switch versions, that CPU and memory limits
stop an invocation and the next one runs, that fetch follows the host's egress
policy, that a cron slot runs on one host only, that logs carry one record
per invocation, that a request in flight keeps its version, and that a secret
stays out of logs and inspection.
A third host in a second project serves only that project's scripts, and
purging the project removes them.
The daemon is a controller with one enrolled worker; the hosts above run on the
controller, and a last host on the worker loads a version larger than 32 KiB
with a secret and runs its cron, through guest calls the worker forwards to
the controller.
"""

import json
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request

from acceptance_arguments import ISOLATE, suite_parser
from acceptance_http import unused_port
from acceptance_process import terminal
from acceptance_suite import REPO, suite
from cli_session import CliSession
from cluster_fixture import enroll

sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

EXAMPLE = REPO / "examples/scripts/hello"
BUNDLE_PATH = "/opt/capsid-isolate"


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "diagnostic-unjailed", isolate=ISOLATE
    )
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    args = parser.parse_args()
    with suite(args, "csc", image=args.image) as report:
        base, output = report.root, report.directory
        root = base / "state"
        root.mkdir(mode=0o700)
        key = base / "seal.key"
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
            daemon_args=["--seal-file", key],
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

        # A failed run stops its hosts, whose supervisors outlive the daemon.
        @report.defer
        def stop_instances():
            if session.daemon is None or session.daemon.poll() is not None:
                return
            for instance in session.json("--all-projects", "ps", expected=None) or []:
                if not report.passed:
                    (output / f"{instance['spec']['name']}.json").write_text(
                        json.dumps(instance, indent=2)
                    )
                    logs = session.execute(
                        "--all-projects", "logs", instance["id"], expected=None
                    )
                    (output / f"{instance['spec']['name']}.log").write_text(
                        logs.stdout + logs.stderr
                    )
                session.execute(
                    "--all-projects", "stop", instance["id"], expected=None, timeout=120
                )
                session.execute("--all-projects", "rm", instance["id"], expected=None)

        subprocess.run(
            [session.capsid, "keyring", "keygen", "--output", key],
            capture_output=True,
            check=True,
            timeout=10,
        )
        port = unused_port()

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

        def bundle(directory, project=None):
            pushed = session.json(
                *scoped(project), "bundle", "push", directory, timeout=300
            )
            return pushed["id"]

        def host(name, bundle_id, *extra, project=None, node=None):
            if node:
                extra = ("--node", node, *extra)
            session.command(
                *scoped(project),
                "run",
                "-d",
                "--name",
                name,
                "--script-host",
                "--memory-mib",
                512,
                "--bundle",
                f"{bundle_id}:{BUNDLE_PATH}",
                *extra,
                args.image,
                "--pull",
                "never",
                "--",
                f"{BUNDLE_PATH}/capsid-isolate",
                "serve",
                "--port",
                8080,
                timeout=180,
            )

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
                "180s",
                expected=expected,
                timeout=240,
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

        def published(path, host_header=None):
            request = urllib.request.Request(f"http://127.0.0.1:{port}{path}")
            if host_header:
                request.add_header("Host", host_header)
            try:
                with urllib.request.urlopen(request, timeout=30) as response:
                    return response.status, response.read().decode()
            except urllib.error.HTTPError as error:
                return error.code, error.read().decode()

        def records(name):
            lines = session.command("script", "logs", name, timeout=60).splitlines()
            return [json.loads(line) for line in lines if line.strip()]

        isolate = args.isolate.resolve()
        session.start()
        worker, _ = enroll(session, base, base / "worker", output)
        controller = session.json("whoami")["controller"]
        remote = next(
            node["id"]
            for node in session.json("cluster", "nodes")
            if node["id"] != controller
        )
        session.command("pull", args.image, timeout=900)
        session.wait(lambda: terminal(root, ["preparations"]), timeout=60)

        early = script(
            "early", "export default { fetch() { return new Response('early'); } };"
        )
        result = session.execute(
            "script",
            "deploy",
            early,
            "--timeout",
            "3s",
            expected=None,
            timeout=60,
        )
        report.check(
            "a deploy without a script host says how to start one",
            result.returncode != 0 and "capsid run --script-host" in result.stderr,
        )

        bundle_id = bundle(isolate)
        host("scripts-a", bundle_id, "--publish", f"127.0.0.1:{port}:8080")
        host("scripts-b", bundle_id)
        session.wait(
            lambda: session.json("script", "inspect", "early")["script"].get("active"),
            timeout=180,
        )
        report.check("a host loads a version deployed before it started")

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

        # Hosts reread the scripts every second, so a deploy reaches them
        # shortly after it settles.
        status, body = session.wait(
            lambda: (reply := published("/?name=capsid&lang=sl"))[0] != 404 and reply,
            timeout=10,
        )
        report.check(
            "a route on the published port reaches the script",
            status == 200 and json.loads(body)["message"] == "Živjo, capsid!",
        )
        report.check(
            "fetch by name reaches the script and its vars",
            json.loads(fetch("hello", "/?name=you").stdout)["message"] == "Hello, you!",
        )
        report.check("a secret reaches env", fetch("hello", "/token").stdout == "true")
        exposed = [
            session.command("script", "logs", "hello", timeout=60),
            json.dumps(session.json("script", "inspect", "hello")),
            json.dumps(session.json("inspect", "scripts-a")),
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

        routed = script(
            "scoped",
            "export default { fetch() { return new Response('scoped'); } };",
            settings='routes = [{ path = "/scoped" }, { host = "api.example", path = "/" }]\n',
        )
        deploy(routed)
        session.wait(lambda: published("/scoped/x")[1] == "scoped", timeout=30)
        report.check(
            "the longest matching route wins, then a host route",
            published("/scoped/x")[1] == "scoped"
            and published("/scopedx")[0] == 200
            and published("/", "api.example")[1] == "scoped"
            and json.loads(published("/")[1])["message"] == "Hello, world!",
        )

        broken = script(
            "hello",
            "export default { fetch() { return new Response('two'); } };\nsyntax error(",
            settings='routes = [{ path = "/" }]\n',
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
            settings='routes = [{ path = "/" }]\n',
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
                async fetch() {
                    await new Promise((resolve) => setTimeout(resolve, 15000));
                    return new Response("first");
                },
            };""",
        )
        deploy(slow)
        known("slow")
        pending = background("script", "fetch", "slow", "/")
        # Give the request time to reach a host before the next version.
        time.sleep(2)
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
            settings="[limits]\ncpu_ms = 100\nmemory_mib = 32\n",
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
        session.command("--project", "other", "pull", args.image, timeout=900)
        host("scripts-other", bundle(isolate, "other"), project="other")
        other = script(
            "hello",
            "export default { fetch() { return new Response('other'); } };",
            project="other",
        )
        deploy(other, project="other")
        known("hello", project="other")
        report.check(
            "each project's hosts serve only its own scripts",
            fetch("hello", project="other").stdout == "other"
            and fetch("hello").stdout == "two"
            and fetch("scoped", project="other", expected=None).returncode != 0,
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

        def refusing():
            reply = fetch("hello", project="other", expected=None)
            return reply if reply.returncode != 0 else None

        refusal = session.wait(refusing, timeout=240)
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

        # The budget refuses once the reports the controller holds reach it,
        # which may be before the host reports the last fetches.
        assert "used its budget of 2 script_invocations" in refusal.stdout, refusal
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
        for name in ("hello", "scoped"):
            session.json("script", "rm", name)
        # Each script host drops the removed routes on its own poll.
        report.check(
            "a request matching no route answers 404",
            session.wait(
                lambda: (
                    published("/")[0] == 404
                    and published("/", "unknown.example")[0] == 404
                    and published("/", "api.example")[0] == 404
                ),
                timeout=30,
            ),
        )
        for name in ("scripts-a", "scripts-b"):
            session.command("stop", name, timeout=120)
            session.command("rm", name, timeout=60)

        host("scripts-remote", bundle_id, node=remote)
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
        session.command("stop", "scripts-remote", timeout=120)
        session.command("rm", "scripts-remote", timeout=60)
        session.wait(lambda: session.json("ps") == [], timeout=120)
        report.succeed()


if __name__ == "__main__":
    main()
