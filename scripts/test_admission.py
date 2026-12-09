#!/usr/bin/env python3
"""Admission hooks: scripts that refuse or change a deploy before Capsid stores it.

The daemon runs two projects, `platform` and `platform/team`, each with a
script host on the Python image serving the `capsid-isolate` fixture.
`platform` has a validating hook that refuses images from `forbidden.example`
and a mutating hook that appends `platform` to the `ORDER` variable; the team
has a mutating hook that appends `team` first.
The suite checks that a refusal names the hook and leaves an `admission`
event, that the replica of an admitted deploy sees `ORDER=team,platform`, that
a retried deploy under the same request ID calls no hook, that `deploy --plan`
shows the hooks' changes, and that with the platform's host stopped a hook
with `--failure deny` refuses while one with `--failure allow` admits and
records the failure.
"""

import shutil
import subprocess
import sys
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_arguments import ISOLATE, suite_parser
from acceptance_process import terminal
from acceptance_report import Report
from cli_session import CliSession
from host_prerequisites import block, prerequisites

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

BUNDLE_PATH = "/opt/capsid-isolate"
PLATFORM = "platform"
TEAM = "platform/team"

POLICY = """
export default {
  async fetch(request) {
    const call = await request.json();
    console.log(`policy ${call.request_id}`);
    const image = call.spec.image || "";
    if (image.startsWith("forbidden.example/")) {
      return Response.json({ allow: false, reason: `image ${image} is not allowed` });
    }
    return Response.json({ allow: true });
  },
};
"""


def order(name):
    return f"""
export default {{
  async fetch(request) {{
    const call = await request.json();
    const spec = call.spec;
    const environment = spec.environment || {{}};
    environment.ORDER = environment.ORDER ? `${{environment.ORDER}},{name}` : "{name}";
    spec.environment = environment;
    return Response.json({{ allow: true, spec }});
  }},
}};
"""


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "diagnostic-unjailed", isolate=ISOLATE
    )
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    base = Path(scratch.mkdtemp(prefix="cad", default_dir="/var/tmp"))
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
    subprocess.run(
        [session.capsid, "keyring", "keygen", "--output", key],
        capture_output=True,
        check=True,
        timeout=10,
    )
    report = Report(output, capsid=session.capsid, image=args.image)

    def check(name, condition=True):
        assert condition, name
        report.checked(name)

    def host(project):
        pushed = session.json(
            "--project", project, "bundle", "push", args.isolate.resolve(), timeout=300
        )
        name = project.replace("/", "-") + "-host"
        session.command(
            "--project",
            project,
            "run",
            "-d",
            "--name",
            name,
            "--script-host",
            "--memory-mib",
            512,
            "--bundle",
            f"{pushed['id']}:{BUNDLE_PATH}",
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
        return name

    def script(project, name, source):
        directory = base / "scripts" / project.replace("/", "-") / name
        directory.mkdir(parents=True)
        (directory / "script.toml").write_text(f'name = "{name}"\n')
        (directory / "index.js").write_text(source)
        session.command(
            "--project",
            project,
            "script",
            "deploy",
            directory,
            "--timeout-seconds",
            180,
            timeout=240,
        )

    def hook(project, name, *extra):
        session.command("--project", project, "hook", "set", name, *extra)

    def manifest(name, image):
        path = base / f"{name}.toml"
        path.write_text(
            f'name = "{name}"\nkind = "service"\nimage = "{image}"\negress = "none"\n'
            'argv = ["python3", "-c", "import time; time.sleep(3600)"]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 64\n"
        )
        return path

    def deploy(path, *extra, expected=0):
        return session.execute(
            "--project", TEAM, "deploy", *extra, path, expected=expected, timeout=300
        )

    def policy_calls(request_id):
        lines = session.command(
            "--project", PLATFORM, "script", "logs", "policy", timeout=60
        ).splitlines()
        return sum(f"policy {request_id}" in line for line in lines)

    try:
        session.start()
        for project in (PLATFORM, TEAM):
            session.command("project", "create", project)
            session.command("--project", project, "pull", args.image, timeout=900)
        session.wait(lambda: terminal(root, ["preparations"]), timeout=60)
        platform_host = host(PLATFORM)
        host(TEAM)
        script(PLATFORM, "policy", POLICY)
        script(PLATFORM, "order", order("platform"))
        script(TEAM, "order", order("team"))
        hook(PLATFORM, "policy", "--script", "policy", "--on", "deploy")
        hook(
            PLATFORM, "order", "--script", "order", "--on", "deploy", "--mode", "mutate"
        )
        hook(TEAM, "order", "--script", "order", "--on", "deploy", "--mode", "mutate")

        refused = deploy(manifest("blocked", "forbidden.example/app:1"), expected=1)
        assert "admission hook policy of project platform refused" in refused.stderr, (
            refused.stderr
        )
        assert "forbidden.example/app:1 is not allowed" in refused.stderr
        events = session.json("--project", TEAM, "events", "--kind", "admission")
        assert any(
            event["state"] == "refused"
            and event["name"] == "blocked"
            and any(
                detail.get("outcome", {}).get("hook") == "policy"
                and detail["outcome"]["decision"]["kind"] == "refused"
                for detail in event["details"]
            )
            for event in events
        ), events
        check("a_validating_hook_refuses_and_an_admission_event_names_it")

        web = manifest("web", args.image)
        plan = session.json("--project", TEAM, "deploy", "--plan", web)
        changed = [
            (outcome["project"], outcome["hook"], outcome["decision"])
            for outcome in plan["admission"]
            if outcome["decision"]["kind"] == "changed"
        ]
        assert changed == [
            (TEAM, "order", {"kind": "changed", "paths": ["environment"]}),
            (PLATFORM, "order", {"kind": "changed", "paths": ["environment.ORDER"]}),
        ], plan["admission"]
        check("a_plan_shows_each_hooks_change")

        request_id = str(uuid.uuid4())
        deploy(web, "--request-id", request_id)
        replica = session.json("--project", TEAM, "workload", "inspect", "web")
        instance = replica["replicas"][0]["instance"]["id"]
        seen = session.command(
            "--project", TEAM, "exec", instance, "--", "printenv", "ORDER"
        ).strip()
        assert seen == "team,platform", seen
        check("mutating_hooks_run_from_the_project_up_and_the_replica_sees_the_result")

        calls = policy_calls(request_id)
        assert calls == 1, calls
        deploy(web, "--request-id", request_id)
        assert policy_calls(request_id) == 1
        check("a_retry_under_the_same_request_id_calls_no_hook")

        session.command("--project", PLATFORM, "stop", platform_host, timeout=120)
        unreachable = deploy(manifest("late", args.image), expected=1)
        assert (
            "admission hook order of project platform refused" in unreachable.stderr
        ), unreachable.stderr
        for name in ("policy", "order"):
            extra = ["--mode", "mutate"] if name == "order" else []
            hook(
                PLATFORM,
                name,
                "--script",
                name,
                "--on",
                "deploy",
                *extra,
                "--failure",
                "allow",
            )
        deploy(manifest("late", args.image))
        hooks = session.json("--project", PLATFORM, "hook", "ls")
        assert all(hook["last_failure"] for hook in hooks), hooks
        events = session.json("--project", TEAM, "events", "--kind", "admission")
        assert any(
            event["name"] == "late" and event["state"] == "admitted" for event in events
        ), events
        check("an_unanswered_hook_refuses_with_deny_and_admits_with_allow")
        report.succeed(diagnostic=args.diagnostic_unjailed)
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        # Hosts and replicas have supervisors that outlive the daemon.
        if session.daemon is not None and session.daemon.poll() is None:
            for workload in (
                session.json("--all-projects", "workload", "ls", expected=None) or []
            ):
                session.execute(
                    "--all-projects",
                    "workload",
                    "rm",
                    workload["id"],
                    expected=None,
                    timeout=300,
                )
            for instance in session.json("--all-projects", "ps", expected=None) or []:
                session.execute(
                    "--all-projects", "stop", instance["id"], expected=None, timeout=120
                )
                session.execute("--all-projects", "rm", instance["id"], expected=None)
        session.stop_daemon()
        report.save()
        if report.passed:
            shutil.rmtree(base)
        else:
            print(f"RETAINED: {base}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
