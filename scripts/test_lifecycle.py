#!/usr/bin/env python3
"""Init steps, sidecars, the pre-stop hook, and the stop grace on one host.

Init steps run in order before the application, and a failing one fails the
start at the `init` stage. A sidecar starts before the application, gates it
with its readiness check, and starts again when it exits. A stop runs the
pre-stop hook, then signals the application, and kills it once the grace is
over.
"""

import json

from acceptance_arguments import suite_parser
from acceptance_suite import REPO, suite
from cli_session import FAILURE, CliSession
from registry_fixture import RegistryFixture

# Prints `got-term` on SIGTERM, then takes three seconds to finish.
SLOW_EXIT = (
    "trap 'echo got-term; sleep 3; echo finished; exit 0' TERM; "
    "while true; do sleep 1; done"
)

# Writes its PID for the suite to kill, says it is ready, and ticks.
TICKER = (
    "echo $$ > /tmp/ticker.pid; touch /tmp/ticking; "
    "while true; do echo tick; sleep 1; done"
)


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    args = parser.parse_args()
    with suite(args, "capsid-l-") as report:
        root = report.root
        registry = RegistryFixture(REPO / "fixtures/oci/hello")
        report.defer(registry.close)
        image = f"{registry.authority}/test/app:latest"
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.diagnostic_unjailed,
            args.assets,
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        report.defer(session.stop_daemon)
        names = []

        # Leave no VM behind when a check failed midway.
        @report.defer
        def remove_instances():
            if (
                report.passed
                or session.daemon is None
                or session.daemon.poll() is not None
            ):
                return
            for workload in session.json("workload", "ls"):
                session.command("workload", "rm", workload["id"], timeout=300)
            for name in names:
                session.execute("stop", name, expected=None, timeout=60)
                session.execute("rm", name, expected=None, timeout=120)

        def run(name, program, *flags, expected=0, timeout=300):
            names.append(name)
            return session.execute(
                "run",
                "-d",
                "--name",
                name,
                "--memory-mib",
                "128",
                "--writable-mib",
                "32",
                "--user",
                "0:0",
                *flags,
                "--entrypoint",
                "/bin/sh",
                image,
                "--",
                "-c",
                program,
                expected=expected,
                timeout=timeout,
            )

        def observed(name):
            return session.json("inspect", name)["observed"]

        def logs(name):
            return session.command("logs", name)

        session.start()

        run(
            "init-ok",
            "exec sleep 600",
            "--init",
            "mkdir -p /tmp/www && echo from-init > /tmp/www/data",
            "--init",
            "echo second step",
        )
        session.wait(lambda: observed("init-ok")["kind"] == "running", 120)
        data = session.command("exec", "init-ok", "--", "/bin/cat", "/tmp/www/data")
        assert data.strip() == "from-init", data
        session.wait(lambda: "[init-2] second step" in logs("init-ok"), 30)
        report.check("init_steps_run_in_order_before_the_application")

        refused = run(
            "init-bad",
            "exec sleep 600",
            "--init",
            "echo failing; exit 3",
            expected=FAILURE,
        )
        assert "failed at init steps" in refused.stderr, refused.stderr
        failed = observed("init-bad")
        assert failed["stage"] == "init", failed
        assert "init step init-1 ended with exit status 3" in failed["reason"], failed
        assert "[init-1] failing" in logs("init-bad")
        report.check("a_failing_init_step_fails_the_start_at_the_init_stage")

        manifest = root / "ticker.toml"
        manifest.write_text(
            'name = "ticker"\nkind = "service"\n'
            f'image = "{image}"\n'
            'entrypoint = "/bin/sh"\nargv = ["-c", "exec sleep 600"]\n'
            'user = "0:0"\negress = "none"\nreplicas = 1\n'
            "[[sidecars]]\n"
            'name = "ticker"\nargv = ["/bin/sh", "-c", '
            f"{json.dumps(TICKER)}]\n"
            'readiness = { kind = "file", path = "/tmp/ticking" }\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
        )
        deployed = session.json("deploy", manifest, timeout=300)
        instance = deployed["replicas"][0]["instance"]["id"]
        running = session.wait(
            lambda: (state := observed(instance))["kind"] == "running" and state, 60
        )
        assert running["sidecars"][0]["name"] == "ticker", running
        assert running["sidecars"][0]["running"], running
        session.command(
            "exec", instance, "--", "/bin/sh", "-c", "kill $(cat /tmp/ticker.pid)"
        )

        def restarted():
            sidecars = observed(instance).get("sidecars") or []
            return sidecars and sidecars[0].get("restarts", 0) >= 1 and sidecars[0]

        session.wait(restarted, 60)
        output = logs(instance)
        assert "[ticker] tick" in output, output
        assert "[ticker] ended with signal 15; starting again in 1 s" in output, output
        assert observed(instance)["kind"] == "running"
        report.check("a_sidecar_gates_the_application_and_starts_again_when_it_exits")

        run("graceful", SLOW_EXIT, "--stop-grace", "10s")
        run("hurried", SLOW_EXIT)
        for name in ("graceful", "hurried"):
            session.wait(lambda name=name: observed(name)["kind"] == "running", 120)
        for name in ("graceful", "hurried"):
            session.command("stop", name, timeout=60)
        graceful = session.wait(
            lambda: (state := observed("graceful"))["kind"] == "stopped" and state, 30
        )
        assert graceful["outcome"] == {"kind": "code", "value": 0}, graceful
        assert "finished" in logs("graceful")
        hurried = session.wait(
            lambda: (state := observed("hurried"))["kind"] == "stopped" and state, 30
        )
        assert hurried["outcome"] != {"kind": "code", "value": 0}, hurried
        assert "finished" not in logs("hurried")
        report.check("the_stop_grace_decides_whether_the_application_finishes")

        run(
            "hooked",
            SLOW_EXIT,
            "--pre-stop",
            "echo draining; sleep 1; echo drained",
            "--stop-grace",
            "10s",
        )
        session.wait(lambda: observed("hooked")["kind"] == "running", 120)
        session.command("stop", "hooked", timeout=60)
        session.wait(lambda: observed("hooked")["kind"] == "stopped", 30)
        output = logs("hooked")
        drained = output.index("[pre-stop] drained")
        assert drained < output.index("got-term"), output
        report.check("the_pre_stop_hook_runs_before_the_stop_signal")

        session.command("workload", "rm", "ticker", timeout=300)
        for name in names:
            session.execute("stop", name, expected=None, timeout=60)
            session.command("rm", name, timeout=120)
        report.succeed(diagnostic=args.diagnostic_unjailed)


if __name__ == "__main__":
    main()
