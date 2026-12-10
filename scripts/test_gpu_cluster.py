#!/usr/bin/env python3
"""Schedule GPUs that three workers only pretend to have.

One worker says it has four H100s, one has two, and one has none until it gets an
A100. Sandboxes are real and see no device. The suite checks where work goes, what
a refusal says, and what happens when a GPU fails, disappears, or stops answering,
and when the worker is killed right after it assigned one.

Requires a fault-injection build and `runsc`.
"""

import os
import shutil
import signal
import subprocess
from collections import Counter

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster

DRIVER = "580.196.11"
H100, A100 = ("NVIDIA H100 80GB HBM3", 81559), ("NVIDIA A100 80GB PCIe", 81920)

# The worker believes an answer for 90 seconds.
SILENCE = 150


def listing(worker, product, count, recovery=None):
    """What `nvidia-smi` prints for `count` GPUs; `recovery` maps indexes to actions."""
    name, memory = product
    return "".join(
        f"{index}, GPU-{worker}-{index}, 00000000:0{index + 1}:00.0, {name}, {memory}, "
        f"{DRIVER}, Disabled, 50, 2048, 300.5, 60, {(recovery or {}).get(index, 'None')}\n"
        for index in range(count)
    )


def main():
    args = suite_parser(__doc__, "capsid", "assets", "layout").parse_args()

    def missing(_unjailed):
        return None if shutil.which("runsc") else "this host has no runsc"

    with suite(args, "capsid-gpc-", requires=missing) as report:
        root = report.root
        os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
        state = root / "s"
        state.mkdir(mode=0o700)
        assets = args.assets.resolve()
        session = CliSession(
            args.capsid.resolve(), state, report.directory, True, assets, worker=False
        )
        cluster = Cluster(report, session, 3, cpus=4, shared=True)

        def pretend(index, answer):
            """Replace the driver's answer at once, so that none is half written."""
            flag = cluster.workers[index].root / "faults" / "gpus"
            flag.parent.mkdir(mode=0o700, exist_ok=True)
            fresh = flag.with_suffix(".new")
            fresh.write_text(answer)
            fresh.replace(flag)

        def start(index):
            arguments = ["--guest-assets", assets, "--gpu-headroom", "0"]
            return cluster.start(index, arguments=arguments)

        def gpus():
            return {gpu["uuid"]: gpu for gpu in session.json("node", "gpus")}

        def states():
            return {uuid: gpu["state"]["kind"] for uuid, gpu in gpus().items()}

        def running(name):
            for found in session.json("ps"):
                if found["spec"]["name"] == name:
                    return found if found["observed"]["kind"] == "running" else None
            return None

        def run(name, *argv):
            session.command(
                "run", "-d", "--name", name, "--runtime", "gvisor", "--cpus", "1",
                "--memory-mib", "128", "--writable-mib", "32", *argv,
                "--entrypoint", "/bin/busybox", "base", "--", "sleep", "3600",
                timeout=120,
            )  # fmt: skip
            return session.wait(lambda: running(name), timeout=60)["worker"]

        def spawn(name, *argv):
            """Start a run and leave it waiting for room."""
            child = subprocess.Popen(
                [
                    str(session.capsid), "--socket", str(session.socket_path),
                    "run", "-d", "--name", name, "--runtime", "gvisor", "--cpus", "1",
                    "--memory-mib", "128", "--writable-mib", "32", *argv,
                    "--entrypoint", "/bin/busybox", "base", "--", "sleep", "3600",
                ],
                stdin=subprocess.DEVNULL,
                env=session.environment,
            )  # fmt: skip
            report.defer(lambda: child.poll() is None and child.kill())
            return child

        def remove(*names):
            for name in names:
                session.command("stop", name, timeout=60)
                session.command("rm", name, timeout=60)

        def held():
            return Counter(
                gpu.get("holder") for gpu in gpus().values() if gpu.get("holder")
            )

        def waiting(name, *argv):
            """Start a run that finds no room, and return it with the reason."""
            child = spawn(name, *argv)

            def reason():
                for entry in session.json("pending"):
                    if entry["name"] == name:
                        return entry["blocked"]["reason"]
                return None

            return child, session.wait(reason, timeout=60)

        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        for index in range(3):
            cluster.join(index)
        pretend(0, listing(0, H100, 4))
        pretend(1, listing(1, H100, 2))
        pretend(2, "")
        for index in range(3):
            start(index)
        big, small, plain = cluster.nodes
        session.command(
            "image",
            "import",
            "--runtime",
            "gvisor",
            args.layout.resolve(),
            "--name",
            "base",
        )
        session.wait(lambda: len(gpus()) == 6, timeout=60)
        assert {gpu["kind"] for gpu in gpus().values()} == {"h100-80gb"}
        report.check("workers_report_their_gpus")

        assert run("cpu") == plain
        assert run("one", "--gpu", "h100-80gb") == small
        assert run("four", "--gpu", "h100-80gb:4") == big
        session.wait(lambda: sorted(held().values()) == [1, 4], timeout=60)
        report.check("work_is_packed_and_leaves_whole_hosts_free")

        def shown():
            """The GPUs that `capsid top` counts for the workers."""
            workers = session.json("top")["workers"]
            return sum(
                worker["held"].get("gpus", {}).get("count", 0) for worker in workers
            )

        count = sum(held().values())
        session.wait(lambda: shown() == count, timeout=30)
        samples = session.metrics()
        seen = Counter()
        for name, value in samples.items():
            if name.startswith("capsid_gpus{"):
                seen[name.split('state="')[1].split('"')[0]] += value
        assert seen == {"held": count, "free": 6 - count}, seen
        busy = [
            value
            for name, value in samples.items()
            if name.startswith("capsid_gpu_busy_percent{")
        ]
        assert busy == [50] * 6, busy
        report.check("top_and_metrics_show_gpus_held_and_used")

        assert run("second-choice", "--gpu", "a100-80gb,h100-80gb") == small
        child, reason = waiting("patient", "--gpu", "a100-80gb,h100-80gb")
        assert "a100-80gb: none" in reason and "h100-80gb: 0 of 6 free" in reason, (
            reason
        )
        pretend(2, listing(2, A100, 1))
        assert session.wait(lambda: running("patient"), timeout=90)["worker"] == plain
        assert child.wait(timeout=30) == 0
        report.check("a_refusal_names_the_kinds_and_a_new_gpu_ends_the_wait")
        remove("four", "second-choice", "patient", "one", "cpu")
        session.wait(lambda: not held(), timeout=60)
        report.check("removed_sandboxes_give_their_gpus_back")

        service = root / "model.toml"
        service.write_text(
            'name = "model"\nkind = "service"\nimage = "base"\nruntime = "gvisor"\n'
            'egress = "none"\nentrypoint = "/bin/busybox"\nargv = ["sleep", "3600"]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
            '[resources.gpu]\nkinds = ["h100-80gb"]\n[update]\ndrain_timeout_ms = 1000\n'
        )
        session.command("deploy", service, timeout=120)

        def replica():
            for entry in session.json("workload", "inspect", "model")["replicas"]:
                found = entry.get("instance") or {}
                if (
                    entry["replica"]["state"]["kind"] == "bound"
                    and found.get("observed", {}).get("kind") == "running"
                ):
                    return found
            return None

        first = session.wait(replica, timeout=60)
        assert first["worker"] == small, first
        broken = session.wait(
            lambda: [
                u for u, gpu in gpus().items() if gpu.get("holder") == first["id"]
            ],
            timeout=60,
        )[0]
        index = int(broken.rsplit("-", 1)[1])
        pretend(1, listing(1, H100, 2, {index: "Reset"}))

        def replaced():
            found = replica()
            return found if found and found["id"] != first["id"] else None

        second = session.wait(replaced, timeout=90)
        assert states()[broken] == "unhealthy", gpus()[broken]
        holders = session.wait(
            lambda: [
                uuid
                for uuid, gpu in gpus().items()
                if gpu.get("holder") == second["id"]
            ],
            timeout=60,
        )
        assert broken not in holders, holders
        events = session.json("events", "--kind", "gpu")
        listed = events["events"] if isinstance(events, dict) else events
        assert any(
            event["object"] == broken and event["state"] == "unhealthy"
            for event in listed
        ), listed
        report.check("a_replica_on_a_failed_gpu_is_replaced")
        session.command("workload", "rm", "model", timeout=120)
        session.wait(lambda: not held(), timeout=60)

        pretend(1, listing(1, H100, 1))
        session.wait(lambda: states()["GPU-1-1"] == "unhealthy", timeout=60)
        assert "no longer" in gpus()["GPU-1-1"]["state"]["reason"]
        report.check("a_gpu_that_disappears_takes_no_work")

        pretend(1, listing(1, H100, 2))
        session.wait(lambda: states()["GPU-1-1"] == "ready", timeout=60)
        assert run("steady", "--gpu", "h100-80gb") == small
        pretend(1, "hang")
        session.wait(lambda: states()["GPU-1-0"] == "unknown", timeout=SILENCE)
        assert running("steady"), "a silent driver stopped what ran"
        assert run("elsewhere", "--gpu", "h100-80gb") == big
        pretend(1, listing(1, H100, 2))
        session.wait(lambda: states()["GPU-1-0"] == "ready", timeout=60)
        report.check("a_driver_that_hangs_stops_new_work_only")
        remove("steady", "elsewhere")
        session.wait(lambda: not held(), timeout=60)

        flag = cluster.workers[1].root / "faults" / "worker_gpus_assigned"
        flag.touch()
        spawn("crashed", "--gpu", "h100-80gb")
        session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=60)
        daemon = cluster.workers[1].daemon
        daemon.send_signal(signal.SIGKILL)
        daemon.wait(timeout=30)
        flag.unlink()
        start(1)
        crashed = session.wait(lambda: running("crashed"), timeout=120)
        session.wait(lambda: held() == {crashed["id"]: 1}, timeout=60)
        remove("crashed")
        session.wait(lambda: not held(), timeout=60)
        report.check("a_crash_after_an_assignment_neither_loses_nor_doubles_it")
        report.succeed()


if __name__ == "__main__":
    main()
