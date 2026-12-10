#!/usr/bin/env python3
"""Run the model examples as their users would, under gVisor.

`chat` needs a GPU, and the server's image from `just fixtures --large`. `batch` needs none.
`platform` pretends to have two kinds of GPU, which needs a fault-injection build.
"""

import http.client
import os
import re
import shutil
import subprocess
import sys
import time

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import REPO, Blocked, suite
from cli_session import CliSession
from cluster_fixture import free_endpoint

sys.path.insert(0, str(REPO / "sdk/python"))
from capsid.options import DEFAULT_IMAGE  # noqa: E402

EXAMPLES = REPO / "examples"
FIXTURES = REPO / "fixtures"
SERVER = "ghcr.io/ggml-org/llama.cpp:server-cuda"
# Nobody has these; the worker reads them in place of what `nvidia-smi` prints.
PRETENDED = [("NVIDIA H100 80GB HBM3", 81559), ("NVIDIA A100 80GB PCIe", 81920)]
DRIVER = "580.196.11"


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument("example", choices=sorted(CHECKS))
    parser.add_argument(
        "--accept-gpu-driver", help="a version that this runsc does not know"
    )
    args = parser.parse_args()

    def missing(_unjailed):
        return None if shutil.which("runsc") else "this host has no runsc"

    with suite(args, "cex", requires=missing, example=args.example) as report:
        os.environ["CAPSID_CONFIG_DIR"] = str(report.root / "client")
        state = report.root / "s"
        state.mkdir(mode=0o700)
        CHECKS[args.example](report, state, args)
        report.succeed()


def start(report, state, args, *daemon_args):
    session = CliSession(
        args.capsid.resolve(),
        state,
        report.directory,
        True,
        args.assets.resolve(),
        daemon_args=["--gpu-headroom", "0", *daemon_args],
    )
    report.defer(session.stop_daemon)
    return session


def python(report, session, program, *arguments, timeout=600, **environment):
    """Run an example's program with the CLI of this daemon."""
    wrapper = report.root / "capsid"
    if not wrapper.exists():
        # The examples use the active daemon, so this names the one of the suite.
        wrapper.write_text(
            "#!/bin/sh\n"
            f'[ -n "$CAPSID_CREDENTIALS" ] && exec {session.capsid} "$@"\n'
            f'exec {session.capsid} --socket {session.socket_path} "$@"\n'
        )
        wrapper.chmod(0o700)
    result = subprocess.run(
        [sys.executable, str(EXAMPLES / program), *map(str, arguments)],
        env={
            **session.environment,
            "CAPSID": str(wrapper),
            "PYTHONPATH": str(REPO / "sdk/python"),
            "PYTHONDONTWRITEBYTECODE": "1",
            **environment,
        },
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    log = report.directory / f"{program.replace('/', '-')}.log"
    log.write_text(result.stdout + result.stderr)
    assert result.returncode == 0, result.stderr[-4000:]
    return result.stdout


def chat(report, state, args):
    edge = unused_port()
    accepted = args.accept_gpu_driver
    session = start(
        report,
        state,
        args,
        *("--edge", f"127.0.0.1:{edge}"),
        *(["--accept-gpu-driver", accepted] if accepted else []),
    )
    if not (FIXTURES / "oci/llama").exists():
        raise Blocked("the image of the server is missing; run `just fixtures --large`")
    session.start()
    try:
        session.wait(lambda: session.json("node", "gpus"), timeout=30)
    except (AssertionError, TimeoutError) as error:
        raise Blocked("this host has no GPU") from error
    if not any("gvisor" in gpu["runtimes"] for gpu in session.json("node", "gpus")):
        raise Blocked("no GPU of this host can be used under gVisor")

    session.command("dataset", "create", "smollm2")
    session.command(
        "dataset", "put", "smollm2", FIXTURES / "models/smollm2", timeout=300
    )
    session.command(
        *("image", "import", "--runtime", "gvisor", "--name", "llama"),
        FIXTURES / "oci/llama",
        timeout=1800,
    )
    manifest = (EXAMPLES / "chat/chat.toml").read_text()
    assert SERVER in manifest
    local = report.root / "chat.toml"
    local.write_text(manifest.replace(SERVER, "llama"))
    session.command("deploy", "-d", local)
    route = session.json(
        *("route", "put", "chat", "--service", "chat", "--port", "8080"),
        *("--wait-timeout", "5m"),
    )
    key = session.json("key", "create", "chat", "--route", "chat")["secret"]

    def served():
        """Whether the edge knows the route, which takes it a moment."""
        client = http.client.HTTPConnection("127.0.0.1", edge, timeout=10)
        try:
            client.request("GET", "/", headers={"Host": route["host"]})
            return client.getresponse().status == 401
        finally:
            client.close()

    session.wait(served, timeout=30)

    def holders():
        return [
            gpu["holder"] for gpu in session.json("node", "gpus") if "holder" in gpu
        ]

    def ask(question):
        started = time.monotonic()
        answer = python(
            report,
            session,
            "chat/chat.py",
            question,
            CHAT_KEY=key,
            CHAT_URL=f"http://127.0.0.1:{edge}",
            CHAT_HOST=route["host"],
        )
        return answer, time.monotonic() - started

    def used_mib():
        """What the host's driver says is in use, whoever uses it."""
        output = subprocess.run(
            ["nvidia-smi", "--query-gpu=memory.used", "--format=csv,noheader,nounits"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        return sum(int(line) for line in output.split())

    assert not holders()
    before = used_mib()
    answer, cold = ask("What is the capital of France? Answer in one sentence.")
    report["answer"] = answer
    assert "Paris" in answer, answer
    report.check("the_first_question_starts_the_model_and_is_answered")
    assert len(holders()) == 1, holders()
    log = session.command("logs", "service/chat")
    (report.directory / "server.log").write_text(log)
    report["gpu_mib"] = used_mib() - before
    # The weights alone have more than this.
    assert report["gpu_mib"] > 300, log[-2000:]
    report.check("the_model_is_on_the_gpu")
    answer, warm = ask("What is the capital of Italy? Answer in one sentence.")
    assert "Rome" in answer, answer
    report["seconds"] = {"cold": cold, "warm": warm}
    session.wait(lambda: not holders(), timeout=240)
    report.check("the_gpu_is_free_again_when_nobody_asks")
    session.command("workload", "rm", "chat")
    session.wait(lambda: not session.json("ps"), timeout=120)


def batch(report, state, args):
    session = start(report, state, args)
    session.start()
    session.command("dataset", "create", "potion")
    session.command("dataset", "put", "potion", FIXTURES / "models/potion", timeout=300)
    session.command(
        *("image", "import", "--runtime", "gvisor", "--name", "batch"),
        FIXTURES / "oci/batch.oci.tar",
        timeout=600,
    )
    output = python(report, session, "batch/batch.py")
    session.wait(lambda: not session.json("ps"), timeout=120)
    found = {
        model: tuple(map(int, numbers))
        for model, *numbers in re.findall(
            r"(\w+): (\d+) texts, (\d+) numbers each, (\d+) next", output
        )
    }
    report["found"] = found
    assert found.keys() == {"small", "large"}, output
    assert all(texts == 1000 for texts, _, _ in found.values()), output
    report.check("every_text_has_a_vector")
    assert found["small"][1] < found["large"][1], output
    report.check("a_parameter_picks_the_model")
    assert all(right > 900 for _, _, right in found.values()), output
    report.check("texts_are_next_to_their_topic")


def platform(report, state, args):
    flag = state / "faults" / "gpus"
    flag.parent.mkdir(mode=0o700)
    flag.write_text(
        "".join(
            f"{index}, GPU-pretended-{index}, 00000000:0{index + 1}:00.0, {name}, "
            f"{memory}, {DRIVER}, Disabled, 50, 2048, 300.5, 60, None\n"
            for index, (name, memory) in enumerate(PRETENDED)
        )
    )
    session = start(report, state, args)
    session.start()
    session.command(
        *("cluster", "init", "--endpoint", free_endpoint()),
        *("--api-listen", f"127.0.0.1:{unused_port()}"),
    )
    kinds = session.wait(
        lambda: sorted({gpu["kind"] for gpu in session.json("node", "gpus")}),
        timeout=60,
    )
    report["kinds"] = kinds
    a100, h100 = kinds
    session.command("pull", "--runtime", "gvisor", DEFAULT_IMAGE, timeout=900)
    output = python(
        report,
        session,
        "platform/provider.py",
        h100,
        a100,
        PLATFORM_IMAGE=DEFAULT_IMAGE,
    )
    report["output"] = output.splitlines()
    for name in ("north", "lab", "south"):
        assert f"{name}: trained for 5.0 seconds" in output, output
    report.check("every_customer_works_with_the_gpu_they_bought")
    assert re.search(rf"south wants a {h100}: .*{h100}", output), output
    report.check("a_customer_gets_no_other_kind")
    assert re.search(r"south wants more: .*budget", output), output
    report.check("a_spent_budget_refuses_the_next_job")
    amounts = {
        name: float(amount)
        for name, amount in re.findall(r"(\w+(?: \w+)*): ([\d.]+)$", output, re.M)
    }
    report["amounts"] = amounts
    bills = amounts["the provider bills north"] + amounts["the provider bills south"]
    assert bills > 0 and abs(bills - amounts["the provider earns"]) < 0.02, amounts
    assert 0 < amounts["north bills lab"], amounts
    report.check("the_bills_add_up")


CHECKS = {"chat": chat, "batch": batch, "platform": platform}


if __name__ == "__main__":
    main()
