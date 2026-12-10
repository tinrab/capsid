"""Sell GPUs to two customers, one of whom sells them on.

    capsid daemon ... --api-listen 203.0.113.10:7443
    capsid cluster init --endpoint 203.0.113.10:7000
    capsid pull --runtime gvisor docker.io/library/python:3.14-slim
    python3 provider.py h100-80gb a100-80gb

The arguments are two kinds of GPU that `capsid node gpus` lists. `north` gets
the first and has a customer of its own, `lab`. `south` gets the second, and a
budget that its first job uses up. At the end, everyone gets a bill.
"""

import os
import subprocess
import sys
import tempfile
import time
from decimal import Decimal
from pathlib import Path

from capsid.host import Cli, CliError

IMAGE = os.environ.get("PLATFORM_IMAGE", "docker.io/library/python:3.14-slim")
CUSTOMER = Path(__file__).with_name("customer.py")
# An instance reports what it used within this time.
METERED_SECONDS = 90


def work(credentials, kind, seconds):
    """Deploys the customer's program and calls it, as the customer would."""
    return subprocess.run(
        [sys.executable, str(CUSTOMER), str(seconds)],
        env={
            **os.environ,
            "CUSTOMER_CREDENTIALS": str(credentials),
            "CUSTOMER_GPU": kind,
        },
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )


def cost(cli, *scope):
    """What the project and those below it have to pay."""
    totals = cli.json(*scope, "usage", "--cost")
    return sum((Decimal(total.get("cost") or 0) for total in totals), Decimal(0))


def main(first, second, directory):
    provider = Cli()

    # Plans: which GPUs, how many, and for how much money.
    provider.json("price", "set", f"gpu_seconds.{first}=0.5", f"gpu_seconds.{second}=2")
    provider.json(
        *("profile", "set", "reseller", "--gpu-kinds", first, "--gpus", 2),
        *("--projects", 4, "--budget", "cost=1000/month"),
    )
    provider.json(
        *("profile", "set", "small", "--gpu-kinds", second, "--gpus", 1),
        *("--budget", "cost=5/month"),
    )
    provider.json("image", "share", IMAGE)

    # Two customers, each with a token.
    provider.json("project", "create", "north", "--profile", "reseller")
    provider.json("project", "create", "south", "--profile", "small")
    tokens = {}
    for name, role in (("north", "admin"), ("south", "member")):
        tokens[name] = directory / f"{name}.json"
        provider.json(
            *("--project", name, "token", "create", name, "--role", role),
            *("--ttl", "1d", "--credentials", tokens[name]),
        )

    # One of them has a customer, whom the provider never hears of.
    north = Cli(credentials=tokens["north"])
    north.json(
        *("profile", "set", "guest", "--gpu-kinds", first, "--gpus", 1),
        *("--budget", "cost=100/month"),
    )
    north.json("project", "create", "north/lab", "--profile", "guest")
    north.json("price", "set", "--for", "north/lab", f"gpu_seconds.{first}=0.8")
    tokens["lab"] = directory / "lab.json"
    north.json(
        *("--project", "north/lab", "token", "create", "lab", "--role", "member"),
        *("--ttl", "1d", "--credentials", tokens["lab"]),
    )

    # Everyone works with what they bought, and not with the rest.
    kinds = {"north": first, "lab": first, "south": second}
    for name, kind in kinds.items():
        done = work(tokens[name], kind, 5)
        print(f"{name}: {done.stdout.strip() or done.stderr.strip()}")
    refused = work(tokens["south"], first, 1)
    print(f"south wants a {first}: {refused.stderr.strip().splitlines()[-1]}")

    # South's job cost more than its plan allows, so there is no second one.
    deadline = time.monotonic() + METERED_SECONDS
    while cost(provider, "--project", "south") < 5 and time.monotonic() < deadline:
        time.sleep(1)
    south = Cli(credentials=tokens["south"])
    try:
        south.json(
            *("run", "-d", "--runtime", "gvisor", "--gpu", second),
            *("--memory-mib", 128, "--writable-mib", 64, IMAGE, "--", "true"),
        )
        print("south: started another job")
    except CliError as error:
        reason = error.stderr.strip().splitlines()[-1].rpartition("): ")[2]
        print(f"south wants more: {reason}")

    # Wait until nothing runs, so that the bills stand still.
    while provider.json("--all-projects", "ps"):
        time.sleep(1)
    time.sleep(5)

    bills = {name: cost(provider, "--project", name) for name in ("north", "south")}
    for name, amount in bills.items():
        print(f"the provider bills {name}: {amount:.2f}")
    print(f"the provider earns: {cost(provider, '--all-projects'):.2f}")
    print(f"north bills lab: {cost(north, '--project', 'north/lab'):.2f}")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temporary:
        main(*sys.argv[1:], Path(temporary))
