"""What a customer of the platform deploys, with the token that they got."""

import os
import sys

from capsid.host import Cli

import capsid

app = capsid.App(
    "work",
    image=os.environ.get("PLATFORM_IMAGE", capsid.options.DEFAULT_IMAGE),
    cli=Cli(credentials=os.environ["CUSTOMER_CREDENTIALS"])
    if "CUSTOMER_CREDENTIALS" in os.environ
    else None,
)


@app.function(
    gpu=os.environ.get("CUSTOMER_GPU"),
    runtime="gvisor",
    memory_mib=256,
    writable_mib=256,
    idle=1,
)
def train(seconds):
    import time

    time.sleep(seconds)
    return f"trained for {seconds} seconds"


if __name__ == "__main__":
    app.deploy()
    print(train.remote(float(sys.argv[1])))
