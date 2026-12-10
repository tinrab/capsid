"""GPUs that a worker of a fault-injection build pretends to have.

The worker reads `faults/gpus` below its state directory in place of what
`nvidia-smi` prints, so suites can place work on GPUs that nobody has.
"""

DRIVER = "580.196.11"
H100 = ("NVIDIA H100 80GB HBM3", 81559)
A100 = ("NVIDIA A100 80GB PCIe", 81920)


def listing(prefix, products, recovery=None):
    """What `nvidia-smi` prints for `products`; `recovery` maps indexes to actions.

    Each GPU's UUID is `GPU-{prefix}-{index}`.
    """
    return "".join(
        f"{index}, GPU-{prefix}-{index}, 00000000:0{index + 1}:00.0, {name}, "
        f"{memory}, {DRIVER}, Disabled, 50, 2048, 300.5, 60, "
        f"{(recovery or {}).get(index, 'None')}\n"
        for index, (name, memory) in enumerate(products)
    )


def pretend(root, answer):
    """Replace the answer of the worker in `root` at once, so that none is half written."""
    flag = root / "faults" / "gpus"
    flag.parent.mkdir(mode=0o700, exist_ok=True)
    fresh = flag.with_suffix(".new")
    fresh.write_text(answer)
    fresh.replace(flag)
