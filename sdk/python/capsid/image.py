"""Images that an app builds from steps, each saved as an image of its own."""

import json
import uuid
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, NamedTuple

from capsid.options import BUILD_TIMEOUT, DEFAULT_IMAGE, PIP_INSTALL

if TYPE_CHECKING:
    from capsid.host import Cli


class Step(NamedTuple):
    script: str
    cpus: int = 2
    memory_mib: int = 2048
    writable_mib: int = 16384
    gpu: str | None = None
    secrets: tuple[tuple[str, str], ...] = ()
    timeout: float = BUILD_TIMEOUT
    egress: str = "public"


class Image:
    """An image from a registry, and the steps that add to it.

        image = capsid.Image("python:3.13").apt("ffmpeg").pip("torch==2.9.0")

    Each method returns a new `Image`. A step runs once for the same base image
    and the same steps before it, and apps that share them share its result.
    """

    def __init__(self, base: str = DEFAULT_IMAGE, *, _steps: Iterable[Step] = ()):
        self.base = base
        self.steps = tuple(_steps)

    def __repr__(self) -> str:
        return f"Image({self.base!r}, {len(self.steps)} steps)"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Image):
            return NotImplemented
        return (self.base, self.steps) == (other.base, other.steps)

    def __hash__(self) -> int:
        return hash((self.base, self.steps))

    def apt(self, *packages: str) -> "Image":
        """Install Debian packages."""
        import shlex

        return self.run(
            "apt-get update -qq && DEBIAN_FRONTEND=noninteractive "
            f"apt-get install -qq -y --no-install-recommends {shlex.join(packages)} "
            "&& rm -rf /var/lib/apt/lists/*"
        )

    def pip(self, *packages: str, index_url: str | None = None) -> "Image":
        """Install Python packages, from `index_url` if given."""
        import shlex

        index = [] if index_url is None else ["--index-url", index_url]
        return self.run(shlex.join([*PIP_INSTALL, *index, *packages]))

    def run(
        self,
        script: str,
        *,
        cpus: int = 2,
        memory_mib: int = 2048,
        writable_mib: int = 16384,
        gpu: str | None = None,
        secrets: Mapping[str, str] | None = None,
        timeout: float = BUILD_TIMEOUT,
        egress: str = "public",
    ) -> "Image":
        """Run a shell script, whose changes to files become part of the image.

        `secrets` maps environment names to secrets of the project. They are
        there only while the script runs, so don't write them to a file. The
        script has internet access, unless `egress` is `"none"`.
        """
        step = Step(
            script,
            cpus,
            memory_mib,
            writable_mib,
            gpu,
            tuple(sorted((secrets or {}).items())),
            timeout,
            egress,
        )
        return Image(self.base, _steps=(*self.steps, step))


def build(image: Image, runtime: str, labels: Mapping[str, str], cli: "Cli") -> str:
    """The name of an image that holds every step, after running those that are missing."""
    found = _find(cli, image.base, runtime)
    if found is None:
        cli.output("pull", "--runtime", runtime, image.base, timeout=BUILD_TIMEOUT)
    if not image.steps:
        return image.base
    found = found or _find(cli, image.base, runtime)

    names = _names(found, image.steps)
    start = len(names)
    while start and _find(cli, names[start - 1], runtime) is None:
        start -= 1
    for index in range(start, len(names)):
        source = names[index - 1] if index else image.base
        _run_step(source, names[index], image.steps[index], runtime, labels, cli)
    return names[-1]


def _find(cli, name, runtime):
    """The digest of an image's manifest, if the image is ready for a runtime."""
    for entry in cli.json("image", "ls"):
        preparation = entry["preparation"]
        ready = preparation["state"].get("image")
        if ready and (entry["name"], preparation["request"]["runtime"]) == (
            name,
            runtime,
        ):
            return ready["manifest"]
    return None


def _names(base, steps):
    """One name for each step, from the content of the base and the steps so far."""
    import hashlib

    names, key = [], base
    for step in steps:
        # What a step may use doesn't change what it makes.
        key = hashlib.sha256(json.dumps([key, step.script]).encode()).hexdigest()
        names.append(f"build-{key[:24]}")
    return names


def _run_step(source, name, step, runtime, labels, cli):
    from capsid.errors import CapsidError
    from capsid.remote import RemoteError
    from capsid.sandbox import ExecError, Sandbox, SandboxError

    try:
        with Sandbox.create(
            source,
            name=f"{name}-{uuid.uuid4().hex[:8]}",
            cpus=step.cpus,
            memory_mib=step.memory_mib,
            writable_mib=step.writable_mib,
            gpu=step.gpu,
            runtime=runtime,
            secrets=dict(step.secrets),
            egress=step.egress,
            labels=labels,
            cli=cli,
        ) as builder:
            builder.exec(
                "/bin/sh",
                "-ec",
                step.script,
                timeout=step.timeout,
                stream=True,
                check=True,
            )
            builder.commit(name)
    except (CapsidError, ExecError, SandboxError, TimeoutError) as error:
        # Another process may have built the same image meanwhile.
        if _find(cli, name, runtime) is None:
            raise RemoteError(
                "capsid.ImageBuild", f"`{step.script}` on {source} failed: {error}"
            ) from error
