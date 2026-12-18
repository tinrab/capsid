"""Images that an app builds from steps, each saved as an image of its own."""

import json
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


def build(image: Image, runtime: str, cli: "Cli") -> str:
    """The name of an image that holds every step, after running those that are missing.

    `capsid image build-steps` pulls the base if the project lacks it and keys
    each step by the one before it and its script.
    """
    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as directory:
        steps = Path(directory) / "steps.toml"
        steps.write_text("".join(_table(step) for step in image.steps))
        built = cli.json(
            "image",
            "build-steps",
            "--base",
            image.base,
            "--steps",
            steps,
            "--runtime",
            runtime,
            timeout=BUILD_TIMEOUT * (len(image.steps) + 1),
        )
    return built["image"]


def _table(step: Step) -> str:
    """One `[[steps]]` table of the file `build-steps` reads."""
    lines = ["[[steps]]", f"run = {_string(step.script)}"]
    lines += [f"vcpus = {step.cpus}", f"memory_mib = {step.memory_mib}"]
    lines += [f"writable_mib = {step.writable_mib}", f"egress = {_string(step.egress)}"]
    lines.append(f"timeout_seconds = {max(1, int(step.timeout))}")
    if step.gpu is not None:
        lines.append(f"gpu = {_string(step.gpu)}")
    if step.secrets:
        pairs = ", ".join(f"{_string(k)} = {_string(v)}" for k, v in step.secrets)
        lines.append(f"secrets = {{ {pairs} }}")
    return "\n".join(lines) + "\n\n"


def _string(value: str) -> str:
    """A TOML basic string; JSON's escapes are TOML's, short of surrogate pairs."""
    return json.dumps(value, ensure_ascii=False)
