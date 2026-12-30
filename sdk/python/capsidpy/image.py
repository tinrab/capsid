"""Images that an app or a sandbox needs built, from a Dockerfile, from steps, or from both."""

import os
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, NamedTuple

from capsidpy.guest import _milliseconds
from capsidpy.options import BUILD_TIMEOUT, DEFAULT_IMAGE, PIP_INSTALL, _document

if TYPE_CHECKING:
    from capsidpy.host import Cli


class Step(NamedTuple):
    script: str
    cpus: int = 2
    memory_mib: int = 2048
    writable_mib: int = 16384
    gpu: str | None = None
    secrets: tuple[tuple[str, str], ...] = ()
    timeout: float = BUILD_TIMEOUT
    egress: str = "public"


class Dockerfile(NamedTuple):
    """What `capsid build` makes an image from."""

    context: str
    name: str
    path: str | None
    target: str | None
    args: tuple[tuple[str, str], ...]
    secrets: tuple[tuple[str, str], ...]
    cache: str | None
    egress: str

    def build(self, cli: "Cli") -> str:
        flags: list[str] = ["--tag", self.name, "--egress", self.egress]
        if self.path is not None:
            flags += ["--file", self.path]
        if self.target is not None:
            flags += ["--target", self.target]
        if self.cache is not None:
            flags += ["--cache", self.cache]
        for name, value in self.args:
            flags += ["--build-arg", f"{name}={value}"]
        for name, secret in self.secrets:
            flags += ["--secret", f"{name}={secret}"]
        return cli.follow("build", *flags, self.context)["image"]


class Image:
    """An image from a registry or a Dockerfile, and the steps that add to it.

        image = capsidpy.Image("python:3.13").apt("ffmpeg").pip("torch==2.9.0")

    Each method returns a new `Image`. A step runs once for the same base image
    and the same steps before it, and apps that share them share its result.
    """

    def __init__(
        self, base: str | Dockerfile = DEFAULT_IMAGE, *, _steps: Iterable[Step] = ()
    ):
        self.base = base
        self.steps = tuple(_steps)

    @classmethod
    def from_dockerfile(
        cls,
        context: str | os.PathLike[str],
        name: str,
        *,
        dockerfile: str | os.PathLike[str] | None = None,
        target: str | None = None,
        args: Mapping[str, str] | None = None,
        secrets: Mapping[str, str] | None = None,
        cache: str | None = None,
        egress: str = "public",
    ) -> "Image":
        """The image of the Dockerfile in the directory `context`.

        It's built when an app or a sandbox that uses it starts, and becomes the
        next version of the project's image `name` if it differs from the
        current one. BuildKit's output goes to this process's standard error.
        `dockerfile` is the path of the Dockerfile, from the working directory,
        if it isn't `Dockerfile` in `context`, and `target` the stage to build.
        `args` are its build arguments, and `secrets` maps the IDs that
        `RUN --mount=type=secret` names to secrets of the project. Builds with
        the same `cache` share their steps.
        """
        return cls(
            Dockerfile(
                os.fspath(context),
                name,
                None if dockerfile is None else os.fspath(dockerfile),
                target,
                tuple(sorted((args or {}).items())),
                tuple(sorted((secrets or {}).items())),
                cache,
                egress,
            )
        )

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


def build(
    image: Image, runtime: str | None, cli: "Cli", keep_failed: bool = False
) -> str:
    """The digest of an image that holds every step, after running those that are missing.

    `capsid image build-steps` pulls the base if the project lacks it and keys
    each step by the one before it and its script.
    """
    import tempfile
    from pathlib import Path

    base = image.base
    if isinstance(base, Dockerfile):
        base = base.build(cli)
        if not image.steps:
            return base

    with tempfile.TemporaryDirectory() as directory:
        steps = Path(directory) / "steps.toml"
        steps.write_text("".join(map(_table, image.steps)), encoding="utf-8")
        built = cli.json(
            "image",
            "build-steps",
            "--base",
            base,
            "--steps",
            steps,
            *([] if runtime is None else ["--runtime", runtime]),
            *(["--keep-failed"] if keep_failed else []),
            timeout=BUILD_TIMEOUT * (len(image.steps) + 1),
        )
    return built["image"]


def _table(step: Step) -> str:
    """One `[[steps]]` table of the file `build-steps` reads."""
    table = {
        "run": step.script,
        "vcpus": step.cpus,
        "memory_mib": step.memory_mib,
        "writable_mib": step.writable_mib,
        "egress": step.egress,
        "timeout_ms": max(1, _milliseconds(step.timeout)),
    }
    if step.gpu is not None:
        table["gpu"] = step.gpu
    if step.secrets:
        table["secrets"] = dict(step.secrets)
    return "[[steps]]\n" + _document(table) + "\n"
