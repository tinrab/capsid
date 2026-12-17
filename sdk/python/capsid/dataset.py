"""Datasets: files with numbered versions that many sandboxes read."""

import os
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from capsid.host import Cli


class Dataset:
    """A dataset of the project, at its newest version unless `version` names one.

    `datasets={"/models": capsid.Dataset("weights")}` mounts it in the sandboxes
    of a function, which keeps the version that was the newest at the deploy.
    """

    def __init__(
        self, name: str, version: int | None = None, *, cli: "Cli | None" = None
    ) -> None:
        self.name = name
        self.version = version
        self._cli = cli

    def __repr__(self) -> str:
        return f"Dataset({str(self)!r})"

    def __str__(self) -> str:
        return self.name if self.version is None else f"{self.name}:{self.version}"

    def new(self) -> str:
        """Mounts an empty directory that becomes the next version.

        It is published when the sandbox ends well, so it suits a function
        without `reuse`: one call writes one version.
        """
        return f"{self.name}:new"

    def put(self, directory: str | os.PathLike[str]) -> dict[str, Any]:
        """Upload a directory as the next version, and return what `inspect` shows."""
        return self._host.json("dataset", "put", self.name, os.fspath(directory))

    def create(self) -> "Dataset":
        """Make the dataset, unless it is there."""
        from capsid.errors import NotFound

        try:
            self.inspect()
        except NotFound:
            self._host.json("dataset", "create", self.name)
        return self

    def inspect(self) -> dict[str, Any]:
        return self._host.json("dataset", "inspect", self.name)

    @property
    def _host(self) -> "Cli":
        from capsid.host import Cli

        return self._cli or Cli.default()


def mounts(datasets):
    """The `datasets` of a launch, from a mapping of targets to datasets."""
    described = []
    for target, dataset in sorted(datasets.items()):
        name, _, version = str(dataset).partition(":")
        mount: dict[str, Any] = {"dataset": name, "target": target}
        if version:
            mount["version"] = int(version) if version.isdigit() else version
        described.append(mount)
    return described
