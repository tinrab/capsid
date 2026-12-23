"""Workload manifests from the records that suites describe them with."""

import json
import re


def key(name):
    return name if re.fullmatch(r"[\w-]+", name, re.ASCII) else json.dumps(name)


def toml(value):
    if isinstance(value, dict):
        fields = (f"{key(name)} = {toml(field)}" for name, field in value.items())
        return "{ " + ", ".join(fields) + " }"
    if isinstance(value, list | tuple):
        return "[" + ", ".join(map(toml, value)) + "]"
    # TOML has JSON's strings but not its escapes of surrogates.
    return json.dumps(value, ensure_ascii=False)


def write_manifest(directory, spec):
    """Write `spec` to `NAME.toml` in `directory`, by its name, and return the path."""
    path = directory / f"{spec['name']}.toml"
    fields = (
        f"{key(name)} = {toml(value)}\n"
        for name, value in spec.items()
        if value is not None
    )
    path.write_text("".join(fields))
    return path
