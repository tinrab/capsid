#!/usr/bin/env python3
"""Generate owned wire models from the checked-in, pinned OCI Go bindings.

The standard's prose overrides Go optionality where recorded below. This tool
never fetches source. --check verifies generated files without changing them.
Handwritten parsing, constructors, and validation live outside models.rs.
"""

import argparse
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "tests/spec"
RENAMES = {
    "image": {
        "Image": "ImageConfiguration",
        "RootFS": "RootFs",
        "ImageLayout": "OciLayout",
        "Manifest": "ImageManifest",
        "Index": "ImageIndex",
    },
}
# Overrides are tied to normative requirements, not implementation defaults.
OPTIONAL = {
    ("image", "Descriptor"): {
        "urls",
        "annotations",
        "data",
        "platform",
        "artifactType",
    },
}
FIELD_NAMES = {
    "type": "kind",
    "imageLayoutVersion": "version",
}
HOOKS = {
    "image": {
        "Descriptor",
        "ImageConfiguration",
        "RootFs",
        "ImageIndex",
        "ImageManifest",
        "OciLayout",
        "History",
    },
}
# Versioned is embedded into the manifest models; RepositoryList is the Docker
# catalog response, which no Capsid code reads.
SKIPPED = {"Versioned", "RepositoryList"}
SCALARS = {
    "string": "String",
    "bool": "bool",
    "int": "i64",
    "int32": "i32",
    "int64": "i64",
    "uint": "u64",
    "uint16": "u16",
    "uint32": "u32",
    "uint64": "u64",
    "byte": "u8",
    "os.FileMode": "u32",
    "time.Time": "String",
    "digest.Digest": "crate::Digest",
    "interface{}": "serde_json::Value",
    "struct{}": "crate::EmptyObject",
}


def snake(value):
    value = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", value)
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", value).lower()


def rust_name(group, name):
    return RENAMES[group].get(name, name)


def read_group(group, paths):
    models, aliases = {}, {}
    for path in paths:
        source = path.read_text()
        for match in re.finditer(
            r"^type (\w+) struct \{\n(.*?)^\}", source, re.M | re.S
        ):
            name, body = match.groups()
            fields, docs = [], []
            for line in body.splitlines():
                line = line.strip()
                if not line:
                    continue
                if line.startswith("//"):
                    docs.append(line[2:].strip())
                    continue
                tagged = re.fullmatch(r"(\w+)\s+(.+?)\s+`([^`]+)`(?:\s*//.*)?", line)
                if tagged:
                    go_name, typ, tags = tagged.groups()
                    tag = re.search(r'json:"([^"]+)"', tags)
                    if tag is None:
                        raise ValueError((path, line))
                    wire, *options = tag[1].split(",")
                    if wire == "-":
                        continue
                    fields.append(
                        {
                            "name": FIELD_NAMES.get(
                                wire, snake(wire.replace(".", "_"))
                            ),
                            "wire": wire,
                            "go": typ,
                            "optional": "omitempty" in options or typ.startswith("*"),
                            "docs": docs,
                            "source": str(path.relative_to(SPEC)),
                        }
                    )
                elif re.fullmatch(r"[\w.]+(?:\s+`[^`]+`)?", line):
                    fields.append({"embed": line.split()[0].split(".")[-1]})
                else:
                    raise ValueError((path, name, line))
                docs = []
            models[name] = fields
        for name, base in re.findall(
            r"^type (\w+) (string|int|uint32)\s*$", source, re.M
        ):
            aliases[name] = base

    def expand(name, stack=()):
        if name in stack:
            raise ValueError("recursive embedding")
        output = []
        for field in models[name]:
            if "embed" in field:
                embedded = field["embed"]
                if embedded == "Versioned":
                    output.append(
                        {
                            "name": "schema_version",
                            "wire": "schemaVersion",
                            "go": "uint32",
                            "optional": False,
                            "docs": ["Document schema version, which must be 2."],
                            "source": "image-spec/specs-go/versioned.go",
                        }
                    )
                else:
                    output.extend(expand(embedded, (*stack, name)))
            else:
                output.append(dict(field))
        return output

    return {name: expand(name) for name in models}, aliases


def rust_type(group, go, model, wire):
    go = go.removeprefix("*")
    if group == "image" and model == "Descriptor" and wire == "size":
        return "crate::DescriptorSize"
    if (
        group == "image"
        and wire == "mediaType"
        or group == "image"
        and wire == "artifactType"
    ):
        return "MediaType"
    if group == "image" and wire == "architecture":
        return "Arch"
    if group == "image" and wire == "os":
        return "Os"
    if go == "[]byte":
        return "String"  # Go encodes []byte as RFC 4648 base64 in JSON.
    if go.startswith("[]"):
        return f"Vec<{rust_type(group, go[2:], model, wire)}>"
    if go.startswith("map[string]"):
        return f"std::collections::BTreeMap<String, {rust_type(group, go[len('map[string]') :], model, wire)}>"
    return SCALARS.get(go, rust_name(group, go))


# Coverage records qualified types; the models import them instead.
def imported(typ):
    return typ.replace("std::collections::", "").replace("crate::", "")


# Names the generated models take from the crate root and the group's module.
CRATE_NAMES = {"DescriptorSize", "Digest", "EmptyObject"}
GROUP_NAMES = {"Arch", "MediaType", "Os"}


def imports(group, body, hooks):
    words = set(re.findall(r"\b\w+\b", body))
    crate = sorted(
        (CRATE_NAMES & words) | {"Extensions", "Validate", "ValidationError"}
    )
    local = sorted((GROUP_NAMES & words) | set(hooks))
    lines = []
    if "BTreeMap" in words:
        lines += ["use std::collections::BTreeMap;", ""]
    lines += ["use serde::{Deserialize, Serialize};", ""]
    items = [*crate, "validation::extensions"]
    if local:
        items.append(f"{group}::{{{', '.join(local)}}}")
    lines.append(f"use crate::{{{', '.join(items)}}};")
    return lines


def generate(group, models, aliases):
    header = [
        "// Derived from the pinned OCI sources in tests/spec.",
        "// @generated by tools/generate_models.py. Edit validation in handwritten modules.",
    ]
    lines = []
    hooks = []
    coverage = {}
    for go_name, fields in models.items():
        if go_name in SKIPPED:
            continue
        name = rust_name(group, go_name)
        for field in fields:
            if field["wire"] in OPTIONAL.get((group, go_name), set()):
                field["optional"] = True
        default = ", Default" if all(f["optional"] for f in fields) else ""
        lines += [
            "",
            f"#[derive(Debug, Clone{default}, PartialEq, Eq, Serialize, Deserialize)]",
            f"pub struct {name} {{",
        ]
        for field in fields:
            typ = rust_type(group, field["go"], go_name, field["wire"])
            optional = field["optional"]
            field["rust_type"] = f"Option<{typ}>" if optional else typ
            lines.append("")
            attrs = [f'rename = "{field["wire"]}"']
            if optional:
                attrs += ["default", 'skip_serializing_if = "Option::is_none"']
            lines += ["    #[serde(" + ", ".join(attrs) + ")]"]
            lines += [f"    pub {field['name']}: {imported(field['rust_type'])},"]
        lines += [
            "",
            "    #[serde(flatten, default)]",
            "    pub extensions: Extensions,",
            "}",
            "",
            f"impl Validate for {name} {{",
            "    fn validate(&self) -> Result<(), ValidationError> {",
        ]
        names = ", ".join(json.dumps(f["wire"]) for f in fields)
        lines += [f"        extensions(&self.extensions, &[{names}])?;"]
        for field in fields:
            lines.append(
                f'        self.{field["name"]}.validate().map_err(|error| error.at("{field["wire"]}"))?;'
            )
        if name in HOOKS[group]:
            hooks.append(f"validate_{snake(name)}")
        lines += [
            f"        validate_{snake(name)}(self)"
            if name in HOOKS[group]
            else "        Ok(())",
            "    }",
            "}",
            "",
        ]
        coverage[name] = fields
    body = "\n".join(lines)
    content = "\n".join([*header, *imports(group, body, hooks), body])
    return content, coverage, aliases


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    groups = {
        "image": sorted((SPEC / "image-spec/specs-go/v1").glob("*.go")),
    }
    manifest = {}
    failed = []
    outputs = {}
    for group, paths in groups.items():
        models, aliases = read_group(group, paths)
        content, coverage, aliases = generate(group, models, aliases)
        destination = ROOT / "src" / group / "models.rs"
        # Formatting is part of the deterministic output, using the host toolchain.
        content = subprocess.run(
            ["rustfmt", "--edition", "2024"],
            input=content,
            text=True,
            capture_output=True,
            check=True,
        ).stdout
        outputs[destination] = content
        manifest[group] = {"models": coverage, "aliases": aliases}
    outputs[ROOT / "tests/spec/coverage.json"] = (
        json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    )
    for destination, content in outputs.items():
        if args.check:
            if not destination.exists() or destination.read_text() != content:
                failed.append(str(destination.relative_to(ROOT)))
        else:
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text(content)
    if failed:
        raise SystemExit("stale generated OCI models: " + ", ".join(failed))


if __name__ == "__main__":
    main()
