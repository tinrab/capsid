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
    "runtime": {
        "LinuxCPU": "LinuxCpu",
        "LinuxIDMapping": "LinuxIdMapping",
        "LinuxIOPriority": "LinuxIoPriority",
        "POSIXRlimit": "PosixRlimit",
        "VM": "Vm",
        "VMImage": "VmImage",
        "VMKernel": "VmKernel",
        "VMHypervisor": "VmHypervisor",
        "CPUAffinity": "ExecCpuAffinity",
        "HWConfig": "HardwareConfig",
        "IOMems": "IoMemoryRange",
    },
    "features": {},
    "distribution": {},
}
# Overrides are tied to normative requirements, not implementation defaults.
REQUIRED = {
    ("features", "Features"): {"ociVersionMin", "ociVersionMax"},
    ("runtime", "IOMems"): {"firstMFN", "nrMFNs"},
    ("runtime", "WindowsCPUGroupAffinity"): {"mask", "group"},
}
OPTIONAL = {
    ("runtime", "Process"): {"user"},
    ("runtime", "User"): {"uid", "gid"},
    ("runtime", "LinuxDevice"): {"major", "minor"},
    ("runtime", "VMImage"): {"format"},
    ("runtime", "LinuxMemoryPolicy"): {"nodes"},
    ("distribution", "ErrorInfo"): {"message", "detail"},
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
    "final": "final_affinity",
    "ociVersion": "version",
    "imageLayoutVersion": "version",
    "vCPUs": "vcpus",
    "nrMFNs": "nr_mfns",
}
WIRE_OVERRIDES = {("runtime", "VM", "hwconfig"): "hwConfig"}
ALIASES = {"LinuxSeccompFlag": "LinuxSeccompFilterFlag"}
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
    "runtime": {
        "Spec",
        "State",
        "Mount",
        "Process",
        "Root",
        "Hook",
        "ExecCpuAffinity",
        "Linux",
        "LinuxIdMapping",
        "LinuxNamespace",
        "LinuxResources",
        "LinuxMemory",
        "LinuxCpu",
        "LinuxDevice",
        "LinuxDeviceCgroup",
        "LinuxSeccomp",
        "LinuxSeccompArg",
        "LinuxSyscall",
        "LinuxIoPriority",
        "VmHypervisor",
        "VmKernel",
        "VmImage",
        "FreeBSDDevice",
        "FreeBSDJail",
        "LinuxWeightDevice",
        "LinuxThrottleDevice",
        "LinuxHugepageLimit",
        "LinuxMemoryPolicy",
        "WindowsDevice",
        "PosixRlimit",
    },
    "features": {"Features"},
    "distribution": {"TagList", "RepositoryList", "ErrorResponse"},
}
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
    return RENAMES[group].get(name, ALIASES.get(name, name))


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
                    wire = WIRE_OVERRIDES.get((group, name, wire), wire)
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
    if group == "distribution" and model == "ErrorInfo" and wire == "detail":
        return "serde_json::Value"
    if group == "distribution" and model == "ErrorInfo" and wire == "code":
        return "ErrorCode"
    if (
        group == "runtime"
        and model in {"LinuxDevice", "LinuxDeviceCgroup"}
        and wire == "type"
    ):
        return "LinuxDeviceType"
    if group == "runtime" and model == "POSIXRlimit" and wire == "type":
        return "PosixRlimitType"
    if group == "runtime" and model == "Box" and wire in {"height", "width"}:
        return "u32"
    if go == "[]byte":
        return "String"  # Go encodes []byte as RFC 4648 base64 in JSON.
    if go.startswith("[]"):
        return f"Vec<{rust_type(group, go[2:], model, wire)}>"
    if go.startswith("map[string]"):
        return f"std::collections::BTreeMap<String, {rust_type(group, go[len('map[string]') :], model, wire)}>"
    return SCALARS.get(go, rust_name(group, go))


def generate(group, models, aliases):
    lines = [
        "// Derived from pinned OCI sources; see PROVENANCE.md.",
        "// @generated by tools/generate_models.py. Edit validation in handwritten modules.",
        "use serde::{Deserialize, Serialize};",
        "use crate::{Validate, ValidationError};",
    ]
    if group != "features":
        lines.append("use super::*;")
    else:
        lines.append("use super::validate_features;")
    coverage = {}
    for go_name, fields in models.items():
        if go_name == "Versioned":
            continue
        name = rust_name(group, go_name)
        for field in fields:
            if field["wire"] in REQUIRED.get((group, go_name), set()):
                field["optional"] = False
            if field["wire"] in OPTIONAL.get((group, go_name), set()):
                field["optional"] = True
        default = ", Default" if all(f["optional"] for f in fields) else ""
        lines += [
            f"/// OCI {group} {go_name} data. Call `validate()` after editing.",
            f"#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize{default})]",
            f"pub struct {name} {{",
        ]
        for field in fields:
            typ = rust_type(group, field["go"], go_name, field["wire"])
            optional = field["optional"]
            field["rust_type"] = f"Option<{typ}>" if optional else typ
            for doc in field["docs"] or [field["wire"] + " field."]:
                doc = re.sub(r"<([A-Za-z0-9_-]+)>", r"&lt;\1&gt;", doc)
                doc = re.sub(
                    r"(?<![<(])\bhttps?://[^\s<>]+",
                    lambda match: "<" + match[0] + ">",
                    doc,
                )
                lines.append("    /// " + doc)
            attrs = [f'rename = "{field["wire"]}"']
            if optional:
                attrs += ["default", 'skip_serializing_if = "Option::is_none"']
            if group == "image" and field["wire"] in {"os.version", "os.features"}:
                attrs += [f'alias = "{field["wire"].replace(".", "_")}"']
            if (
                group == "distribution"
                and go_name == "TagList"
                and field["wire"] == "tags"
            ):
                attrs += ['deserialize_with = "crate::json::null_vec"']
            lines += ["    #[serde(" + ", ".join(attrs) + ")]"]
            lines += [f"    pub {field['name']}: {field['rust_type']},"]
        lines += [
            "    /// Unrecognized properties, retained when re-encoding.",
            "    #[serde(flatten, default)]",
            "    pub extensions: crate::Extensions,",
            "}",
            f"impl Validate for {name} {{",
            "    fn validate(&self) -> Result<(), ValidationError> {",
        ]
        names = ", ".join(json.dumps(f["wire"]) for f in fields)
        aliases_wire = [
            f["wire"].replace(".", "_")
            for f in fields
            if group == "image" and f["wire"] in {"os.features", "os.version"}
        ]
        names += "".join(", " + json.dumps(n) for n in aliases_wire)
        lines += [
            f"        crate::validation::extensions(&self.extensions, &[{names}])?;"
        ]
        for field in fields:
            lines.append(
                f'        self.{field["name"]}.validate().map_err(|error| error.at("{field["wire"]}"))?;'
            )
        lines += [
            f"        validate_{snake(name)}(self)"
            if name in HOOKS[group]
            else "        Ok(())",
            "    }",
            "}",
            "",
        ]
        coverage[name] = fields
    return "\n".join(lines), coverage, aliases


def vocabularies(aliases):
    source = (
        (SPEC / "runtime-spec/specs-go/config.go").read_text()
        + "\n"
        + (SPEC / "runtime-spec/specs-go/state.go").read_text()
    )
    lines = []
    for alias in aliases:
        name = rust_name("runtime", alias)
        values = re.findall(r"^\s*(\w+)\s+" + alias + r'\s*=\s*"([^"]+)"', source, re.M)
        variants = {}
        for _, value in values:
            variant = "".join(
                x[0].upper() + x[1:].lower() for x in re.findall("[A-Za-z0-9]+", value)
            )
            if not variant or variant[0].isdigit():
                variant = "Value" + variant
            variants[value] = variant
        lines += [
            "crate::string_enum! {",
            f"    /// OCI runtime {alias} vocabulary.",
            f"    {name} {{",
            *[
                f"        {variant} => {json.dumps(value)},"
                for value, variant in variants.items()
            ],
            "    }",
            "}",
        ]
    return "\n".join(lines) + "\n"


def fixtures(manifest):
    def build(group, name, stack=()):
        result = {}
        for field in manifest[group]["models"][name]:
            result[field["wire"]] = value(
                group,
                field["go"].removeprefix("*"),
                field["wire"],
                name,
                (*stack, name),
            )
        result["x-cell-test-extension"] = {"nested": [1, True, "retained"]}
        return result

    def value(group, go, wire, name, stack):
        if wire == "schemaVersion":
            return 2
        if wire == "size" and name == "Descriptor":
            return 0
        if wire in {"weight", "leafWeight"}:
            return 100
        if wire == "data" and name == "Descriptor":
            return ""
        if wire == "imageLayoutVersion":
            return "1.0.0"
        if wire in {"ociVersion", "ociVersionMin", "ociVersionMax"}:
            return "1.3.0"
        if wire in {"created", "Created"}:
            return "2026-10-21T00:00:00Z"
        if group == "features":
            tokens = {
                "capabilities": "CAP_CHOWN",
                "namespaces": "mount",
                "actions": "SCMP_ACT_ALLOW",
                "operators": "SCMP_CMP_EQ",
                "archs": "SCMP_ARCH_X86_64",
                "knownFlags": "SECCOMP_FILTER_FLAG_TSYNC",
                "supportedFlags": "SECCOMP_FILTER_FLAG_TSYNC",
            }
            if go == "string" and wire in tokens:
                return tokens[wire]
        if go == "[]byte":
            return ""
        if go.startswith("[]"):
            return [value(group, go[2:], wire, name, stack)]
        if go.startswith("map[string]"):
            return {
                "monotonic" if wire == "timeOffsets" else "example": value(
                    group, go[len("map[string]") :], wire, name, stack
                )
            }
        if go == "struct{}":
            return {}
        if go == "interface{}":
            return {"preserved": True}
        if go == "digest.Digest":
            return "sha256:" + "a" * 64
        if go == "bool":
            return False
        if go in SCALARS and go not in {"string", "time.Time"}:
            return 1
        if go == "time.Time":
            return "2026-10-21T00:00:00Z"
        model = rust_name(group, go)
        if model in manifest[group]["models"]:
            if model in stack:
                raise ValueError("recursive fixture " + model)
            return build(group, model, stack)
        if group == "runtime" and go in manifest[group]["aliases"]:
            if go == "LinuxSeccompAction":
                return "SCMP_ACT_ERRNO"
            if go == "MemoryPolicyModeType":
                return "MPOL_BIND"
            if wire in {"host", "vnet"}:
                return "inherit"
            source = (
                (SPEC / "runtime-spec/specs-go/config.go").read_text()
                + "\n"
                + (SPEC / "runtime-spec/specs-go/state.go").read_text()
            )
            found = re.search(r"\b" + go + r'\s*=\s*"([^"]+)"', source)
            return found[1] if found else "extension"
        if wire == "architecture":
            return "amd64"
        if wire == "os":
            return "linux"
        if wire == "mediaType" and name == "ImageManifest":
            return "application/vnd.oci.image.manifest.v1+json"
        if wire == "mediaType" and name == "ImageIndex":
            return "application/vnd.oci.image.index.v1+json"
        if wire in {"mediaType", "artifactType"}:
            return "application/vnd.oci.image.config.v1+json"
        if wire in {"type"}:
            return (
                "layers"
                if name == "RootFs"
                else ("RLIMIT_NOFILE" if name == "PosixRlimit" else "c")
            )
        if wire == "idType":
            return "class"
        if wire == "rootfsPropagation":
            return "private"
        if wire == "memBwSchema":
            return "MB:0=100"
        if wire == "l3CacheSchema":
            return "L3:0=fff"
        if wire == "code":
            return "MANIFEST_UNKNOWN"
        if wire in {"cpus", "mems", "nodes", "initial", "final"}:
            return "0"
        if wire == "format":
            return "raw"
        if wire in {"access"}:
            return "rwm"
        if wire in {"env", "Env"}:
            return "KEY=value"
        if wire == "pagesize" or wire == "pageSize":
            return "2MB"
        if wire in {
            "path",
            "cwd",
            "bundle",
            "destination",
            "listenerPath",
            "initrd",
            "workingDir",
            "WorkingDir",
        }:
            return "null" if name == "FreeBSDDevice" else "/example"
        if wire in {"os.version"}:
            return "6.1"
        if wire == "urls":
            return "https://example.invalid/blob"
        if wire in {"name"}:
            return "example"
        return "example"

    return {
        group: {name: build(group, name) for name in info["models"]}
        for group, info in manifest.items()
    }


def schema_coverage(manifest):
    """Connect each schema object to an all-fields round-trip test.

    A schema object may describe a subset of a model or a map with named keys.
    This checks field coverage, not equivalence of every prose constraint.
    """
    rows = []
    for repository, groups in [
        ("image-spec", ["image"]),
        ("runtime-spec", ["runtime", "features"]),
    ]:
        models = {
            group + "::" + name: {field["wire"] for field in fields}
            for group in groups
            for name, fields in manifest[group]["models"].items()
        }

        def visit(value, pointer, file):
            if isinstance(value, dict):
                properties = value.get("properties")
                if isinstance(properties, dict) and properties:
                    fields = set(properties)
                    candidates = [
                        model for model, known in models.items() if fields <= known
                    ]
                    if candidates:
                        model = min(candidates, key=lambda model: len(models[model]))
                    elif fields == {"monotonic", "boottime"}:
                        model = "runtime::Linux"
                    else:
                        raise ValueError((repository, file, pointer, sorted(fields)))
                    group, name = model.split("::")
                    rows.append(
                        {
                            "schema": repository + "/schema/" + file,
                            "pointer": pointer,
                            "fields": sorted(fields),
                            "model": model,
                            "test": group + "_" + snake(name) + "_all_fields",
                        }
                    )
                for key, child in value.items():
                    visit(
                        child,
                        pointer + "/" + key.replace("~", "~0").replace("/", "~1"),
                        file,
                    )
            elif isinstance(value, list):
                for index, child in enumerate(value):
                    visit(child, pointer + "/" + str(index), file)

        for path in sorted((SPEC / repository / "schema").glob("*.json")):
            visit(json.loads(path.read_text()), "", path.name)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    groups = {
        "image": sorted((SPEC / "image-spec/specs-go/v1").glob("*.go")),
        "runtime": [
            SPEC / "runtime-spec/specs-go/config.go",
            SPEC / "runtime-spec/specs-go/state.go",
        ],
        "features": [SPEC / "runtime-spec/specs-go/features/features.go"],
        "distribution": sorted((SPEC / "distribution-spec/specs-go/v1").glob("*.go")),
    }
    manifest = {}
    failed = []
    outputs = {}
    for group, paths in groups.items():
        models, aliases = read_group(group, paths)
        content, coverage, aliases = generate(group, models, aliases)
        destination = (
            ROOT
            / "src"
            / ("runtime/features" if group == "features" else group)
            / "models.rs"
        )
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
    outputs[ROOT / "src/runtime/vocabulary.rs"] = subprocess.run(
        ["rustfmt", "--edition", "2024"],
        input=vocabularies(manifest["runtime"]["aliases"]),
        text=True,
        capture_output=True,
        check=True,
    ).stdout
    outputs[ROOT / "tests/spec/coverage.json"] = (
        json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    )
    outputs[ROOT / "tests/spec/schema-coverage.json"] = (
        json.dumps(schema_coverage(manifest), indent=2, sort_keys=True) + "\n"
    )
    outputs[ROOT / "tests/wire-cases.json"] = (
        json.dumps(fixtures(manifest), indent=2, sort_keys=True) + "\n"
    )
    tests = [
        "//! All standard binding fields must survive an owned-model round trip.",
        "// @generated by tools/generate_models.py.",
        "#![allow(clippy::unwrap_used)]",
        '#![cfg(any(feature="image",feature="runtime",feature="distribution"))]',
        "use cell_oci_spec::{Validate,json};",
        "use serde_json::Value;",
    ]
    for group, info in manifest.items():
        module = "runtime::features" if group == "features" else group
        feature = "runtime" if group == "features" else group
        for name in info["models"]:
            module_name = "distribution::legacy" if name == "RepositoryList" else module
            tests += [
                f'#[cfg(feature="{feature}")]',
                "#[test]",
                f"fn {group}_{snake(name)}_all_fields() {{",
                '    let cases:Value=serde_json::from_str(include_str!("wire-cases.json")).unwrap();',
                f'    let case=&cases["{group}"]["{name}"];',
                f"    let decoded:cell_oci_spec::{module_name}::{name}=serde_json::from_value(case.clone()).unwrap();",
                "    decoded.validate().unwrap();",
                "    assert_eq!(serde_json::to_value(&decoded).unwrap(),*case);",
                "    let encoded=json::to_vec(&decoded).unwrap();",
                f"    let _:cell_oci_spec::{module_name}::{name}=json::from_slice(&encoded).unwrap();",
                '    let (key,value)=case.as_object().unwrap().iter().find(|(k,_)|!k.starts_with("x-")).unwrap();',
                '    let duplicated=format!("{{{}:{},{}",serde_json::to_string(key).unwrap(),value,&String::from_utf8(encoded).unwrap()[1..]);',
                f"    assert!(json::from_slice::<cell_oci_spec::{module_name}::{name}>(duplicated.as_bytes()).is_err());",
                "}",
            ]
    outputs[ROOT / "tests/generated_wire.rs"] = subprocess.run(
        ["rustfmt", "--edition", "2024"],
        input="\n".join(tests),
        text=True,
        capture_output=True,
        check=True,
    ).stdout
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
