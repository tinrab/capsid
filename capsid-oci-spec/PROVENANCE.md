# Source provenance and maintenance

This crate replaces Capsid's local patch of crates.io `oci-spec` 0.10.0. Its Rust
source baseline is youki-dev/oci-spec-rs commit
`733383459ddafca65fd054fe232954edb801e123`, taken from a local reference
checkout. The image vocabulary implementation and convenience vocabularies
derive from that crate. The original license is retained in [LICENSE](LICENSE).

The owned wire structs derive from pinned Open Container Initiative Go bindings
instead of carrying the upstream Rust builders, getters, defaults, and file I/O.
This allows field coverage to be checked against a separate implementation of
the standards. Checked-in generated Rust is normal first-party source. Building
Capsid never runs the generator, accesses the reference checkout, or fetches specs.

## Selected standards

The immutable commits and SHA-256 of every retained standard source file are in
[sources.json](tests/spec/sources.json). The selected releases are Image 1.1.1
and Distribution 1.1.1. Those sources retain their original license and
copyright notices. The generator has no network access.
The pinned Runtime 1.3.0 sources remain in `tests/spec/runtime-spec`, but the
crate no longer generates runtime models because no Capsid component uses them.

## Intentional corrections

- Platform fields use only the standard `os.version` and `os.features`
  spellings. Underscore spellings are unknown properties kept in `extensions`.
- The descriptor media type includes `.v1+json`.
- Digest validation is shared across descriptors, image diff IDs, and references.
  Tags use ASCII syntax. Reference constructors and Serde cannot bypass parsing.
- Unknown fields and extensible vocabulary values are retained. Caller support
  policies and cryptographic content verification remain separate.
- `MediaType` also names the Docker schema 2 manifest, manifest list,
  configuration, and gzip layer types that registries still serve.
- Registry error details are JSON values. Docker-compatible null tag lists
  normalize to empty lists.

The original pinned schema files remain byte-for-byte intact. The offline test
loader applies only the exact, reviewed edits in
[schema-corrections.json](tests/spec/schema-corrections.json), and each
correction asserts its original value before applying it.

## Coverage

[coverage.json](tests/spec/coverage.json) records binding fields and their Rust
representation. [schema-coverage.json](tests/spec/schema-coverage.json) connects
10 image schema objects to all-fields round-trip tests. This is a field audit,
not proof of every prose requirement.

The former builder and file-helper tests are replaced by owned construction,
all-field round trips, duplicate-field rejection, schema checks, explicit
semantic validation, and parser properties. The inherited image fixtures are
retained.

Public Rust APIs intentionally changed. `Config` is now `ImageConfig`, shared
digest types live at the crate root, and string vocabularies such as
`MediaType`, `Os`, and `Arch` share one implementation that parses, validates,
and keeps unknown values in `Other`. The Docker catalog response
(`RepositoryList`) is not generated.

## Updating the owned implementation

Choose a released standard revision explicitly. Review the prose and model
changes, update the pinned sources and checksums, record binding/schema
disagreements, regenerate the models and field audits, and add regressions.
Run the feature matrix, workspace source checks, and local registry smoke tests.
No automatic upstream Rust-crate update is required.

## Regenerating

```sh
uv run --no-project --python 3.13 python capsid-oci-spec/tools/generate_models.py
uv run --no-project --python 3.13 python capsid-oci-spec/tools/check.py --offline
```

`generate_models.py --check` reports drift without writing files, and `check.py` runs the tests under every feature combination.
