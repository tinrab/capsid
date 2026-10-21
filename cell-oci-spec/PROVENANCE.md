# Source provenance and maintenance

This crate replaces Cell's local patch of crates.io `oci-spec` 0.10.0. Its Rust
source baseline is youki-dev/oci-spec-rs commit
`733383459ddafca65fd054fe232954edb801e123`, supplied in the user's reference
checkout. The image vocabulary implementation and convenience vocabularies
derive from that crate. The original license is retained in [LICENSE](LICENSE).

The owned wire structs derive from pinned Open Container Initiative Go bindings
instead of carrying the upstream Rust builders, getters, defaults, and file I/O.
This allows field coverage to be checked against a separate implementation of
the standards. Checked-in generated Rust is normal first-party source. Building
Cell never runs the generator, accesses the reference checkout, or fetches specs.

## Selected standards

The immutable commits and SHA-256 of every retained standard source file are in
[sources.json](tests/spec/sources.json). The selected releases are Image 1.1.1,
Distribution 1.1.1, and Runtime 1.3.0. Those sources retain their original license
and copyright notices. The generator has no network access.

## Intentional corrections

- Platform fields use `os.version` and `os.features`. Existing Cell underscore
  aliases remain readable; emission uses only the standard spelling.
- The descriptor media type includes `.v1+json`.
- Digest validation is shared across descriptors, image diff IDs, and references.
  Tags use ASCII syntax. Reference constructors and Serde cannot bypass parsing.
- Required runtime and state fields do not receive fabricated defaults. Process
  user and POSIX IDs are conditional on the target platform, not always required
  as the Go struct's zero-value fields might suggest.
- Missing VM image format means `raw`, as defined by the written specification.
- Runtime `hwConfig` follows the written specification and schema. The pinned
  Go binding's `hwconfig` spelling is incorrect.
- VM I/O memory `firstMFN` and `nrMFNs`, and Windows CPU affinity `mask` and
  `group`, are required despite optional Go pointer fields.
- Linux memory-policy `nodes` is optional despite its Go binding. Modes that
  require no nodes and modes that require nodes receive distinct validation.
  Optional scheduler numbers retain their specified zero defaults. Block-device
  weight entries require a weight field without imposing cgroup-version limits.
  Seccomp errno values are rejected for actions that do not accept them.
- Final CPU affinity permits an empty value. Mount mapping pairing and other
  semantic checks apply through the explicit validation API after either decoding
  or editing. Serde alone intentionally checks shape and primitives.
- Unknown fields and extensible vocabulary values are retained. Caller support
  policies and cryptographic content verification remain separate.
- Registry error details are JSON values. Docker-compatible null tag lists
  normalize to empty lists.

The original pinned schema files remain byte-for-byte intact. The offline test
loader applies only the exact, reviewed edits in
[schema-corrections.json](tests/spec/schema-corrections.json): a malformed
uint32 reference and the Windows CPU-affinity schema's object/array mismatch.
Each correction asserts its original value before applying it.

## Coverage and compatibility

[coverage.json](tests/spec/coverage.json) records binding fields and their Rust
representation. [schema-coverage.json](tests/spec/schema-coverage.json) connects
85 schema objects to all-fields round-trip tests. Named time-offset entries use
the typed `Linux.time_offsets` map. This is a field audit, not proof of every
environment-dependent runtime requirement.

The former builder and file-helper tests are replaced by owned construction,
all-field round trips, duplicate-field rejection, schema checks, explicit
semantic validation, and parser properties. Existing image and valid runtime
fixtures are retained. The inherited Windows sample has a null required
`layerFolders`; it is retained as a malformed-input regression. New Windows,
FreeBSD, and VM cases test valid released formats independently of the host.

Cell's saved-resolution fixtures were verified using its previous dependency
before switching callers. Replay still verifies the original JSON bytes and
preserves the historical selection-policy distinction. Previously unrecorded
descriptor extensions do not invalidate otherwise identical receipts.

Public Rust APIs intentionally changed. `Config` is now `ImageConfig`; runtime
feature-report types live in `runtime::features`; VM names use `Vm`; shared
digest types live at the crate root. `Sha256Digest` uses a prefixed wire value
and an explicit `from_hex` constructor. Historical artifact manifests and Docker
catalog responses live in compatibility modules.

## Updating the owned implementation

Choose a released standard revision explicitly. Review the prose and model
changes, update the pinned sources and checksums, record binding/schema
disagreements, regenerate the models and field audits, and add regressions.
Run the feature matrix, workspace source checks, saved-state checks, and local
registry smoke tests. No automatic upstream Rust-crate update is required.
