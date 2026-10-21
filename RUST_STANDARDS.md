# Rust standards for Cell

Follow these standards when writing or reviewing first-party Rust in this
repository, including tests and guest programs. Keep changes focused on the
requested behavior. Explain a necessary exception beside the affected code.

## Development commands

Use the host Rust toolchain with Rustfmt and Clippy installed. The workspace uses
edition 2024 and declares Rust 1.98 as its minimum version in [Cargo.toml](Cargo.toml).
[flake.nix](flake.nix) supplies native dependencies, Firecracker, and guest build
tools. Keep Rust on the host. Run Python tools through `uv`.

Enter `nix develop`, or use the same environment through direnv. Use the recipes
in [justfile](justfile) as the development command entry points:

| Command | Purpose |
| --- | --- |
| `just` | List available recipes. |
| `just format` | Format workspace Rust and project Python sources. |
| `just format-check` | Check Rust and Python formatting without changing files. |
| `just lint` | Check formatting, version metadata, documentation links, Python lint, and workspace Clippy across all targets and features. Treat Clippy warnings as errors. |
| `just check` | Type-check all workspace targets and features with the lockfile. |
| `just build` | Build the workspace with normal features and the lockfile. |
| `just build --release` | Build the workspace in release mode. |
| `just test` | Run workspace tests and doctests with all features and the lockfile. |
| `just test private_network` | Run Rust tests matching a filter. |
| `just run --help` | Run the `cell-cli` package's `cell` executable. |
| `just verify` | Run the full source tier, including the OCI feature matrix, Python tests, Clippy, workspace tests, and a normal CLI build. |
| `just test-network ARCHIVE REPORT_DIR` | Run networking qualification using an existing regression archive and a fresh report directory. |

`build`, `test`, and `run` accept additional arguments. Invoke these variadic
recipes separately so that a following recipe name does not become an argument.

[scripts/dev.py](scripts/dev.py) defines the fast and source check tiers used by
the recipes. Update that runner when changing tier coverage. Keep this document
aligned with the recipes instead of introducing a second set of check commands.
See [development and verification](docs/development.md) for runtime prerequisites
and individual acceptance drivers.

## Lint policy

The root [Cargo.toml](Cargo.toml) defines the shared lint baseline:

- `unsafe_code = "deny"`.
- `missing_docs = "warn"`.
- `clippy::unwrap_used = "warn"`.
- `clippy::expect_used = "warn"`.

Workspace members inherit this policy through `[lints] workspace = true`.
`just lint` applies warning denial to every workspace target and feature,
including test code. Fix diagnostics before considering an exemption.

Use the smallest applicable lint exemption and explain why it is needed.
Prefer `#[expect(..., reason = "...")]` when a diagnostic is expected to remain.
Use `#[allow(..., reason = "...")]` only when the diagnostic can legitimately
vary. Do not add broad warning exemptions or enable entire Clippy restriction,
pedantic, or nursery groups as part of an unrelated change.

## Crate and module boundaries

Keep responsibilities in the existing workspace packages:

| Package | Responsibility |
| --- | --- |
| `cell-cli` | CLI parsing, output, executable entry points, and startup wiring. |
| `cell` | Host control API, persistence, reconciliation, workers, supervision, storage, networking, and cluster coordination. |
| `cell-protocol` | Bounded, versioned messages shared by the host and guests. |
| `cell-agent` | Guest PID 1, application lifecycle, readiness, and guest operations. |
| `cell-builder` | Guest-side OCI materialization. |
| `cell-image` | OCI content identities and image validation shared by the host and builder. |
| `cell-registry` | Bounded registry acquisition, without layer extraction. |
| `cell-files` | Bounded file snapshots and descriptor-rooted file publication. |
| `cell-oci-spec` | Cell-owned OCI image, distribution, and runtime data models. |

Keep substantive behavior out of CLI argument handling. Put shared host and guest
contracts in `cell-protocol` rather than duplicating their definitions.
Preserve existing Linux conditional-compilation boundaries.

Organize modules around the state or operation they own. Use the existing
`feature.rs` and `feature/child.rs` layout. Keep small private helpers near their
callers. Introduce a crate, trait, or shared abstraction when it establishes a
useful boundary or removes real duplication.

Keep items private by default. Broaden visibility only as far as callers need.
Do not add public exports for test access. When replacing an internal API,
migrate its callers and remove the old API in the same change.

`cell-oci-spec` is maintained here. Follow its [crate guidance](cell-oci-spec/README.md)
for wire models, validation, generated coverage, and pinned specification fixtures.
Treat `thirdparty/` as reference material unless a task explicitly concerns it.

## Code style and ownership

Let `just format` handle mechanical layout. Match the surrounding module's
imports and item organization. Prefer explicit imports. Existing split modules
may use `super::*` when their parent defines the shared implementation context.
Do not introduce a project-wide prelude or reorganize imports throughout unrelated
files.

Use names that describe the domain and make units clear. Prefer early returns
and exhaustive matches to deeply nested control flow. Keep mutations close to
where they are used. Use iterators when the transformation is easier to read,
and ordinary loops when sequencing or early exits matter.

Borrow values when ownership transfer is unnecessary. Accept `&str`, slices, and
`&Path` for borrowed inputs. Clone when a value needs an independent owner, such
as a spawned task. Use `Arc` for shared ownership with a clear lifetime.
Avoid cloning to conceal an unclear ownership boundary.

Use existing identity types such as `InstanceId`, `AttemptId`, and `NodeId`.
Represent lifecycle alternatives with enums rather than combinations of flags.
Use checked conversions and arithmetic for external lengths, offsets, and resource
limits. Keep paths as `Path` or `PathBuf` until a boundary requires another form.
Use `Duration` for elapsed time and explicit unit names for serialized timestamps.

Document public contracts, failure conditions, and side effects. Comments should
explain an invariant, a compatibility constraint, or why an operation is safe.
Avoid comments that repeat the next statement and speculative extension points.

## Validation and errors

Validate at CLI, configuration, API, protocol, persistence, and guest boundaries.
Convert external data into domain types before using it internally. Keep
validation with the component that owns the invariant. For editable OCI wire
models, use the crate's semantic validation entry points when ingesting data.

Use the module's established typed errors, including `thiserror` enums, when
callers distinguish failure cases. Use `io::Result` for existing I/O interfaces.
Preserve error sources and actionable categories across HTTP and SSH using the
existing [boundary error types](cell/src/error.rs). Add operation or resource
context without exposing credentials or secret values.

Propagate errors with `?`. Do not replace a failed read, decode, or authorization
check with a successful default unless the contract explicitly permits absence
or fallback. Avoid `unwrap`, `expect`, `panic!`, and unfinished stubs in runtime
paths. Result-returning tests can use `?` for setup failures and assertions for
the behavior under test. Keep error reporting at the layer responsible for
returning the response or deciding recovery.

## State, retries, and compatibility

Preserve the separation between controller intent, worker acceptance, supervisor
observations, and guest results. A requested transition does not prove that the
operation completed. Keep uncertain outcomes explicit.

Make mutations safe to retry with the same request identity. Replayed receipts
must describe the same accepted operation. Preserve tombstones, attempt ownership,
and cleanup evidence until the relevant lifecycle permits collection.

Change persistent formats and wire protocols deliberately. Update their version
constants, migration logic, and compatibility tests together. Use the existing
version metadata checks through `just lint`. Define unknown-field and default
behavior per protocol or format. OCI extension handling and strict control
messages have different compatibility requirements.

Check current instance, attempt, worker, session, and epoch ownership where those
identities authorize an operation. A cached route or a PID alone does not prove
current authority. Preserve the host boot and process-start identity checks used
by supervision and cleanup.

## Async work and resource ownership

Use Tokio where the component already uses asynchronous I/O. Run blocking
filesystem, database, or process work outside async executor threads when it can
stall unrelated tasks. Give blocking work its own bounds and termination plan.

Give each task, thread, child process, listener, and temporary resource an owner.
Keep join handles or task collections that make failures observable. Bound
connections, queues, message sizes, buffered bytes, and operation lifetimes.
Define behavior when capacity is exhausted or a channel closes.

Keep lock scopes short and avoid holding synchronous locks across `.await`.
Prefer one owner for mutable lifecycle state. Introduce shared mutation only when
the ownership model requires it.

Define what cancellation leaves behind. Dropping a future does not prove that a
child process or blocking operation stopped. On shutdown, stop new admissions,
cancel owned work, observe termination, and release resources only when ownership
and termination evidence permit it. Retain state needed to recover or diagnose
an uncertain operation.

## Host and guest safety

Use safe wrappers from existing system crates before considering unsafe Rust.
Any exception to the unsafe-code lint needs a narrow scope and a documented
safety argument. Keep the supported host and guest execution environments clear.

Preserve the guest-side image materialization boundary. Do not run filesystem
extraction or repair tools on the host against untrusted images or guest-modified
filesystems. Use the existing validated, descriptor-rooted operations for file
copy and publication.

Pass subprocess arguments separately instead of constructing shell commands from
user input. Preserve authentication, service permissions, explicit endpoint
selection, and fail-closed behavior when authority cannot be checked.
Keep privileged host setup explicit. Diagnostic unjailed mode must remain an
explicit choice with a distinct result.

## Dependencies and features

Reuse workspace dependencies and centralize shared versions in the root manifest.
Add only the features a package needs. Keep dependency changes and `Cargo.lock`
updates consistent with locked builds. Do not add a new error, logging, async, or
test framework solely to follow a generic Rust convention.

Keep guest executables small. Check host and guest target implications before
adding dependencies to shared crates. Preserve `cell-oci-spec`'s independent
feature combinations and the normal build's separation from fault injection.
Use `just verify` for the existing OCI feature matrix and source checks.

## Verification before handoff

Run `just lint` for style and static checks. For Rust behavior changes, run the
relevant tests and `just verify` before handoff. For documentation-only changes,
check the affected links and command descriptions without rebuilding unrelated
runtime fixtures.

Test observable behavior and failure handling. Cover retry, restart, stale
ownership, cancellation, and resource limits when the change affects those
contracts. Use temporary state and controlled synchronization. Add regression
tests for substantive bugs rather than tests that only repeat the implementation.

For runtime changes, run the relevant acceptance driver against the actual
rebuilt executable and guest assets. Keep source, binary, fixture, and report
identities consistent. Record prerequisites that prevent a check from running.
An ignored or blocked check is incomplete verification.

Report which checks passed and the scope they establish. Two worker namespaces
on one host establish local cluster behavior. Diagnostic unjailed runs establish
guest and application behavior. Qualification on separate physical hosts and
qualification of jailer containment require their own evidence.
