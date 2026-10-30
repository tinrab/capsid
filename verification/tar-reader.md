# Replace the vendored tar reader

Recipe `cell-builder-0.1.0/umoci-0.6.0/ext4-8` uses the published `tar` crate
0.4.46, with its registry checksum recorded in `Cargo.lock`. No Cargo patch,
vendored archive crate, or additional runtime executable is required.

## Reader and validation

The private reader in `cell-image/src/archive.rs` uses published fixed-header
accessors. It checks checksums, frames bounded member bodies, drains unread
bodies and padding, and processes local PAX and GNU name and link extensions.
PAX values remain bytes. Record lengths, duplicate keys, extension sequences,
and offset arithmetic are checked. Extension bodies cannot exceed 1 MiB.

Both layer verification and OCI transport handling use this reader. Filesystem
metadata policy, transport path restrictions, content verification, and
cumulative resource limits remain at their existing boundaries. Truncated
bodies and padding fail. Actual operating-system I/O errors retain their cause.
Layer DiffIDs include all decompressed bytes, including trailing bytes after
an archive end marker. Transport source limits also include headers and trailing
data. Umoci remains the only application-layer unpacker, inside the builder VM.

The regression suite covers binary metadata followed by numeric overrides,
nonzero base sizes, mixed PAX and GNU extensions, malformed lengths, duplicate
records and headers, orphaned extensions, truncated streams, short and
interrupted reads, overflow, transport traversal, and duplicate transport files.
The acceptance driver generates its own sparse rejection header; it no longer
depends on a vendored test archive. [Attribution](../docs/licenses/tar/NOTICE.md)
retains the reference implementation's licenses.

## Compatibility

Builder bundle schema 8 requires rebuilt guest assets. The builder wire protocol
remains version 2. Existing prepared images and instances retain their pinned
runtime and filesystem. New preparations use recipe `ext4-8`.

## Reproduce verification

Run inside `nix develop`, using the host Rust toolchain:

```sh
	cargo test --workspace --all-features --locked
	cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
	uv run --no-project scripts/build_builder.py --output .artifacts/tar-reader/assets
	uv run --no-project scripts/build_fs_metadata_fixture.py --output .artifacts/tar-reader/metadata-fixture
	uv run --no-project scripts/test_metadata_policy.py --cell target/debug/cell --assets .artifacts/tar-reader/assets/builder.json --fixture .artifacts/tar-reader/metadata-fixture --diagnostic-unjailed --report-dir .artifacts/tar-reader/policy
	uv run --no-project scripts/test_fs_metadata.py --cell target/debug/cell --assets .artifacts/tar-reader/assets/builder.json --fixture .artifacts/tar-reader/metadata-fixture --diagnostic-unjailed --report-dir .artifacts/tar-reader/preservation
	uv run --no-project scripts/test_image_inputs.py --assets .artifacts/tar-reader/assets/builder.json --diagnostic-unjailed --report-dir .artifacts/tar-reader/inputs
	uv run --no-project scripts/test_registry_images.py --assets .artifacts/tar-reader/assets/builder.json --diagnostic-unjailed --report-dir .artifacts/tar-reader/registry
```

Native runs exercise actual KVM guests in diagnostic mode. They do not qualify
jailed containment or a physical cluster. Historical recipe-7 evidence remains
in [the metadata policy report](metadata-policy.md).

## Results

The replacement passed the following checks on the development host:

| Check                                                 | Result                                              |
| ----------------------------------------------------- | --------------------------------------------------- |
| Workspace Rust tests                                  | 575 passed; one existing test ignored               |
| Final image tests, including three later additions    | 33 passed                                           |
| Workspace Clippy                                      | All targets and features, warnings denied           |
| Formatting, protocol table, documentation, and Ruff   | Passed                                              |
| Source-only export without any thirdparty directory   | Locked, offline compilation passed                  |
| Native metadata policy                                | 30 checks passed                                    |
| Native filesystem metadata preservation               | 14 checks passed                                    |
| Native image input rejection                          | 34 cases passed, plus valid mixed-profile selection |
| Native registry acquisition and application execution | OCI and Docker formats passed                       |

Detailed reports, source identities, executable hashes, and logs are in
`.artifacts/tar-reader/report.json`. Rebuilt schema-8 assets are in
`.artifacts/tar-reader/assets/builder.json`.

The first broad input run found an outdated diagnostic expectation from the
OCI model migration. The layout version was correctly rejected; the assertion
was updated to the current error text. The final full input run passed. Failed
run evidence is retained separately, and its temporary node state was removed
after confirming all observed processes had stopped.
