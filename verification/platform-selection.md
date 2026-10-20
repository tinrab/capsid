# Platform selection and phase review

Local import and registry acquisition now share the Linux `amd64` profile for
the `x86_64` guest backend. Both descriptors and configurations must use Linux,
`amd64`, an absent CPU variant or `v1`, and no mandatory OS features. Unsupported
siblings are skipped. Zero matches and multiple supported matches fail.

Two regressions drove the change. A configuration requiring a newer CPU variant
or OS feature could hide a supported sibling. The pinned `oci-spec` decoder also
ignored the standard dotted `os.features` field on index descriptors. Its local
patch reads and writes dotted field names and accepts the old underscore names
when reading saved records. Supplying both spellings fails. Patch provenance is
in [the vendored dependency](../thirdparty/oci-spec/CELL_PATCHES.md).

Registry selection rejects unsupported profiles before layer transfer or builder
admission. Local transport and image metadata remain inside the disposable
builder's parsing boundary. Unsupported local profiles fail before layer
application or application VM creation.

## Persistence and release

New registry resolutions store their selection policy. Missing policies use the
previous decoder and selection behavior so that committed pulls keep their
original manifest on replay. Unknown policies fail closed. Controller schema 23
and pull catalog schema 2 fence old executables. Worker schema 9, image catalog
schema 2, and the guest protocols are unchanged.

The native archive is `.artifacts/platform-ready/cell-linux-amd64.tar.gz`,
37,587,166 bytes, SHA-256
`b594e582d453c148d1f786067a712610c687a9755066c9f95b84083223cb895d`.
Its static CLI SHA-256 is
`c97a9cfc71a5745737e8957914d01b62fc491daecf37dd7f7caa6a8f11387b1b`.
It includes Firecracker 1.17.0, the matching builder, and the unchanged pinned
kernel and application runtime. The builder disk SHA-256 is
`7b7cea4c707c88fa1a8fba35a9159f6abaaa3dd295fe99c6bcd431f6e7bee866`.
The retained guest manifest records the complete input and artifact identities.

The earlier native archive at `.artifacts/native-ready/cell-linux-amd64.tar.gz`
was still present. Its genuine schema-22 executable supplies the predecessor
for the schema-23 upgrade checks. The previously deleted historical archive
was not reconstructed or used.

## Verification

Reports and logs are retained under `.artifacts/platform-ready`.

| Check                                                                                                | Result                                                         | Evidence                |
| ---------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- | ----------------------- |
| Workspace tests, all features                                                                        | 225 passed                                                     | `workspace-tests.log`   |
| Clippy, all targets and features, warnings denied                                                    | Passed                                                         | `clippy.log`            |
| Local input limits and unsupported profiles                                                          | Nine passed, plus nested mixed-profile `v1` conversion control | `inputs/report.json`    |
| Public registry pull, mixed profiles, real application runs, pinned retries, restart, and collection | 17 passed                                                      | `pulls/report.json`     |
| Packaged installer compatibility                                                                     | 13 passed                                                      | `formats.json`          |
| Genuine forward upgrade at six installer interruption points                                         | 29 passed                                                      | `upgrade/report.json`   |
| Forward upgrade with explicit incompatible downgrade refusal                                         | Ten passed                                                     | `downgrade/report.json` |

The local tests check that unsupported profiles never emit
`CELL_BUILDER_MATERIALIZING`, never publish a prepared image, and never create an
application. The registry tests check that unsupported profiles download no
layer content and create no preparation. A nested mixed-profile index then runs
the supported application. Rust regressions also cover canonical field names,
legacy aliases, conflicting spellings, ambiguous matches, explicit `v1`, and
legacy resolution replay.

The upgrade reports preserve the actual driver used for each run. The separate
ten-check run adds downgrade refusal for a predecessor that declares older
formats. It verifies that refusal leaves release selection, the unit, the live
controller, and the existing VM stream intact. All six interruption points use
fresh predecessor installations; none relies on downgrading reused node state.

VM and user-service results use real KVM in explicit diagnostic mode on one
Linux host. The registry driver's older report format has no process ledger.
The input, installer-format, and upgrade reports retain process identities and
confirm their cleanup. These checks do not establish separate-machine operation
or jailed containment. Duplicate unpacked guest artifacts were removed after
qualification; the native archive and small reports remain.

The repository commands used are:

```sh
cargo test --workspace --all-features --locked
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo build -p cell-cli --locked
nix develop --command uv run python scripts/build_builder.py --output .artifacts/platform-ready/guest
nix develop --command uv run python scripts/build_release.py --assets .artifacts/platform-ready/guest/builder.json --output .artifacts/platform-ready/cell-linux-amd64.tar.gz
uv run python scripts/test_image_inputs.py --cell target/debug/cell --assets .artifacts/platform-ready/guest/builder.json --diagnostic-unjailed --case-prefix unsupported- --report-dir .artifacts/platform-ready/inputs
uv run python scripts/test_pulls.py --cell target/debug/cell --assets .artifacts/platform-ready/guest/builder.json --diagnostic-unjailed --report-dir .artifacts/platform-ready/pulls
uv run python scripts/test_install_formats.py --archive .artifacts/platform-ready/cell-linux-amd64.tar.gz
uv run python scripts/test_install.py --archive .artifacts/platform-ready/cell-linux-amd64.tar.gz --older .artifacts/native-ready/cell-linux-amd64.tar.gz --report-dir .artifacts/platform-ready/upgrade
uv run python scripts/test_install.py --archive .artifacts/platform-ready/cell-linux-amd64.tar.gz --older .artifacts/native-ready/cell-linux-amd64.tar.gz --upgrade-boundary archive_staged --report-dir .artifacts/platform-ready/downgrade
```

Use fresh output paths when repeating the commands. The package builder refuses
to overwrite an archive, and acceptance drivers retain failed state for diagnosis.

## Phase review

The image-preparation portion of milestone 2 is complete for the documented
Linux amd64 profile in diagnostic development mode:

- Local OCI inputs, index selection, process defaults, registry acquisition,
  and automatic runs have public CLI coverage in this refresh and the
  [local-image workflow](local-image-refresh.md).
- Maintained unpacking runs inside a disposable builder. The
  [metadata profile](metadata-policy.md) defines supported filesystem semantics
  and rejects unsupported required metadata.
- [Resource qualification](preparation-resource-refresh.md),
  [concurrency qualification](image-concurrency-refresh.md), and
  [interruption qualification](preparation-recovery.md) cover bounded work,
  ownership, termination, publication, and stable retry outcomes.
- [Converted-image lifecycle](converted-lifecycle.md) covers the existing guest,
  CLI, and fault workflows using actual conversion output. The
  [reproducible guest workflow](reproducible-guests.md) covers independent trusted
  bootstrap and an existing image without manual VM artifact preparation.
- [Recorded measurements](local-image-refresh.md#measurements) compare two fresh
  nodes using the same executable and image. Each historical report retains the
  executable and guest identities it actually tested.

Broader milestone requirements have separate [networking](networking.md),
[interactive exec](exec.md), [volume](volumes.md), and [remote](remote.md)
evidence. This review closes the image phase, not production release hardening.
The subsequent [endurance verification](endurance.md) closes the 1,000-cycle
runtime-resource requirement on its own indexed package. Separate-machine
deployment, other client operating systems, separately packaged workers, and
future cluster, relay, and shared-workspace milestones keep their own
qualification requirements.
