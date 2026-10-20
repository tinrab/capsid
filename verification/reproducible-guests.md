# Trusted guest reproduction and clean setup

The trusted development fixture and builder bundle now have deterministic ext4
packaging. This affects their initial host-generated filesystems. Application
layers still undergo conversion inside the disposable builder; this recipe does
not normalize application ownership or metadata.

## Reproduce the bundles

```sh
nix develop
uv run --no-project scripts/test_reproducible_guests.py \
	--fresh-rust-targets --report-dir /var/tmp/cell-repro-guests-NEW
```

Use a new report directory. The driver builds the fixture twice and the builder
twice, with four empty Rust target directories. It varies staging paths, umask,
timezone, and timestamp environment values. It compares complete manifest bytes
and verifies every published artifact's size and SHA-256. A separate small disk
check varies source timestamps and preserves file modes, symbolic links, and
hard links.

`/var/tmp/cell-repro-guests-1/report.json` passed all three checks with
`fresh_rust_targets: true`. Each pair produced identical manifests and artifact
bytes. The builder manifest SHA-256 was
`977f72d73278077c0c2648e9504ff190612307abed89a58434be292b6c5e9d19`;
its builder disk was
`a4e03109a3a0ee694bcaa2bc8b5afbe03912a61a9c58e3874f1a8d0cd1ce3220`.
The application fixture manifest was
`d89a2f08bc74608c0b7211280552d9e307ae676c94246e292da204db47d13520`.

The recipe creates a sorted archive with fixed timestamps, numeric root
ownership, and an explicit root-directory mode. It formats the archive using
[`trusted-mke2fs.conf`](../scripts/trusted-mke2fs.conf), explicit filesystem
options, fixed filesystem time, and a UUID and directory hash seed derived from
the recipe inputs. Lazy initialization and discard are disabled; allocated
capacity is checked again before publication. The bundle input fingerprint
includes the formatter executable and configuration hashes.

The pinned environment's host formatter is e2fsprogs 1.47.4 with archive input
support. The relevant upstream options are documented in
[mke2fs](https://github.com/tytso/e2fsprogs/blob/v1.47.4/misc/mke2fs.8.in).
The recipe does not fall back to host mounting or nondeterministic directory
population when archive input is unavailable.

Guest Rust builds honor `CARGO_TARGET_DIR`, use `--locked`, and remap Cargo home,
checkout, and target paths. Identical input bytes under the selected toolchain
are the reproduction boundary; different Rust or formatter versions remain
different build inputs. Independent physical machines and cross-toolchain
reproduction are not established by these results.

## Build and use an existing image from fresh state

```sh
nix develop
uv run --no-project scripts/test_clean_setup.py \
	--report-dir /tmp/cell-clean-setup-NEW
```

The driver creates a source snapshot without build outputs or prepared guest or
OCI fixtures. It uses fresh Cargo home, target, assets, daemon state, and image
cache directories. It reuses only public crate download archives and their
registry index, alongside the installed host Rust toolchain and locked Nix
dependencies. It copies no Cargo configuration, credentials, compiled outputs,
or prepared VM artifacts. It leaves the process's `HOME` unchanged.

The source snapshot includes the compile-time network policy inputs.
`/tmp/cell-clean-setup-atomic/report.json` passed ten real-KVM checks using a
freshly built CLI and bundle. It ran the pinned existing Python image
`docker.io/library/python@sha256:2d9aefe2fef018a7eb2c13064c89c71929800fd2e5dccdbf52ea5da5bb8d929a`
through normal `run`, with no `--prepared` input.

The run covered automatic acquisition and conversion, three offline warm runs,
HTTP publication, logs, exec, bidirectional file copy, an actual interactive
PTY, stop/start persistence, controller loss, SQLite data across automatic
instance removal, explicit volume deletion, and complete cache collection.
It also deployed and reapplied a TOML service declaration, verified one revision
and instance, and removed the declaration through the new workload commands.
The source inventory and binary hashes are recorded in the report. The built
bundle equals the independently reproduced builder manifest above, including
all input and artifact hashes, despite the different checkout and Cargo home.
At verification, all 102 selected package, guest, network, build-configuration,
and lock files in that source inventory matched the worktree. The fresh CLI SHA-256 is
`ec34194e4a9e1db88b52f9bb3660f6017be30df6dec904261cd211c616ffd3e9`.

| Measurement                                           | Seconds |
| ----------------------------------------------------- | ------: |
| Fresh host build                                      |  49.398 |
| Fresh trusted guest build                             |  28.292 |
| Cold image run, including acquisition and preparation |  28.210 |
| Warm offline run 1                                    |   3.992 |
| Warm offline run 2                                    |   3.987 |
| Warm offline run 3                                    |   3.952 |

These are wall-clock CLI times for this diagnostic workflow, including teardown
for `run --rm`. They are not standalone Firecracker boot latency. The host used
Linux 6.18.56 and Rust 1.99.1. The formatter executable SHA-256 was
`9dd622ab884ae58cc5a04fd52e9ad01f5a81ba05c1a74197f73dd2392d438509`;
Firecracker was
`99ad0f5cd0514a88aad0e9ae8cfdb3cc3b4ab9d190e1194602406c786b5de7a5`.
After pruning, used and reserved cache bytes, objects, and leases were all zero.

The result is `diagnostic_pass`. This proves a clean local build and application
workflow using real KVM. It does not qualify jailed execution. Broader image
metadata and interruption requirements in [todo.md](../todo.md) remain open.
