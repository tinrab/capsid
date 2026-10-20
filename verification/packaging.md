# Native node package acceptance

The [package builder](../scripts/build_release.py) uses the host Rust toolchain
and the flake's musl C compiler to build the CLI. The final archive contains
the static CLI, matching Firecracker and jailer, static formatter, verified
builder bundle, CA certificates, formatter configuration, and server launcher.
The [user guide](../docs/packaging.md) describes building and invoking it.
The subsequent [installation delivery](installation.md) adds the standalone
installer and native `up` support. This record preserves the original package
artifact and its evidence.

## Qualified artifact

| Artifact               | Value                                                              |
| ---------------------- | ------------------------------------------------------------------ |
| Archive                | `/var/tmp/cell-node-release-final.tar.gz`                          |
| Archive bytes          | 37,482,172                                                         |
| Archive SHA-256        | `46a51a79e1403c5f3abd256c368bfdc05c5bd910558f0d905935e7c7d4a48975` |
| Static CLI SHA-256     | `43e6070c6d53867d955a4b26ea0809e63e4727bd4a12df17246bb80316d71003` |
| Target                 | `x86_64-unknown-linux-musl`                                        |
| Firecracker and jailer | `1.17.0`                                                           |

`/tmp/cell-node-release-build.log` records the complete static CLI build.
`/tmp/cell-node-release-flake-env.json` records a real `nix develop` invocation
with an executable target C compiler and readable CA bundle. Rust remained the
host's `/etc/profiles/per-user/tin/bin/rustc`, version 1.99.1. No Rust package
was added to the flake. The development executable at that qualification had
SHA-256 `4794cef37fcb4d3b06157a89f0c3cfddc62464a17fe9d8565f8014a2eaddb1a6`.

Two independent packaging runs used the same executable and guest artifacts
under umasks `022` and `077`. The final archive and
`/var/tmp/cell-node-release-final-private.tar.gz` have identical hashes.
This verifies archive reproducibility for identical inputs, including normalized
permissions. It does not prove independent compiler builds produce identical
executable bytes.

The actual build command also rejected an existing archive without changing
its hash. Supplying the real dynamically linked development CLI failed its ELF
interpreter check before creating output. The packager checks dynamic shared
dependencies as well as ELF architecture and interpreter headers.

## Real execution

[`test_release.py`](../scripts/test_release.py) extracts the artifact into a
private directory. Every Cell invocation starts through the packaged launcher
inside a private user and mount namespace. A copied static BusyBox provides the
test shell. The namespace changes directory away from the checkout, mounts
empty tmpfs filesystems over `/nix` and the checkout, then checks both are hidden
before executing Cell. Runtime `PATH` contains only the package's binaries.
No host mounts change outside those owned namespaces.

`/tmp/cell-node-release-final-internet/report.json` passed nine checks:

- Exact release files, modes, sizes, hashes, and static executable headers.
- Rejection of changed files and files absent from the release manifest.
- Rejection of archive links with removal of incomplete extraction.
- OCI transfer and conversion using the packaged kernel, builder, runtime,
  Firecracker, and formatter with no Nix store or checkout.
- Actual HTTP publication, readiness, exec, logs, and client file copy.
- Controller loss and recovery preserving the same live VM attempt, even when
  the new controller has its own mount namespace.
- Stop and start with a fresh VM attempt and retained private files.
- HTTPS acquisition and execution of the pinned public Alpine image from
  `compatibility.json`, using the packaged CA fallback.
- Removal and confirmed termination of every recorded VM, builder, and
  supervisor process.

The report contains ten unique observed process identities, all ended, and a
null retained state root with no cleanup error. It records the archive and CLI
hashes and full release manifest. Its driver SHA-256 is
`e5c287a0e3e3aa751159f50cbe3c7be0e81fc20c518a4b7d4aea46ac2d7ec66f`.

The preceding offline run at `/tmp/cell-node-release-isolated-short` passed
eight checks with an earlier launcher. It retains its exact driver separately.
The final launcher preserves an explicit CA selection even when unreadable;
only an unset or empty selection uses the bundled fallback. A separate check
executed the actual packaged launcher with both configurations.
Two initial harness runs failed before application execution: one used a state
directory with mode `0755`, and the other exceeded the builder's Unix socket
path limit. Those reports remain at `/tmp/cell-node-release-isolated` and
`/tmp/cell-node-release-isolated-private`. They are excluded from passing counts.

## Reproduce and audit

Use a fresh report directory:

```sh
uv run --no-project scripts/test_release.py \
	--archive /var/tmp/cell-node-release-final.tar.gz \
	--reference docker.io/library/alpine@sha256:5291449c3df73caf6ed85e649dec1b9e818b39a5d8c871e97afc13e9cd5e8fa8 \
	--report-dir /tmp/cell-package-internet-new
```

The retained audit at `/tmp/cell-node-release-final-audit.json` verifies report status,
the current driver, archive and executable hashes, process death, matching
packaged CA identity, reproducibility, and the two build rejection controls.
The shared report auditor also checks the package report through its manifest
at `/tmp/cell-node-release-final-manifest.json`:

```sh
uv run --no-project scripts/audit_scaling_reports.py \
	--manifest /tmp/cell-node-release-final-manifest.json \
	--output /tmp/cell-node-release-final-report-audit.json
```

Python lint and formatting, Nix formatting and environment evaluation, and diff
whitespace checks passed. This delivery changes packaging and verification,
with no Rust source or protocol changes.

## Remaining scope

This is one-host diagnostic package acceptance. The report explicitly sets
`actual_separate_machine: false`. It does not qualify system-service
installation, upgrades while old VM dependencies remain in use, a separate
worker package, additional client operating systems, or the complete workflow
between two machines. Jailed-system work remains deferred.
