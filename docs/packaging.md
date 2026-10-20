# Build and run a native node package

The node archive contains a static Linux x86-64 Cell executable, Firecracker
and matching jailer, a static ext4 formatter, trusted guest kernel, builder and
runtime disks, CA certificates, a server launcher, and a standalone installer.
The destination does not
need Nix, Rust, or a Cell checkout to run these files.

The package is the current native deployment artifact. Diagnostic user-service
[installation and upgrades](installation.md) have completed local acceptance.
The installed-node workflow has passed between independent Linux kernels on
one physical host; see [VM node qualification](../verification/remote-node-vm.md).
System-manager installation and independent physical hosts remain unqualified.
[Local release status](release-status.md) identifies the latest qualified
diagnostic archive and its exact checks, hashes, and remaining release gates.

## Build

Enter the locked development environment and use the host Rust toolchain with
the `x86_64-unknown-linux-musl` target installed:

```sh
nix develop
uv run --no-project scripts/build_builder.py --output /var/tmp/cell-guests
uv run --no-project scripts/build_release.py \
	--assets /var/tmp/cell-guests/builder.json \
	--output /var/tmp/cell-linux-amd64.tar.gz
```

To build the CLI and guest bundle with one command and keep their build logs:

```sh
uv run --no-project scripts/build_alpha.py \
	--work-dir /var/tmp/cell-alpha-build \
	--report-dir /var/tmp/cell-alpha-build-report \
	--output /var/tmp/cell-linux-amd64.tar.gz
```

The work directory is a reusable private cache owned by the invoking user with
mode `0700`. Choose a new report directory and output archive for each build.
The report records commands, exit status, logs, archive size, and SHA-256.
`--work-dir /dev/shm/cell-alpha-build` selects RAM for compilation and disposable
work without relocating archive publication staging away from its destination.

The flake supplies the musl C compiler through `CELL_RELEASE_CC` and the CA
bundle through `CELL_RELEASE_CA_BUNDLE`. It does not install Rust. Cargo builds
the normal release CLI with the lockfile and two compilation jobs. Both Rust
and C dependencies use the musl target. The packager checks ELF headers for the
expected architecture, an absent host interpreter, and absent shared-library
dependencies. Rust recommends checking the linked artifact rather than assuming
the target name establishes its linkage. See [Rust linkage](https://doc.rust-lang.org/reference/linkage.html#static-and-dynamic-c-runtimes).

To repackage an existing static executable, add:

```sh
--binary target/x86_64-unknown-linux-musl/release/cell
```

The builder verifies guest protocol versions, paths, sizes, checksums, and the
matching Firecracker and jailer version before publishing the archive. It
prints the archive SHA-256 and size. An existing output path is an error.
The manifest declares installer service roles. Current archives support
controller and enrolled-worker installation; legacy manifests imply controller
installation only. See [worker service installation](installation.md#install-an-enrolled-worker-service).
`worker_service_options_version = 1` declares persistent placement-label and
ingress configuration support. An absent field declares no such support.
`managed_secret_service_version = 1` declares explicit controller encryption-key
configuration. The packager derives it from `cell version --json`; an absent
executable field produces version 0. The installer refuses a selected key path
unless the archive declares version 1. The current alpha candidate declares it;
the earlier qualified archives predate it.
Publication uses an exclusive hard link after writing and syncing the complete
archive. Packaging cannot replace an older archive or publish partial bytes.

The archive uses stable ordering, timestamps, owners, permissions, and gzip
metadata. `release.json` records every payload file's size, mode, and SHA-256,
plus target, executable version, supported controller and worker database
versions, and lockfile identities. The packager obtains state versions from
`cell version --json` on the selected executable. This makes repeated
packaging of identical inputs reproducible. It does not establish independent
compiler-build reproducibility or archive authenticity.

## Run on a Linux server

Use the [installation guide](installation.md) for a managed service. The
following commands start a foreground diagnostic controller directly.

Transfer the archive and compare its SHA-256 with the build output. Extract it
into a new directory and keep that directory intact while it owns running VMs:

```sh
mkdir cell-node
tar -xzf cell-linux-amd64.tar.gz -C cell-node
```

`bin/cell` is the static CLI. Use it on the invoking machine or as an SSH
transport helper. `bin/cell-node` is the server launcher. It selects the bundled
guest manifest and formatter configuration, and puts bundled binaries first
in `PATH`. It retains an operator-selected `SSL_CERT_FILE`; otherwise
it uses the packaged CA bundle.
The launcher also works through the installed prefix's `bin/cell-node` link.
It resolves `current` to the immutable release before selecting tools and assets.

The server still needs Linux x86-64, read/write access to `/dev/kvm`, sufficient
memory and disk space, and a POSIX shell. Public guest egress additionally uses
host networking tools and namespace privileges. Packaging these binaries does
not configure KVM permissions or host networking.

To reproduce the currently qualified diagnostic mode, use a short private state
path and disable guest egress on runs. Unix socket limits also apply to builder
paths below that directory:

```sh
cell_state=$(mktemp -d /var/tmp/cell.XXXXXX)
printf 'State: %s\n' "$cell_state"
./cell-node/bin/cell-node --socket "$cell_state/api.sock" daemon \
	--state-dir "$cell_state" --diagnostic-unjailed
```

Keep that terminal running. In another terminal, use the printed state path:

```sh
./cell-node/bin/cell --socket /var/tmp/cell.XXXXXX/api.sock \
	run --rm --egress none --memory-mib 128 --writable-mib 32 alpine:latest -- echo hello
```

Replace `cell.XXXXXX` with the directory created on the server. The diagnostic
invocation matches the tested mode. Jailed-system work remains deferred.

For remote control, configure an [SSH context](remote.md) with the server's
absolute `bin/cell` path and daemon socket. Published ports bind on the server.
Explicit Cell forwarding binds on the invoking machine. Native package tests
do not yet qualify that complete workflow on separate machines.

## Verify

The repository-owned driver extracts into a private directory, verifies release
contents, and runs every command in a private mount namespace with `/nix` and
the checkout hidden:

```sh
uv run --no-project scripts/test_release.py \
	--archive /var/tmp/cell-linux-amd64.tar.gz \
	--report-dir /tmp/cell-package-new-report
```

It needs user and mount namespaces, a static BusyBox from the development
environment, and KVM. Add `--reference` with a pinned public Alpine image to
exercise HTTPS acquisition and real public-image execution as well. The report
records archive and executable hashes, the complete release manifest, observed
process identities, cleanup, and whether separate machines were exercised.

See [package acceptance](../verification/packaging.md) for recorded results.
See [native release refresh](../verification/native-release-refresh.md) for the
current artifact, compatibility checks, and remaining upgrade qualification.
