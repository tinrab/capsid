# File-copy verification

Verified on 2026-10-18 with Linux 6.18.56, the pinned Firecracker 1.17.0,
and real KVM guests. VM results use the explicit diagnostic runtime.
Jailed deployment qualification remains deferred.

## Results

| Check                                                                              | Result    | Evidence                                       |
| ---------------------------------------------------------------------------------- | --------- | ---------------------------------------------- |
| Running-instance copy, interruption, resource limits, and converted non-root image | 14 passed | `/tmp/cell-copy-5/report.json`                 |
| Streaming exec, terminals, reconnection, and older guest capabilities              | 22 passed | `/tmp/cell-copy-exec-regression-2/report.json` |
| TCP publication, half-close, restart, and cleanup                                  | 12 passed | `/tmp/cell-copy-publications-2/report.json`    |
| OCI process settings, inherited exec identity, and stop signals                    | 17 passed | `/tmp/cell-copy-process-2/report.json`         |
| Public DNS, HTTP, HTTPS, restart, and isolated execution                           | 8 passed  | `/tmp/cell-copy-internet-1/report.json`        |
| Workspace Rust tests with all features                                             | 87 passed | `/tmp/cell-copy-rust-5.log`                    |
| Final copy-engine tests                                                            | 11 passed | `/tmp/cell-copy-files-tests-7.log`             |
| Workspace Clippy, all targets and features, warnings denied                        | Passed    | `/tmp/cell-copy-clippy-7.log`                  |

The 11 copy-engine tests are included in the workspace count. The final crate
run followed a test-only error-handling cleanup. Formatting, Python lint, and
`git diff --check` passed separately from VM acceptance. The five VM suites
total 73 checks and identify the same CLI executable. A final process scan
found no remaining VMMs, test daemons, network helpers, or slirp uplinks.
The internet test also confirms that the host's network namespace, interfaces,
and resolver configuration remain unchanged.

## Observed behavior

The CLI driver round-trips 524,288 binary bytes, non-UTF-8 filenames, permission
bits, relative and absolute symlink text, and empty directories. It checks
explicit destination names, directory-content merges, and preservation of
unrelated destination entries. A 64-component tree round-trips through the
guest. A deeper local tree fails before creating its guest destination.

An upload loses its response after publication. The application then changes
the destination. Retrying the original request returns its receipt without
replacing that change, including after controller restart. Reusing the UUID
with different contents fails before publication. The driver checks the durable
receipt on the instance's private disk.

Corrupt input leaves the existing destination unchanged. Two incomplete uploads
fill the guest copy allowance while exec remains responsive. Closing those
connections releases capacity and another copy succeeds. Destination parent
symlinks, missing sources, and oversized payloads fail explicitly.

The disk-pressure case fills a 32 MiB guest disk, then tries an 8 MiB upload.
The CLI returns failure with `No space left on device`, preserves the existing
destination, and retains a receiving-phase record. Freeing space permits the
same request UUID to complete successfully.

The converted image runs as `alice`, UID 1001 and primary GID 1002. Its application
user can execute and update copied files. Downloads belong to the invoking host
user. An older guest runtime rejects copy before transfer or mutation.
These historical runs reject stopped-instance copy. The subsequent
[management-guest verification](stopped-copy.md) covers its implementation.

## Resource and filesystem regressions

The repository-owned Rust tests reproduce these cases:

- A 1,500-directory copy succeeds in a subprocess limited to 128 file descriptors.
  Publication records new-directory paths and reopens one directory at a time
  for final metadata, rather than retaining one descriptor per directory.
- Maximum-depth capture, transfer, and publication run through the actual
  connection-worker pool with its 256 KiB stack. Capture uses an explicit
  traversal stack, keeping one directory descriptor per ancestor.
- An explicitly selected destination on `/dev/shm` works even though it crosses
  a mount boundary. Received descendant paths still reject mount crossings.
- Replacing a pinned regular source's name with a FIFO does not make capture
  reopen the FIFO. It reads the classified inode through its pinned descriptor.
- Existing hard links are replaced independently. FIFOs, received parent
  symlinks, malformed metadata, corrupt bodies, and truncated streams fail.
- Client tests reject a substituted download basename, exercise an 8 MiB upload
  over a real Unix HTTP upgrade, and cancel an uploader after early rejection.
- CLI output tests distinguish a closed stdout consumer from a broken transport.
  Only the former is a successful early pipe exit.

The earlier failures remain available locally. `/tmp/cell-copy-2` exposed the
blanket broken-pipe success handler. `/tmp/cell-copy-3` exposed an upload worker
without a Tokio runtime handle. `/tmp/cell-copy-mount-before.log` records the
explicit-mount rejection, and `/tmp/cell-copy-descriptors-before.log` records
descriptor exhaustion at entry 119. `/tmp/cell-copy-stack-before.log` reproduces
the recursive capture stack overflow. The final successful checks exercise
the corrected paths.

## Artifact identities

The acceptance runs use this CLI and these guest assets:

```text
CLI:              03769ace3c9ecbacb1a02bc69b1c0501c378f8ec5d3cdcde49ab39e9170d6963
copy driver:      942078847947ec36c4d70543e49e705f1f945216284ca6575a44ad8bfc6326b1
kernel:           c16288854c798ded46c45b3ccab4bc85b8041552ab50f899fecbad550a641e92
prepared runtime: 651f456eff6dc8aed207b4639ed6ea0e6bbb05b5a69a67287a75e9e24ab47146
bundle runtime:   095a11a2cc435d1ae4d40b323bc353eba432fdc59161ba62a5c1a1ecbd78015d
builder:          4daa70a60c4115d81957439d4a3836d75b5eb5df6e23100c792c22c701a37e1b
older runtime:    f5cf1ecb76c3db5d12ca133865a8b11a4500487b8581b32239a650cb38e31f0b
```

Each report identifies its actual inputs. The prepared fixture and converted
images use distinct runtime artifacts. Runtime content hashes enter conversion
identity, and copy version 1 is queried from the running guest. Rebuilding a
bundle does not upgrade an existing instance or an already prepared local alias.

## Reproduction and remaining work

See [the copy contract](../docs/copy.md#reproduce-the-checks) for fixture builds and
the CLI driver. Resource checks run with:

```sh
cargo test --locked -p cell-files
cargo test --locked --workspace --all-features
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo build --locked -p cell-cli
```

The final build restores the ordinary CLI after all-feature checks. Reports
under `/tmp` are local evidence. Repository-owned drivers recreate the checks
on another suitable host.

Running-instance copy does not complete milestone 2. The subsequent
[disk-ownership work](disks.md) adds the common lease API. Stopped-instance
management guests are covered by [their own verification](stopped-copy.md).
Restarting retained instances and named local volumes remain in
[the checklist](../plan.md#milestone-2-docker-like-local-release). Neither copy nor the
existing network and exec checks establish shared-storage or cluster behavior.
