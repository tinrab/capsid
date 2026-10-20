# Image inspection acceptance

`cell image inspect` now exposes source reference, target and resolved platform,
preparation history, and per-image referenced cache usage. Existing `name` and
`preparation` JSON fields keep their locations. The
[inspection contract](../docs/images.md#image-inspection) defines the added fields,
alias precedence, and preparation-ID lookup after eviction.

The server uses indexed lookups and reads at most 64 KiB of prepared metadata.
It checks only the source archive, prepared manifest, and three declared
artifact files. Logical lengths and 4 KiB-rounded charges deduplicate hard
links by device and inode. It does not scan unrelated cache entries or hash
application disks. Invalid or incomplete metadata yields an unavailable cache
observation while preserving the original operation and its outcome.

## Executables and inputs

| Executable                                    | SHA-256                                                            |
| --------------------------------------------- | ------------------------------------------------------------------ |
| `/tmp/cell-image-inspection-qualified-normal` | `87185fc49137f6e1a57e844274133a3c972ab73c5a22520455dc2cfa64ad1f4f` |
| `/tmp/cell-image-inspection-qualified-fault`  | `596579ddfa9805ce48e6336fbb446cd2b9ddd7c1fb6fdd4ea4b5dadf3f1e7a6c` |

The checked guest bundle is
`/var/tmp/cell-readiness-checked-guests/builder/builder.json`, SHA-256
`c13abaf0ec7c212b8cc44fc750a1c063751e78581496a6dc9e3612694367a3e6`.
The test uses the repository's hello and non-root OCI fixtures and an actual
HTTP registry fixture. Registry references use its temporary loopback port.
The hello manifest remains
`sha256:f296a8ed9f4d54084f9d2fb70062f2142bd84d979f9f57d23a8d090374bc4b25`.

The source passed 196 workspace tests and warning-denied Clippy. Logs are
`/tmp/cell-image-inspection-qualified-rust-tests.log`,
`/tmp/cell-image-inspection-qualified-clippy.log`, and
`/tmp/cell-image-inspection-qualified-normal-build.log`. No protocol, guest,
prepared format, or database version changed.

## Recorded results

| Report directory                             | Completed checks | Ended recorded processes |
| -------------------------------------------- | ---------------- | ------------------------ |
| `/tmp/cell-image-inspection-observed-normal` | 12               | 12                       |
| `/tmp/cell-image-inspection-observed-fault`  | 13               | 12                       |

Both reports record `diagnostic_pass`, a null retained state root, and no
cleanup or observer error. The final audit covers 25 checks and 24 unique
process identities, all ended. It verifies the current driver, executable,
and guest-bundle hashes:

```sh
uv run --no-project scripts/audit_scaling_reports.py \
	--manifest /tmp/cell-image-inspection-current-manifest.json \
	--output /tmp/cell-image-inspection-current-audit.json
```

Both builds recorded 928 controller read characters for ordinary inspection
of the 33,554,432-byte application disk. The oversized-metadata check recorded
65,574 read characters after replacing the manifest with 1 MiB of whitespace.
These are fixture measurements of bounded metadata reads, not general latency
or cold-storage benchmarks.

The earlier `*-acceptance` runs failed because the test tried to inspect a
removed alias after pruning. That established the need for explicit
preparation-ID lookup. Those reports retain their original failure state;
their cleanup completed and all recorded process identities ended. The
`qualified-*-report` runs passed before the background process observer was
added. The table above identifies the final runs with observation during
blocking CLI commands.

## Reproduce

Build with host Rust in the development environment. Choose fresh report
directories:

```sh
cargo build -p cell-cli --locked -j2
CARGO_TARGET_DIR=target/faults \
	cargo build -p cell-cli --features fault-injection --locked -j2
uv run --no-project scripts/test_image_inspection.py \
	--cell target/debug/cell \
	--assets /var/tmp/cell-readiness-checked-guests/builder/builder.json \
	--diagnostic-unjailed \
	--report-dir /tmp/cell-inspection-normal-new
uv run --no-project scripts/test_image_inspection.py \
	--cell target/faults/debug/cell \
	--assets /var/tmp/cell-readiness-checked-guests/builder/builder.json \
	--fault-checkpoints --diagnostic-unjailed \
	--report-dir /tmp/cell-inspection-fault-new
```

The normal build runs the complete workflow without test checkpoints. The
fault build additionally pauses one builder before resolution and queues an
unrelated image behind the configured single-builder limit. Both pending
records expose the target platform without claiming a resolved platform.

The driver checks:

- Original preparation and artifact identities alongside the added fields.
- Exact referenced file lengths, rounded charges, inode counts, and aliases
  sharing one preparation and footprint.
- Less than 1 MiB of controller reads for inspection of a 32 MiB application
  disk, measured through the controller's `/proc/PID/io` `rchar` counter.
- Successful execution of the inspected image in an application VM.
- Missing artifacts preserving successful history and reporting unknown usage.
- Refusal to follow an artifact symlink.
- A 1 MiB replacement manifest rejected at the 64 KiB read bound, with less
  than 512 KiB of controller reads.
- Registry tag and digest aliases reporting their own source references.
- Stable image identity and footprint across controller restart.
- Preparation-ID lookup, with an exact catalog alias taking precedence over
  an ID with the same spelling.
- Invalid OCI input retaining its failure diagnostic and source cache without
  claiming that platform resolution succeeded.
- Alias removal on pruning, followed by ID-based historical inspection showing
  eviction, zero present referenced usage, and the original resolved platform.

Each test owns a separate node state directory and actual Firecracker guests.
Its observer records controllers, preparation supervisors, application
supervisors, and VMMs during blocking CLI commands as well as explicit waits.
The cleanup path releases paused work, waits for preparation cleanup, removes
applications, stops the controller and registry fixture, and checks recorded
process identities before removing state. The reports retain exact driver
source, executable and bundle hashes, process identities, and measured reads.

The checks use diagnostic execution. They do not qualify the deferred jailed
execution path or additional client operating systems.
