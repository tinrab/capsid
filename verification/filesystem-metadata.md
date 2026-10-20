# Filesystem metadata verification

These results record recipe `ext4-6`. The later
[metadata policy](metadata-policy.md) uses `ext4-7`, adds explicit rejection of
unsupported input, and expands preservation checks to timestamp boundaries,
block-device metadata, and newline in attribute names.

Preparation recipe `cell-builder-0.1.0/umoci-0.6.0/ext4-6` preserves the
modification times exercised by the metadata fixture. The new application
runtime keeps hard links connected when OverlayFS copies a file into the
instance's writable layer. All VM results here use explicit diagnostic
execution. They do not qualify host containment.

## Defects and corrections

The first probe found two independent defects. `umoci` preserved a file and
symlink's `1500000000.123456789` modification time, but the application saw
`1500000000.000000000`. The trusted wrapper
`guest/metadata-unpack-probe` records source timestamps immediately after
unpacking. Its serial output in
`/tmp/cell-fs-metadata-source-trace-report/builder-serial.txt` isolates the loss
to filesystem formatting.

The pinned e2fsprogs 1.47.4
[`set_inode_extra` implementation](https://github.com/tytso/e2fsprogs/blob/v1.47.4/misc/create_inode.c)
reads the base inode and copies whole-second timestamps. The patch in
`flake.nix` reads and writes the larger inode and encodes nanoseconds and epoch
bits in its extended timestamp fields. It retains old-inode clamping and
fake-time clamping. The patch changes the static formatter shipped inside the
builder. It does not require mounting application disks on the host.

Separately, writing `/meta/text` left its hard link `/meta/hard-copy` with the
original contents. `guest/init` now mounts OverlayFS with `index=on`.
The kernel's [inode index documentation](https://docs.kernel.org/filesystems/overlayfs.html)
describes how this preserves hard links during copy-up. The index-only probe
in `/tmp/cell-fs-metadata-index-report` passes the write and retained-restart
checks while still failing timestamps. Applying both corrections passes all
14 checks in `/tmp/cell-fs-metadata-qualified-report`.

Failed and intermediate reports remain failed. The initial report's cleanup
check also lacked a Python import. The driver now imports the process checker,
and an independent cleanup receipt for that first run confirms its recorded
processes ended. It does not turn that run into passing evidence.

## Exercised behavior

`scripts/build_fs_metadata_fixture.py` creates tar metadata without setting
host ownership, ACLs, capabilities, or device nodes. It compiles the small
static `guest/fs-metadata.c` probe and appends a deterministic OCI layer to the
existing whiteout fixture. The probe runs only inside application VMs.

`scripts/test_fs_metadata.py` imports the fixture through the public CLI and
starts two independent application VMs. Its 14 checks cover:

- Numeric ownership, permission bits, symlink ownership and target, and initial
  hard-link inode identity and link count.
- Exact modification times for a file and symlink, a post-2038 file at
  `2200000000.987654321`, and a pre-epoch file at `-1.500000000`.
- Whiteouts and opaque directories from earlier layers, including absence of
  the whiteout marker files in the application filesystem.
- Exact text and binary `user.*` attributes, POSIX access and default ACL bytes,
  and `security.capability` bytes, encoded through `SCHILY.xattr.*` PAX records.
- Access ACL permission checks as UID 1001 and denial as UID 1002. A new child
  file inherits the directory's default ACL after overlay copy-up.
- Actual file-capability access to a root-owned mode-0600 file from a non-root
  process, with an ordinary executable as the denied control.
- Actual setuid and setgid effective identities, a FIFO's mode, and reads from
  a guest character device with major 1 and minor 5.
- Shared hard-link contents after a non-root write, independent contents in
  the second VM, retained binary attributes, and persistence after stop/start.
- An unchanged hash for the shared prepared application disk.

The binary attribute contains NUL, newline, and non-UTF-8 bytes. Metadata
validation must retain this case; parsing PAX values as newline-separated text
would reject or truncate valid input.

## Compatibility and remaining work

The recipe bump prevents a new preparation from claiming the old conversion
semantics. Older recipe bundles are incompatible with the new host. Rebuild
them with `scripts/build_builder.py`. Existing prepared images and instances
keep their original runtime and disk; this change does not silently convert
them or repair hard links separated by earlier writes. Import old content under
a new name and create a new instance to obtain the corrected behavior.

These fixtures establish the listed values and operations. They do not prove
all timestamp ranges, ACL forms, capability revisions, device types, filesystem
flags, or alternate PAX attribute encodings. SELinux policy enforcement is not
qualified by those builds. Explicit rejection of unsupported required metadata
was open in recipe `ext4-6`; the later [metadata profile](metadata-policy.md)
closes that task and qualifies the additional listed cases.

## Recorded builds and checks

| Artifact                                                                  | SHA-256                                                            |
| ------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| Host `/tmp/cell-fs-metadata-qualified-normal`                             | `b5cba76e021ebac271893c13980a32b1da0d1f2c651129b9e3c927776d56f422` |
| Bundle `/var/tmp/cell-fs-metadata-reproducibility/builder-0/builder.json` | `092855fc09c8c70edabd6e04d31dc547a9340996c8742592b0a5d641262b4e9c` |
| Builder filesystem                                                        | `a3599d4e682de776103a92fc7e6070f0a316a8d82234b37be1f4de07b218c455` |
| Application runtime                                                       | `fbd57d1e9422a9525498be4fd3ca01764dcac6b6787917737917019fb6a25aa7` |
| Patched static formatter                                                  | `140d842f3afe3b05fa3cb0650122dccd22d19c2f06e5d67754810b351e30b984` |
| Metadata probe                                                            | `61d6290ee84790a5706590641d5cf746283adad7cab92e9a0216f773b51eeaba` |

The fixture is `/var/tmp/cell-fs-metadata-qualified-fixture`, OCI manifest
`sha256:78763001e7efa22065658ebfe129fa24bc93a8ad975b9afcb1c57583c21edc78`.
Its receipt retains compiler identity and hashes for the C source, probe, and
fixture recipe. The compiler is static musl GCC 16.2.0. The guest kernel remains
Linux 6.1.188 and Firecracker remains 1.17.0.

| Report directory                                    | Result          | Checks |
| --------------------------------------------------- | --------------- | -----: |
| `/tmp/cell-fs-metadata-qualified-report`            | diagnostic_pass |     14 |
| `/tmp/cell-fs-metadata-image-diagnostics-qualified` | diagnostic_pass |     13 |
| `/tmp/cell-fs-metadata-stopped-copy`                | diagnostic_pass |      9 |
| `/tmp/cell-fs-metadata-retained-start`              | diagnostic_pass |     12 |
| `/var/tmp/cell-fs-metadata-reproducibility`         | pass            |      3 |

The image diagnostics regression covers malformed input, unsupported platforms,
conversion failure, registry errors, launch failure, actual application exit
status, legacy records, old-recipe rejection, and publication quota exhaustion
after builder completion. Its initial run expected recipe rejection during an
import; the actual guard rejects daemon startup. That failed report remains at
`/tmp/cell-fs-metadata-image-diagnostics`. The corrected driver checks the typed
startup failure and restarts with the compatible bundle for cleanup. All 15
recorded processes from the failed run were separately confirmed ended.

The final metadata and diagnostics reports retain process identities and driver
sources. `/tmp/cell-fs-metadata-audit.json` independently verifies their hashes,
27 completed checks, removal of state roots, and termination of 28 recorded
controller, supervisor, and VMM identities. The stopped-copy report separately
passes its nine management-guest checks. The retained-start regression uses an
older prepared fixture with the new host and bundle, and passes 12 checks,
including stopped management operations and pinned converted-image restart
after pruning and registry loss. These legacy drivers check process termination
but do not retain full process ledgers, so they are excluded from that audit.

Reproducibility compares separate output trees under different umasks,
timezones, and timestamp environment variables. Both builder manifests match
byte for byte, as do both prepared fixture manifests. This run reuses the Rust
build cache; it does not claim independent fresh Rust compilations.

All 200 workspace tests pass. Clippy with warnings denied, Rust and Nix
formatting, focused Python error checks, whitespace checks, and all 24 version
consistency checks pass. Logs use the `/tmp/cell-fs-metadata-` prefix. The normal
host executable was rebuilt after all-feature verification. A fresh
`nix develop` selects the patched formatter and runs Firecracker 1.17.0, with
readable and writable `/dev/kvm` and the host Rust 1.99.1 toolchain.

## Reproduce

Use fresh output and report directories:

```sh
	nix develop
	cargo build -p cell-cli --locked
	uv run --no-project scripts/build_fs_metadata_fixture.py \
		--output /var/tmp/cell-metadata-fixture
	uv run --no-project scripts/build_builder.py \
		--output /var/tmp/cell-metadata-guests
	uv run --no-project scripts/test_fs_metadata.py \
		--cell target/debug/cell \
		--assets /var/tmp/cell-metadata-guests/builder.json \
		--fixture /var/tmp/cell-metadata-fixture \
		--diagnostic-unjailed \
		--report-dir /tmp/cell-metadata-report
	uv run --no-project scripts/test_reproducible_guests.py \
		--report-dir /var/tmp/cell-metadata-reproducibility
```

For source timestamp tracing, pass
`--unpacker-wrapper guest/metadata-unpack-probe` to `build_builder.py` and
select that bundle in the metadata driver. The final qualified bundle uses the
ordinary unpacker without instrumentation.
