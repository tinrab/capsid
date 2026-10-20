# OCI filesystem metadata policy

Recipe `cell-builder-0.1.0/umoci-0.6.0/ext4-7` validates filesystem metadata
before the builder announces materialization or runs umoci. Unsupported
metadata fails the preparation with `invalid_input`. The failed operation keeps
its original attempt and diagnostic when the same request is replayed. It
publishes no prepared image.

## Supported input

The profile accepts regular files, directories, hard links, symbolic links,
FIFOs, and character and block device nodes. The numeric ownership range is
0 through 4294967294. Numeric IDs control ownership; user and group names in
tar headers are advisory. Hard-link metadata belongs to the target inode.
Linux symlink permission semantics apply.

PAX `SCHILY.xattr.*` records support UTF-8 attribute names in `user.*`,
`system.posix_acl_access`, `system.posix_acl_default`, and
`security.capability`. Attribute values remain binary. The capability encoding
must be Linux revision 2 with a 20-byte value and supported flag bits. Kernel
and formatter errors while applying supported attributes still fail conversion.
Other encodings and namespaces require an explicit future extension to this
profile.

The profile recognizes standard PAX path, link path, size, ownership, timestamp,
charset, and comment fields. Source `ctime`, names, comments, and charset
annotations do not establish runtime permissions or trigger content conversion.
Linux cannot restore a source inode's change time. Unknown PAX keys are
rejected, including filesystem flags, text ACL encodings, alternate xattr
encodings, creation times, Windows attributes, and unknown vendor extensions.
SELinux and other unsupported security labels are rejected.

Modification and access timestamps must fit the shared formatter and unpacker
range, from `-2147483648` through `9223372036.854775807` Unix seconds. Fractional
values must be exactly representable in nanoseconds. Additional trailing zeroes
are accepted because they do not change the value. Signed GNU base-256
timestamps are supported. Sparse-file encodings, global PAX headers, sockets,
and other unsupported entry types fail before unpacking.

Each PAX or GNU extension header has a 1 MiB limit, checked before its body is
allocated. This applies to layer validation and the outer OCI transport.
Duplicate PAX keys are rejected to prevent the verifier and unpacker from
selecting different values.

## Parser correction and timestamp limits

The pinned [upstream tar parser](https://github.com/composefs/tar-rs/blob/fc459c149f83bf4daceaa52e17d351989002e1a9/src/pax.rs)
splits PAX records at newlines. Cell's copy in `thirdparty/tar` instead uses the
declared record length. The regression includes NUL, newline, and non-UTF-8
value bytes, newline in an attribute name, and numeric records following binary
data. Malformed lengths end parsing with an error. They cannot resume at an
embedded record inside the malformed value. The copy retains its original
licenses, source identity, test archives, and a [local change note](../thirdparty/tar/CELL.md).

The parser change does not extract application files. Umoci remains the only
layer unpacker and runs inside the builder VM. The metadata policy lives in
`cell-image/src/metadata.rs`, where external layer data enters validation.

Umoci's [Lutimes implementation](https://github.com/opencontainers/umoci/blob/v0.6.0/internal/system/utime_unix.go)
converts timestamps through `time.Time.UnixNano`. Values beyond its signed
64-bit range can wrap. The validator rejects those values before conversion.
The [earlier formatter and OverlayFS corrections](filesystem-metadata.md)
remain in this recipe.

## Compatibility

The recipe bump makes older builder bundles incompatible with the new host.
Rebuild with `scripts/build_builder.py` before importing images. Existing
prepared images and instances retain their pinned filesystem and runtime.
Upgrading the controller does not validate or convert them again. Import old
content under a new name to apply the new validation policy.

The metadata profile covers filesystem preparation. It grants no host devices
or host privileges. Diagnostic VM results do not qualify host containment.

## Recorded qualification

| Artifact                                                  | SHA-256                                                            |
| --------------------------------------------------------- | ------------------------------------------------------------------ |
| `/tmp/cell-metadata-policy-final-normal`                  | `8e570ca22cf3a8a6e3ffb5074737f58544d00c555b4595f732fdd42810f76451` |
| `/var/tmp/cell-metadata-policy-final-guests/builder.json` | `e7a5b3c2e9fe319b83b547c9fb29adacd46f1b29a80c935d02adcb17abd11459` |
| Builder filesystem                                        | `14d6ae7bf793edb53893e9497356c5dd3f3654c5bec997eaf020d42085c7ba08` |
| Application runtime                                       | `fbd57d1e9422a9525498be4fd3ca01764dcac6b6787917737917019fb6a25aa7` |
| Fixture receipt                                           | `e8271f02ec0e8c1532f3909410b39196fcdb936f418971a66124ad229497bdb9` |

The expanded preservation fixture is
`/var/tmp/cell-metadata-policy-final-fixture`, manifest
`sha256:95469ca59b2e6000b4112fac3714aa52f80ffe93c3f7f9a87c5b9cf074f9ee9e`.
It retains the fixture recipe, C source, static probe, compiler identity, and
their hashes. The kernel remains Linux 6.1.188, Firecracker 1.17.0, and the
formatter remains the pinned timestamp-corrected e2fsprogs 1.47.4.

| Report directory                                      | Result          | Checks |
| ----------------------------------------------------- | --------------- | -----: |
| `/tmp/cell-metadata-policy-final-report`              | diagnostic_pass |     25 |
| `/tmp/cell-metadata-policy-final-preservation`        | diagnostic_pass |     14 |
| `/tmp/cell-metadata-policy-final-compatibility`       | diagnostic_pass |     19 |
| `/var/tmp/cell-metadata-policy-final-reproducibility` | pass            |      3 |

The policy driver submits 22 failing OCI inputs through the public import CLI.
Each retains `invalid_input`, no canonical resolution, confirmed builder
cleanup, no prepared image, and no application instance. Retained serial logs
must not contain the materialization announcement. A repeated failed request
returns the same attempt and failure. Two positive checks then run an actual
application VM: binary PAX data must preserve subsequent size, owner, and time
overrides, and a signed GNU timestamp must remain negative.

The preservation driver checks exact timestamp boundaries, negative fractional
zero, newline in an attribute name, binary values, ACL enforcement, file
capabilities, effective setuid and setgid identities, FIFO and device metadata,
whiteouts, hard-link write sharing, private instance state, retained restart,
and an unchanged prepared disk. It reads a guest character device and inspects
the block device's metadata without opening it.

Compatibility checks repeat the pinned Alpine, Debian, and distroless workflows,
including actual libc execution, simultaneous applications, daemon recovery,
signals, and immutable cache reuse. Cold imports took 11.662, 21.903, and 15.405
seconds respectively in this run. These are acceptance timings under concurrent
test activity, not a controlled performance comparison.

`/tmp/cell-metadata-policy-final-audit.json` verifies the policy and preservation
report hashes, archived driver hashes, executable and input hashes, 39 completed
checks, removed state roots, and termination of all 58 recorded process
identities. The older compatibility driver has no full process ledger and is
excluded from this audit. Its 19 checks remain separate evidence.

The direct old-bundle probe at `/tmp/cell-metadata-policy-recipe-guard.json`
records rejection of a recipe-6 bundle with `guest_incompatible`, before API
socket creation or any VM attempt. Separate guest builds under different
umasks, timezones, and timestamp environment variables reproduce the exact
qualified bundle above. They reuse the Rust cache and do not claim fresh
independent Rust compilations.

All 207 workspace tests and 117 vendored parser tests pass. Clippy with warnings
denied, Rust and Nix formatting, focused Python checks, whitespace checks, and
all 24 version consistency checks pass. Logs use the
`/tmp/cell-metadata-policy-` prefix. The normal host binary was restored after
all-feature checks. Earlier reports keep their original artifact identities.

## Reproduce

Use fresh output and report directories:

```sh
	nix develop
	cargo build -p cell-cli --locked
	uv run --no-project scripts/build_fs_metadata_fixture.py \
		--output /var/tmp/cell-policy-fixture
	uv run --no-project scripts/build_builder.py \
		--output /var/tmp/cell-policy-guests
	uv run --no-project scripts/test_metadata_policy.py \
		--cell target/debug/cell \
		--assets /var/tmp/cell-policy-guests/builder.json \
		--fixture /var/tmp/cell-policy-fixture \
		--diagnostic-unjailed --report-dir /tmp/cell-policy-rejection
	uv run --no-project scripts/test_fs_metadata.py \
		--cell target/debug/cell \
		--assets /var/tmp/cell-policy-guests/builder.json \
		--fixture /var/tmp/cell-policy-fixture \
		--diagnostic-unjailed --report-dir /tmp/cell-policy-preservation
	cargo test --manifest-path thirdparty/tar/Cargo.toml --locked
```
