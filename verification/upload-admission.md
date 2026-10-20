# Artifact upload admission qualification

Artifact staging now shares disk promises with applications, builders,
file-management jobs, and volume provisioning. The controller admits each new
staging allocation before its writer starts. Streaming and hashing run outside
the controller loop.

## Results

Qualified on 2026-10-19 with Linux 6.18.56, Firecracker 1.17.0, and real KVM.
VM checks use explicit diagnostic execution. No guest artifact changed.

| Suite                                                          | Checks | Report                                             |
| -------------------------------------------------------------- | -----: | -------------------------------------------------- |
| Upload allocation, cancellation, cached reception, and restart |     16 | `/tmp/cell-upload-final-qualification/report.json` |
| Shared admission, unknown ownership, and receipt replay        |     15 | `/tmp/cell-upload-final-shared/report.json`        |
| Cache quota and transfer recovery                              |     12 | `/tmp/cell-upload-final-cache/report.json`         |
| OCI import and application lifecycle                           |     19 | `/tmp/cell-upload-final-images/report.json`        |

The two core reports provide 31 checks with archived driver identities,
exact binary and fixture hashes, and 50 ended recorded process identities.
The baseline separately records 5 ended identities. The two older
regression drivers contribute another 31 passing checks with the final normal
executable. Their reports omit their own driver hash, state-root field, and
complete process ledger. The audit records those omissions and keeps their
scope separate from the core proof. Source copies accompany those reports.
There are 62 passing functional checks in total.

The production HTTP deadline returned after 120.00 seconds while its
allocation task remained paused. Application and competing-upload admission
still failed, and a replacement daemon could not take the state lock. The
remaining checks prove actual allocation before promise release, small-VM
admission without a duplicate charge, successful publication, wrong-checksum
rejection, and controller-loss recovery. Cached reception succeeds with less
free space than another staging copy needs. It still rejects wrong incoming
bytes and preserves the cached inode. A known import request also replays
through unreadable builder ownership while new uploads fail before staging.

All 218 workspace Rust tests and Clippy pass. The added tests cover physical
allocation, failed-allocation promise release, and an independent GC pin for
cached reception. Formatting, Python lint and syntax, whitespace, and all 25
protocol-version checks pass. Logs are `/tmp/cell-upload-reuse-rust.log` and
`/tmp/cell-upload-reuse-clippy.log`.

The combined audit is `/tmp/cell-upload-final-audit.json`. Five altered reports
are rejected for missing capacity overlap, sparse output, a lost timeout fence,
unchecked cached input, or blocked receipt replay. The negative audit driver
and result are `/tmp/cell-upload-final-negative.py` and
`/tmp/cell-upload-final-negative.json`.

| Artifact            | SHA-256                                                            |
| ------------------- | ------------------------------------------------------------------ |
| Normal CLI          | `6d9e34a50d0e72a3fdb29879d1af6d6e71eba8759ffcc46c490607b42fd94d8a` |
| Fault CLI           | `3c4e44e65b3cfab77cd350493fc8e245b83ebfef68f3924fe41bc6a979e5d6df` |
| Probe               | `65d40fa4dc60b1a5cfc4ff2ef469d884140db0b81f8c18c394732e71d38e75d0` |
| Preceding fault CLI | `cfa1f55f04e118d0f0d5b58d355c16cd00da19d02a594225306814be503d1c9e` |

## Reproduced defect

The baseline checks free space independently of managed-work reservations.
The fixture pauses an application before its 256 MiB private disk is allocated,
then submits a 512 MiB artifact upload with about 1100 MiB free. The upload fits
its own 512 MiB cleanup allowance but cannot also honor the application promise.
The preceding executable creates its sparse staging file anyway.

`/tmp/cell-upload-baseline-2/report.json` records the actual filesystem free
space, application owner, declared input length, and sparse staging inode.
Its archived driver uses private user and mount namespaces with an owned tmpfs.
Changing that tmpfs's capacity does not fill or remount the host filesystem.
The fixture confirms all recorded node processes have ended before removing
its owned state.

## Admission and allocation

Only the controller creates upload promises. Each promise rounds the declared
input length to the filesystem allocation block size and participates in
application and builder admission. A blocking allocation task owns the promise,
including after its async HTTP caller disconnects or times out.

Before streaming, the task preallocates the complete staging file, syncs it,
and checks its length and allocated blocks. Those blocks reduce actual free
space before the future promise is released. Stream writes cannot extend the
file beyond the declared length. The guarantee for writes within a successfully
allocated range is documented in the [Linux fallocate contract](https://man7.org/linux/man-pages/man2/fallocate.2.html).

Existing immutable artifacts take a separate path. The cache pins an existing
object while holding the GC lock, then verifies its size and checksum. The
incoming stream still has to match the declared length and checksum, but it
needs no new staging file. This permits cached-source request replay when new
allocations are blocked by unreadable resource ownership or insufficient space
for another copy. It also preserves the original cache inode.

The two-transfer concurrency limit remains unchanged. The artifact handler
has a 120-second HTTP deadline covering admission, allocation, streaming,
verification, and publication. Reads
also retain their 10-second idle limit. An HTTP timeout does not kill a blocking
filesystem operation. Its future disk promise and transfer permit remain owned
until allocation ends. Graceful shutdown retains the daemon state lock until
all transfer permits return, preventing a replacement daemon from forgetting
unfinished allocation. After actual process death, no old allocation task can
continue, and normal cache recovery collects its dead-owner staging.

The cache's logical publication quota remains separate from physical staging
and managed-work reservations. Both budgets must fit for a new staged object.
Cached content uses its verified object directly and does not create another
physical copy.

No persistent data shape or guest artifact changes. Controller and worker
versions remain 22 and 9, supervisor snapshots remain 3, and disk group receipts
remain 2. The new future-byte count belongs to one running controller and its
blocking tasks. The daemon lock protects that lifetime across replacement.

## Remaining scope

At the time of this upload qualification, registry acquisition still had a
separate temporary-space preflight. The subsequent [registry qualification](registry-admission.md)
closes its shared resource admission and worker lifetime checks. These upload
results do not close the wider resource, interruption, or phase-release gates.

## Reproduce

Build with the host Rust toolchain inside the existing development environment.
The namespace drivers require a fault-injection executable and available KVM.
The drivers check available host RAM before using tmpfs as the bounded test
filesystem. Use a fresh report directory each time.

```sh
cargo test --workspace --all-features --locked -j 2
cargo clippy --workspace --all-targets --all-features --locked -j 2 -- -D warnings
cargo build -p cell-cli --locked -j 2
cargo build -p cell-cli --features fault-injection --locked -j 2 --target-dir target/faults

cell_assets=/var/tmp/cell-metadata-policy-final-guests/builder.json
cell_prepared=/var/tmp/cell-readiness-checked-guests/fixture/prepared.json

uv run --no-project scripts/test_upload_admission.py \
	--cell target/faults/debug/cell \
	--probe /tmp/cell-application-formatter-probe \
	--assets "$cell_assets" --prepared "$cell_prepared" \
	--allocation-timeout --diagnostic-unjailed \
	--report-dir /tmp/cell-upload-evidence

uv run --no-project scripts/test_builder_admission.py \
	--cell target/faults/debug/cell \
	--probe /tmp/cell-application-formatter-probe \
	--assets "$cell_assets" --prepared "$cell_prepared" \
	--diagnostic-unjailed --report-dir /tmp/cell-upload-shared-evidence

uv run --no-project scripts/test_cache.py \
	--cell target/debug/cell --report-dir /tmp/cell-upload-cache-evidence
uv run --no-project scripts/test_images.py \
	--cell target/debug/cell --assets "$cell_assets" \
	--diagnostic-unjailed --report-dir /tmp/cell-upload-images-evidence
```

Add `--baseline` to the upload driver with a preceding fault executable to
reproduce the admitted overlap. The qualified run uses the real 120-second
production limit and does not change host clocks. The guest artifacts above
come from the existing [reproduction workflow](reproducible-guests.md). Build
`cell`'s `disk_lease` example if the probe is unavailable.

The manifest binds each core report to its archived driver, observer, executable,
probe, archive, and guest inputs. Supplementary legacy reports retain only
their original fields; the audit records their missing provenance fields.

```sh
uv run --no-project scripts/audit_upload_admission.py \
	--manifest /tmp/cell-upload-final-manifest.json \
	--qualification-dir /tmp/cell-upload-final-qualification \
	--shared-dir /tmp/cell-upload-final-shared \
	--baseline-dir /tmp/cell-upload-baseline-2 \
	--baseline-cell /tmp/cell-application-formatter-fault \
	--normal-cell /tmp/cell-upload-reuse-normal \
	--cache-dir /tmp/cell-upload-final-cache \
	--images-dir /tmp/cell-upload-final-images \
	--output /tmp/cell-upload-final-audit.json
```
