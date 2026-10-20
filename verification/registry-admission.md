# Registry admission qualification

Registry downloads and archive creation now share resource promises with
applications, builders, management VMs, volume provisioning, and artifact
uploads. Declared service publishers participate in memory admission. A pull
waits before network access when either budget is unavailable.

## Results

Qualified on 2026-10-19 with Linux 6.18.56, Firecracker 1.17.0, and real KVM.
VM checks use explicit diagnostic execution. No guest artifact changed.

| Suite                                                     | Checks | Report                                                    |
| --------------------------------------------------------- | -----: | --------------------------------------------------------- |
| Registry admission, thread lifetime, and pinned recovery  |     19 | `/tmp/cell-registry-closeout-qualification-2/report.json` |
| Shared admission, uncertain ownership, and receipt replay |     15 | `/tmp/cell-registry-closeout-shared/report.json`          |
| Public pulls, normal executable                           |     11 | `/tmp/cell-registry-closeout-pulls-normal/report.json`    |
| Public pulls, fault recovery                              |     17 | `/tmp/cell-registry-closeout-pulls-fault/report.json`     |
| Automatic cold runs and creation recovery                 |     18 | `/tmp/cell-registry-closeout-auto-runs-2/report.json`     |

These reports provide 34 checks with archived driver identities, executable
and fixture hashes, and 70 ended recorded process identities. The baseline
separately records five ended identities. Acquisition thread identities are
recorded within their owning daemon; waiting for the actual daemon exit
establishes their termination. The process observer's ledger covers the
controller and the supervisors, VMMs, guards, and formatters it records. It
does not claim observation of every short-lived host process.

The three regression reports additionally pass 46 checks, including all three
source interruption boundaries, mutable-tag publication ordering, automatic
cold runs, offline policy, cancellation, and creation recovery. Their older
reports omit their own driver hash, state-root field, and complete process
ledger. Exact executable hashes and copies of the executed drivers are
retained. `/tmp/cell-registry-closeout-regressions.json` checks their counts
and executable matches while preserving that narrower provenance scope.
There are 80 passing functional checks in total.

The corrected acquisition remains queued while a paused application owns a
future disk promise. Controller loss preserves that wait. Releasing the
application admits the original pull. In the opposite direction, a source
worker blocks a competing application, artifact upload, builder, and second
pull when their combined disk promises do not fit. Memory checks cover both
application and acquisition admission, including the inclusive boundary with
a zero-replica service's 32 MiB publisher reservation.

A fault checkpoint holds a worker after its acquired event. Its budget,
slot, and archive pin remain owned until the actual thread ends. The test's
local builder uses a different transport digest, so it cannot accidentally
protect that archive during pruning. Graceful shutdown retains the node
state lock while either source worker remains paused. Restart reuses both
committed selections without another manifest request after a tag change.

A separate valid layer exercises cancellation during an actual network read.
Only one byte exists in staging when shutdown begins; it never becomes a CAS
object. Shutdown completes in 0.007 seconds. Restart completes the original
selection despite another tag change, and the resulting image runs in a VM.
This timing describes cancellation in this fixture, not an upper bound for
blocking host filesystem operations.

All 219 workspace Rust tests pass with all features. Clippy with warnings
denied, Rust formatting, Python lint and syntax, whitespace, and the 25
protocol-version checks pass. The added Rust test proves that shutdown drops
pending selection acknowledgements before joining their workers. Logs are
`/tmp/cell-registry-closeout-all-features-rust.log` and
`/tmp/cell-registry-closeout-clippy.log`.

The combined audit is `/tmp/cell-registry-closeout-audit.json`, using
`/tmp/cell-registry-closeout-manifest.json`. Six altered reports are rejected
for missing capacity overlap, premature thread release, a vacuous archive
pin, a lost shutdown lock, ignored publisher memory, or a changed partial
download selection. The negative driver and results are
`/tmp/cell-registry-closeout-negative.py` and
`/tmp/cell-registry-closeout-negative.json`.

| Artifact                | SHA-256                                                            |
| ----------------------- | ------------------------------------------------------------------ |
| Normal CLI              | `937cebd26d62764acc2a6db673e26aa245b57a8d75c05d5da28998424e194d74` |
| Fault CLI               | `4bddc1ad40fb6f32a4bdb43d13069680d3bab8bfadad69656736720c7907ee08` |
| Baseline CLI            | `3c4e44e65b3cfab77cd350493fc8e245b83ebfef68f3924fe41bc6a979e5d6df` |
| Lease probe             | `65d40fa4dc60b1a5cfc4ff2ef469d884140db0b81f8c18c394732e71d38e75d0` |
| Builder assets manifest | `e7a5b3c2e9fe319b83b547c9fb29adacd46f1b29a80c935d02adcb17abd11459` |

Normal and fault executables are `/tmp/cell-registry-closeout-normal` and
`/tmp/cell-registry-closeout-fault`. Guest artifacts remain the
[metadata-policy bundle](metadata-policy.md).

## Reproduced defect and corrected ownership

`/tmp/cell-registry-admission-baseline-2/report.json` reproduces the defect
against the preceding upload-qualified executable. A trusted application
supervisor pauses before allocating its writable disk. Free space exceeds the
old 2 GiB source preflight, but the application already owns most of it. The
old source worker starts network resolution in that promised capacity. The
baseline does not need to allocate a giant candidate disk to demonstrate the
overlap.

Each admitted acquisition now reserves 256 MiB of host memory and its full
2 GiB temporary disk allowance, in addition to the shared 512 MiB headroom.
The temporary allowance covers bounded source blobs, the acquisition plan,
the generated transport archive, and its publication copy. Allocated files
also reduce free space, making admission conservative during active work.
The two-worker concurrency limit remains unchanged.

The control actor refreshes the source budgets before application mutations
and after polling source completions. Every new source worker sees preceding
source admissions in the same poll. Unreadable shared ownership prevents new
acquisition while preserving committed selections and existing operations.

Terminal events do not prove thread termination. The controller joins the
finished worker before releasing its budget. It persists the archive in the
pull record before dropping the ephemeral pin, so that durable GC root protects
the later preparation handoff. During shutdown it cancels every worker, drops all queued
acknowledgements, and then joins all workers before releasing the state lock.
Blocking filesystem tasks can delay completion and retain ownership throughout.
An upgrade from an older controller with detached source workers must wait
for the old process to exit before starting its replacement.

Persistent versions remain controller 22, worker 9, supervisor snapshot 3,
and disk group receipt 2. The added counters and join handles belong to the
running controller; no durable pull or guest protocol shape changed.

The first cancellation fixture incorrectly assumed that the hello and
non-root inputs used different layers. The corrected driver constructs an
additional layer and updates both the config diff ID and manifest descriptor.
Another fixture attempt omitted `egress = "none"` on its zero-replica service
and failed host-tool validation. Neither failed report counts as a pass.
The cold-run regression also had a stale assertion for a generic acquisition
failure phrase. It now verifies the child pull's `invalid_input` category,
checksum-mismatch cause, and their propagation into the original run result.
The failed report and original driver are retained; the corrected run passes
all 18 checks.
Namespace fixture teardown is external, after recorded processes end, and is
not evidence of product garbage collection for uncertain operations.

## Reproduce

Use the host Rust toolchain in the existing development environment. These
drivers require KVM, user and mount namespaces, and at least 3 GiB available
host RAM. They mount a bounded private tmpfs without modifying host mounts.
Use fresh report directories.

```sh
cargo test --workspace --all-features --locked
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo build -p cell-cli --locked
cargo build -p cell --example disk_lease --locked
cargo build -p cell-cli --features fault-injection --locked --target-dir target/faults

cell_assets=/var/tmp/cell-metadata-policy-final-guests/builder.json
cell_prepared=/var/tmp/cell-readiness-checked-guests/fixture/prepared.json

uv run --no-project scripts/test_registry_admission.py \
  --cell target/faults/debug/cell \
  --probe target/debug/examples/disk_lease \
  --assets "$cell_assets" --prepared "$cell_prepared" \
  --diagnostic-unjailed --report-dir /tmp/cell-registry-evidence

uv run --no-project scripts/test_builder_admission.py \
  --cell target/faults/debug/cell \
  --probe target/debug/examples/disk_lease \
  --assets "$cell_assets" --prepared "$cell_prepared" \
  --diagnostic-unjailed --report-dir /tmp/cell-registry-shared-evidence

uv run --no-project scripts/test_pulls.py \
  --cell target/debug/cell --assets "$cell_assets" \
  --diagnostic-unjailed --report-dir /tmp/cell-registry-normal-regression

uv run --no-project scripts/test_pulls.py \
  --cell target/faults/debug/cell --assets "$cell_assets" --faults \
  --diagnostic-unjailed --report-dir /tmp/cell-registry-fault-regression

uv run --no-project scripts/test_auto_runs.py \
  --cell target/faults/debug/cell --assets "$cell_assets" --faults \
  --diagnostic-unjailed --report-dir /tmp/cell-registry-cold-run-regression
```

The audit manifest binds report directories, archived drivers, executable
paths, exact check counts, and auxiliary hashes. Re-run the recorded audit:

```sh
uv run --no-project scripts/audit_registry_admission.py \
  --manifest /tmp/cell-registry-closeout-manifest.json \
  --qualification-dir /tmp/cell-registry-closeout-qualification-2 \
  --baseline-dir /tmp/cell-registry-admission-baseline-2 \
  --baseline-cell /tmp/cell-upload-reuse-fault \
  --output /tmp/cell-registry-audit.json
```

## Remaining scope

The wider interruption and phase-release gates remain open in [todo.md](../todo.md).
These results use one host and do not qualify the separate-machine installation
and deployment workflow. Native release archives also need rebuilding and
qualification with the updated host executable before they represent this code.
