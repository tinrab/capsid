# Builder concurrency acceptance

The [pipeline supervision qualification](builder-pipeline.md) repeats this
suite with controller schema 21 and an observer that also records lifetime
guards and host formatters. The original results below retain their own
executable and observer scope.

The daemon now admits two image preparations by default. Set
`daemon --builder-concurrency 1..=4` to select another limit. Active preparations
and preparations with unknown outcomes retain their slots. Reducing the limit
on restart preserves existing work and delays new admission.

Identical uploads already shared one durable preparation. Different archive
encodings already used a canonical conversion lock after guest-side source
validation. The missing behavior was independent progress: the controller
previously required every other builder reservation to be zero before
starting a queued operation.

Admission now compares the active count with the configured limit. It counts
existing builder memory alongside application and management reservations.
It also reserves each active builder's full temporary disk allowance before
checking whether another builder fits. Free-space accounting is conservative:
partly allocated work keeps its full allowance until termination is confirmed.

The [image contract](../docs/images.md#cache-identities-and-recovery) describes cache
identity, and [the test driver](../scripts/test_builder_concurrency.py) exercises
the actual daemon, independent supervisors, Firecracker VMs, and conversion
locks. It uses attempt-specific checkpoints available only in the explicit
fault-injection build. No protocol, bundle, or database version changed.

## Recorded acceptance

`/tmp/cell-builder-concurrency-qualified/report.json` passed eight checks:

- Concurrent aliases and original-request replay share one preparation attempt.
- An unrelated image completes while the first builder VM is paused.
- A third distinct upload stays queued at the default limit of two.
- Different transport archives of one manifest share an exclusive conversion
  lock and publish one materialization.
- Controller restart with limit one adopts existing work, preserves its
  attempts, and eventually admits the queued upload. The waiting conversion
  reuses the published result.
- The shared prepared image runs in a real application VM.
- With limit four, four supervisors reach their preparation checkpoint while
  the fifth upload remains queued. All five then complete through cache reuse.
- Limits zero and five fail at CLI parsing before daemon startup.

The driver records 21 process identities. Every recorded controller,
supervisor, and VMM ended, and the test's state directory was removed.

`/tmp/cell-builder-concurrency-image-faults/report.json` passed the existing
18-check image interruption suite on the same fault executable. It covers
lost responses, controller restarts, pruning during pending and completed
preparation, cache-hit publication races, interrupted publication, corrupt
source rejection, and canonical commit recovery after supervisor loss. Its
15 recorded process identities ended, with no retained state or cleanup error.

The combined audit validates current driver and executable hashes, the new
test's guest-bundle and input-archive identities, 26 completed checks, and
36 unique ended process identities:

```sh
uv run --no-project scripts/audit_scaling_reports.py \
	--manifest /tmp/cell-builder-concurrency-current-manifest.json \
	--output /tmp/cell-builder-concurrency-current-audit.json
```

`/tmp/cell-builder-concurrency-cache-limits/report.json` passed five separate
checks using the normal executable. A real completed builder hits its cache
quota, publishes no partial result, releases its reservation, and recovers
through an explicit new request after the limit increases. The converted
image then runs in an application VM. That older driver does not record the
same process ledger, so its checks are separate from the combined audit.
Its owned directory was removed, and no running process argument refers to
that test directory.

## Reproduce the failure and acceptance

The baseline executable `/tmp/cell-builder-serial-before-fault` has SHA-256
`8a9f19a6668ff150acfebe19b98c260c4f322c23e2d8bd8f0651d8d102847321`.
It includes the attempt-specific test checkpoints but retains the original
one-builder admission rule. `/tmp/cell-builder-concurrency-before/report.json`
records the expected failure: an unrelated import could not finish while the
first builder VM was paused. The identical-upload sharing check passed.
Cleanup completed, and all five recorded process identities ended. The failed
run retains its exact driver and diagnostic state.

Build and run with host Rust in the development environment:

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=target/faults \
	cargo build -p cell-cli --features fault-injection --locked -j2
uv run --no-project scripts/test_builder_concurrency.py \
	--cell target/faults/debug/cell \
	--assets /var/tmp/cell-readiness-checked-guests/builder/builder.json \
	--diagnostic-unjailed \
	--report-dir /tmp/cell-builder-concurrency-new
```

Choose a fresh report directory. The checked guest bundle has SHA-256
`c13abaf0ec7c212b8cc44fc750a1c063751e78581496a6dc9e3612694367a3e6`.
The driver uses the repository's small hello and non-root OCI archives. It
repackages them with changed tar metadata to produce different transport
digests without changing their OCI manifest identities.

## Current executables

| Executable                             | SHA-256                                                            |
| -------------------------------------- | ------------------------------------------------------------------ |
| `/tmp/cell-builder-concurrency-normal` | `4ee30f9eda61106db6f7d07fef232a6f9222b36f837eccc3fff299417bacfbbb` |
| `/tmp/cell-builder-concurrency-fault`  | `6c376108c9d36490d5068a466f6cfd540f14ae02b2a9dab545062ceadd3034dc` |

The source passed 196 workspace tests, warning-denied Clippy, formatting,
Python lint, and 24 protocol-version checks. Retained logs are
`/tmp/cell-builder-concurrency-rust-tests.log`,
`/tmp/cell-builder-concurrency-clippy.log`, and
`/tmp/cell-builder-concurrency-normal-build.log`.

These executables extend the development build. Previously qualified native
archives retain their original executable hashes and default builder limit.
The tests use diagnostic execution; jailed execution remains deferred.
