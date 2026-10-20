# Durable replica ownership

The workload now owns desired configuration and a uniform replica list.
Each replica owns its serving selection, instance, and
revision rollout. Declaration removal cancels every replica's pending launches
in the acceptance transaction. Name release waits for every replica's cleanup
and publisher termination.

This completes the ownership prerequisite in the [scaling design](../docs/scaling-design.md).
Declarations still accept exactly one replica. Desired-count reconciliation,
route-set publisher control, and CLI scaling remain unfinished.

This record covers the schema-17 delivery. [Revision acquisition verification](revision-acquisition.md)
covers the subsequent separation of image acquisition from replica creation.

## Reproduce

Preserve a real schema-16 executable before building the new source. It must
support revision updates and fenced independent publishers. Editing the
database version does not substitute for that executable in the VM proof.

```sh
nix develop
CARGO_INCREMENTAL=0 cargo build --workspace --locked -j 2
uv run --no-project scripts/test_replica_ownership.py \
    --older /path/to/schema-16/cell \
    --assets ./fixtures/builder/builder.json \
    --diagnostic-unjailed --report-dir /tmp/cell-replica-upgrade-NEW
```

The builder bundle and both OCI fixtures must already exist. Build them with
`scripts/build_builder.py` and `scripts/build_oci_fixture.py`, including the
`identity` fixture mode, as described in [workload verification](workloads.md).
Each report directory must be new.

The driver creates all legacy state through the old CLI and controller. It
upgrades a running HTTP service with an unready replacement, a manually stopped
service with a named volume, and a completed finite job. It checks:

- The new CLI refuses mutation against the old daemon before changing its state.
- Migration retains both live application attempts and the publisher process.
- Serving revision, candidate selection, pinned images, manual stop, job result,
  and original deployment receipts survive without rerunning applications.
- New replica IDs remain stable across a second controller restart.
- The existing candidate completes its update, and rollback uses the original
  pinned image after the registry tag changes.
- Explicit start retains private files and the original volume identity.
- Cleanup removes observed application, publisher, and builder processes; the
  real older controller rejects the upgraded database.

Reports include old and new inspections, executable and driver hashes, guest
assets, process identities, and retained state when cleanup cannot be proven.

## Store and compatibility checks

Controller schema 17 and workload/update capabilities 2 make the ownership
change explicit. Migration and schema advancement share one SQLite transaction.
Worker, supervisor, guest, and publisher file formats remain unchanged.

The added store tests prove sibling state isolation, stale observation rejection,
atomic cancellation across two pending replica launches, delayed name release,
stable IDs after reopen, legacy launch and rollout preservation, and full
migration rollback on an invalid record. The two-replica store fixture is a
transaction test. It does not demonstrate multiple running microVM replicas.

The workspace passed 173 Rust tests with and without all features, warning-denied
Clippy, formatting, and all 22 generated protocol checks.

## Recorded real-VM evidence

Completed normal diagnostic reports:

| Report directory                     | Checks | Coverage                                                                                         |
| ------------------------------------ | -----: | ------------------------------------------------------------------------------------------------ |
| `/tmp/cell-replica-ownership-final`  |      7 | Actual schema-16 upgrade, retained execution, receipts, update, rollback, and cleanup            |
| `/tmp/cell-replica-workloads`        |     11 | Deployment, replay, stop/start, volumes, removal, and downgrade guard                            |
| `/tmp/cell-replica-jobs`             |     13 | Results, retry policy, uncertainty, timeout, controller loss, and cleanup                        |
| `/tmp/cell-replica-publications`     |      9 | Independent listeners, readiness, stream accounting, recovery, and cleanup                       |
| `/tmp/cell-replica-updates-normal-3` |      9 | Actual schema-14 upgrade, unsafe publisher guard, update, rollback, drain, and exclusive volumes |

These reports used normal executable SHA-256
`b9cf82f65aee381d8a4589600cd25434827ce814b76d15465e5e0aa9860e6262`.
The schema-16 upgrade source is SHA-256
`1fe5d4d840ceaabbc650a0625b77bde8ed96ce86915b6adabac9221a56a7f97a`.

The checkpoint executable is SHA-256
`663e34f3c402a63acb99833958bbc429652906e000f42f52538e56c056a79cf0`.
`/tmp/cell-replica-workloads-fault` passed 16 checks, including all four workload
interruption boundaries and atomic cancellation before instance creation.
`/tmp/cell-replica-publications-fault` passed 11 checks, including deletion
before publisher identity publication and confirmed exit before name release.
`/tmp/cell-replica-updates-fault` passed 12 checks, including all five rollout
interruption boundaries, manual-stop cancellation, atomic serving and candidate
removal, and termination-confirmed stateful replacement.

The eight completed reports contain 88 checks. Each reports `diagnostic_pass`,
no cleanup error, and no retained node state. The aggregate audit is
`/tmp/cell-replica-evidence-audit.json`. It also records two superseded driver
failures: an incorrectly grouped condition and an expectation that assumed an
older publisher lacked a capability it already supported. The driver was
corrected, and subsequent runs passed. The failed runs retain state for
inspection and have no live recorded processes. Across the eight passing
reports, the audit confirms that all 149 recorded process identities have ended.

Diagnostic runs use real KVM and Firecracker. They do not qualify the deferred
jailed deployment path or establish that service scaling is complete.
