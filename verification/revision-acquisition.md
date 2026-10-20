# Revision acquisition independent of VM creation

Schema 18 gives each revision a durable acquisition identity. A selected image
and resolved process configuration remain owned by the revision when a launch
is cancelled or no replica exists. Launch requests consume that selection with
their own instance names. They do not resolve an image alias again.

The implementation uses the existing registry and builder pipelines. Acquisition
progress lives in `workload_sources`, separately from immutable definitions and
replica state. At most 128 acquisitions can be queued or acquiring. An existing
request keeps its identity under admission pressure. Ready and failed selections
are terminal, and controller recovery does not reset them.

## Verification commands

Use the host Rust toolchain inside the locked development environment. The
builder bundle and both OCI fixtures must exist as described in
[workload verification](workloads.md).

```sh
nix develop
CARGO_INCREMENTAL=0 cargo test --workspace --all-features --locked -j 2
CARGO_INCREMENTAL=0 cargo clippy --workspace --all-targets --all-features \
	--locked -j 2 -- -D warnings
CARGO_INCREMENTAL=0 cargo build --workspace --locked -j 2
uv run --no-project scripts/test_replica_ownership.py \
	--older /path/to/schema-17/cell --older-schema 17 \
	--assets ./fixtures/builder/builder.json --diagnostic-unjailed \
	--report-dir /tmp/cell-source-upgrade-NEW
```

The upgrade driver also accepts a schema-16 executable with `--older-schema 16`.
It creates state through the actual old controller. Both upgrades preserve the
serving and candidate VMs, publisher process, manual stop, job result, volume,
launch identities, and deployment receipts. Source selections come from those
records, including the exact resolved configuration. A second restart keeps
the new source identities stable. The older controller rejects schema 18.

Build a separate checkpoint executable to run interruption cases:

```sh
CARGO_TARGET_DIR=/var/tmp/cell-source-fault-build CARGO_INCREMENTAL=0 \
	cargo build -p cell-cli --features fault-injection --locked -j 2
uv run --no-project scripts/test_updates.py \
	--cell /var/tmp/cell-source-fault-build/debug/cell \
	--assets ./fixtures/builder/builder.json --faults --diagnostic-unjailed \
	--report-dir /tmp/cell-source-updates-NEW
```

Every report directory must be new. The update fault suite adds a case that
acquires an image while VM creation is paused. Manual stop then cancels the
launch before its VM exists. The test changes the registry alias, pulls its new
content, prunes the cache, restarts the controller, and replays the cancelled
deployment receipt. Explicit rollback selects the acquired revision through a
fresh launch request. The test verifies its image and manifest, real HTTP
response, and absence of registry requests during rollback.

## Store invariants

The added tests verify:

- A source can pin an image before any VM exists and retain its cache root with
  no replica records. Reopen and receipt replay preserve that selection.
- Declaration removal releases the source's cache root after cleanup, while its
  historical selection stays inspectable.
- Removal fences late source progress and instance creation in the acceptance
  transaction, including launches that have no ordinary run intent.
- Migration preserves an original launch's resolved configuration and a pending
  acquisition's child identity.
- The pending-source limit rejects activation without changing the deferred
  request. Existing progress remains available, and completed work frees capacity.

The no-replica case is a store test. Declarations still accept exactly one
replica. It does not establish CLI scaling or a complete scale-to-zero workflow.

## Recorded evidence

The workspace passed 177 Rust tests, warning-denied Clippy, formatting, and all
22 generated protocol checks. Workload and update capabilities are version 3.
Worker, supervisor, guest, and publisher file formats are unchanged.

| Report directory                   | Checks | Coverage                                                                                                            |
| ---------------------------------- | -----: | ------------------------------------------------------------------------------------------------------------------- |
| `/tmp/cell-source-upgrade16`       |      7 | Actual schema-16 upgrade, retained execution, source selection, rollback, and cleanup                               |
| `/tmp/cell-source-upgrade17`       |      7 | Actual schema-17 upgrade with stable replica identities and migrated source selection                               |
| `/tmp/cell-source-workloads`       |     11 | Deployment, replay, stop/start, volumes, removal, and downgrade guard                                               |
| `/tmp/cell-source-jobs`            |     13 | Completion, retries, uncertainty, timeout, controller recovery, and volume retention                                |
| `/tmp/cell-source-updates-normal`  |      9 | Update, rollback, draining, exclusive volumes, and actual previous-controller guard                                 |
| `/tmp/cell-source-publications`    |      9 | Listener ownership, readiness, recovery, and acquisition deferred on bind conflict                                  |
| `/tmp/cell-source-workloads-fault` |     16 | All workload interruption boundaries and creation fencing with a retained revision pin                              |
| `/tmp/cell-source-updates-fault`   |     13 | Rollback without an original VM, all rollout interruption boundaries, draining, cancellation, and exclusive volumes |

Normal executable SHA-256:
`3053458e50ecae2ea318de75ecb6539df5a650a07ed5c5bf26d663f09c6d17e0`.
Checkpoint executable SHA-256:
`00665f3a802ba784406ebf7c97bd66773d2be1236e0a5cf7e4b0a7e1d6d6848d`.
Reports retain driver hashes, asset identities, and observed process identities.

The eight reports contain 85 checks. Each reports `diagnostic_pass`, no cleanup
error, and no retained node state. `/tmp/cell-source-evidence-audit.json` records
their executable hashes and verifies that their recorded processes have ended.

These runs use real KVM and Firecracker in diagnostic mode. They do not qualify
the deferred jailed path or complete the scaling milestone.
