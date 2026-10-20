# First declarative service delivery

This record covers the original `never` policy delivery. The subsequent shared
automatic restart engine is covered in [restart verification](restart.md).
Current replica ownership and schema-17 upgrade evidence are recorded in
[replica ownership verification](replica-ownership.md).

The implemented contract is [declarative services](../docs/workloads.md). This
delivery supports one service, one immutable revision, and `restart = "never"`.
It does not complete milestone 3's restart, job, health, update, rollback, or
scaling requirements.

## Reproduce the checks

Build the normal executable and trusted assets inside the locked environment:

```sh
nix develop
CARGO_INCREMENTAL=0 cargo build -p cell-cli --locked -j 2
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/build_oci_fixture.py
uv run --no-project scripts/build_oci_fixture.py --mode identity \
	--output ./fixtures/oci/identity
uv run --no-project scripts/test_workloads.py --diagnostic-unjailed \
	--report-dir /tmp/cell-workloads-NEW
```

Each report directory must be new. For the interruption suite, build a separate
executable so enabling checkpoints does not replace the normal CLI:

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/var/tmp/cell-workloads-fault-build \
	cargo build -p cell-cli --features fault-injection --locked -j 2
uv run --no-project scripts/test_workloads.py --diagnostic-unjailed --faults \
	--cell /var/tmp/cell-workloads-fault-build/debug/cell \
	--report-dir /tmp/cell-workloads-faults-NEW
```

The driver accepts `--assets` for an independently built bundle and `--older`
for an executable predating controller schema 10. A real old executable is
needed for the downgrade check; changing `PRAGMA user_version` alone does not
exercise an older controller.

## Verified behavior

`/tmp/cell-workloads-main-atomic/report.json` passed 11 checks. It used normal
CLI SHA-256
`2bf51b07e9a7db43ee328dbba0250df7972249494e26352be492366bcad64c3f`.
`/tmp/cell-workloads-faults-atomic/report.json` passed 16 checks using
checkpoint-enabled CLI
`32d441159e93bb2358d2a67f77cf9376f7c7862cdcf6135dc9b76b384bc02e6a`.
Both reports record driver SHA-256
`720b1edcf5f31a13441b00c6e9aa9597985a0569bf0fb1d2b2577098629345e5`.
The reports identify the exact builder bundle and OCI manifest used.

The normal suite proves:

- Unsupported configuration fails before a declaration or registry request.
- A normal `deploy` acquires an OCI image and launches its declared process,
  environment, and resources in a real VM.
- Concurrent equivalent submissions share workload, revision, instance,
  attempt, and original tag selection without another application execution.
- A discarded response and controller loss preserve the live attempt.
- Changed input fails without replacing the running revision.
- Manual stop survives reapply and controller restart; explicit start retains
  private files and uses a new ordinary attempt.
- Removal confirms process and disk cleanup. Old mutation IDs cannot affect a
  replacement declaration using the same name.
- A declared TCP publication serves real HTTP and survives controller loss.
- Named-volume contents survive declaration removal and are read by another
  instance; declaration references block premature volume deletion.
- Failed acquisition retains an inspectable declaration and its storage pins.
- An actual older controller rejects schema 10 while a service remains alive;
  the current controller then adopts the same attempt and removes it normally.

The fault suite additionally kills and restarts the controller at four durable
boundaries: declaration acceptance, instance creation before declaration binding,
removal acceptance, and instance cleanup before declaration name release.
Repeated reconciliation keeps the original identities and does not execute the
application twice. Lifecycle requests remain responsive at these checkpoints.
A competing start fails while declaration removal is paused.

The suite also removes a declaration before its run is admitted, proving that
its volume pin is released without creating an instance.

## Cancellation race regression

Review found that persisting declaration removal alone left its pending run
eligible for acquisition reconciliation. If content became ready before the
workload reconciler processed cancellation, that run could create an instance
record after removal acceptance.

The focused test
`removal_cancels_pending_acquisition_in_the_same_commit_before_reconciliation`
failed before the fix: reopening the store after removal still showed
`Pending { stage: Queued }` rather than `Cancelled`. The failure is recorded in
`/tmp/cell-workload-cancel-before.log`.

Removal now commits the declaration's deletion state, child-run cancellation,
name-reservation release for that run, and removal request identity in one
SQLite transaction. There is no reconciliation-order dependency.

The real fault regression stops a run after preparation but before instance
creation, accepts declaration removal, and pauses workload teardown. It confirms
the committed child cancellation, then allows acquisition reconciliation to
advance. An unrelated application runs successfully as a positive control.
The removed workload still has no instance. A controller crash and recovery
complete removal without creating one.

## Supporting checks

`/tmp/cell-workload-rust-atomic.log` records 122 passing workspace tests with
all features enabled. These include admission capacity, rejected-request retry,
quantity and publication normalization, unsupported TOML fields, request/action
conflicts, removed-name reuse, and cancellation after reopening the database.
`/tmp/cell-workload-clippy-final.log` records a clean all-target, all-feature
Clippy run with warnings denied. Rust formatting, focused Python lint and
formatting, and diff whitespace checks pass.

Independent guest bundle reproduction and fresh-build application workflows
are recorded in [guest reproduction and clean setup](reproducible-guests.md).

The final normal executable also passed the 12 retained-instance checks in
`/tmp/cell-workloads-start/report.json`. The final checkpoint-enabled executable
passed all 18 automatic-run acquisition, offline, cancellation, cache-pruning,
and creation-recovery checks in `/tmp/cell-workloads-auto-runs/report.json`.
These regressions exercise the existing run-intent persistence and start paths
used by the new declarations.

`/tmp/cell-workloads-verification-audit.json` checks the final executable and
driver hashes against these reports, confirms the clean build's 102 selected
input files match the current worktree, and compares its guest bundle with the
independent reproduction. All 30 process identity records retained in the workload
reports are dead, and the final process check found no remaining Cell daemon,
supervisor, preparation worker, or Firecracker VM from these runs.

These are real-KVM diagnostic results. Jailed host qualification remains
deferred. They do not establish reboot or power-loss behavior, automatic restart,
job retry safety, service readiness, rolling updates, rollback, scaling, or
remote operation.
