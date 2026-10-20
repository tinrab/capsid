# Controller recovery authority

Controller schema 25 now records accepted transactions in
`controller.db.authority` before committing the controller projection. Startup
replays missing transactions before opening workers or other reconciliation
services. It can rebuild a missing controller database from the independent
checkpoint and subsequent changesets.

The journal binds its checkpoint and ordered transactions to one random epoch.
Each transaction includes the previous digest and a SHA-256 chain. Startup checks
the retained chain and checkpoint checksum, even when the projection is current.
Different histories, missing entries, invalid checksums, and a missing journal
behind an existing controller cursor prevent startup. Workers with unresolved
records outside the recovered current attempts and history also prevent startup.

The controller's SQLite authorizer rejects mutations outside a captured
transaction. An authority write failure rolls back the projection. If a
projection commit fails after journal acceptance, the controller catches up
before further work. Failed catch-up fences subsequent reads and writes until
restart. This preserves the accepted request's identity across an uncertain
client response.

After 128 transactions, the next write first checkpoints the current projection.
Replacing the checkpoint and collecting prior changesets share one journal
transaction. Older projections rebuild from the checkpoint. The journal retains
accepted metadata, not private disks, volume contents, image artifacts, or
external credentials. Whole-node backups must include the journal and any WAL.

## Current verification

The later [authority binding fix](authority-binding.md) closes an initialization
gap in the package below. Its worker schema 10 retains the expected authority
epoch independently of controller snapshots. The schema-25, worker-9 results
below remain evidence for their original package.

All 245 workspace tests pass with all features. Tests include actual SIGKILL
before acceptance, after independent acceptance, and after projection commit.
They also exercise receipt identity, accepted but uncommitted starts, repeated
replay, checkpoint compaction, foreign epochs, damaged history, storage write
failure, and fencing after failed projection repair. Clippy passes with warnings
denied. Logs are in `.artifacts/recovery-authority-ready`.

The working executable SHA-256 is
`d645a7f9327c31afdab8e148e4feceb2fb457b5798c5b5fe0ab1c5c4bff9e1a5`.
Its real-KVM report is `kvm/report.json`, with six checks and 16 observed process
identities, all ended before removing the test state. The test restores only
controller metadata while preserving a live microVM. It verifies the same
instance, attempt, supervisor, VMM, and guest file after reconciliation. It also
checks creation receipt replay, missing-journal refusal without terminating the
VM, later stop precedence, and reconstruction of a missing controller after an
explicit start. The driver is `scripts/test_controller_authority.py`.

The native schema-25 archive is
`.artifacts/recovery-authority-ready/cell-linux-amd64.tar.gz`, 37,681,891 bytes,
SHA-256 `dbbe7fb241571867a25a3bee00ab2f51e1a5525b3f290704a4e60e639ae617d2`.
Its static CLI SHA-256 is
`5a2861cf319b76fb0ecfda870dda7b80ab770c2f9f6a2bb4af96bacfd9672bc3`.
Worker schema 9, Firecracker 1.17.0, and the guest inputs are unchanged.

The exact packaged executable passes six surviving-VM recovery checks,
17 cold-restore and inventory checks, and 13 installer compatibility checks.
Reports are `native-final/report.json`, `cold-final/report.json`, and
`formats-final.json`; none uses an executable override. Their 35 distinct
observed process identities no longer exist with their recorded start times.
The aggregate report verifies the actual CLI bytes inside the archive and its
checksum. Temporary node state, duplicate build inputs, and superseded candidate
archives were removed after cleanup; reports and source snapshots remain.

Installer acceptance found that the first candidate checked worker history
before an empty staged database had been initialized. The final startup order
initializes that journal before inspecting history and preserves the existing
formatter upgrade fence before either database migrates. All final package
checks pass. Earlier candidate reports retain their own executable checksums.

The retained schema-24 release also upgrades to this exact schema-25 archive
through all six installer interruption points. The 30 checks cover the original
VM and HTTP stream, retained executable dependencies, installer retries,
controller adoption, starting again with the new supervisor, and incompatible
downgrade refusal. All 45 observed process identities ended and the temporary
services and state were removed. Evidence is `upgrade/report.json`, with one
fresh predecessor installation per boundary and a frozen driver copy.

The earlier 1,000-cycle test applies to schema 24; it does not measure journal overhead.
These checks do not establish cross-host restore, power-loss behavior on this
filesystem, or resuming workers without independently retained accepted history.

## Mechanism comparison

Controller-only recovery needs accepted operations independently of
`controller.db`. Worker records alone cannot recover client request identities
or every later stop and removal. The isolated Rust probe in
`experiments/recovery-authority` compares full snapshots with SQLite session
changesets on a copy of a real 624-instance controller database.

Both mechanisms reproduce the complete table contents after create and stop.
The changeset probe also verifies:

- An accepted start survives rollback of its controller transaction, retaining
  its original request, operation, and new attempt identities.
- Rebuilding twice from the same base produces identical table contents.
- Rolled-back savepoint writes do not enter recovered state.
- A rejected authority write leaves the controller transaction uncommitted.

The report is `.artifacts/recovery-authority-ready/final/report.json`.
Full snapshots copy 3,416,064 bytes for two operations. Changesets contain 6,048
bytes for three operations. These are storage counts, not comparable latency
benchmarks. The source database uses controller schema 23; the qualified native
package uses schema 24. The probe neither launches VMs nor modifies that package.

The production integration uses changesets with an independent checkpoint,
sequence and integrity checks, and a durable projection cursor. The original
probe remains isolated so its storage comparison can be repeated.

This experiment models a crash with explicit transaction rollback. It does not
qualify process kills, power loss, atomic snapshot publication, schema migration,
cross-host restoration, or automatic adoption of surviving workers.

To repeat it, supply the retained database and a new output directory:

```sh
cargo run --manifest-path experiments/recovery-authority/Cargo.toml \
  --target-dir target --offline -- \
  .artifacts/retention-performance-ready/controller-benchmark.db \
  /tmp/cell-recovery-authority-probe
```

The SQLite session feature requires libclang at build time. Set
`LIBCLANG_PATH` when the host compiler cannot locate it. The experiment has its
own Cargo workspace. Production also enables SQLite sessions and uses the
flake's existing `LIBCLANG_PATH`; Rust still comes from the host.
