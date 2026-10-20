# Named-volume verification

Checks run on 2026-10-18 using Linux 6.18.56, Firecracker 1.17.0, local Btrfs
storage, and real KVM. Application and helper VMs use the explicit diagnostic
runtime. Jailed-system qualification remains deferred.

## Volume acceptance

| Suite                                                                                                            | Checks passed | Report                                     |
| ---------------------------------------------------------------------------------------------------------------- | ------------- | ------------------------------------------ |
| CLI volume lifecycle, allocation, read-only and competing mounts, stopped copy, non-root image, and eight drives | 11            | `/tmp/cell-volumes-main-5/report.json`     |
| SQLite persistence, instance replacement, and committed WAL recovery                                             | 6             | `/tmp/cell-volumes-database-3/report.json` |
| Provisioning reservations, worker and controller interruptions, deletion recovery, fencing, and pending pins     | 10            | `/tmp/cell-volumes-faults-4/report.json`   |

All three suites passed. Their successful state directories were collected only
after their recorded process identities were confirmed dead. Failures retained
their reports for diagnosis. The optional old-guest check now requires the
capability error explicitly; an earlier absolute-path fixture error could no
longer satisfy it.

## Database persistence

`scripts/test_volume_database.py` passed six checks with the ordinary CLI.
Its final report is `/tmp/cell-volumes-database-3/report.json`.

The application is the pinned Python image
`docker.io/library/python@sha256:2d9aefe2fef018a7eb2c13064c89c71929800fd2e5dccdbf52ea5da5bb8d929a`.
It runs SQLite with WAL mode and `synchronous=FULL` on a 64 MiB named volume.
Each transaction stores a multi-page payload. Verification reads every record,
compares SHA-256 digests, and runs SQLite's `integrity_check` inside the VM.

Committed records survive stop/start, removal of the first instance, and a
replacement instance mounting the same volume. A controller restart preserves
the replacement's original attempt and live VM. The application keeps a database
connection open while another connection commits additional data. The driver
confirms that the WAL is nonempty, kills the supervisor, verifies continued
database reads after controller restart, then kills the actual Firecracker
process. A third instance recovers every committed record and accepts another
transaction. This tests abrupt process loss with a committed WAL, rather than
only a clean database shutdown.

Finally the test removes the instance, explicitly removes its volume, checks
backing-file collection, and confirms all recorded VMM and supervisor process
identities are dead. No guest filesystem is mounted or parsed on the host.

## Provisioning and ownership recovery

`scripts/test_volume_faults.py` drives native workers and actual VMMs with an
explicit fault-injection executable. Its boundaries cover:

- Deletion of two live provisioning jobs. Their workers and resource
  reservations survive controller restart, and a third creation remains
  rejected until both original jobs terminate and collection completes.
- Controller loss after disk allocation. The independent worker survives with
  its original identity; completion keeps the same volume, attempt, and inode.
- Worker loss after formatting and proof publication. Recovery keeps that proof
  and inode. A second worker is killed after publishing its own receipt but
  before rebinding disk references. Another worker still completes without
  reformatting. The formatting checkpoint stays armed during recovery, so a
  second format would stall the test.
- Controller loss while a ready marker exists but the worker is alive. The
  volume remains `creating`, and attachment cannot create an instance.
- Controller loss after a permanent deletion tombstone. Collection resumes and
  deletion retries keep their original selection after name reuse.
- Partial collection with worker and configuration metadata already gone.
- Supervisor loss with the actual VMM still running. Competing claims and
  removal remain rejected through controller restart. A replacement can read
  previously synced data only after the old VMM terminates.
- A missing retained backing file, with no automatic replacement formatting.
- A guest without mount capability, rejected before instance creation.
- A cold run's volume pin through image preparation and controller restart.
  Cancellation releases the pin; repeating the cancelled request after volume
  name reuse preserves its original ID and cannot launch an instance.

The driver measures health, `ps`, and an existing instance's `exec` while native
provisioning is paused. Each combined probe must finish in under two seconds.
It collects its instances and volumes and checks actual process identities
before removing successful test state.

## Allocation and receipt corrections

The initial allocation experiment exposed a real bug: a nominal 32 MiB disk
retained only 4,599,808 allocated bytes after formatting. The default formatter
discard operation had punched holes in its preallocation. Native formatting
now uses `nodiscard`, then reasserts the reservation and checks allocated blocks
before publishing. New private instance disks use the same correction. The
volume suite checks physical allocation of both volume and private disks.
This does not backfill private disks created by older binaries.

The ownership review also found a crash window in one filename per attempt.
Replacing its owner before updating member disks could invalidate old disk
references if the replacement died. Receipt filenames now include the parent
PID and start time. Old references continue resolving while a new parent binds
its disks. Older per-attempt receipts remain readable, and referenced receipts
are retained after instance removal. Unit and live interruption checks cover
the corrected transition.

## Artifact identities

```text
ordinary CLI:   c19199bede011a5a26e599ba2cdb5a780b46837c02bb8a4705b53d37f9f57612
fault CLI:      1249678c8e56c724ce9d19ed07c0bf1e030665c35bbd66b61e6e995948e62c8b
kernel:         c16288854c798ded46c45b3ccab4bc85b8041552ab50f899fecbad550a641e92
fixture runtime:29083f43c8a9df8c911e97c50b4fbc7fb041906db0ff5610a3bcc16a74947939
fixture app:    b7d4cb36543e9cc871e5aff6c0ce1a0af9057511a5e722ed4d9de8f41fcd829b
```

Each JSON report records its copied executable and driver hashes. The guest
metadata declares `volume_mount_version: 1`; conversion identity incorporates
the capability and actual runtime assets. Controller schema is 8 and worker
journal schema is 7. Workspace tests pass 109 checks; all-target, all-feature
Clippy passes with warnings denied.

The workspace log is `/tmp/cell-volumes-rust-6.log`; Clippy output is
`/tmp/cell-volumes-clippy-5.log`. The new reservation test retains a real child
process after recording its worker as terminated. Both failed and deleting jobs
keep their reservations until the actual formatter identity is dead.

The final source review moved the unchanged concurrency limit of two into the
portable volume module, keeping the store independent of Linux provisioning
code. Workspace tests and Clippy were repeated after that move. The rebuilt
ordinary CLI is
`85bb61ed0ffc117973e0d67453fc5226c8673ac4a8de704a61e4e63bba55858a`.
Its separate smoke report is `/tmp/cell-volumes-final-smoke/report.json`.
The complete volume suites above record their own acceptance-build hashes.

## Broader regressions

| Suite                                                              | Checks passed | Report                                       |
| ------------------------------------------------------------------ | ------------- | -------------------------------------------- |
| Running copy and converted non-root image                          | 12            | `/tmp/cell-volumes-copy/report.json`         |
| Stopped copy and interruption recovery                             | 11            | `/tmp/cell-volumes-stopped-copy/report.json` |
| Start, attempt history, legacy upgrade, and injected interruptions | 17            | `/tmp/cell-volumes-start-2/report.json`      |
| Private-disk ownership and supervisor loss                         | 8             | `/tmp/cell-volumes-disks-2/report.json`      |
| CLI lifecycle, lost responses, and cleanup                         | 17            | `/tmp/cell-volumes-cli/report.json`          |
| TCP publications and restart continuity                            | 13            | `/tmp/cell-volumes-publications/report.json` |
| Streaming exec, PTYs, cancellation, and non-root image             | 21            | `/tmp/cell-volumes-exec/report.json`         |
| Egress, DNS, denied destinations, and network recovery             | 12            | `/tmp/cell-volumes-egress-2/report.json`     |

These suites use ordinary CLI
`9a3b966651244a089ca2805429c9341d7ddcfc9049dc949b6b140d5c0abe4683`
and fault CLI
`494df0938332be0ad0dc4ee922c77a8cb6d9b3854e0e61a0bfac6e44f5397eb1`.
They include the final guest runtime and process-specific ownership receipts.
The final binaries above additionally retain resource reservations during
failed or deleting provisioning jobs and include those reservations in copy
admission. The final volume suites rerun database, copy with volumes, and
interruption behavior with that correction.

The egress suite runs inside disposable user and network namespaces through
`nix develop`; it does not change host networking. The older-guest fixture for
the start and disk suites retains runtime
`17a38431e8c6ee69cc7a1ae5a6d6b03124a861f5a6f36cff3df072f57acd0617`.
The start suite also exercises the archived pre-start host executable. Broader
disk upgrade coverage remains in [the earlier disk report](disks.md).

## Reproduce

Inside `nix develop`, use the host Rust toolchain. Build the guest fixture and
builder bundle sequentially because both build the musl agent:

```sh
uv run scripts/build_fixture.py
uv run scripts/build_builder.py
cargo test --workspace --all-features --locked -j 2
cargo clippy --workspace --all-targets --all-features --locked -j 2 -- -D warnings
cargo build -p cell --example disk_lease --locked -j 2
cargo build -p cell-cli --locked -j 2
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked -j 2
uv run scripts/test_volumes.py --diagnostic-unjailed --report-dir /tmp/volume-main-new
uv run scripts/test_volume_database.py --diagnostic-unjailed --report-dir /tmp/volume-database-new
uv run scripts/test_volume_faults.py --diagnostic-unjailed --report-dir /tmp/volume-faults-new
```

Use new report directories for each run. The optional fault-driver
`--older-prepared PATH` takes an archived, valid prepared manifest and its
original immutable artifacts to test capability rejection. Artifact paths must
remain relative to that manifest's directory. The assertion requires the
volume-capability error, so malformed input cannot satisfy this check.

## Limits

These checks establish local functional behavior and process-crash recovery on
Btrfs. They do not establish host-power-loss durability, storage replication,
backup recovery, or equivalent qualification on ext4 and XFS. Unknown spawn
outcomes remain fenced; changed-boot recovery is tested with unit fixtures,
without rebooting this host. Shared storage, live attachment, resizing, and
automatic backups remain outside this local-volume implementation.
