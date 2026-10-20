# Remote named-volume recovery inventory

Inventory format 3 lists retained remote named volumes in `remote_volumes`,
including ready volumes with no attached application. Each entry records the
owning worker, volume UUID, provisioning attempt, and accepted state. These disks
are separate from the local `disks` count and must be preserved on their worker.

A ready remote volume can coexist with `quiescent: true`. A creating volume
blocks until the worker reports readiness. Failed and deleting volumes remain
blocked until resource removal is confirmed. Their `remote_volume` blockers
identify the owning node and allocation. The inspector uses accepted catalogue
state and never consults controller-local files as remote termination proof.

A controller-local disk receipt marked available cannot clear remote cleanup.
A local volume directory also cannot become recognized local storage merely
because a remote catalogue contains the same UUID. Such a directory remains a
local `volume` blocker, with its files untouched.

The command stays offline and read-only. It neither contacts workers nor clears
recovery fences. Accepted receipts can be older than current worker state, and a
controller snapshot does not contain remote disks. Preserve the corresponding
worker journals and storage as described in [backup.md](../docs/backup.md). This
change does not establish complete cluster backup, unreachable-worker failover,
or independently powered host recovery.

## Reproduction

The preceding format-2 package at
`.artifacts/remote-recovery-release/cell-linux-amd64.tar.gz` omitted an actual
unattached remote volume. Its inventory reported zero local disks, no remote
instances, no blockers, and quiescence, with no field identifying the retained
remote storage. The worker's formatted 32 MiB backing file existed separately.

`.artifacts/remote-volume-recovery/baseline-ready/report.json` and its frozen
driver record that expected regression failure. An earlier fixture trial tried
creation before the worker reconnected and received the correct unavailable-node
error; its failed report remains alongside it. Both fixtures removed their
private state after owned execution ended.

## Verification

The replacement archive is
`.artifacts/remote-volume-recovery-release/cell-linux-amd64.tar.gz`.
Archive SHA-256 is
`2e6f8dd9d1084dba61554a7f79535710bbb2ed131ea835e76defb5d482112226`.
Its release report also records the executable checksum. Only `bin/cell`
changes relative to the preceding package. Controller schema 35, worker schema
22, Firecracker 1.17, guest inputs, and installer payloads remain unchanged.
The inventory output advances to format 3 without a durable database migration.

Run the combined remote execution and volume exercise:

```sh
uv run --offline python scripts/test_remote_recovery.py \
  --archive .artifacts/remote-volume-recovery-release/cell-linux-amd64.tar.gz \
  --report-dir .artifacts/remote-volume-recovery/manual \
  --volumes --diagnostic-unjailed
```

Five existing checks retain the [remote execution guarantees](remote-recovery.md).
Five additional checks verify:

- An unattached ready volume is listed while the controller has no backing disk
  or local instance, and inspection preserves the worker disk's checksum.
- Provisioning accepted while the live agent is paused remains blocked after
  agent loss, before any worker disk has been created.
- An accepted deletion remains blocked while that worker is unavailable, with
  the original backing file and checksum retained.
- Reconnect and worker receipts remove the deleted dependency and retain the
  newly provisioned ready volume.
- Confirmed removal clears the final retained storage dependency.

The full Rust suite passes 406 tests, with one existing ignored test. Three new
regressions exercise remote failure and deletion with a real released local disk
claim, plus an unrecognized local directory. Clippy passes for all targets and
features with warnings denied. The portable archive passes 55 checks: ten remote
execution and storage checks, 17 standalone restore and inventory checks, eight
fresh-install checks with the checkout and Nix store hidden, and 20 format and
installation guards.

These runs use real CLI requests, mTLS, formatted disks, and Firecracker on one
Linux kernel with independent controller and worker state roots. The audit at
`.artifacts/remote-volume-recovery-release/audit.py` verifies package identities,
source snapshots, reports, and actual process termination before removing its
owned build input. Reports retain each driver's exact source and checksums.
