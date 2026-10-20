# Remote execution and offline recovery inventory

The current [format-3 storage inventory](remote-volume-recovery.md) additionally
lists unattached named volumes. The format-2 package and results below cover
remote execution ownership.

Inventory format 2 accounts for accepted enrolled-worker ownership when running
`cell recovery inspect --state-dir PATH`. The command remains offline and
read-only. It holds the existing daemon lock, reads durable receipts, and leaves
processes, database content, and the recovery fence alone.

## Ownership rules

A remote instance requesting execution blocks quiescence. A requested stop also
blocks until accepted ownership for the same worker, instance, and current
attempt proves termination. Disconnecting an agent or accepting a stop request
does not supply that proof. Removal requires confirmed resource removal.

Unacknowledged historical collection grants produce `remote_history` blockers.
File-management grants produce `remote_management` blockers until release,
including after VM termination while a transfer body still owns scratch data.

The `remote_instances` array identifies retained remote execution environments
and their cleanup proof. They are separate from the local `disks` count. A
stopped instance can be quiescent and still have a remote disk dependency that
must be preserved on its worker. This array is not a complete inventory of all
remote worker files or unattached named volumes.

For controller formats with independent recovery authority, inspection validates
the accepted journal and requires its head to match the controller projection's
cursor. A rolled-back projection fails inspection instead of silently omitting
newer accepted launches. Inspection does not replay or migrate the projection.
Older pre-authority standalone formats retain their existing read-only support.

Quiescence does not authorize removing a recovery fence, restoring unreachable
workers elsewhere, or discarding remote storage. Follow [backup.md](../docs/backup.md)
and retain separate worker state. Broader cluster recovery remains open.

## Reproduction and regression

The preceding worker-options archive reported `quiescent: true`, zero disks,
and no blockers while an enrolled worker still ran a real Firecracker VM.
Controller and worker used independent state roots and executable paths, so no
local process argument happened to reference the controller's state directory.
The original reproduction and its exact driver remain at
`.artifacts/remote-recovery/qualified/` with result `reproduced`.

The replacement package is
`.artifacts/remote-recovery-release/cell-linux-amd64.tar.gz`, SHA-256
`db768146128f9e36bbdfb32f4779a07d23ff88ae11c544fd2128a8e6ab0e6b9c`.
Only `bin/cell` changes relative to that preceding archive. Controller schema
35, worker schema 22, guest inputs, Firecracker 1.17, and the installer remain
unchanged. The inventory response format advances from 1 to 2.

The package exercise checks:

- Stopped-controller inspection reports the live remote VM without local attempt
  metadata or database mutation.
- Killing the worker agent leaves both the VM and its recovery blocker intact.
- An accepted stop without a worker acknowledgement remains blocked.
- Reconnecting the worker supplies termination proof and leaves an explicit
  remote disk dependency on the stopped instance.
- Confirmed removal clears execution ownership and the retained dependency.

Run the execution regression from the repository root:

```sh
uv run --offline python scripts/test_remote_recovery.py \
  --archive .artifacts/remote-recovery-release/cell-linux-amd64.tar.gz \
  --report-dir .artifacts/remote-recovery/manual \
  --diagnostic-unjailed
```

Use `--reproduce-gap` with the preceding worker-options archive to assert the
original bug. Each run saves its exact driver, executable and archive hashes,
inventories, and process identities. Database and nonempty WAL bytes must remain
unchanged; SQLite SHM and empty WAL coordination files are excluded.

The release audit is `.artifacts/remote-recovery-release/audit.py`, with results
in that directory's `report.json`. Qualification includes 403 passing Rust tests,
one existing ignored test, Clippy with warnings denied, and 50 package checks:
five remote recovery checks, 17 standalone restore and inventory checks, eight
fresh-install checks with the checkout and Nix store hidden, and 20 format and
installation guards. New Rust regressions cover mismatched ownership, stale
controller projections, confirmed stopped-instance dependencies, and helper
release after termination. The assertion cleanup required by Clippy was followed
by a focused rerun of the affected recovery tests.

These are actual diagnostic unjailed KVM runs on one Linux kernel. They do not
qualify independent physical-host failure or complete cluster disaster recovery.
Owned fixture state and processes must be gone before the release audit passes.
