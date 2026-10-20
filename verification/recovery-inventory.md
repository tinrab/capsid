# Offline recovery inventory and retention lookup

The [format-2 inventory](remote-recovery.md) also accounts for accepted
remote ownership and checks the controller authority cursor. The historical
format-1 package and results below cover local execution. The current
[format-3 inventory](remote-volume-recovery.md) also lists remote named volumes.

`cell recovery inspect --state-dir PATH` reports local execution ownership
while holding the node's existing daemon lock. It reads controller and worker
history, disk and group receipts, builder guards, file-management jobs, volume
provisioning, publishers, and actual process identities. It performs no worker
adoption, process termination, cleanup, database migration, or fence removal.

The native archive is `.artifacts/recovery-inventory-ready/cell-linux-amd64.tar.gz`,
37,619,468 bytes, SHA-256
`1b7d45d63dd6e20f3a6307f6642ad4b3f60f2ea8ff24ab61bcdcbf8f0f729b5f`.
Its static executable SHA-256 is
`252aa5b50701bcda4ca9642159c7c667b977ebd4d65be8bec34d96b977a21cba`.
Controller format remains 24 and worker format remains 9. Trusted guest,
builder, and Firecracker inputs are unchanged from the
[durable-fence package](cold-restore.md).

## Inventory behavior

The JSON response includes `quiescent`, `fenced`, the host boot identity,
database formats, disk count, and structured blockers. Exit status zero means
the inspected execution inventory is quiescent. A nonquiescent inventory returns
status one with its JSON response. Unreadable or unsupported metadata returns
status one with a diagnostic. A failed inspection never establishes quiescence.

The command refuses an active daemon lock and explicit `--context` or `--socket`
selection. It operates on the invoking Linux node, without creating an API
client. Process output contains PID/start-time identities, not command-line
arguments or credentials.

A worker attempt must be recognized by the controller's current instance or its
retained history. The current attempt need not already be in history. Pending
termination proof, unresolved disk ownership, orphan groups, incomplete helper
work, and builder guards without descendant termination proof remain blockers.
Builder inspection is deliberately passive; the ordinary guard reconciliation
path can terminate processes and is not used by this command.

The inventory does not verify snapshot contents or authorize removal of a
recovery fence. Its observation can become stale after releasing the lock.
Continue to follow the [cold-restore contract](../docs/backup.md) and retain the
fence while content or worker reconciliation remains incomplete.

## Verification

All 234 Rust tests pass. Clippy passes for all targets and features with warnings
denied. The unit regressions include preserving a fence, refusing concurrent
controller ownership, detecting a completed worker absent from restored
controller history, recognizing a current attempt outside history, rejecting
unsupported metadata, and inspecting a guard without killing its surviving
worker. The worker-database and WAL bytes remain unchanged during inspection.

The native package passes all 17 checks in
`.artifacts/recovery-inventory-ready/native/report.json`. These include the ten
[cold-restore checks](cold-restore.md) plus:

- Refusing the daemon lock and rejecting context and socket selection.
- Reporting a stopped, fully drained node without starting its controller.
- Reporting live execution while leaving the controller database unchanged.
- Detecting a later real worker behind an older controller snapshot, preserving
  its live VM and recovery fence.
- Reporting a quiescent fenced node while leaving its fence in place.

The divergent-controller fixture contains metadata only and is never booted or
attached to disks. Its worker journal and owner receipts refer to the real later
VM. This establishes detection and passive inspection, not automatic adoption
of an arbitrary damaged node.

The initial real-node trial caught omission of the current attempt from the
controller comparison. The next trial exposed a test shutdown race: the
controller had not yet committed its worker termination proof. The corrected
exercise waits for that proof before taking a cold snapshot. Their failed
reports and actual source snapshots are retained; temporary files were removed
only after recorded execution ended.

The packaged installer separately passes 13 compatibility checks in
`formats.json`. These are real KVM diagnostic results on one Linux host.
Separate-machine operation, automatic reconciliation of uncertain workers,
controller-only resumption, and cross-host restore remain unqualified.

## Retention performance correction

The initial endurance run revealed quadratic lookup work in history collection.
For each removed worker record, `retains_attempt` scanned the controller's
instance table. Removed instance tombstones legitimately remain for idempotent
replay, so the work grew with completed lifecycles.

On a private copy containing 624 actual instance records, three lookup passes
took approximately 113–117 ms each. Adding an expression index on the current
attempt reduced them to approximately 0.8 ms with identical answers. The query
plan changes from `SCAN instances` to an indexed search. The package creates
that index when opening controller state. The additional index changes neither
stored records nor supported database versions.

`scripts/benchmark_retention.py` reproduces the comparison on its own database
copy. Reports and query plans are in
`.artifacts/retention-performance-ready/reproduced/report.json` and the original
`benchmark.json`. The original endurance run completed 608 cycles before an
intentional interruption. Median cycle duration within the first and last
completed batches grew from 14.4 to 86.0 seconds. Its report confirms all 1,878
recorded process identities ended. It does not satisfy the 1,000-cycle gate.

The fresh full endurance run completed all 1,000 cycles using this indexed native
package and one unchanged executable. Its independent audit confirms all 3,006
recorded process identities ended. See [endurance verification](endurance.md) for
64 cleanup samples, timings, hardware, and active-process memory measurements.
The SQL microbenchmark does not establish an equivalent speedup for whole VM
lifecycles.

## Reproduce

```sh
uv run python scripts/test_cold_restore.py \
  --archive .artifacts/recovery-inventory-ready/cell-linux-amd64.tar.gz \
  --inventory --diagnostic-unjailed --report-dir /var/tmp/cell-inventory-evidence
uv run python scripts/test_install_formats.py \
  --archive .artifacts/recovery-inventory-ready/cell-linux-amd64.tar.gz
uv run python scripts/benchmark_retention.py \
  --database .artifacts/retention-performance-ready/controller-benchmark.db \
  --report-dir /var/tmp/cell-retention-benchmark
```

Select fresh report directories. The benchmark modifies only its private copy.
