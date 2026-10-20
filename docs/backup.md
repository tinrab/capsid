# Cold backup and restoration

The qualified manual workflow restores a complete stopped Linux node to its
original absolute paths, on the same machine or another Linux kernel. A
[standalone relocation exercise](../verification/state-relocation.md) also restores
the complete package and state tree beneath a different target parent. It includes
controller and worker state, immutable
image content, private instance disks, named-volume disks, and ownership
receipts. Keep the matching native release archive and its checksum with the
backup. Database files alone cannot restore application data.

This is an operator-managed workflow. The daemon enforces a durable recovery
fence; the operator verifies storage and surviving execution before clearing it.
The [same-machine restore exercise](../verification/cold-restore.md) and
[cross-machine exercise](../verification/cross-machine-restore.md) demonstrate the
procedure with a real application and named volume. The latter uses two kernels
and filesystems on one physical computer.

Inventory format 3 includes enrolled-worker execution, unreleased management
or history-collection work, and named storage in `remote_volumes`. Ready remote
volumes remain backup dependencies even with no attached instance. Creating
volumes block quiescence until readiness is confirmed; failed or deleting
volumes require confirmed resource removal. A stopped instance can be quiescent while its
`remote_instances` entry still identifies retained disks on another worker.
Preserve every enrolled worker's state separately, including unattached named
volumes. Inspection is passive and uses accepted receipts; it does not contact unreachable workers or authorize restarting them
elsewhere. Older format-1 executables inventory local execution only. The
[remote inventory verification](../verification/remote-recovery.md) records the
original gap and its regression checks. See [remote volume recovery
verification](../verification/remote-volume-recovery.md) for the format-3 storage
checks.

## Prepare a consistent backup

1. Quiesce declarations as well as execution. Set services to zero replicas,
   cancel jobs and pending launches, and stop standalone instances. Wait for
   builders, provisioning, and file-management helpers to finish.
2. Verify termination and disk availability. Inventory worker receipts and
   actual process identities, including PID start times and host boot identity.
   Resolve uncertain launch ownership before proceeding. Preserve ownership
   receipts that still protect execution.
3. Stop the node service and hold an exclusive lock on the existing
   `STATE/daemon.lock`. Keep its inode in place throughout the operation. The
   regression checks that this lock excludes the real native daemon.
4. Copy the entire regular-file state while no writer can run. Include SQLite
   databases and any surviving WAL files together, cached artifacts, image
   manifests, instance disks, volume disks, and retained receipts. Preserve file
   permissions and ownership. Record file checksums and the native package's
   identity. Omit Unix sockets and the daemon lock from the copied content.
5. Flush backup files and directories to durable storage, verify the copy, then
   release the lock. Store any externally managed encryption keys and credentials
   in their own protected backup. Treat a copied named-volume disk as an offline
   filesystem image; never mount guest-modified filesystems on the host.

The exercise stops an application after flushing writes to both its private
disk and a named volume. It retains 49 regular files in the snapshot and checks
all their bytes. Its native archive independently supplies the pinned VM tools
and trusted guest artifacts.

## Back up managed encryption keys

Managed secrets require the current source build with controller format 36 and
worker format 23. Retained qualified archives predate this feature. The manual
procedure below has [functional RAM-backed acceptance](../verification/managed-secrets.md#encrypted-catalogue-and-key-restoration),
including a real microVM after restoration. Physical-storage durability and a
new installed archive remain unqualified.

The encryption key is external to node state. Copying the entire state tree
preserves encrypted revisions, immutable references, replay receipts, and their
accepted history, but does not preserve the key. A new key cannot decrypt those
records. A metadata-only `secret inspect` response does not prove that the key
has been restored.

1. Follow the stopped-node procedure above. Include all state files and accepted
   history rather than copying only `controller.db` or selected secret tables.
2. Copy the original 32 raw key bytes into a separate protected key backup.
   Preserve its intended owner and private permissions. Record its checksum
   with protected backup metadata and verify that the copy matches. Keep raw
   key bytes outside node-state and release archives. Protect and retain this
   backup independently; losing both key copies loses access to the secrets.
3. Before restoring state, fence the source against resuming a competing
   authority. Create and hold the target daemon lock and recovery fence as in
   the restore procedure below. Preserve that lock inode while copying.
4. Restore the original key into an owned directory that others cannot write.
   The final file must be a private regular file, exactly 32 bytes, with one
   link. It must be outside both state and installation directories. Verify the
   key and encrypted-state checksums before clearing the recovery fence.
5. Complete offline ownership and dependency checks before clearing the fence.
   Start the controller with the restored key explicitly selected. It checks
   the existing encrypted catalogue's key binding before opening workers;
   missing, unsafe, and regenerated keys are refused. Omitting the key permits
   metadata access and does not establish readiness to launch secret workloads.
6. Inspect retained references and resume workloads explicitly. An old snapshot
   retains its original revisions and request identities; it cannot recover
   later revisions absent from that snapshot. Keep the source fenced until the
   restored destination's ownership is resolved.

A foreground controller or new installation can select a restored key at a new
external path. An existing installed service must receive the key at its recorded
path; changing that service's key path is not implemented. Keep the same key
through restoration, rather than running `secret keygen` as a replacement.

The acceptance run restores both encrypted revisions and a 64 KiB binary value,
then deletes the restored controller projection and rebuilds it from accepted
history. It also checks exact request replay and launches a guest with the
original pinned revision. This qualifies key and catalogue restoration. It
does not test restoring an existing guest's disk data or provide physical
backup durability.

## Inspect offline ownership

After stopping the node service, run this on the Linux node:

```sh
cell recovery inspect --state-dir /path/to/node/state
```

The command holds the existing daemon lock and prints a structured inventory.
It reports live or uncertain ownership, pending cleanup, and worker attempts
unrecognized by the controller's current instance or history. Wait for the
controller to commit termination proof before stopping it for a cold backup.
A quiescent result preserves `recovery.json`; content verification and any
worker reconciliation remain necessary. See [inventory verification](../verification/recovery-inventory.md).

## Restore in recovery mode

1. Stop the service and acquire the existing daemon lock. Inventory the current
   node before replacing any state. A backup can predate a surviving VM. Terminate
   or reconcile that execution first; do not erase its only ownership proof.
2. Create `STATE/recovery.json`, flush the file, and flush its parent directory
   before replacing content. Any existing entry at that path blocks normal
   daemon startup, including an incomplete file or dangling symlink.
3. Restore the complete snapshot while preserving the original lock inode and
   the recovery fence. Keep the service stopped. Flush copied files and directories.
4. Check file identities, required release dependencies, volume identities, and
   actual worker ownership. Keep the fence if any content or termination proof is
   missing. A process crash releases the OS lock but leaves the durable fence.
5. Remove the fence only after verification succeeds, flush its parent directory,
   release the lock, and start the matching daemon. Inspect retained instances
   before explicitly resuming work.

Controller schema 24 introduced the recovery fence. The current qualified
package supports controller 35 and worker 22, including independent accepted
history and persistent node identity. Use a compatible executable and complete snapshot. Clearing
`recovery.json` does not migrate an incompatible backup or establish termination
of an uncertain worker.

Restoration discards changes made after the snapshot. Reconcile external side
effects and clients that may still hold receipts from that discarded history.
The exercise proves stable replay for a creation receipt present in the backup.
It does not establish exactly-once external effects across a rollback of history.

The cold-restore fence does not reconcile controller-only restoration. Schema
25 adds the same-host authority recovery described below. Cross-machine cold
transfer is qualified under the additional conditions below. Standalone package
and state tree relocation is qualified under the narrower conditions in the
next section. Restoration from an unreachable source with uncertain execution
and automated backup management remain separate work.

## Restore onto another Linux machine

1. Confirm source execution has terminated, including builders and helpers.
   Quiesce desired declarations and commit worker cleanup proof. Keep the source
   daemon stopped and create its durable recovery fence before exporting.
2. Preserve the source fence while the target can run the restored instance.
   Verify target KVM access, the node account, and its user-service manager.
3. Preserve absolute state and release paths for the original workflow,
   including older releases referenced by retained metadata. The standalone
   relocation variant below moves the complete extracted package and state
   tree. Stage the matching package without activating a controller over empty
   or incomplete state.
4. On a new target, create the protected state directory, daemon lock, and durable
   recovery fence first. Hold that lock during copying. Preserve its inode and
   the target fence; omit the source lock, source fence, and sockets.
5. Verify every copied file's hash and mode. Resolve target ownership through
   passive inventory before clearing the target fence. Activate the target
   service, inspect the stopped resources, and explicitly start them.

The [nine-check cross-machine exercise](../verification/cross-machine-restore.md)
proves source refusal with surviving execution, interrupted copying, exact
content, receipt replay, and private/volume data retention. Its source remains
fenced until the target is confirmed stopped and removed.

Client contexts, SSH private keys, registry authentication outside node state,
user-service declarations, and externally managed encryption keys need their
own protected backup. Configure the target account, KVM access, and service
environment explicitly. Restore external secret files with the intended owner
and permissions before resuming workloads that consume them. Application data
and environment values already persisted in node state remain in the node
snapshot. The current exercise uses unencrypted disks and does not qualify
external encryption or credential consumers.

## Relocate a quiescent standalone tree

The current archive also passes the cold-transfer procedure with a different
parent directory for the extracted package and state. Both original absolute
paths are absent on the target. This variant uses one stopped standalone
instance, cached immutable image content, a private disk, and a named local
volume. It does not rewrite database records or accepted history.

Keep the source quiescent and fenced throughout target operation. Preserve the
complete snapshot, permissions, native package, and target recovery lock as
above. Configure the restored service and client context with the actual target
state and executable paths. Check content and passive ownership before removing
the target fence. Explicitly resume the stopped instance after inspection.

The new attempt derives its resources from the restored IDs and target state
root and uses the target's selected executable and VM tools. Historical
supervisor configuration can retain old paths; this exercise does not resume
an old process or reuse its attempt. Replaying completed create and stop
requests leaves the restored instance stopped.

See [ten relocation checks](../verification/state-relocation.md) for receiver
SIGKILL, exact content, receipt replay, original-path absence, and private and
volume data retention. A further [eleven-check exercise](../verification/installed-state-restore.md) installs the exact transferred archive into a fresh target prefix and activates its versioned systemd executable around the restored state. It preserves all 74 snapshot files and requires the same quiescent source fence. Moving arbitrary installed release histories, cluster
controller endpoints, active publishers, jobs, or external secret consumers is
not covered by this standalone tree exercise. An unreachable source still
requires independent termination and ownership proof before restoration.


## Authority required for controller-only recovery

The worker journal currently records instance and attempt identities,
observations, and cleanup proof. Supervisor configuration records how a VM
launched. They do not contain the original client operation receipts or a
complete sequence of later desired-state changes. Inspecting a VM cannot
reconstruct a lost request ID or distinguish every later stop/removal intent.

Controller schema 25 adds independent accepted-transaction authority in
`controller.db.authority`. Include this file and its surviving WAL in whole-node
backups. Startup validates and replays it before migrating controller metadata
or opening workers. A stale or missing
controller database can recover its accepted receipts, generated identities,
and later stop intent from this journal. An unrecognized worker remains blocked
for operator reconciliation. The journal cannot reconstruct application disk
data or independently managed credentials.

Worker schema 10 also binds `worker.db` to the authority journal's epoch before
the node accepts requests. If that binding exists, startup rejects a missing or
different authority journal before migrating controller metadata. This includes
restoring a controller snapshot from before schema 25. Preserve `worker.db` and
the accepted authority together. Restoring only an old controller and deleting
the authority must not create replacement history. See
[authority binding verification](../verification/authority-binding.md).

Worker schema 11 adds the persistent node ID to that same journal. Preserve it
in whole-node snapshots. Controller-only recovery retains this ID; provisioning
a separate worker from a copied journal is not a supported cloning operation.
See [node identity verification](../verification/node-identity.md).

Worker schema 12 also retains cluster-worker ownership and the controller CA
digest. Include `membership.json`, any pending enrollment or renewal file, and
the worker journal when backing up enrolled worker credentials. Copying these
files does not provision a separate worker identity.

Worker schema 13 also retains the agent generation and accepted controller epoch
in `worker.db`. Keep them with the enrolled identity. A saved `agent-status.json`
is historical process information; `cell node status` checks the actual process
identity before reporting it live. Stop the agent and hold its daemon lock before
copying worker state.

Worker schema 14 adds ordered accepted execution commands, the worker's local
intent projection, and pending observations to the same journal. Preserve all
of `worker.db` and its WAL with actual ownership records and application disks.
An application exit report is separate from termination and resource-removal
proof. An older observation acknowledgement cannot discard newer proof.
The worker never creates a replacement controller database to recover intent.
After restoration, reconcile retained command order with the controller before
accepting new work. Whole-history rollback is not made safe by session counters.

Controller schema 26 retains per-node pending commands, accepted receipts,
assignments, and observation versions in accepted controller history. Worker
schema 15 preserves the assigned node in its local intent projection and fences
older executables before they can rewrite that ownership. Keep both histories
with their respective nodes. A controller backup does not contain worker private
disks. Existing cold-restore exercises qualify standalone restoration; an atomic
cluster backup and recovery procedure remains unqualified. Reconcile command
receipts and actual worker ownership before resuming dispatch after restoration.

Controller schema 27 additionally preserves each revision's placement policy.
Accepted instances retain their assigned node and resource limits, which are the
controller's reservations. Restore those records together with their command
receipts. Losing a worker connection does not release the reservation or authorize
a replacement elsewhere. Worker schema 16 requires CPU admission and service
completion transfer before remote workload cleanup. Older workers refuse that
journal rather than silently run with the earlier completion behavior.

Controller schema 28 additionally retains bounded remote attempt log tails in
accepted history. Restoring the controller projection preserves those tails and
finite-run results. Worker schema 17 requires completion transfer for every remote
allocation. Preserve both nodes' histories; a recovered result does not prove that
an uncertain earlier VM was terminated or authorize moving its private disk.

Controller schema 29 retains explicit historical-attempt collection grants in
accepted history. Worker schema 18 retains the accepted grants, removal receipts,
and compact retired attempt IDs. Preserve the worker journal independently of
controller snapshots. Replaying a granted collection after a crash is safe;
forgetting its ownership or reusing a retired ID is not a recovery procedure.

A promoted controller additionally owns `cluster/identity.json` and
`cluster/registry.db`, including its WAL. The identity file contains the signing
key; the registry contains accepted enrollments, certificate receipts, and
revocations. Preserve both under the same quiescent-source and restore fences.
Registry schema 2 additionally stores controller generations and worker session
receipts. Preserve them together. Restoring an older registry can discard these
generations; session fencing does not make arbitrary history rollback safe.
The registry is independent of the controller projection. Losing it must not
revive revoked credentials or make a consumed enrollment token reusable.
Startup refuses missing or mismatched cluster authority. This feature's
[verification](../verification/enrollment.md) covers retained registry restoration
on one host; broader cluster disaster recovery remains open.

Stop the daemon and hold its existing lock before deliberately replacing only
controller metadata. Preserve the live journal and worker state together.
Replacing or deleting accepted history is not controller-only recovery. The
[authority verification](../verification/recovery-authority.md) records the storage
comparison, real process-kill tests, and surviving-VM acceptance. The schema-24
package qualified above predates this feature; use a schema-25 executable.
