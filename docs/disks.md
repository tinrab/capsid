# Writable-disk ownership

An instance's private disk and each attached named volume have one owner at a
time. The supervisor claims the complete disk set before formatting, linking,
or attaching any disk. A second
writer or removal cannot proceed while that owner can still execute.
Read-only application and runtime images remain reusable across VMs.

Ownership combines a short-lived OS lock with a durable record under the
daemon's private `disk-leases` directory. The lock serializes updates. The
record refers to a common receipt for the complete disk set. The receipt keeps
the attempt, kernel boot identity, and process PID and start time. Its filename
includes the supervisor PID and start time so replacement workers never overwrite
receipts still referenced by earlier workers' disks. Losing the supervisor or
restarting the controller does not release a
surviving native formatter or Firecracker process's disk.

Writable private disks, named volumes, and builder work and output disks use Firecracker's
`Writeback` mode. The guest can negotiate VirtIO flush requests, which cause
Firecracker to sync the backing file. Its default `Unsafe` mode does not expose
that feature. [Tagged caching contract](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/docs/api_requests/block-caching.md)

After normal VMM termination, the supervisor also syncs the private and named
backing files before releasing their common ownership. A management upload reports success after
that finalization and helper collection. Existing running VMs retain their
original cache mode across controller upgrades. Legacy-mode uploads are rejected
until the instance is stopped and managed with current assets, or replaced by
a new instance.

## Ownership states

| State                 | Meaning                                                          | When another owner can proceed                                                |
| --------------------- | ---------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| `available`           | No writer retains the disk                                       | After acquiring the ownership lock                                            |
| `reserved`            | A supervisor owns preparation with no authorized child           | After explicit release or confirmed supervisor death and a final receipt read |
| `formatting_starting` | Formatter creation is authorized, but its PID is not yet durable | After a different kernel boot proves the old execution ended                  |
| `formatting`          | Ownership is bound to the actual formatter PID and start time    | After the supervisor and formatter have both ended                            |
| `starting`            | Spawn is authorized, but its result is not yet durable           | After a different kernel boot proves the old execution ended                  |
| `running`             | Ownership is bound to the actual VMM process                     | After that process identity is confirmed dead                                 |
| `exited`              | The owner has confirmed writer termination                       | After acquiring the ownership lock                                            |
| `removed`             | Removal is permanently authorized                                | Cleanup may repeat, but attachment is rejected                                |

A new kernel boot also ends reservations and known VMM ownership from the old
boot. Process inspection errors preserve ownership. A zombie or a different
start time at the saved PID proves that the original VMM no longer executes.
These rules apply to local disks on one compute host. They do not authorize
shared-disk access from another host.

The `starting` and `formatting_starting` windows are deliberately conservative.
Supervisor death cannot prove whether an unobserved child was created. The current diagnostic backend
does not reclaim that disk automatically within the same host boot. Do not
delete ownership records to force a second attachment.

## Private-disk formatting

The application supervisor gives each native `mkfs.ext4` invocation 60 seconds,
including child authorization and execution. This limit starts after backing-file
allocation and its initial sync. It does not limit application execution or the
whole application startup path. A controller restart preserves the original
supervisor, formatter identity, and deadline.

A fixed internal helper waits for authorization before executing the formatter.
The supervisor records the helper's PID and start time in the common disk receipt,
then opens the start gate. The PID stays the same across native exec. The helper
also requests `SIGKILL` when its parent dies and validates the original parent
before accepting authorization. Cell records and supervises this fixed native
process, not arbitrary descendant trees.

A stop request or timeout kills and reaps the formatter before releasing its
claim. A nonzero native exit reports a preparation failure. None of these paths
publishes the staged file as `private.ext4`. Failed staging files remain owned
by the instance until removal. A retained-instance start still refuses a missing
private disk instead of creating an empty replacement.

After supervisor loss, recovery reads the final receipt and terminates a known
formatter through its PID and start time. Recovery never treats an earlier
`reserved` receipt as final evidence before confirming supervisor death.
If creation was authorized without a durable PID, the attempt remains unknown,
its storage stays reserved, and stop cannot claim termination. Uninterruptible
kernel I/O may delay process termination beyond the timeout. Cleanup still
requires actual termination.

## Removal and upgrades

Removal first records a `removed` tombstone while holding the ownership lock,
then collects the instance's files. The lock and tombstone remain outside the
removed instance directory. A delayed launcher cannot recreate the disk after
removal, and interrupted cleanup can resume using the same tombstone.

Upgrading the daemon preserves an application started by an older supervisor.
Before claiming a disk without a lease record, Cell checks existing attempt
configuration and supervisor snapshots. A live legacy VMM, live preparation,
or uncertain launch blocks a competing claim. Confirmed exit permits removal
or later ownership.

Older receipt version 1 can leave a native formatter untracked while its phase
is `reserved`. The new daemon refuses to migrate either database while a
same-boot legacy preparation lacks proof that formatting finished. Complete
preparation with the original supervisor, or restart the host before upgrading.
A legacy VM that has already passed preparation can be adopted without replacement.

The worker journal prevents older workers from opening the upgraded state and bypassing disk leases, management reservations, or guest
flush support. It also requires retained-disk handling and collection of all
application attempts and named-volume attachments. The controller schema prevents
downgrades that would ignore attempt history, upload identities bound to immutable
instances, or pinned volume references.

An explicit [application restart](start.md) claims the same disk under a new
attempt after termination of the preceding owner. It never formats an empty
replacement for a missing retained disk.

[Automatic removal](auto-remove.md) records the completion before requesting
the same termination-confirmed removal path. It does not bypass disk leases
or delete named-volume data.

## Management guests and volumes

`DiskClaims` acquires a complete disk set and publishes one child-process receipt;
`DiskLease` provides individual locking, legacy receipt support, and removal.
Application supervisors and stopped-instance management guests use these APIs.
Management guests have separate attempts and resource reservations. They never
change the application's desired state or launch its command. See
[stopped-instance copy](copy.md) and its [verification](../verification/stopped-copy.md).

[Named volumes](volumes.md) enforce the same ownership across all referring
instances, including read-only attachments. Their provisioning workers also
track the actual formatter process. Shared and live attachment remain outside
the initial local-volume contract. Receipts remain while any disk can refer to
them, even after an application instance has been removed.

See [disk-ownership verification](../verification/disks.md) for real-VM results
and reproduction commands, and the checklist
for remaining work.

Current controller and worker schema versions are listed in [protocol versions](versions.md).
