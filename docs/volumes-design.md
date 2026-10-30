# Named local volume implementation

This work completes the local block-volume contract in the plan.
Named volumes have independent IDs and deletion, immutable instance references,
and one attached VM at a time. Formatting an initially empty file is a host
operation. Mounting and interpreting guest-written filesystem contents happen
only inside a guest.

## Ownership alternatives

| Sketch                                                  | Crash behavior                                     | Decision  |
| ------------------------------------------------------- | -------------------------------------------------- | --------- |
| Controller holds volume locks while VMs run             | Controller loss releases a surviving VM's disk     | Reject    |
| Supervisor updates a VMM PID in each disk record        | A crash can publish the PID for only some disks    | Reject    |
| Per-disk locks refer to one atomic attempt-owner record | One receipt records the VMM identity for all disks | Implement |

The chosen owner record has reserved, starting, running, and exited states.
Publish it before assigning any disks. Publish starting before spawn and running
with the actual process identity afterward. All resource records refer to the
same attempt. A dead parent releases reserved claims, but an unobserved spawn
remains fenced until a new host boot. Known child termination releases every
claim. Existing individual disk receipts remain readable during upgrades.

An attempt can have successive provisioning workers. Each process publishes its
own receipt, named with the attempt, PID, and process start time. Overwriting one
attempt-wide filename before rebinding its member disks can leave those disks
referring to a different owner after another crash. Process-specific receipts
keep preceding references valid throughout that transition. The acceptance
driver kills a replacement worker before it changes those references.

Acquire disk locks in a stable order and use nonblocking acquisition. Failure to
claim one disk releases the new reservations already acquired. Read-only volume
attachments take the same exclusive claim as writable attachments.

## Provisioning alternatives

| Sketch                                          | Effect                                                      | Decision  |
| ----------------------------------------------- | ----------------------------------------------------------- | --------- |
| Format in the API actor                         | Allocation and formatting block control requests            | Reject    |
| Format in a controller thread                   | Controller loss can leave an independent formatter child    | Reject    |
| Independent worker with a durable child receipt | Controller recovery can discover or safely retry formatting | Implement |

Creation first reserves the immutable volume ID, name, request, capacity, and
initial numeric ownership. A bounded independent worker preallocates a new
staging file and formats ext4 with trusted tools. It never reformats a published
volume. File and directory syncs precede atomic publication and a ready marker.
Ready becomes observable only after worker termination. Late worker launches
observe that marker or the permanent removal tombstone before side effects.

The first allocation experiment found that the default mke2fs discard operation
punched holes in the preallocated file. Formatting now uses `nodiscard`, then
reasserts and verifies the complete physical allocation before publication.
The same correction applies to newly formatted private disks. The
[mke2fs manual](https://raw.githubusercontent.com/tytso/e2fsprogs/master/misc/mke2fs.8.in)
documents the default discard behavior and explicit `nodiscard` option.

## Attachment and references

CLI mount requests name a volume and an absolute guest directory. Resolve volume
names before image acquisition and retain IDs in pending run requests as well
as committed instance specifications. These references block volume deletion,
including while an instance is stopped. Removing an instance releases its
references after confirmed cleanup and preserves the volume.

Initially accept at most eight named block volumes per instance, one target per
volume, configured before boot. Reject overlapping targets, runtime mount
directories, host paths, live attachment, and shared access before side effects.
The limit belongs to this local backend; future shared workspaces retain their
separate mount and concurrency requirements.

The guest mounts additional drives before application launch or management-file
access, after capability negotiation. Stop must close file services, terminate
remaining application processes, and unmount volumes before poweroff. The host
syncs writable backing files after confirmed VMM termination and releases their
common owner. Read-only drives enforce access in both Firecracker and the guest.

The pinned [Firecracker block-device contract](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/docs/block.md)
specifies root-first drive ordering followed by configuration order. The current
runtime occupies the first three positions. The [Linux ext4 documentation](https://cdn.kernel.org/doc/html/latest/admin-guide/ext4.html)
notes that a read-only mount can need journal writes. A read-only block device
must fail when recovery requires writes, rather than hide pending journal data.

## Acceptance

Prove creation retries, interrupted formatting and deletion, daemon and supervisor
loss, competing attachments including read-only consumers, retained references,
missing-disk rejection, non-root ownership, and capability rejection. Run a
database against a named volume, retain its data across stop/start and instance
replacement, then delete the unreferenced volume explicitly. Keep unsupported
shared and live mounting separate from this implementation.
