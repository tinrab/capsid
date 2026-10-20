# Named local volumes

A named volume keeps application data independently of an instance. It starts
empty and has a fixed capacity. Stopping an instance releases its attachment;
removing that instance preserves the volume. Only an explicit `cell volume rm`
deletes its data.

## Commands

```sh
cell volume create app-data --size 1GiB
cell volume ls
cell volume inspect app-data
cell run -d --name app --mount volume=app-data,target=/data IMAGE
cell stop app
cell start app
cell stop app
cell rm app
cell volume rm app-data
```

Commands use the selected daemon socket. Names belong to the selected controller;
data stays on the volume's owning node. Names have 1 to 64 ASCII letters, digits, underscores, or hyphens,
start with a letter or digit, and cannot be UUIDs. A size requires an integer
and the `MiB`, `GiB`, or `TiB` suffix.
Accepted capacities are 32 MiB through 1 TiB, subject to available disk space.
The backing file is fully allocated before the volume becomes ready.

## Enrolled workers

Use `--node NODE_ID` to provision on an enrolled worker:

```sh
cell volume create app-data --node NODE_ID --size 1GiB
cell run -d --node NODE_ID --name app --mount volume=app-data,target=/data IMAGE
```

The controller retains the volume's immutable ID, request receipt, and owning
worker. The worker formats and stores the disk. Creation requires the owner
online with volume capability 1. Retrying the original request retains its
identity, including while the worker is offline. Changing the node with that
request fails.

A cluster declaration with mounts is pinned to their owning worker. All mounts
must belong to that worker; controller-local disks cannot be used in a cluster
declaration. A disconnected owner leaves placement pending. Cell does not copy
the disk or create an empty replacement on another worker. Exclusive volumes
still restrict a service to one replica and require stop before replacement.

Removing an instance preserves its volumes. Volume deletion remains pending
until the owning worker proves the formatter is gone and disk removal is
durable. A stopped instance and retained workload revisions still pin the disk.
Inspection includes `worker` and reports `remote_unknown` ownership because
the controller does not inspect a remote host's disk leases. Local disk locks
on the worker enforce exclusivity.

The initial remote catalogue retains at most 256 identities per worker,
including removed volumes. Creation waits while two provisioning or deletion
requests are pending. Hitting the catalogue bound rejects new allocations instead
of forgetting removal receipts. Worker journal 21 and controller schema 33
preserve these records. Older readers refuse upgraded state. Capability
negotiation keeps ordinary workloads usable against a preceding controller.
See [remote volume verification](../verification/remote-volumes.md) for the tested
scope.

`create --uid UID --gid GID` sets numeric ownership of the initial filesystem
root. Both default to zero. Cell does not resolve these numbers against the host
or change ownership to match a later image user. Non-root applications need
appropriate ownership, for example `--uid 1001 --gid 1002`.

`create` accepts `--json`; `ls --json` lists retained, nonremoved volumes.
`inspect` returns JSON with allocation state, immutable ID, observed ownership,
and referring instance and pending-run IDs. Removed IDs remain inspectable.

## Mount contract

The declaration is `--mount volume=NAME_OR_UUID,target=/absolute/path,mode=rw`.
The mode defaults to `rw`. Repeat the flag for additional volumes.

- A VM can attach at most eight distinct named volumes at nonoverlapping paths.
- Bindings are fixed before boot. Changing them requires creating a new instance.
- Targets cannot traverse symbolic links or contain `.` or `..` components.
  `/dev`, `/proc`, `/sys`, and their descendants are reserved.
- Mounting hides image contents at the target. Cell does not copy those contents
  into a fresh volume.
- `mode=ro` enforces read-only access in Firecracker and the guest.
- Every attachment is exclusive, including a read-only consumer. Another VM
  cannot attach the same disk while its first VMM can still execute.

The guest mounts volumes before launching the application or serving a stopped
instance's file-copy request. Stopped copy temporarily claims all configured
disks through a management VM. Filesystems are never mounted on the host.
Volumes use the same flush-capable block mode as private disks.
Applications must flush durable writes inside the guest. Reading a file through
exec does not establish that it reached the block device. The
[worker state exhaustion exercise](../verification/worker-disk-pressure.md)
records a failed unflushed marker-retention check after supervisor failure; its
separate retention case explicitly syncs the guest before the fault. A stop
request concurrent with storage exhaustion cannot guarantee a normal guest
shutdown. Physical-device power-loss durability remains unqualified.


Unsupported host-directory mounts, shared modes, and live attachment have no
fallback. Invalid declarations fail before image acquisition. Named-image runs
also resolve and pin volume IDs before acquisition; explicit `--prepared`
development input imports its trusted fixture before submitting a resolved
instance. A guest without volume-mount capability is rejected before
instance creation. Older guests remain usable for workloads without volumes.

`stop` followed by `start` preserves the bindings and immutable volume IDs.
`rm` and [automatic removal with `run --rm`](auto-remove.md) remove instance-owned
files and release references while retaining named volumes. Missing retained
disks cause a failure; Cell never formats empty replacements.

## Ownership and recovery

Allocation states are `creating`, `ready`, `failed`, `deleting`, and `removed`.
Provisioning runs in an independent process so that allocation and formatting
do not block application control. At most two volumes can be creating. Each
job reserves 512 MiB of host memory alongside other admitted work. Deleting or
failed jobs retain that reservation and their provisioning slot until their
worker and formatter have terminated. The worker
and formatter each have a 256 MiB address-space limit. The formatter has a
180-second deadline. These are provisioning limits, separate from VM resources.

An interrupted creation retains its ID and request. A surviving worker continues
after controller restart. If formatting completed and its proof was synced,
recovery publishes that same file rather than formatting it again. A ready
marker alone does not authorize attachment before the worker terminates.

Private and named disks in one VM refer to a common process receipt. Receipt
names include the attempt and supervisor PID and start time. A replacement
worker publishes a new receipt without overwriting the records still referenced
by the previous worker's disks. Locks and receipts remain outside removable
data directories. [Disk ownership](disks.md) describes the fencing rules.

Inspection reports `available`, `reserved`, `starting`, `running`, `uncertain`,
or `removed` ownership. This is an observation, not an attachment grant.
If a parent dies during an unobserved spawn, the disk remains fenced until a
different host boot proves that no old child survives. Cell reports the
uncertainty and provides no force-unlock command. Deleting receipt files can
permit competing writers and is not a recovery procedure.

Deletion is refused while any retained instance refers to the volume, including
a stopped or failed instance, or while a pending run has pinned it. Cancelling a
pending run releases its reference. Removal first publishes a permanent
tombstone, then collects the files. Interrupted collection resumes after daemon
restart, including after some worker metadata has already disappeared.

Creation and deletion accept `--request-id UUID`, printed on stderr when one is
generated. A retry must preserve its original inputs and selects its original
volume. A deletion can be retried with the original selector or immutable ID.
Reusing a deleted name does not retarget old requests. A removed creation
request cannot create a replacement; use a fresh UUID.

## Storage and compatibility

The initial backend accepts local ext4, XFS, and Btrfs host storage. The current
real-VM acceptance runs use Btrfs. Shared and volatile host filesystems are
rejected. Volume data is local to one node and is neither backed up nor
replicated by Cell. Host or disk loss can destroy it. Power-loss and backup
qualification remain separate from process-crash recovery.

The controller schema protects volume identities, pending-run pins, and declarative
workload ownership. Volume inspection includes `workloads`, the declarations
that pin the volume before launch and after acquisition failure. Remove those
declarations before deleting their volume. See [declarative services](workloads.md).
The worker journal protects volume-aware attachment, management guests, and disk
ownership. Older daemons reject upgraded state. The application protocol and
prepared-image schema remain version 2. Volume mounting requires the optional
`volume_mount_version: 1` capability in prepared images, guest bundles, and
the running agent. Rebuild fixtures and builder bundles to add that capability.

Resize, snapshots, automatic backups, image-directory initialization, shared
readers, live attachment, and cross-node storage are outside this backend.
Future agent workspaces need a separate shared-filesystem design; these ext4
disks do not provide live filesystem coherency between VMs.

See [volume verification](../verification/volumes.md) for reproduction commands,
database persistence, interruption tests, and their limits.

Current controller and worker schema versions are listed in [protocol versions](versions.md).
