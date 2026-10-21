# Copy files to and from an instance

Use one local path and one `INSTANCE:/absolute/path`:

```sh
cell cp ./config.json web:/app/config.json
cell cp web:/app/results ./results
cell cp ./project/. web:/workspace
```

Copy operates on running and stopped instances. Stopped copy boots a temporary
management VM with exclusive ownership of the instance disk. It does not run
the entrypoint, command, or readiness probe, and it preserves the application's
attempt and stopped result. The daemon never mounts guest filesystems on the
host to implement copy.

Local paths belong to the invoking client. Copy transfers bytes through its
selected daemon; it does not assume the client's filesystem exists on that
server. Prefix a local filename containing `:` with `./`. Guest paths must be
absolute and cannot contain `..`. Unix filenames can contain non-UTF-8 bytes.

## Enrolled workers

The same commands copy to and from instances assigned to enrolled workers.
Running copy requires an online worker advertising `remote_copy_version = 1`.
Stopped copy requires `management_version = 1`.
Upgrade the controller before upgrading agents. Agents with live logs and exec
but without copy support reject the request before accepting an upload binding.

The CLI resolves the instance UUID and pins its application attempt before
capturing local data. It prints the copy request UUID, instance UUID, and attempt.
Use `--attempt ATTEMPT_UUID` to preserve that choice across invocations. A changed
boot rejects the stale operation before it reaches the guest. An upload's durable
receipt still belongs to its instance and private disk: retrying the same upload
against that instance's new running attempt can recover the receipt without
repeating publication.

File bodies use separate outbound mTLS channels. Metadata and lifecycle control
continue while a transfer waits on a slow reader. The controller admits two copy
bodies at a time, within the shared remote channel limits. Both ends check the
selected instance and attempt. Upload request IDs remain bound to their original
instance, contents identity, and destination through controller reconstruction
and instance removal. Reusing a name cannot redirect an old upload into its
replacement. Removal still collects the instance's private disk and guest receipts.

For stopped copy, the enrolled worker boots the temporary management VM and owns
its disk lease. The controller sends verified management-runtime assets through
the artifact store, scoped to the accepted helper grant. The original application
image, configuration, attempt, and stopped result stay unchanged. Start and removal
wait for confirmed helper termination. Immutable download snapshots may continue
streaming afterward, with scratch reserved until release.

Confirmed upload receipts can be recovered without another helper, even while
the worker reconnects or after a retained application restart. A retry still
requires the current application attempt and the original request contents and
destination. Other transfers require the worker online. Unsupported agents
reject new stopped-copy requests before accepting an upload binding. See
[stopped remote copy verification](../verification/remote-stopped-copy.md) and the
earlier [running-copy qualification](../verification/remote-copy.md).

## Destination behavior

If the destination is an existing directory, copy places the source basename
inside it. If the destination does not exist, its existing parent directory must
exist and its final component becomes the copied file or directory's name.
Use `SOURCE/.` to merge a directory's contents directly into the destination.

Directory merges preserve unrelated entries and existing directory metadata.
Files and symbolic links replace individual destination entries by rename.
Existing files are never truncated through another hard link. A file being
replaced gets a new inode, so applications holding its old descriptor must
reopen it to observe the replacement.

Regular files, directories, empty directories, and symbolic links are supported.
Symlinks are preserved as link text. Copy does not follow received symlink
entries, and it rejects a selected destination that is an existing symlink.
Conflicting directory entries are checked before publication. Ordinary permission
bits are preserved; privileged mode bits, ownership from the source, timestamps,
ACLs, and extended attributes are not copied. Hard links become independent
files. Devices, sockets, and FIFOs are rejected.

New guest files belong to the main application's resolved user and primary group.
This lets a non-root image use and update copied files. Copy reads and publishes
inside the guest as an administrative operation, independently of whether the
application user can read every selected source file. Files copied to the local
machine belong to the invoking client's identity.

Source files are captured individually. Application writes can continue during
capture; a directory copy is not a point-in-time filesystem snapshot.

## Requests and interruption

Cell prints a copy request UUID on stderr. Use an explicit identity when a later
receipt lookup matters:

```sh
cell cp --request-id 5e454be7-d7c2-4ac9-9ec3-6d19ed403904 ./config.json web:/app/config.json
```

After losing an upload response, repeat the original command with its original
UUID. The source contents, names, modes, link text, and guest destination must
match. A completed upload returns its durable receipt and performs no further
writes, including when the application has subsequently changed the file.
Changing the input or destination under that UUID is rejected.

The controller also binds a new upload UUID to the immutable instance ID before
guest-side work. Removing that instance and reusing its name cannot redirect
the old upload into its replacement. Small input bindings remain with instance
tombstones after guest receipts have been collected.

Receiving first stages and verifies the entire transfer. Corrupt or incomplete
input does not change the destination. An interrupted upload can retry under its
original identity while it remains in that receiving phase.

Publication is atomic for each file, rather than for an entire directory merge.
A filesystem error during publication can follow earlier successful entries.
Such an operation retains an uncertain result and will not replay under its old
UUID. Inspect the destination before deliberately starting another copy request.
Upload receipts are synced to the instance's private disk before reporting
completion. Download publication and its result belong to the local client.

Stopped copy stages bounded data in private daemon scratch space. The helper
reads or writes the guest filesystem, then exits. The daemon confirms VMM exit,
syncs the backing disk, and collects the helper's attempt before sending the
success receipt. The application remains stopped, and a following `rm` does
not need to wait for another VM to release its disk.

`--json` emits a receipt containing `request_id`, `identity`, `entries`, and
`bytes`. Progress stays on stderr. A transport failure returns a failed exit
status. Closing a stdout consumer early remains a normal successful pipe exit.

## Bounds and compatibility

One transfer supports up to 256 MiB of regular-file data, 4,096 entries, 64 path
components, and 2 MiB of path and symlink metadata. Paths and link text are
limited to 4,096 bytes, and individual names to 255 bytes. Each guest and daemon
admits two concurrent copy bodies. Stream connections have a five-minute budget.

Snapshots use private scratch storage before publication. Allow space for staged
contents and replacement files; disk exhaustion fails the operation rather than
publishing an incomplete file. Guest staging consumes the instance's existing
writable-disk budget. Client staging uses the invoking user's temporary storage.
Stopped copy additionally stages at most 256 MiB of file data per operation on
the daemon. Admission includes staging and any copied management-runtime assets,
plus cleanup headroom. At most two management jobs exist per daemon, with one
active helper per instance. Each helper uses one vCPU and 256 MiB of guest RAM.
Its independent supervisor enforces a five-minute lifetime.

Each instance has at most 256 upload identities in the controller and 256 guest
upload records. Failed or interrupted requests can consume an identity. Records
are not silently evicted because a late retry must not overwrite newer data.
Instance removal collects guest receipts and private scratch space. Guest boot collects
recognized, flat scratch payloads from interrupted copies without extracting or
mounting them on the host.

Copy is an optional version-1 guest service. Older running guests reject it
before transfer. Rebuild guest assets, restart the daemon with that bundle,
prepare or import the application image again, and start a new instance to
obtain the service.
The image's runtime content hash participates in preparation identity. The copy
engine does not require a shell, tar, or a copy program in the application image.

For stopped instances, the daemon uses the kernel and runtime from its configured
`--guest-assets` bundle while retaining the instance's original application disk.
Those management assets are pinned to content hashes for each helper. Without
that bundle, the instance's own runtime must support file-management version 1.
This lets a current bundle manage a stopped instance created with an older
runtime. Helpers expose no application ports and have no guest network device.

Writable disks use guest flush support. A running instance booted by an older
host with the legacy cache mode can still be read, but new uploads are rejected.
Stop that instance to use a current management guest, or create a new instance
with current host binaries. See [disk ownership and flushes](disks.md).

The controller schema protects upload target bindings, attempt history, and volume
references. The worker journal protects management reservations, exclusive
ownership of private and named disks, writable-disk flushes, and restart-aware
disk retention. Older executables reject
the upgraded state. Upload receipts also survive [application restarts](start.md).

See [the development plan](../plan.md#milestone-2-docker-like-local-release) for the
remaining local-release work. [Named volumes](volumes.md) are mounted by both
application and stopped-copy guests.

## Reproduce the checks

Inside `nix develop`, use the host Rust toolchain and build the trusted fixtures:

```sh
cargo build --locked -p cell-cli
uv run --no-project scripts/build_fixture.py
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/build_oci_fixture.py --mode identity --output fixtures/oci/identity
uv run --no-project scripts/test_copy.py --diagnostic-unjailed \
  --disk-pressure --assets fixtures/builder/builder.json \
  --report-dir /tmp/cell-copy-evidence
cargo build --locked -p cell --example disk_lease
uv run --no-project scripts/test_stopped_copy.py --diagnostic-unjailed \
  --expire --report-dir /tmp/cell-stopped-copy-evidence
```

Choose a fresh report directory. The driver exercises the actual CLI and VM,
including disk exhaustion, non-root ownership, lost receipts, and controller
restart. An optional `--older-runtime` points to a previously built runtime to
check running-guest capability rejection and stopped copy with the current
management bundle. Functional diagnostic results keep the deferred
jailed qualification separate. See [copy verification](../verification/copy.md).
The stopped-copy driver covers direct launch rejection, supervisor and controller
loss, lost receipts across cold helpers, and the unchanged five-minute deadline.
Fault builds add bootstrap and interrupted-collection checks. See
[stopped-copy verification](../verification/stopped-copy.md) for those commands and
the upload-identity, upgrade, and block-flush checks.

Current controller and worker schema versions are listed in [protocol versions](versions.md).
