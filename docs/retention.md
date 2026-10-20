# Attempt and log retention

Cell bounds execution history for retained instances, including instances with
`restart = "never"`. An instance keeps its current attempt and recent historical
attempts. Collection leaves 15 historical attempts; a start can temporarily add
one more before the next collection. The upper bound is 16 historical attempts
plus the current attempt.

```sh
cell inspect web
cell attempts web
cell logs web --attempt ATTEMPT_UUID
```

Inspection exposes `pruned_attempts` after the first collection. This counter
records collected historical attempts and does not reset the automatic restart
counter. `attempts` lists retained outcomes in execution order, followed by the
current attempt. Asking for an expired attempt or its logs returns HTTP 404 with
an `is not retained` diagnostic.

## Retained output

Each attempt retains separate 64 KiB tails for application and serial output.
Byte offsets identify missing earlier output. The CLI reports truncation when a
requested offset precedes the retained tail. Collection deletes an expired
attempt's logs together with its execution files and outcome. Logs are not an
unlimited audit archive.

At the history limit, the two log streams contain at most 2,228,224 payload bytes
per instance. JSON encoding, execution metadata, and filesystem allocation add
storage overhead. Cached images, retained writable disks, and named volumes have
their own storage accounting and lifetime. Collection does not delete them.

Automatic-removal instances use their existing bounded
[completion receipts](auto-remove.md), rather than retaining execution directories.

Service updates and declaration removal also capture completion tails before
deleting execution directories. These records share the same 128-completion
node budget as `--rm`; they do not create a separate unbounded history. See
[updates and rollback](updates.md) for failed-candidate diagnostics and cleanup.

## Collection and recovery

The worker collects at most eight old attempts per controller iteration. It
rotates between instance owners so a blocked old history does not monopolize
the collection batch. The current attempt and the predecessor that establishes
the retained-disk requirement remain pinned.

Collection requires the worker journal's termination proof. A matching live
supervisor or VMM prevents deletion, even if a saved terminal result exists.
Process-inspection errors also prevent deletion. An older host boot establishes
that its processes cannot still execute.

Disk-owner receipts remain until no disk references them. If an old disk still
references a completed group, the collector acquires its lock and durably retires
that reference first. A newer owner's claim remains intact. The collector then
removes attempt and jail files and syncs their parent directories. It records
resource removal before committing history deletion and the collection count.
Recovery repeats these steps after interruption and finishes orphan journal
deletion after the controller commit.

A new explicit or automatic start cannot exceed the historical-attempt limit.
An automatic retry waits with `restart.phase.waiting.kind = "history"` if
collection cannot make space. It keeps the same retry plan and request IDs.
Explicit start returns a retryable capacity error. Stop and removal remain
available, and removal collects all remaining attempt files and owner receipts.

## Retry identities

Operator lifecycle receipts survive attempt collection. Replaying an old start
returns its original operation and attempt. Replaying an old stop cannot suspend
a later attempt. Receipt retention does not pin an expired attempt's logs.

New internal policy request IDs use a reserved UUIDv8 namespace with the first
four bytes `63656c6c`. The API rejects these as operator mutations before side
effects, including after their operation receipt has been collected. Public
operation lookup returns 404 after that internal operation expires.

Upgrading a previous restart-capable daemon preserves its existing random-ID
policy receipts. Those legacy IDs cannot be recognized after deletion, so their
receipts remain available to reject operator reuse. The legacy set does not grow
after the upgrade, apart from an already persisted legacy retry plan. Ordinary
operator receipt storage is also independent of automatic history collection.

An existing history can exceed the new limit during upgrade. Collection drains
it in bounded batches under the same termination checks. Further starts wait
until collection restores capacity.

## Metadata storage pressure

New explicit and automatic attempts require 16 MiB of available space on each
controller and worker database filesystem. This check preserves room for
observations and cleanup. Automatic retries retain one capacity wait rather
than generating failed attempts. The existing application admission also
reserves 512 MiB of writable-storage headroom.

Replays, explicit stop, and removal bypass new-attempt admission. This permits
cleanup while available metadata space is below the admission threshold. It is
not a guarantee that writes succeed after a filesystem is completely full or
another host process consumes the remaining space.

The defaults are node-selected constants. Per-workload retention settings,
external log export, and global operator-receipt quotas are separate work.
Current compatibility versions are generated in [the protocol table](versions.md).
