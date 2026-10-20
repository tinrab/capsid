# Persistent-storage exploration

Exploratory runs on October 20, 2026 use `/var/tmp` on this machine's existing
Btrfs filesystem. The filesystem reports about 89 GiB available and metadata
usage around 84%. Normal writes and Cell volume operations have not reproduced
the earlier `ENOSPC` failure. This exploration leaves the formal storage deferral
in place pending the user's review.

## Filesystem and application results

The [filesystem probe](../.artifacts/storage-exploration-b571e77c/host-final/report.json)
passes four checks: a 32 MiB allocated write with sync and reopened-content
verification, 100 synced atomic replacements and hard-link publication,
cross-process exclusive locking, and 100 SQLite FULL-sync WAL commits followed
by closing and reopening the database.

The existing alpha.2 archive also completes
[20 installed application and SSH checks](../.artifacts/storage-exploration-b571e77c/applications/report.json)
and [13 job checks](../.artifacts/storage-exploration-b571e77c/jobs/report.json)
with persistent storage enabled. Neither run omits its named-volume case.
An automatically removed writer leaves its volume readable by a replacement VM.
A completed job leaves its volume result readable by another job.

The archive SHA-256 remains
`e04ba1fa7427166a9c5f1d8144aeed6896c63cf1aa47785fe4a6718d8d96bb2d`.
These new reports supplement its earlier evidence without overwriting it.

## Volume-removal retry bug

The [first dedicated volume run](../.artifacts/storage-exploration-b571e77c/volumes/report.json)
passes eight checks, including competing attachment rejection, controller restart,
stopped-instance file copy, stop/start, instance replacement, and read-only mounts.
It then fails when replaying a completed removal by the original volume name.

The API resolved that name before consulting the stored request. Removal had
already released the name, so the request failed before reaching the store's
existing replay logic. A newer volume reusing the name also made the API inspect
the wrong disk before replaying the original request.

The source fix consults the durable removal receipt first, matching the existing
creation path. It returns the original volume by immutable ID. New removal
requests still undergo backend and reference checks. Store assertions cover a
missing name, replay by immutable ID, a conflicting selector, and name reuse.
The [source patch](../.artifacts/storage-exploration-b571e77c/source-fix.patch)
and [source log](../.artifacts/storage-exploration-b571e77c/source.log) retain the
change and validation. Workspace tests pass 459 cases with one native case
ignored; the CLI build and Clippy with warnings denied also pass.

The [native rerun report](../.artifacts/storage-exploration-b571e77c/volumes-fixed/report.json)
passes all 11 dedicated volume checks, including repeated removal, protection
against name reuse, non-root ownership, and eight-volume remounting.
The [native rerun log](../.artifacts/storage-exploration-b571e77c/volumes-fixed.log)
uses the updated source CLI with the archive's guest kernel and runtime and the
existing trusted application fixture. It is a debug build with the fault-injection
feature enabled; the driver selects no fault scenario. This binary is distinct from
the retained alpha.2 archive. The archive still contains the retry bug; publishing
the fix requires a newly built and tested archive.

## Repeat the filesystem probe

```sh
uv run --no-project scripts/probe_storage.py \
	--root /var/tmp --report-dir /path/to/new-probe-report
```

The probe uses a private directory, requires 512 MiB of available headroom, and
allocates a 32 MiB payload. It removes successful probe data and retains failed
probe data for diagnosis. Its report records timings and the driver identity.
This is a normal-operation check, not a disk-pressure or power-loss exercise.
Physical durability, backups, and the broader storage fault matrix retain their
separate qualification requirements.

The [summary](../.artifacts/storage-exploration-b571e77c/summary.json) identifies
the separate archive and source results. Successful test state, the original
failed-run state, and temporary package and build files have been removed after
termination checks. The original failure report and logs remain available.
Normal persistent-storage acceptance can resume on this host when the user lifts
its deferral. The updated source still needs its own release archive acceptance.

The subsequent [alpha.3 archive acceptance](alpha-native.md) includes this fix
and passes normal persistent-storage qualification against the actual package.
Its evidence supersedes the exploratory source-only result for release purposes.
The original exploration and its failure reports retain their historical scope.
