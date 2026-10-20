# Remote running-instance copy verification

This report records the earlier controller-29/worker-18 package. The subsequent
[stopped remote copy qualification](remote-stopped-copy.md) also enables stopped
copy on enrolled workers. Its regression run uses the updated running-copy driver.
The stopped-copy refusal described below applies to this historical package.

`cell cp` uploads and downloads files on running instances assigned to enrolled
workers. The controller authorizes an immutable instance and application attempt,
and the worker connects to that guest's version-1 copy service through a separate
outbound mTLS channel. File bodies remain opaque to the controller relay and
retain the existing typed snapshot, checksum, publication, and receipt protocol.
No guest filesystem is mounted on the host.

Controller schema 29, worker schema 18, registry schema 2, and the guest protocol
remain unchanged. Agents advertise `remote_copy_version = 1` independently of
their log and exec capabilities. Older attachment-capable agents keep those
operations working. They reject copy before accepting a new upload binding.
Authenticated polling checks the current session's report before offering copy
tickets, so a pending ticket cannot break an older agent's message decoder.

## Identity and durable results

The CLI resolves the instance UUID and application attempt before capturing
local data. Creation includes `expected_attempt`; `cp --attempt ATTEMPT_UUID`
preserves that choice across invocations. Both controller and worker reject a
stale current attempt. Guest paths and content identity cross the API boundary;
client host paths do not.

The controller retains the upload's instance, path, and content identity before
guest access. The guest records confirmed and uncertain publication results on
the private disk. Replaying a confirmed receipt returns its original result
without overwriting a file changed by a later upload. Changing the contents or
destination under the same request ID fails. Accepted controller history restores
these target bindings after loss of its database projection.

Upload receipts belong to the instance's disk. An explicit retry against its
new running attempt can recover a receipt after retained restart. Reusing the
old attempt is rejected, and removing the instance then reusing its name cannot
retarget the old request. Instance removal collects the disk and guest receipts;
small controller bindings remain with the tombstone to reject that redirection.

Shared action validation runs at the controller and worker boundaries. The worker
checks copy capability before opening the transfer, and uploads require the
current private-disk writeback configuration. Existing file count, payload,
metadata, path, snapshot verification, and publication limits remain in force.
The controller admits two copy bodies at once within the global attachment
limits, and stream lifetime remains bounded to five minutes.

Policy loss now wakes both directions of a relay even if its peer leaves its
write half open. This closes stalled transfers and releases their slots on
revocation. An authenticated read checks the cancellation token as well as its
bounded byte stream. Normal receipt delivery can still drain before closure.
Neither transport loss nor a receipt lookup automatically republishes data.

## Native exercise

`scripts/test_remote_copy.py` enrolls actual agents and runs Firecracker VMs. Its
ten checks cover:

- A genuine preceding attachment agent rejects copy without accepting an upload
  binding, while ordinary exec and VM execution continue.
- Agent upgrade preserves the VMM and private disk inode and round-trips 4 MiB
  of binary data through the actual CLI.
- Directory copy preserves nested bytes, safe modes, symbolic link text, and
  filenames that are not UTF-8.
- Receipt replay cannot overwrite newer data, and changed inputs cannot reuse
  the original request identity.
- Deleting and reconstructing the controller projection restores upload bindings
  while the original VM and private disk keep running.
- Corrupt and interrupted uploads preserve the destination. A receiving-phase
  request can retry with its original identity.
- Two blocked download bodies reject another body without blocking stop.
  Stopped worker copy reports the missing management path and launches no local
  controller helper.
- A retained restart preserves private-disk receipts and rejects stale attempt
  preconditions before accepting another upload binding.
- Removing an instance and reusing its name cannot redirect an earlier upload.
  The worker never creates a controller database.
- Revocation ends a stalled download and reclaims its channel while the agent
  is paused and the VM remains live.

New unit checks additionally cover action validation, filtering unsupported copy
tickets, and cancellation of a relay whose peer keeps both halves open.

## Qualified package

The archive is `.artifacts/remote-copy-ready/cell-linux-amd64.tar.gz`, with
39,171,868 bytes.

```text
archive SHA-256: 2962bd7152337045e124bb9e532c5aa6d43ef26761cd4e06c900d4aa686ff0a3
CLI SHA-256:     aabea60e3f32612c5b0ba7c2cec5d8d094a7d05cd5f9f58569208835d892f460
```

The genuine predecessor is the attachment archive, with SHA-256
`34e797b83d97a17228aab81cb3fa1ba15f61845a6fe47caf699ba95b4568b6b3`.
Firecracker 1.17.0 and all packaged guest inputs remain byte-identical.

All 316 workspace tests and Clippy with warnings denied pass. The accepted check
run serializes Cargo test and Clippy, then restores the default development CLI.
An earlier parallel run lost its final test executable; that incomplete log is
retained separately and is not counted as a passing workspace run.

The exact portable executable passes 67 native checks:

| Exercise                                                      | Checks |
| ------------------------------------------------------------- | -----: |
| Remote copy, receipts, restart, cancellation, and revocation  |     10 |
| Existing remote live logs and exec                            |     12 |
| Local running and stopped copy, including converted OCI users |     12 |
| Upload identity across recovery, stopped copy, and name reuse |      4 |
| Forward upgrade at all six interruption boundaries            |     29 |
| Total                                                         |     67 |

Database formats remain unchanged, so the upgrade count has no new incompatible
format-refusal check. The attachment regression uses the genuine history archive
to exercise an agent without attachment support.

`.artifacts/remote-copy-ready/audit.py` verifies the archive, 280 frozen source and
helper files, driver hashes, all six upgrade reports, process identities, and
owned cleanup. Its machine-readable result is `report.json` in the same directory.
All 80 recorded qualification process identities and 17 additional development
identities have ended. Temporary package and build inputs have been removed;
the release, predecessors, source snapshot, and reports remain available.

Reproduce the feature exercise with:

```sh
uv run --offline python scripts/test_remote_copy.py \
  --archive .artifacts/remote-copy-ready/cell-linux-amd64.tar.gz \
  --older .artifacts/remote-attachments-ready/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-remote-copy-report \
  --diagnostic-unjailed
```

## Remaining scope

These exercises use one Linux kernel in diagnostic unjailed mode. They do not
qualify physical cross-host operation or production containment.

Stopped copy on enrolled workers still requires a durable worker management-VM
lifecycle. It must acquire exclusive disk ownership, reserve worker resources,
survive disconnection, and confirm helper termination before reporting success.
The current path rejects it before binding an upload or launching a controller
helper. Standalone and SSH-selected standalone stopped copy keep their existing
behavior. Remote volumes, ingress, drain, and expired-credential recovery remain
in the cluster checklist.
