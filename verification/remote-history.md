# Remote attempt history verification

Remote workers collect old attempt files automatically. The controller grants
specific attempt IDs, the worker removes their resources, and the controller
prunes history only after receiving durable removal proof. The current attempt
and its private disk predecessor remain pinned throughout this exchange.

Controller schema 29 preserves outstanding grants across replay and projection
reconstruction. Worker schema 18 preserves cleanup receipts until the controller
acknowledges them by sending a smaller execution graph. The worker then replaces
heavy attempt records with compact retired-ID tombstones that reject reuse.
The registry remains at schema 2.

Agents advertise `scheduling.history_version = 1`. Empty collection fields stay
absent from existing protocol messages, so older agents continue ordinary
execution without receiving collection grants. Upgrade the controller first.
An older agent can reach the history limit; further starts then wait without
spending retry budget. Stop and removal remain available.

## Collection and retained state

Collection leaves 15 predecessors plus the current attempt. Each grant contains
at most eight old attempts. The worker checks termination records, live process
identities, and private disk ownership before removing files. It syncs directory
deletions and journals resource removal before reporting success. Removing a
directory alone cannot authorize controller pruning.

A filesystem error keeps the grant pending. It does not stop ordinary control
operations for another instance. Replayed cleanup receipts and controller
projection reconstruction resume the same exchange. The controller validates a
whole receipt batch before applying any pruning, including checking that no
receipt names the current attempt or its predecessor.

Collection preserves operator request receipts, finite run results, and retained
controller log tails. The existing log retention policy still applies. Runtime
graphs, heavy worker records, and attempt directories remain bounded per
instance. Retired-ID tombstones and accepted request metadata grow with lifetime
execution count; this is not a constant-size database guarantee.

## Native exercise

`scripts/test_remote_history.py` runs an enrolled worker over actual mTLS and
starts real Firecracker VMs. It first runs 16 executions on the genuine previous
worker, then upgrades while execution 17 is running on the same private disk.

Its seven checks cover:

- Sixteen preceding-release executions retain one instance, disk, and counter.
- A regular file obstructing an old jail directory prevents cleanup proof and
  controller pruning, even after the attempt directory has been removed.
- Another VM can stop while collection is blocked. The running job and private
  disk keep their original process and inode identities.
- Agent loss and deletion of the controller projection preserve the outstanding
  grant. Removing the obstruction resumes collection without replacing the job.
- Forty executions retain at most 16 graph entries, heavy records, and attempt
  directories after collection converges. Exactly 24 obsolete attempts become
  retired-ID tombstones.
- A historical operator retry receipt returns its original run without changing
  the current attempt. Earlier finite run results remain readable.
- Final removal collects remaining remote resources while retained output stays
  readable. The worker never creates a controller database.

The four new Rust tests additionally reject invalid grants, mixed valid and
invalid receipt batches, current/predecessor collection, and retired-ID reuse.
They exercise replay and projection reconstruction through real journals.

## Package and reproduction

The qualified archive is
`.artifacts/remote-history-ready/cell-linux-amd64.tar.gz`, with 38,943,525 bytes.

```text
archive SHA-256: 937ba2a0d7d607df007c209d27c7d524c695b2f307b4b8d33d19bda98da0975a
CLI SHA-256:     0c98ebac5a7f4d8a063aa15313988612ac00c54d605a1a2c03b84efd738f0b0b
```

The immediate predecessor is
`.artifacts/remote-jobs-ready/cell-linux-amd64-qualified.tar.gz`, with controller
schema 28, worker schema 17, and archive SHA-256
`b07353a80e2759ae91d2d0cf91182198e8a14748ae09bb144b57196642440df7`.
Firecracker 1.17.0 and all packaged guest inputs remain unchanged.

All 308 workspace tests pass with all features. Clippy passes with warnings
denied. The exact portable executable passes 74 native checks:

| Exercise                                                       | Checks |
| -------------------------------------------------------------- | -----: |
| Remote attempt collection, crashes, and 40 retained executions |      7 |
| Remote finite jobs and recovery                                |     11 |
| Existing local finite jobs                                     |     13 |
| Installation format guards                                     |     13 |
| Forward upgrade at all six interruption boundaries             |     30 |
| Total                                                          |     74 |

The remote job regression uses the older schema 27/16 placement release to
exercise an agent without job support. History collection and installation
upgrades use the immediate schema 28/17 predecessor described above.

The machine-readable audit is `.artifacts/remote-history-ready/report.json`.
Its `audit.py` checks the package, 68 frozen source files, every qualification
report, and process cleanup. All 193 recorded qualification process identities
and 140 additional trial identities have ended. Temporary package and build
inputs have been removed; the archive, predecessor, frozen sources, and reports
remain available.

Run the feature exercise with:

```sh
uv run --offline python scripts/test_remote_history.py \
  --archive .artifacts/remote-history-ready/cell-linux-amd64.tar.gz \
  --older .artifacts/remote-jobs-ready/cell-linux-amd64-qualified.tar.gz \
  --probe .artifacts/remote-dispatch-ready/worker_intent_probe \
  --report-dir /var/tmp/cell-remote-history-report \
  --diagnostic-unjailed
```

The probe sends a guest command to release the running job after recovery. It
does not inject execution intents or cleanup proof. The test records sampled
history counts, binary hashes, and process identities and removes its owned
temporary state after verifying process death.

All exercises use one Linux kernel in diagnostic unjailed mode. Physical
cross-host qualification and production containment remain open. Remote copy
and volume routing require further work.
The subsequent [remote attachment release](remote-attachments.md) adds live logs
and exec and repeats this history exercise against its own portable executable.
