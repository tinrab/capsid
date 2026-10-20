# Complete preparation lifetime

New preparations have a 300-second worker deadline. A separate parent process
enforces it even if the preparation worker stops responding or the controller
exits. The existing per-formatter 60-second limit and builder VMM 180-second
limit remain in force. Queue waiting, source upload, registry acquisition, and
application execution are outside this worker budget.

The parent starts its boot-relative clock before authorizing the worker. The
budget covers host asset copying and allocation, formatting, guest execution,
output synchronization and hashing, cache publication, and worker completion.
A worker's `ready` snapshot alone does not complete an operation. The controller
waits for the parent's terminal receipt and physical termination.

## Ownership and recovery

The parent holds the preparation's exclusive supervisor lock. It records its
PID, process start time, host boot ID, preparation and attempt identities, the
worker identity, and the original deadline in `guard.json`. The worker waits
for a pipe authorization after the parent durably records its identity. It
validates that authorization against its own identity and configured attempt.
Only the worker writes `status.json`; only the parent writes `guard.json`.

The parent is a Linux child subreaper. The worker uses a private session and
process group. On completion or expiry, the parent signals that group while
the worker remains unreaped, then kills and reaps adopted descendants,
including children that established separate sessions. It writes a terminal
receipt only after `wait` confirms that it has no children left. See the
[subreaper contract](https://man7.org/linux/man-pages/man2/PR_SET_CHILD_SUBREAPER.2const.html)
and [wait semantics](https://man7.org/linux/man-pages/man2/waitpid.2.html).

Controller restart adopts the same receipt and deadline. An expired parent
reports `deadline_exceeded`, overriding even a worker snapshot that says
`ready`. A fully committed image can remain available for a fresh operation;
unpublished staging output cannot become an image. Replaying the original
request retains its original failure and attempt.

If the worker dies while the parent lives, the parent still reaps descendants
and authorizes cleanup. If the parent dies without a terminal receipt, the
worker's parent-death signal kills the worker. Controller recovery terminates
recorded formatter and VMM processes but keeps an `unknown` operation because
those records cannot prove that every descendant ended. It retains builder
capacity, temporary disks, and cache protection. It never promotes a saved
`ready` snapshot to success. A host reboot establishes that the old processes
cannot still run and permits recovery of the interrupted operation.

Uninterruptible kernel I/O can delay physical termination, and a stalled
filesystem can delay writing receipts. The deadline sends termination; it
does not authorize deletion while termination remains uncertain. This is
process supervision in the existing diagnostic backend, not host resource
containment or qualification of jailed execution.

Controller schema 21 prevents a schema-20 controller from ignoring the new
receipt. Existing preparations without a guard retain legacy recovery and
their original phase deadlines. Worker journal 8, guest protocols, bundle
schema, and preparation recipe `ext4-7` are unchanged. The worker executes
the running parent's executable so a queued operation does not accidentally
select an older executable saved in its configuration.

Process termination also propagates process-inspection failures. An isolated
Rust regression fills its descriptor table, leaves one slot for `pidfd_open`,
and confirms that the resulting `/proc` inspection error is returned while
the target process remains alive. Inspection failure cannot certify death.

## Repeatable checks

The later [interruption verification](preparation-recovery.md) expands worker
loss to all nine host preparation checkpoints and separates the optional
legacy-controller guard from recovery checks. It also verifies actual layer
application and restart after partial cleanup. Its current guard-loss run
does not exercise legacy-controller compatibility.

[`test_builder_pipeline.py`](../scripts/test_builder_pipeline.py) runs once at
`builder_publication` before host hashing and publication, and once at
`builder_ready` after the ready snapshot but before worker exit. Each run:

- Freezes the actual host worker after the real VMM has exited.
- Creates a descendant in another session and confirms its adoption by the parent.
- Restarts the controller and checks exact attempt, process, and deadline identity.
- Exercises inspection, exec, stop, and pruning while the worker remains frozen.
- Stops the controller again and waits for the full production 300-second budget.
- Confirms worker and escaped descendant termination and reaping before cleanup.
- Replays the original failure, then runs a real application with a fresh request.
- Collects cache data and verifies that charged bytes, reservations, and leases end at zero.

[`test_builder_guard_loss.py`](../scripts/test_builder_guard_loss.py) separately
checks worker loss, parent loss after a ready snapshot, restart and prune
protection for the unknown outcome, stable replay, and rejection by an actual
older controller. It removes its controlled test fixture externally after
confirming recorded process death. That teardown does not claim that the
product collected the unknown operation.

Both drivers archive their exact source and process observer. The shared
observer records parent guards, workers, formatters, VMMs, application
supervisors, and controllers. It is a sampled identity ledger; the parent's
kernel child reaping, rather than sampling, establishes tree termination.

Build with host Rust in the flake environment. Keep normal and fault binaries
separate, and choose a fresh report directory for every invocation:

```sh
cargo build -p cell-cli --locked
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked
uv run --no-project scripts/test_builder_pipeline.py \
    --cell target/faults/debug/cell \
    --probe target/debug/examples/disk_lease \
    --assets fixtures/builder/builder.json \
    --prepared fixtures/hello/prepared.json \
    --checkpoint builder_publication \
    --diagnostic-unjailed --report-dir /tmp/cell-pipeline-publication-new
```

Repeat with `--checkpoint builder_ready` and a different directory. Build the
probe with `cargo build -p cell --example disk_lease --locked` if needed.
[`audit_builder_pipeline.py`](../scripts/audit_builder_pipeline.py) checks both
reports, hashes and process ledgers, the full clock budget, failure identity,
the real builder CPU and memory configuration, and committed-image reuse.

## Recorded acceptance

The final build passed all seven observer-backed suites below. Reports are
at `/tmp/cell-pipeline-final-NAME/report.json`; each directory also contains
the exact driver and observer used for that run.

| NAME          | Checks | Recorded process identities |
| ------------- | -----: | --------------------------: |
| `publication` |      8 |                          18 |
| `ready`       |      8 |                          18 |
| `loss`        |      6 |                          11 |
| `formatter`   |      8 |                          25 |
| `concurrency` |      8 |                          35 |
| `inputs`      |     31 |                         151 |
| `vm-deadline` |      6 |                          16 |

The two complete-worker deadline runs took 300.166 and 300.180 seconds. Their
workers remained frozen, and their controllers were stopped when the guard
terminated the workers and escaped descendants. The VMM-only regression took
182.641 seconds and retained its 180-second production limit. The formatter
regression retained its full 60-second production limit.

The 31 input checks include separate CLI and direct HTTP rejection of a
512 MiB-plus-one-byte source before preparation. The HTTP request supplies
only the oversized length; the daemon rejects it before accepting a body.
The remaining cases cover malformed input, platform rejection, descriptor
integrity, expanded bytes, file count, output size, and work-disk exhaustion.
The real Firecracker configuration records one vCPU and 256 MiB guest RAM.
Concurrency acceptance includes the default two-builder limit, four admitted
workers with a fifth queued, canonical conversion sharing, and adoption after
restart under a lower configured limit.

The combined audit binds all seven reports to executable, driver, observer,
and supplied auxiliary hashes. It passes 75 checks and confirms that all
274 recorded identities ended, with no retained test directories or cleanup
errors. The pipeline-specific audit also checks receipt identities, the full
boot-relative budget, unchanged frozen snapshots, typed timeout failures,
and cache reuse only for output committed before expiry.

```sh
uv run --no-project scripts/audit_builder_pipeline.py \
    --manifest /tmp/cell-pipeline-final-manifest.json \
    --output /tmp/cell-pipeline-final-audit.json
uv run --no-project scripts/audit_scaling_reports.py \
    --manifest /tmp/cell-pipeline-final-manifest.json \
    --output /tmp/cell-pipeline-final-process-audit.json
```

The existing image interruption suite also passed 18 checks at
`/tmp/cell-pipeline-final-image-faults/report.json`. Its separate audit is
`/tmp/cell-pipeline-final-fault-audit.json`. All 15 identities recorded by that
older driver ended. It records controllers, workers, and VMMs at selected
checkpoints; it does not provide the extended guard and formatter ledger of
the seven suites above. Its checks bring current-build acceptance to 93.

All 209 workspace Rust tests pass. Clippy with warnings denied, Rust
formatting, Python syntax, whitespace checks, and all 24 protocol-table
checks pass. `target/debug/cell` was restored to the normal build after the
all-feature checks. Firecracker v1.17.0 ran the actual builder and application
VMs through `/dev/kvm`. Rust remains the host toolchain.

| Artifact                                                  | SHA-256                                                            |
| --------------------------------------------------------- | ------------------------------------------------------------------ |
| `/tmp/cell-pipeline-guard-final-normal`                   | `fda40e5dceedb7b55b486288f0a66380a4ec6dc6c3115101775431e4a0194621` |
| `/tmp/cell-pipeline-guard-final-fault`                    | `afe1702765f7a75969e2287db80ca280dd441d4749d5432753cc5cf804e633b4` |
| `/var/tmp/cell-metadata-policy-final-guests/builder.json` | `e7a5b3c2e9fe319b83b547c9fb29adacd46f1b29a80c935d02adcb17abd11459` |

Earlier prototype reports and the capacity-constrained concurrency run are
excluded from these manifests. The latter correctly left a fourth worker
queued when free disk did not cover four full reservations. After clearing
regenerable Rust incremental build cache, the unchanged admission policy
passed the complete concurrency suite. Failed controlled fixtures have
separate external-teardown receipts where removed; their original failed
reports remain failed.

The broader resource-admission and image recovery checklists remain open.
Next, directly qualify shared application/builder memory admission and
temporary-disk reservation boundaries.
These results do not qualify cross-machine deployment or jailed containment.
