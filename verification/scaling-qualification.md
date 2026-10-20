# Local scaling acceptance

Bounded local replica reconciliation is implemented and verified on this KVM
host. Services accept 0..16 replicas. The manual-scaling item in `todo.md` is
complete. [Complete local orchestration](local-orchestration.md) has subsequently
passed diagnostic acceptance. Installation on separate machines and later cluster
milestones remain separate work. Jailed-system qualification remains deferred
at the user's request.

## Verified behavior

| Requirement                                                          | Evidence                                                                                                                                 |
| -------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| Count changes preserve healthy instances and template identity       | Scale one to three, count changes during startup, and unchanged serving attempts                                                         |
| Scale-to-zero preserves listener and pinned image                    | Controller loss, tag movement, pruning, and later scale-up with fresh incarnation IDs                                                    |
| Receipt replay preserves historical intent without reapplying it     | Concurrent count changes, replay after newer generations, and removed service name reuse over SSH                                        |
| Readiness controls each replica independently                        | One of three becomes unready without replacing any VM or withdrawing healthy siblings                                                    |
| One replacement candidate across the service                         | Every inspected rollout state checks this invariant while other initial replicas can start                                               |
| Updates and rollback preserve healthy capacity                       | Failed candidate cleanup, serial replacement, rollback at the current count, and explicit same-revision replacement                      |
| Count changes converge throughout rollout                            | Preparation, startup, switching, draining, retirement, abort, and terminal failure states                                                |
| Promoted readiness loss cannot retire the last required healthy slot | Shrink selects the unready promoted pair, preserves a healthy sibling, and recovers after controller loss                                |
| Withdrawal includes captured handshakes                              | Actual Firecracker process frozen during a captured connection; scale API acknowledgement retains its connection count                   |
| Existing connections drain within policy                             | Streams survive withdrawal and controller loss; scale-to-zero enforces its deadline without client closure                               |
| Exclusive volumes remain single-owner                                | Writable and read-only scale rejection, immediate zero/up while old execution owns the disk, and actual old VMM termination before reuse |
| Rollback respects desired count and exclusive storage                | Rollback to a volume revision rejects count two without committing a receipt; that request succeeds after scale-down and preserves data  |
| Replica history is bounded                                           | 64 owned incarnations reject another admission without changing generation or binding the request ID; cleanup releases capacity          |
| Resource pressure blocks before instance allocation                  | Measured host memory and disk limits, persisted diagnostics across restart, and successful launch after a smaller template               |
| The supported maximum actually runs                                  | 16 distinct VM attempts, 16 ready routes, and 32 requests divided exactly twice per VM                                                   |
| Old publishers cannot consume unsupported route sets                 | Real schema-18 publisher rejects scale-two before mutation; recovery permits the same request with the original pinned image and VM      |
| Remote control uses the same lifecycle                               | Real SSH deployment, scale-up, stream drain during SSH outage, controller recovery, zero/up, and receipt replay after name reuse         |

## Controller responsiveness and artifact integrity

The maximum-count check exposed a real controller stall. Readiness and volume
capability checks called `PreparedImage::load` on the controller thread. Each
call hashed the kernel, runtime, and application disk. Sixteen replicas repeated
about 2.2 GiB of hashing before the controller could answer inspection. A read
request exceeded its existing 30-second timeout.

Admission now reads at most 64 KiB of schema-validated metadata through
`image::runtime_capabilities`. It does not open disk artifacts. The independent
supervisor still calls `PreparedImage::load` and verifies contents before VM
creation. Unsupported readiness and volume capabilities still fail admission.
Pure launch input validation runs before constructing the manifest path.

Four Rust regression tests cover metadata-only admission, missing feature
capabilities, and mandatory full artifact loading. The real corruption check
adds an HTTP readiness probe, admits the request in milliseconds, then observes
a checksum failure and a supervisor receipt proving no VMM was created.

The final capacity run bounded every inspection during sixteen-replica startup
and withdrawal to two seconds. Its slowest recorded inspection took 152 ms.
These are measurements of this diagnostic fixture and host.

## Current build evidence

The source passed 196 Rust tests, Clippy with warnings denied, formatting, and
all 24 protocol-version checks. The normal executable matched
`target/debug/cell` at that delivery. Archived executable identities are:

| Build           | Archive                                       | SHA-256                                                            |
| --------------- | --------------------------------------------- | ------------------------------------------------------------------ |
| Normal          | `/tmp/cell-scaling-schema20-qualified-normal` | `4794cef37fcb4d3b06157a89f0c3cfddc62464a17fe9d8565f8014a2eaddb1a6` |
| Fault injection | `/tmp/cell-scaling-schema20-qualified-fault`  | `84cdf6e508b86d8b6e4394dc7784a2e33e92829c879ec587ada96d8be3f7f994` |

The following nine reports passed on those two builds:

| Report directory under `/tmp`         | Checks | Driver                                        |
| ------------------------------------- | -----: | --------------------------------------------- |
| `cell-scaling-counts-qualified`       |     10 | `test_scaling.py`                             |
| `cell-scaling-updates-qualified`      |     10 | `test_scaling_updates.py`                     |
| `cell-scaling-faults-qualified`       |     11 | `test_scaling_faults.py`                      |
| `cell-scaling-capacity-complete`      |      8 | `test_scaling_capacity.py`                    |
| `cell-scaling-image-integrity`        |     18 | `test_image_faults.py`                        |
| `cell-scaling-updates-guard-fixed`    |      8 | `test_updates.py`                             |
| `cell-scaling-update-fault-qualified` |     14 | `test_updates.py --faults`                    |
| `cell-scaling-upgrade18-qualified`    |     10 | `test_replica_ownership.py --older-schema 18` |
| `cell-scaling-remote-counts-final`    |      6 | `test_remote_scaling.py`                      |

The current build reports contain 95 completed checks and 224 unique recorded
process identities, all ended. Every report has a null retained state root and
no cleanup error. The audit also verifies actual executable and driver hashes.

Four secondary regression suites used the immediately preceding normal build,
SHA-256 `e698db07c56dc47dfadd0e781fb43e343ec5f60802082d6f50dcd4e0f4fb063d`:

| Report directory under `/tmp`              | Checks |
| ------------------------------------------ | -----: |
| `cell-scaling-restart-regression`          |     14 |
| `cell-scaling-volume-regression-auditable` |     11 |
| `cell-scaling-remote-regression`           |     18 |
| `cell-scaling-remote-readiness-regression` |     18 |

The combined audit covers 156 checks and 268 unique ended process identities
across thirteen reports. Those secondary reports are separate from the current
build's 95 checks. SSH fixtures run on loopback with isolated client environments
and daemon stores. They do not qualify installation on two physical machines.

## Reproduce and audit

The normal build uses the host Rust toolchain. No Rust package was added to the
flake. Commands for the primary checks are:

```sh
CARGO_INCREMENTAL=0 cargo test --workspace --all-features --locked -j2
CARGO_INCREMENTAL=0 cargo clippy --workspace --all-targets --all-features --locked -j2 -- -D warnings
cargo fmt --all -- --check
uv run --no-project scripts/check_versions.py
CARGO_INCREMENTAL=0 cargo build -p cell-cli --locked -j2
uv run --no-project scripts/test_scaling_updates.py --cell target/debug/cell --assets /path/to/builder.json --diagnostic-unjailed --report-dir /tmp/unique-scaling-updates
uv run --no-project scripts/test_remote_scaling.py --cell target/debug/cell --assets /path/to/builder.json --diagnostic-unjailed --report-dir /tmp/unique-remote-scaling
```

`test_scaling_faults.py` and `test_scaling_capacity.py` require a build with
`--features fault-injection` and the `--faults` argument. The capacity driver
checks the host topology before issuing its oversized requests. Its memory and
disk pressure cases require host RAM below 32768 MiB and free state storage
below 262144 MiB. Unsupported topology exits 77 before allocation.

The reusable auditor consumes a manifest containing report directory, driver,
executable, expected check count, and optional auxiliary-driver hashes:

```sh
uv run --no-project scripts/audit_scaling_reports.py --manifest /tmp/cell-scaling-current-manifest.json --output /tmp/cell-scaling-current-audit.json
uv run --no-project scripts/audit_scaling_reports.py --manifest /tmp/cell-scaling-full-manifest.json --output /tmp/cell-scaling-full-audit.json
```

It rejects failed reports, retained state, cleanup errors, incorrect check
counts, mismatched hashes, duplicate evidence, and live recorded processes.
Negative checks used real reports and a genuinely live process. Audit failure
replaces any stale success in the output file.

## Superseded evidence

`/tmp/cell-scaling-capacity-final` records the controller timeout before the
admission fix. Its cleanup ended every recorded process.

The additional rollback and drain tests also exposed harness errors: an omitted
empty `mounts` field, a missing SQLite import, and use of `HTTPConnection` without
`contextlib.closing`. Failed reports remain at
`/tmp/cell-scaling-update-fault-regression`,
`/tmp/cell-scaling-updates-qualified-normal`, and
`/tmp/cell-scaling-capacity-qualified`. Their archived driver files preserve the
reported checksums. They are excluded from passing counts, and all their recorded
processes ended. The corrected current-build runs above passed.
