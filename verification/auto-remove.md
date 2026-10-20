# Automatic-removal verification

Verification uses real KVM on Linux 6.18.56 with Firecracker 1.17.0, Btrfs
storage, and host Rust 1.99.1. VMs use the explicit diagnostic runtime.
The existing guest fixtures and builder bundle are unchanged by this feature.

## Results

| Suite                                                                                    | Checks passed | Evidence                                     |
| ---------------------------------------------------------------------------------------- | ------------- | -------------------------------------------- |
| Ordinary CLI, cold OCI acquisition, non-root storage, retention, and real legacy upgrade | 14            | `/tmp/cell-auto-remove-main-4/report.json`   |
| The common workflow plus all four crash boundaries and prior-boot recovery               | 16            | `/tmp/cell-auto-remove-faults-4/report.json` |
| Workspace Rust tests, all features                                                       | 115           | `/tmp/cell-auto-remove-rust-3.log`           |
| Clippy, all targets and features, warnings denied                                        | Passed        | `/tmp/cell-auto-remove-clippy-3.log`         |

Both final VM suites passed with the artifact hashes recorded below. Their
driver hashes match the repository driver. Successful state directories were
collected after termination checks; reports remain available. The report and
artifact audit is `/tmp/cell-auto-remove-verification-audit.json`.

## Acceptance workflow

`scripts/test_auto_remove.py` exercises the public CLI and daemon. It verifies:

- A fast finite job prints its output and returns application status 37 after
  instance files have been collected. Signal termination returns status 143.
- Creation retry returns the original output and outcome after instance-name
  reuse. It cannot change cleanup policy or affect the replacement VM.
- Detached cleanup survives controller restart while preserving the running
  attempt. Losing a foreground CLI leaves its application running and its
  cleanup policy active.
- A paused attached CLI resumes its original result after automatic removal
  and name reuse. A separate case emits 81,929 bytes, including its initial
  marker. After cleanup, the paused reader receives the final 65,536-byte tail,
  a truncation notice, and actual application status 23.
- Named-volume contents survive automatic removal and remain readable by a
  replacement instance. References are released before explicit volume deletion.
- A cold run acquires an image from a deterministic registry and persists the
  policy through preparation. Its receipt remains retryable after cache pruning
  without further registry requests.
- A converted image runs as UID 1001 with a volume owned by UID 1001 and GID
  1002, writes persistent data, and returns status 29. Refreshing its registry
  alias to another image cannot alter a retry's original selection or result.
- Startup failure preserves its application stage and diagnostic while owned
  files are collected. Unobserved VMM loss keeps data until explicit stop,
  then remains an unknown exit rather than a fabricated zero.
- An actual older daemon rejects `--rm` at capability preflight. Upgrading an
  older retained VM preserves its retention policy. The older executable then
  rejects the upgraded state.

Successful drivers remove their state only after checking recorded supervisor
and VMM identities. Failed runs retain state and reports for diagnosis.

## Interruption boundaries

The fault build pauses controller reconciliation at four durable boundaries:

| Checkpoint                     | Durable state before controller loss                            |
| ------------------------------ | --------------------------------------------------------------- |
| `worker_auto_remove`           | Processes terminated, final logs present, receipt not committed |
| `worker_auto_remove_committed` | Receipt and removal intent committed together                   |
| `worker_deleting`              | Permanent private-disk removal tombstone published              |
| `worker_deleted_attempt`       | Attempt files gone, private-disk collection still pending       |

Each restart and original-request retry must select the same instance and
attempt, return `crash-result` with status 19, and complete cleanup. The receipt
serves logs after their original files disappear. No client acknowledgement,
cleanup grace timer, or replacement execution is involved.

At the first boundary the driver also marks its already terminated worker and
supervisor records as belonging to a simulated previous boot. It first confirms
the supervisor is dead and its VMM state is exited, then changes only its own
stopped test metadata with the controller down. Recovery must preserve known
status 19. This exercises the prior-boot recovery branch without rebooting the
host or using a changed boot marker to free a live VM.

## Terminal-result correction

Review found that recovery could overwrite a known stopped outcome or startup
failure with `stopped, outcome: null`. Two reproducing unit tests failed against
the preceding observation logic. Evidence is
`/tmp/cell-auto-remove-outcome-before.log`.

Known exit codes and startup failures are now immutable observations. A previously
unknown stopped outcome can still be refined by an actual exit. The tests also
reject a conflicting later exit code. This protects both automatic completion
receipts and ordinary retained attempts.

## Persistence and bounds

Workspace tests cover reopening after receipt commit, original creation retries
after removal and name reuse, unknown and active execution rejection, and
immutable policy. A SQLite trigger injects failure when removal intent is
inserted. Both receipt and metadata roll back; neither half can persist alone.

Another store test creates 129 automatic completions with full output windows.
The table retains 128 receipts and exactly 16 MiB of raw application and serial
bytes. The evicted result keeps its actual outcome and final offsets; reading
its absent tail reports truncation. This retention-bound check uses SQLite and
the production store, rather than launching 129 VMs.

Controller schema 9 and worker journal schema 8 guard the policy and cleanup
ordering. The health capability is `auto_remove_version: 1`. Application protocol
2, prepared-image schema 2, and guest bundle schema 6 remain unchanged.

## Artifacts

Workspace tests pass 115 checks in `/tmp/cell-auto-remove-rust-3.log`.
All-target, all-feature Clippy with warnings denied passes in
`/tmp/cell-auto-remove-clippy-3.log`. Formatting, Python lint, and
`git diff --check` pass separately.

The related real-VM regression reports are:

| Suite                                                | Checks passed | Report                                             | Build                      |
| ---------------------------------------------------- | ------------- | -------------------------------------------------- | -------------------------- |
| CLI lifecycle, retries, and cleanup                  | 17            | `/tmp/cell-auto-remove-cli-2/report.json`          | Final                      |
| Start, attempt history, upgrade, and interruptions   | 17            | `/tmp/cell-auto-remove-start-2/report.json`        | Final                      |
| Stopped copy and interruption recovery               | 11            | `/tmp/cell-auto-remove-stopped-copy-2/report.json` | Final                      |
| Running copy and non-root image                      | 12            | `/tmp/cell-auto-remove-copy/report.json`           | Final                      |
| Streaming exec and PTYs                              | 21            | `/tmp/cell-auto-remove-exec/report.json`           | Final                      |
| Named-volume lifecycle and eight drives              | 11            | `/tmp/cell-auto-remove-volumes/report.json`        | Before terminal correction |
| TCP publications, including natural exit with `--rm` | 14            | `/tmp/cell-auto-remove-publications/report.json`   | Before terminal correction |
| Egress, DNS, denied destinations, and recovery       | 12            | `/tmp/cell-auto-remove-egress/report.json`         | Before terminal correction |

The three earlier rows use ordinary CLI
`996bfa403fa2390af9be6665653d1c8ea92a875bf78e4ab3b63f0bd2c476f0d2`.
They include automatic removal; the later correction additionally prevents a
weaker observation from erasing a known terminal result. The final suites use
the binaries below. Egress tests run through `nix develop` in disposable user
and network namespaces, without changing host networking.

```text
ordinary CLI: d9f74d20ab65685049ffd10e88063eab28f579360e8d1e193c0771b3849935cb
fault CLI:    4ace3a564a2b6d967d45479b72ffa8d63e21a9f9c144227ee986368077c9cffd
older CLI:    9a3b966651244a089ca2805429c9341d7ddcfc9049dc949b6b140d5c0abe4683
kernel:       c16288854c798ded46c45b3ccab4bc85b8041552ab50f899fecbad550a641e92
runtime:      29083f43c8a9df8c911e97c50b4fbc7fb041906db0ff5610a3bcc16a74947939
fixture app:  b7d4cb36543e9cc871e5aff6c0ce1a0af9057511a5e722ed4d9de8f41fcd829b
```

Each driver report records the hash of its copied executable and driver. Guest
metadata hashes are
`10bc4fc4baa6d13d204b0e03bad655e20386c8dcafbb05d9e87aa42af70603cd`
for the fixture and
`81c33bbeb764b43e379e2285282c234a93b46f269f4ea7277714218740961c89`
for the builder bundle.

## Reproduce

Inside `nix develop`, use the host Rust toolchain. Existing compatible fixtures
can be reused. If they are absent, build them sequentially:

```sh
uv run scripts/build_fixture.py
uv run scripts/build_builder.py
cargo test --workspace --all-features --locked -j 2
cargo clippy --workspace --all-targets --all-features --locked -j 2 -- -D warnings
cargo build -p cell --example disk_lease --locked -j 2
cargo build -p cell-cli --locked -j 2
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked -j 2
uv run scripts/test_auto_remove.py --diagnostic-unjailed --report-dir /tmp/auto-remove-main-new
uv run scripts/test_auto_remove.py --cell target/faults/debug/cell --diagnostic-unjailed --faults --report-dir /tmp/auto-remove-faults-new
```

Use fresh report directories. The optional `--older /path/to/cell` adds real
preflight, upgrade, and downgrade checks with a pre-feature executable that
supports the supplied prepared fixture. The ordinary CLI is rebuilt after
all-feature tests because those tests can replace the debug executable with a
fault-enabled build.

The publication driver additionally exercises a naturally exiting HTTP workload
with `--rm`, an open forwarding stream, port release, and receipt retry:

```sh
uv run scripts/test_publications.py --diagnostic-unjailed --report-dir /tmp/auto-remove-publications-new
```

These checks establish local functional and process-crash behavior. They do not
qualify jailed deployment, actual host reboot, host power loss, or filesystem
failure during SQLite commit. Completion output is bounded node retention;
application disks are removed, and this is not a log archive or backup service.
