# Phase-one verification

## Host qualification, October 17, 2026

Environment observed during this run:

- Host kernel: Linux x86-64, `6.18.56`.
- Host Rust: `rustc 1.99.1 (58cf8f9c3 2026-10-13)` and `cargo 1.99.1 (5f94df478 2026-08-27)`.
- Firecracker and jailer: `1.17.0`, both static ELF binaries from the flake.
- Systemd: `260.5`; cgroup v2 exposes CPU, memory, and process controllers.
- Execution identity: UID 1000, no effective capabilities, `NoNewPrivs=1`.

The following checks passed inside `nix develop`:

```sh
cargo check --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
nixfmt --check flake.nix
```

Both CLI integration tests passed. They exercise missing binary diagnostics and a missing storage directory, including a nonzero exit and verification that the directory was not created.

`cargo run --locked -- doctor --json` created and released a KVM VM. It passed platform, KVM, systemd, cgroup availability, binary, and storage checks. It exited `1` because the current identity lacks jailer privileges. This is the expected diagnostic, not a host qualification pass.

## Guest smoke test

```sh
python3 scripts/smoke.py
```

Result: `BLOCKED`, exit `77`. The test requires root with jailer capabilities. The session's `NoNewPrivs` setting also prevents obtaining those privileges through sudo. No jailed VM was launched, and no cgroup or jailer containment claim is established.

The explicit guest diagnostic passed:

```sh
python3 scripts/smoke.py --diagnostic-unjailed --report-dir /tmp/cell-smoke-evidence-3
```

The writer guest reached readiness, wrote a marker, unmounted its data disk, and shut down. A separate verification guest mounted that disk read-only and read the expected marker. Both guests exited successfully, their actual read-only root disks retained their checksums, and the test removed its temporary files. The host did not parse the guest-modified filesystem.

Artifacts used:

- Guest kernel: upstream Firecracker CI Linux `6.1.188`, SHA-256 `c16288854c798ded46c45b3ccab4bc85b8041552ab50f899fecbad550a641e92`.
- Static BusyBox: SHA-256 `bf6a3b7da9cd01156a873d6254e9599b4071d1577095ad23cdaa8a676aec936f`.

The report and boot logs are in the temporary report directory named above. The repository script reproduces them on another host. This diagnostic does not satisfy the jailed acceptance gate.

A negative KVM check replaced the test init with `exit 42`. The guest kernel panicked while Firecracker still returned exit code zero. The smoke test correctly rejected this result and removed its temporary resources. Checking the VMM exit code alone would have missed the failed guest boot.

## Application and guest protocol

The following commands built and exercised the current application fixture:

```sh
nix develop
uv run --no-project scripts/build_fixture.py
uv run --no-project scripts/test_guest.py --diagnostic-unjailed --report-dir /tmp/cell-guest-acceptance-3
```

Result: `diagnostic_pass`, with five real KVM guests. The kernel and BusyBox remain the pinned assets listed above. The tested prepared manifest has SHA-256 `29484ced475bd11056fd32320cd5661a576f760831e868651809fbeb1e43211f`.

The run verified:

- Agent readiness and application readiness as separate states.
- Independent writable OverlayFS layers for two copies of the same application.
- Separate stdout and stderr, with a confirmed exec exit code of 7.
- One side effect after an exec creation response was lost and the same request retried.
- Rejection of changed arguments under a previously used exec request ID.
- Reaping of orphaned application descendants.
- Application logs with byte offsets.
- Rejection of an oversized frame while the agent remained available.
- Graceful application stop, a known application exit code of 42, and forced stop after an ignored signal.
- A missing executable reported as launch failure, distinct from application exit.
- Unchanged management and application disk checksums after termination.

The report and boot logs are in `/tmp/cell-guest-acceptance-3`. Jailed execution and host resource enforcement remain unverified. This test exercises the guest agent directly. The later CLI workflow test below covers the host lifecycle as well.

## Durable host state

`cargo test --workspace --locked` passed 12 tests after the prepared-image and durable-state implementation. Tests use real temporary SQLite databases and exercise concurrent creation retries, reopening state after creation and stop, stale observations, repeated stop operations, removal tombstones, and an independent worker journal. They also reject modified image artifacts, path traversal, truncated frames, and oversized frames.

Formatting and Clippy with warnings denied passed. The host Rust toolchain remains in use; no Rust packages were added to the flake.

These checks establish the persistence and guest components independently. The later CLI test verifies recovery of diagnostic application VMs. Recovery of systemd-managed jailed VMs still requires a privileged host.

Review of the privileged test path found an inappropriate 8 MiB `LimitFSIZE` on the VMM service. A direct `pwrite` check confirmed that this limit rejects writes beyond 8 MiB even in an already allocated larger file. The limit was removed because Firecracker's backing disks exceed that size. CPU, memory, process, and runtime limits remain configured. Bounded production log capture belongs in the host supervisor, rather than a file-size limit shared with the VMM's disk writes.

## Local CLI and worker recovery

The complete local CLI test passed using the real daemon, independent supervisors, and KVM guests:

```sh
nix develop
cargo build -p cell-cli --locked
uv run --no-project scripts/test_cli.py --diagnostic-unjailed --report-dir /tmp/cell-cli-acceptance-7
```

The report records `diagnostic_pass`, host kernel `6.18.56`, executable SHA-256 `6eb0febb44dfc83bffd3e4004ef667fb02946281f978f68dd7491fc89fcd01e7`, and prepared manifest SHA-256 `29484ced475bd11056fd32320cd5661a576f760831e868651809fbeb1e43211f`.

The test verified protected socket permissions, artifact transfer and validation, run, inspect, exec, application and serial logs, and closing a log follower with Ctrl+C while the application continued. Creation and exec responses were left unread and discarded after their mutations reached execution, then retried under the same request IDs. The side effect occurred once and the create retry retained its original attempt.

Restarting the daemon preserved the application's attempt and supervisor identities. Exec worked after recovery. Killing a VMM through an identity-checked pidfd produced an unknown application outcome without a replacement attempt. Explicit stop and removal then cleaned up its owned resources. A foreground finite application returned exit code 42 through the CLI. After removal, instance and attempt directories were empty and the test removed its private state directory.

The supervisor keeps application and serial history bounded to 64 KiB each, publishes results through atomic files with file and directory synchronization, and acknowledges guest exit only after publishing the known result. Serial stdout and stderr share a bounded capture queue. A unit test confirms that slow partial reads cannot extend a guest request's total deadline.

All 16 Rust tests passed, including guards against deleting a regular file selected as the API socket and against changing permissions on an existing shared directory. Formatting and Clippy with warnings denied passed.

The generated native service unit was rendered with `uv run --no-project scripts/install.py --print-unit`. Installation and the default jailed application test still require privileges unavailable in this session. Their diagnostic counterparts do not establish systemd ownership, cgroup limits, or jailer containment.

Later checks below cover interrupted preparation and deletion, an unresponsive guest, full private storage, excessive logs, and repeated diagnostic lifecycle cycles. Host memory and process containment, host reboot, native installation, and reproduction by another operator remain open. The full phase is not complete.

## Crash recovery and bounded operation

The final host build passed both the CLI workflow and the crash suite:

```sh
nix develop
cargo build -p cell-cli --locked
uv run --no-project scripts/test_cli.py --diagnostic-unjailed --report-dir /tmp/cell-cli-acceptance-10
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked
uv run --no-project scripts/test_faults.py --diagnostic-unjailed --report-dir /tmp/cell-fault-acceptance-5
```

Both reports record `diagnostic_pass`. The CLI executable has SHA-256 `343eab1f146479731b7b3acd375b42fa7989259e3558afeb99ba8e7f53ce3a90`. The separately compiled fault-test executable has SHA-256 `74822eded16c75ac5bf4d6bcc9d1380f6acb174c00300582c4eeccfebde0313a`. Both used prepared manifest `29484ced475bd11056fd32320cd5661a576f760831e868651809fbeb1e43211f`, Firecracker `1.17.0`, and host kernel `6.18.56`. Test drivers copy the selected executable into their private test directory before starting, so later rebuilds cannot change a running test's executable.

The fault suite uses real SIGKILL against the daemon at five deterministic boundaries. It verified recovery after resource reservation and after durable launch intent, preservation of the existing supervisor and VMM identities after VM startup, and resumed cleanup both before deletion and after removal of the attempt directory. Duplicate supervisor startup was rejected for every claimed attempt.

Cleanup now persists confirmed host termination in the worker journal before deleting supervisor metadata. Recovery uses that proof to finish interrupted deletion. Parent-directory deletions are synchronized before marking resources removed. Diagnostic supervision also retains child handles and reaps finished children. Private-disk preparation uses a unique staging file, so a later preparation cannot reuse a file still being formatted by an orphaned formatter.

The same suite held the agent on an incomplete, slowly delivered frame and confirmed host-enforced VMM termination within the six-second test deadline, with an explicitly unknown application exit result. It filled a 64 MiB private disk, checked the actual `No space left on device` diagnostic, removed the filler through the guest, and executed another command successfully. A log flood advanced the retained start offset while preserving at most 65,536 bytes and the application's readiness message.

Ten additional create/stop/remove cycles passed. Each cycle executed `echo works`, confirmed supervisor termination, removed instance, attempt, and jail paths, and returned the daemon's child-process census to its empty baseline. This establishes diagnostic process and file cleanup. It does not establish native cgroup or systemd-unit cleanup.

All 20 Rust tests passed with all features enabled. New focused checks cover interrupted cleanup after supervisor metadata disappears, retaining storage when a VMM spawn result is uncertain, cancellation before VMM creation, and bounded RPC setup with a genuinely full Unix socket backlog. Socket connection setup now shares the RPC's absolute deadline. Log collection has a 200 ms pass budget and checks for new stop intent; final exit acknowledgement waits until the available log tail has been collected. Formatting, Clippy with warnings denied, Python syntax checks, and Nix formatting passed.

Native adoption now compares systemd's `MainPID` and `ControlGroup` with the recorded supervisor identity and the VMM's actual cgroup membership. Source review of the [pinned jailer implementation](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/src/jailer/src/env.rs) confirmed its jail-directory ownership setup and its handling of a parent cgroup without additional cgroup arguments. This source review does not replace a jailed execution test.

`scripts/test_containment.py` implements the remaining privileged pressure and socket-access checks. It verifies actual CPU, memory, and process limits and the VMM's dropped UID before applying pressure, then checks that another VM remains responsive. It also attempts socket access from a different UID. Its Python syntax check passed; execution returned `BLOCKED`, exit `77`.

The default smoke, guest, CLI, fault, containment, and installation scripts were all rerun. Each returned `77` because the current identity lacks host root privileges. None of those results is a passing privileged acceptance check. Host reboot and reproduction by another operator also remain unverified.

## Remaining privileged gate

Run the default smoke and CLI tests on a root-capable Linux systemd host with KVM. Confirm installation, service and cgroup ownership, resource limits, and actual jailer operation before marking the remaining privileged checks complete. Remaining development and acceptance work is tracked in `todo.md`.
