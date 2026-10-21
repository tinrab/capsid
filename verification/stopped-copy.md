# Stopped-instance copy verification

Verified on 2026-10-18 with Linux 6.18.56, pinned Firecracker 1.17.0,
and real KVM guests in the explicit diagnostic runtime. Jailed-system
qualification remains deferred.

## Results

| Check                                                                        | Result    | Evidence                                              |
| ---------------------------------------------------------------------------- | --------- | ----------------------------------------------------- |
| Running and stopped copy, full disk, non-root image, and older guest runtime | 15 passed | `/tmp/cell-copy-final-2/report.json`                  |
| Stopped-copy lifecycle and unchanged five-minute deadline                    | 10 passed | `/tmp/cell-stopped-management-4/report.json`          |
| Management recovery, bootstrap interruption, and partial collection          | 11 passed | `/tmp/cell-stopped-management-faults-5/report.json`   |
| Upload identity across restart, changed input, removal, and name reuse       | 5 passed  | `/tmp/cell-copy-identity-2/report.json`               |
| Upgrade from a host using the legacy disk cache mode                         | 5 passed  | `/tmp/cell-copy-upgrade-2/report.json`                |
| Guest cache negotiation, actual block flush requests, and data round trip    | 3 passed  | `/tmp/cell-flush-after-3/report.json`                 |
| Streaming exec and terminals                                                 | 22 passed | `/tmp/cell-management-exec-1/report.json`             |
| TCP publication                                                              | 12 passed | `/tmp/cell-management-publications-1/report.json`     |
| OCI process settings, identity, and stop signals                             | 17 passed | `/tmp/cell-management-process-1/report.json`          |
| CLI lifecycle                                                                | 17 passed | `/tmp/cell-management-cli-1/report.json`              |
| Exclusive disk ownership, supervisor loss, and legacy-host upgrade           | 11 passed | `/tmp/cell-management-disks-2/report.json`            |
| Lifecycle interruption and recovery                                          | 9 passed  | `/tmp/cell-management-lifecycle-faults-1/report.json` |
| Real public DNS, HTTP, HTTPS, and restart continuity                         | 8 passed  | `/tmp/cell-management-internet-1/report.json`         |
| Workspace Rust tests, all features                                           | 95 passed | `/tmp/cell-management-rust-10.log`                    |
| Workspace Clippy, all targets and features, warnings denied                  | Passed    | `/tmp/cell-management-clippy-7.log`                   |

The 13 VM suites total 145 checks. Their report identities, executable hashes,
guest inputs, and successful cleanup agree with the current artifacts. The local
cross-check is `/tmp/cell-management-verification-audit.json`. A final process
scan found no remaining VMMs, test daemons, network helpers, or slirp uplinks.
Formatting, Python lint, documentation links, and `git diff --check` also pass.

The 95 Rust tests include cross-filesystem management-asset installation,
upload identity retention, and the copy engine's full 4,096-entry boundary.
Queued siblings share one entry budget across all ancestor directories.
A valid maximum-size tree succeeds; one additional deep entry fails.

## Observed behavior

Management guests use distinct attempt IDs and the original instance's private
disk. They have one vCPU, 256 MiB of guest RAM, no network device, and no
published application ports. Their kernel and runtime match the daemon's pinned
asset bundle. Neither `ps` nor the application's attempt changes during copy.
Direct guest RPCs reject application launch and exec in management mode.

An older runtime rejects copy while its application is running. After stop,
the daemon's current management bundle copies files in both directions without
changing the application's attempt or stopped result. A converted non-root
image also supports running and stopped copy.

A competing copy and removal fail while the helper owns the disk. A successful
upload receipt follows actual VMM termination and collection of the helper's
attempt directory. The client's acknowledgement then permits staging collection.
Incomplete input preserves the existing destination and releases helper resources.

The recovery driver kills the controller with a live helper and retries the same
upload after restart. It also freezes the controller, kills the supervisor, and
proves that the surviving VMM still fences a competing disk claim. Recovery
terminates that VMM before another helper can attach. Additional fault checkpoints
interrupt bootstrap before its supervisor claim and collection after its durable
rename. Collection resumes even if the renamed directory's metadata file is gone.

An upload loses its receipt after the helper has exited. Another helper writes a
newer value, then the original request returns its old receipt without overwriting
that value. Controller bindings preserve the immutable target after removal and
name reuse. Different contents or destinations under the same UUID fail. An older
host executable cannot open the upgraded worker or controller databases.

## Block flush evidence

The flush driver adds a regular metrics file to the owned Firecracker
configuration before boot. It does not change the drive's cache mode. After a
1 MiB CLI upload, it requests `FlushMetrics` and sums the private drive's
incremental `flush_count` values.

| Build                                | Guest queue cache mode | Flush count before upload | Flush count after upload |
| ------------------------------------ | ---------------------- | ------------------------- | ------------------------ |
| Earlier executable, negative control | `write through`        | 0                         | 0                        |
| Current fault executable             | `write back`           | 5                         | 21                       |

The negative control is `/tmp/cell-flush-before/report.json`. Current metrics
are retained in `/tmp/cell-flush-after-3/metrics.jsonl`. Firecracker's
[`Writeback` contract](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/docs/api_requests/block-caching.md)
advertises guest flush support and syncs the backing file when it receives a
flush. The test observes those requests reaching Firecracker. It does not
simulate host power loss or qualify physical-storage durability.

The upgrade driver preserves the original legacy VMM across controller upgrade.
Downloads still work, and uploads fail before changing its filesystem. After
stop, a current management guest negotiates writeback, retrieves the old upload's
receipt, and completes a fresh upload. The supervisor also syncs the backing file
after VMM exit, before releasing the ownership lock.

## Artifact identities

The ordinary CLI and fault executable differ intentionally:

```text
ordinary CLI:       2c2df158fd38e70f0c722e05477ab5e5c49dc7f10102e71109110a4714bf0334
fault CLI:          ff85d691f9d913cbabec080ca8444fa5889d3b745973e259f08e7e20f830f086
ordinary probe:     c3c1507a344d90b834a75a4f2f32b9e0dcad06403f86a5b99651ef7a93492791
fault probe:        275fbd340a9bb1eac9f8a208b45a5e5d0b9461ba7dcf7177e55f4743d2428142
kernel:             c16288854c798ded46c45b3ccab4bc85b8041552ab50f899fecbad550a641e92
prepared runtime:   17a38431e8c6ee69cc7a1ae5a6d6b03124a861f5a6f36cff3df072f57acd0617
prepared app:       379a82b8bf43362262143a54a49bf8a26d4d8cdb74fa21f318aa3ada5100c4a8
bundle runtime:     753aba29bddb424d6806f8f296b3d7f0b74ac0e50a7bb51a53e9cc2d2eee5a9f
builder:            ad074f6d59e4271c043b2bcc17d0350a7bd8e69a3eef955fbbe00fd24da416cf
older host:         a54fb43726944039ed50d67ad74d0fe3475fbd2cc2a58342118e761502e59d4e
pre-lease host:     03769ace3c9ecbacb1a02bc69b1c0501c378f8ec5d3cdcde49ab39e9170d6963
negative control:   867c70cdd0aefd541aeeb273a22d49821fa8be5c3a7db7b1fa9e72ce1dedc1a5
```

Each VM report records its executable and driver identities and actual guest
inputs. These reports remain local evidence under `/tmp`; the repository-owned
drivers reproduce the checks. Earlier reports in [copy verification](copy.md)
and [disk verification](disks.md) describe their own older artifacts.

## Reproduce

Use `nix develop` and the host Rust toolchain. Build the two guest bundles
sequentially, as described in [the copy contract](../docs/copy.md#reproduce-the-checks).
Restore the normal CLI after all-feature Rust tests:

```sh
cargo test --locked --workspace --all-features
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo build --locked -p cell-cli -p cell --bins --example disk_lease
uv run --no-project scripts/test_stopped_copy.py --diagnostic-unjailed \
	--expire --report-dir /tmp/cell-stopped-copy-evidence
cargo build --locked -p cell-cli -p cell --bins --example disk_lease \
	--features fault-injection --target-dir target/faults
uv run --no-project scripts/test_stopped_copy.py --diagnostic-unjailed \
	--cell target/faults/debug/cell --probe target/faults/debug/examples/disk_lease \
	--faults --report-dir /tmp/cell-stopped-copy-fault-evidence
uv run --no-project scripts/test_disk_flushes.py --diagnostic-unjailed \
	--report-dir /tmp/cell-flush-evidence
uv run --no-project scripts/test_copy_identity.py --diagnostic-unjailed \
	--report-dir /tmp/cell-copy-identity-evidence
```

Use fresh report directories. `test_copy_identity.py --older PATH` additionally
checks both database downgrade guards. `test_copy_upgrade.py --older PATH`
requires an executable built before upload bindings and writeback configuration.
The flush driver's `--expect-unsafe` flag runs its negative control with a
corresponding older fault executable.

Earlier failures remain local. `/tmp/cell-stopped-copy-1` exposed management
asset hard links across filesystems. `/tmp/cell-copy-identity-before` reproduced
a late upload reaching a replacement instance through a reused name. The
subsequent drivers exercise the corrected paths. Two management suites and one
disk-lease regression also exposed tests sampling shutdown before supervisor
finalization. Those drivers now wait for actual process termination before
capturing immutable status or claiming a released disk.

The deadline driver leaves an upload idle without sending its body. At guest
readiness, the original five-minute lifetime had 290.321 seconds remaining.
The driver observed helper termination and collection 290.573 seconds later.
It does not shorten or replace the production timeout. The destination remains
absent, the original application status is unchanged, and final removal collects
all owned application resources.

Stopped copy does not complete the local release. Restarting retained instances
and named local volumes remain in [the checklist](../plan.md#milestone-2-docker-like-local-release).
