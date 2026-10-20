# Disk-ownership verification

Verified on 2026-10-18 with Linux 6.18.56, Firecracker 1.17.0, and real KVM.
VM checks use the diagnostic runtime. Jailed deployment remains deferred.

## Results

| Check                                                                                     | Result    | Evidence                              |
| ----------------------------------------------------------------------------------------- | --------- | ------------------------------------- |
| Disk ownership, supervisor loss, controller loss, legacy upgrade, and downgrade rejection | 11 passed | `/tmp/cell-disk-leases-1/report.json` |
| File copy, disk exhaustion, lost receipts, and converted non-root image                   | 14 passed | `/tmp/cell-disk-copy-1/report.json`   |
| CLI workflow, mutation deduplication, controller restart, VMM loss, and cleanup           | 17 passed | `/tmp/cell-disk-cli-1/report.json`    |
| Crash recovery, forced stop, disk and log bounds, and ten lifecycle cycles                | 9 passed  | `/tmp/cell-disk-faults-1/report.json` |
| Workspace Rust tests with all features                                                    | 92 passed | `/tmp/cell-disk-rust-1.log`           |
| Workspace Clippy, all targets and features, warnings denied                               | Passed    | `/tmp/cell-disk-clippy-1.log`         |

The three ordinary-CLI suites total 42 checks with the same executable. The
separate fault-injection executable passes nine checks, including ten lifecycle
cycles. Formatting, Python lint, and `git diff --check` passed. A final process
scan found no remaining VMMs, test daemons, network helpers, or slirp uplinks.

The workspace count includes five disk-ownership tests. They exercise a real
child process retained after dropping its lease handle, failed spawn,
reservation recovery after process exit, an uncertain spawn record, and
repeatable removal with a permanent tombstone. A changed-boot fixture verifies
the recovery rule for an uncertain spawn. No actual host reboot was performed.

## Real VMM proof

The driver reads the actual running Firecracker PID and start time from the
supervisor snapshot and compares them with the disk record. A second claim and
removal both fail while exec remains usable. Restarting the controller keeps
the original attempt, VMM, and ownership record.

After normal stop, the common API admits a temporary claim without launching
the application. Removal records its tombstone, deletes the instance's files,
and rejects later claims. Repeating removal succeeds.

The driver then kills a live supervisor and confirms that its Firecracker
process survives. Both a new writer and removal remain blocked. Killing and
restarting the controller still leaves the same VMM protected. Only after
the actual VMM dies does the disk become available for another claim and
normal instance cleanup.

The optional upgrade case starts an application using an older executable
without disk leases. The new probe cannot claim or remove its disk. The new
daemon adopts the existing application after controller loss, then stops and
removes it normally. The actual older executable rejects worker journal
schema 3 afterward. The new daemon can still reopen that state.

## Artifact identities

```text
CLI:            90fdc41b61cd1669925bc7b37d88b07db06908b548a3b5a8a213ce84e335d98d
probe:          5a27f80fe9dbfcff1d89b8748c936079c65cd78dae4b0f4bd1b5dde9e7a9e27a
driver:         b109b5caa48721d1850f1e01e0700c11e73a406c8bc6b66b8d180acc38c93316
older CLI:      03769ace3c9ecbacb1a02bc69b1c0501c378f8ec5d3cdcde49ab39e9170d6963
fault CLI:      c313d02a365954271128aba8966373e1e587bae0b8a7b360601909a4d49a3762
guest runtime:  651f456eff6dc8aed207b4639ed6ea0e6bbb05b5a69a67287a75e9e24ab47146
kernel:         c16288854c798ded46c45b3ccab4bc85b8041552ab50f899fecbad550a641e92
```

The guest artifacts are the same as the preceding
[copy verification](copy.md). Disk ownership changes host supervision and
cleanup. It does not require another guest protocol or runtime version.

## Reproduce

Inside `nix develop`, using the host Rust toolchain:

```sh
cargo test --locked --workspace --all-features
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo build --locked -p cell-cli -p cell --bins --example disk_lease
uv run --no-project scripts/test_disk_leases.py --diagnostic-unjailed \
	--report-dir /tmp/cell-disk-evidence
```

Choose a fresh report directory. Add `--older PATH` with an executable built
before disk leases to reproduce the three upgrade checks. Build the prepared
fixture with `scripts/build_fixture.py` if it is missing.

An early parallel Rust run exposed OS locks briefly surviving descriptor
closure during another thread's fork and exec. The lock guard now explicitly
unlocks before closing its descriptor. `/tmp/cell-disk-tests-3.log` records
the earlier failure, and `/tmp/cell-disk-tests-4.log` and the full workspace
run record the corrected behavior.

See [the ownership contract](../docs/disks.md) for the conservative unobserved-spawn
case. Subsequent [stopped-copy verification](stopped-copy.md) covers temporary
management guests, stopped-instance copy, and backing-file flushes. Named
volumes, multi-host fencing, and privileged containment remain separate work.

Subsequent [application formatter qualification](application-formatter.md)
extends the common receipt to native preparation before VMM launch. It records
current formatter timeout, stop, supervisor-loss, ambiguous-spawn, and upgrade
checks together with disk, retained-start, volume, and management regressions.
The historical counts above remain unchanged.
