# Native lifecycle endurance

The plan requires 1,000 create/remove cycles without accumulating owned runtime
resources. `scripts/test_endurance.py` drives one real node from a verified
native archive. It imports an existing OCI layout once, then creates distinct
instances in bounded batches. Each cycle executes a command inside its live
microVM, stops it, confirms supervisor and VMM termination, and removes it.

## Acceptance checks

After every batch, the driver requires:

- No daemon child processes, instance directories, attempt directories,
  owner receipts, jail directories, or publishers.
- Confirmed death of every explicitly captured supervisor and VMM.
- An empty public instance list, unchanged socket paths, and a controller
  descriptor count within two of its initial count.
- Constant immutable cache usage, with no reservations or leases.
- Exactly one removed-disk tombstone and stable lock file per completed cycle.

The last two files preserve the documented fencing of delayed launchers.
They intentionally remain after removal. The report counts them separately
and requires every disk record to be in the removed state. It also records
controller RSS, thread count, elapsed time, and database file sizes. These
measurements do not assert a constant metadata footprint or prove the absence
of every memory leak.

The final check prunes unused images and requires zero charged content,
reservations, and leases. Cleanup confirms all observed process identities
have ended before deleting the temporary node and its unpacked package.
Failures retain their state and report a nonzero exit.

## Execution status

A 16-cycle pilot with concurrency eight passed against the native archive
SHA-256 `b594e582d453c148d1f786067a712610c687a9755066c9f95b84083223cb895d`.
Its report is `.artifacts/endurance-ready/pilot-fixed/report.json`.
The initial pilot exposed a test-driver readiness assumption. Workloads without
a probe report execution separately from readiness. The corrected driver waits
for execution and proves guest operation through exec. The failed pilot's
processes were confirmed terminated before its temporary files were removed.

The first full run was intentionally interrupted after 608 completed cycles
when it demonstrated quadratic retention lookup cost. All 1,878 recorded
process identities ended before its temporary node was removed. Its retained
report is `.artifacts/endurance-ready/full/report.json`; the companion
`interruption.json` records the decision. It does not close the release gate.

The [retention correction](recovery-inventory.md#retention-performance-correction)
adds an indexed lookup and verifies identical answers on the real database.
The fresh indexed-package run completed all 1,000 cycles with concurrency 16
in 971.080 seconds, about 16.2 minutes. Its report is
`.artifacts/recovery-inventory-ready/endurance/report.json`; its independent
`audit.json` passes. The audit checks all cycle numbers, unique instance and
attempt identities, exact process ledgers, resource samples, source snapshots,
and the actual CLI bytes inside the retained native archive.

| Result                                 | Observed value                                            |
| -------------------------------------- | --------------------------------------------------------- |
| Distinct instances and attempts        | 1,000 each                                                |
| Explicit supervisor and VMM identities | 2,000                                                     |
| All observed process identities ended  | 3,006, including formatters and setup                     |
| Quiescent samples                      | 64, including initial and final baselines                 |
| Controller descriptors                 | 26 in every sample                                        |
| Controller threads                     | Five in every sample                                      |
| Controller RSS                         | 14,172–24,660 KiB; final 14,672 KiB                       |
| Runtime socket paths after each batch  | Only `api.sock`                                           |
| Cache usage during cycles              | 146,554,880 bytes, unchanged                              |
| Reserved cache bytes and leases        | Zero in every sample                                      |
| Final removal metadata                 | 1,000 removed-disk tombstones and 1,000 stable lock files |
| Median create/exec/stop/remove cycle   | 15.383 seconds within concurrent batches                  |

Every batch checked empty instance, attempt, owner, jail, and publisher
directories and no daemon child processes. Final pruning asserts zero cache
content, reservations, and leases. The temporary node and its unpacked package
were removed only after process cleanup. The native archive and small evidence
files remain.

The indexed package SHA-256 is
`1b7d45d63dd6e20f3a6307f6642ad4b3f60f2ea8ff24ab61bcdcbf8f0f729b5f`;
the CLI SHA-256 is
`252aa5b50701bcda4ca9642159c7c667b977ebd4d65be8bec34d96b977a21cba`.
The package and guest identities match [the recovery-inventory verification](recovery-inventory.md).

### Host and active-VM measurements

`environment.json` records Intel Core Ultra 7 255HX hardware with 20 logical
CPUs, 32,268,392 KiB of host RAM, Linux 6.18.56, x86-64, and Btrfs. An independent
capture during one active batch observed eight VMs, each configured with one
vCPU, 128 MiB guest memory, and a 32 MiB private disk.

| Active-process sample | Median RSS | Median PSS |
| --------------------- | ---------- | ---------- |
| Firecracker           | 49,500 KiB | 47,304 KiB |
| Cell supervisor       | 7,018 KiB  | 1,204 KiB  |

RSS includes shared mappings. PSS apportions resident mappings among processes;
these figures cover one active batch of this small workload, not cgroup totals
or memory-pressure containment. The guest allocation and host admission
reservation are separate from measured residency.

Cycle times include creation, guest exec, stop, and removal; they are not boot
latency. The first full batch's median was 5.866 seconds and the last full
16-cycle batch's median was 16.485 seconds. The final partial batch used eight
workers and is excluded from that comparison. The index removes the measured
quadratic membership scan; remaining metadata and scheduling costs are visible
in these timings. The host also ran other qualification work, so the interrupted
and indexed runs are not a controlled whole-system A/B benchmark.

This closes the 1,000-cycle runtime-resource gate in explicit diagnostic mode on
one Linux host. Required idempotency and fencing metadata remains intentional
retained state. Jailed containment, global metadata quotas, separate-machine
operation, and other client operating systems keep their own qualification
requirements.

## Run the check

Use the retained native package or build a new one using
[the packaging instructions](../docs/packaging.md). Select a fresh report directory:

```sh
uv run python scripts/test_endurance.py \
  --archive .artifacts/recovery-inventory-ready/cell-linux-amd64.tar.gz \
  --cycles 1000 --concurrency 16 --diagnostic-unjailed \
  --report-dir /var/tmp/cell-endurance-evidence
```

`--cycles` defaults to 1,000 and `--concurrency` defaults to eight. A short
pilot can use `--cycles 16`. The driver records the executable, package,
source-layout, guest, and driver identities in the final report.
