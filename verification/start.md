# Retained-instance start verification

Verified on 2026-10-18 with Linux 6.18.56, pinned Firecracker 1.17.0, and
real KVM guests in the explicit diagnostic runtime. Jailed-system qualification
remains deferred.

## Results

| Check                                                                          | Result    | Evidence                                     |
| ------------------------------------------------------------------------------ | --------- | -------------------------------------------- |
| Retained-instance start, retries, history, concurrency, and legacy upgrade     | 13 passed | `/tmp/cell-start-normal-2/report.json`       |
| Start and removal crash boundaries, including disk loss after admission        | 16 passed | `/tmp/cell-start-faults-2/report.json`       |
| CLI lifecycle and log following                                                | 17 passed | `/tmp/cell-start-cli-1/report.json`          |
| TCP publication, including explicit stop/start                                 | 13 passed | `/tmp/cell-start-publications-1/report.json` |
| Real public DNS, HTTP, and HTTPS across daemon restart and application restart | 9 passed  | `/tmp/cell-start-internet-1/report.json`     |
| Running and stopped copy, non-root image, full disk, and older guest runtime   | 15 passed | `/tmp/cell-start-copy-1/report.json`         |
| Management guest recovery and collection faults                                | 11 passed | `/tmp/cell-start-management-1/report.json`   |
| Historical serial output, following, and human attempt listing                 | 2 passed  | `/tmp/cell-start-history-1/report.json`      |
| Workspace Rust tests, all features                                             | 97 passed | `/tmp/cell-start-rust-2.log`                 |
| Workspace Clippy, all targets and features, warnings denied                    | Passed    | `/tmp/cell-start-clippy-2.log`               |

The seven automated VM suites total 94 checks. Two additional CLI checks compare
historical serial output before and after a restart, follow that terminal
attempt, and inspect the human attempt listing. The local report audit is
`/tmp/cell-start-verification-audit.json`. A final process scan found no remaining
VMMs, test daemons, network helpers, or slirp uplinks.

Rust coverage includes migration of old
operations to their original attempt, immutable historical outcomes, stale
observation rejection, start retries across later cycles, and instance-name
reuse. Formatting, Python lint, and `git diff --check` pass separately.

## Observed behavior

The main driver runs six application attempts in its ordinary workflow. Its
application increments a counter on the retained disk and prints the new value
at launch. The instance ID and full resolved specification stay unchanged.
Every explicit new start gets a distinct attempt ID and advances the counter
once. Previous VMM and supervisor identities are dead before the next attempt
runs.

The driver drops a start response and retries the UUID after controller restart.
It later repeats that UUID while another attempt is running and after it has
stopped. Every retry returns the original operation and attempt. An attached
retry reads the original attempt's logs without launching an application.
Two different simultaneous start requests admit one attempt. Identical concurrent
requests share one operation and attempt.

A log follower is stopped with SIGSTOP while its application is running. The
application then stops and starts again. Resuming the follower returns the old
attempt's output and result, with no output from the new one. An attached fresh
start returns the application's actual exit code 23. Attempt inspection, output,
and serial output are selected through the owning instance. The API rejects
foreign attempt IDs and a stop precondition selecting an earlier attempt.

An active management copy blocks start without changing application intent.
Upload receipts survive an application restart: after the application changes a
copied file, repeating its original upload UUID returns the old receipt and keeps
the newer file contents.

The converted image runs as UID 1001 and GID 1002 in `/workspace`. Its environment,
identity, configuration, and writable files survive stop/start. A deterministic
registry fixture moves its tag to another image, then cache pruning runs. Starting
the retained instance still uses its original image, without any additional
registry requests.

The upgrade case starts a real VM with a pre-start host executable. The current
daemon preserves that VM, migrates its records, stops it, and starts a new attempt
on the same private disk. Its marker remains readable. The older executable
rejects the upgraded state.

## Interruption and missing disks

The fault driver retains ten attempts, including one failed preparation. It
kills the controller at `worker_reserved` and `worker_launch_intent`. Restart and
retry select the same attempt, and the launch counter advances once.

For disk loss after admission, the driver pauses at `worker_reserved` and renames
its own retained disk. The supervisor rejects preparation and creates no empty
replacement. Restoring that same disk and issuing a new request resumes the
counter from its prior value. Missing disks also fail before admission without
allocating an attempt.

Removal is interrupted at `worker_deleted_attempt`, after every owned attempt
directory has been collected. Controller recovery removes the remaining private
disk and confirms removal without launching an application. The original start
UUID cannot target a new instance reusing the old name. Successful suites collect
their state only after termination-confirmed removal.

The first two driver runs failed in test setup when they tried to overwrite an
immutable local import name. `/tmp/cell-start-normal-1` and
`/tmp/cell-start-faults-1` retain those reports. The corrected driver changes a
registry tag through the supported pull workflow. No import-name behavior was
changed to accommodate the test.

## Artifact identities

```text
ordinary CLI:       1ee204331f3d323ec5bc1d6f911a31e7964ebb8a71f297d8ed520bf2113d3626
fault CLI:          aaab8feca92f5cc0a09c08dce9a31bdd1caeab5549c20e0199f7b7fdb8b84b30
start driver:       4076b6241232b41f4fac08d220778524e3d0a3d55fe850b749ddc38d9c19c4cc
older host:         71f035b56b705f02a32aaed1d22484910634562bcb66aaae946129ec3768e416
kernel:             c16288854c798ded46c45b3ccab4bc85b8041552ab50f899fecbad550a641e92
prepared runtime:   17a38431e8c6ee69cc7a1ae5a6d6b03124a861f5a6f36cff3df072f57acd0617
prepared app:       379a82b8bf43362262143a54a49bf8a26d4d8cdb74fa21f318aa3ada5100c4a8
bundle runtime:     753aba29bddb424d6806f8f296b3d7f0b74ac0e50a7bb51a53e9cc2d2eee5a9f
builder:            ad074f6d59e4271c043b2bcc17d0350a7bd8e69a3eef955fbbe00fd24da416cf
```

Reports record actual executable, driver, and guest identities. The normal and
fault executables differ intentionally. Reports under `/tmp` are local evidence;
the repository-owned drivers reproduce the behavior on another suitable host.
Publication and internet drivers received import-order, executable-mode, and
lint cleanups after acceptance. Their VM logic is unchanged.
The public networking driver also checks that the host's network namespace,
interfaces, and resolver configuration remain unchanged.

## Reproduce

Inside `nix develop`, use the host Rust toolchain. Build the prepared fixture,
builder bundle, and OCI layouts as described in [image preparation](../docs/images.md)
and [file copy](../docs/copy.md#reproduce-the-checks). Build guest bundles sequentially.
Run the ordinary and fault drivers against separate binaries:

```sh
cargo test --locked --workspace --all-features
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo build --locked -p cell-cli -p cell --bins --example disk_lease
uv run --no-project scripts/test_start.py --diagnostic-unjailed \
	--report-dir /tmp/cell-start-evidence
cargo build --locked -p cell-cli -p cell --bins --example disk_lease \
	--features fault-injection --target-dir target/faults
uv run --no-project scripts/test_start.py --diagnostic-unjailed \
	--cell target/faults/debug/cell --faults \
	--report-dir /tmp/cell-start-fault-evidence
uv run --no-project scripts/test_publications.py --diagnostic-unjailed \
	--report-dir /tmp/cell-start-publications-evidence
uv run --no-project scripts/smoke_egress.py \
	--report-dir /tmp/cell-start-internet-evidence
```

Use fresh report directories. `test_start.py --older PATH` adds the host-upgrade
case with an executable built before retained-instance start. The other suites
use the commands in their own documentation. The final ordinary build restores
the CLI after all-feature checks.

See [the start contract](../docs/start.md) for commands and retry semantics. Named
local volumes and subsequent milestones remain in [the checklist](../plan.md#milestone-2-docker-like-local-release).
