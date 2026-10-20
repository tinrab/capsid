# Application private-disk formatter qualification

This work extends application disk ownership to the native formatter that runs
before Firecracker starts. The [ownership contract](../docs/disks.md) defines the
start gate, deadline, stop handling, and conservative recovery rules.

## Results

Qualified on 2026-10-19 with Linux 6.18.56, Firecracker 1.17.0, real KVM,
and host Rust 1.99.1. All VM checks use explicit diagnostic execution.
Privileged isolation qualification remains deferred.

| Suite                                 | Checks | Report                                                           |
| ------------------------------------- | -----: | ---------------------------------------------------------------- |
| Formatter lifetime and recovery       |      8 | `/tmp/cell-application-formatter-final-normal-2/report.json`     |
| Formatter authorization faults        |      4 | `/tmp/cell-application-formatter-fault-acceptance-2/report.json` |
| Real executable upgrade and downgrade |      4 | `/tmp/cell-application-formatter-upgrade-acceptance/report.json` |
| Disk leases                           |      8 | `/tmp/cell-application-formatter-leases/report.json`             |
| Retained-instance start and faults    |     16 | `/tmp/cell-application-formatter-start/report.json`              |
| Named-volume faults                   |      9 | `/tmp/cell-application-formatter-final-volumes/report.json`      |
| Stopped-instance copy and faults      |     11 | `/tmp/cell-application-formatter-copy/report.json`               |

The seven reports contain 60 passing checks. The formatter, upgrade,
and volume reports provide 25 checks with 55 ended recorded process
identities. Disk leases, retained start, and stopped copy contribute another
35 checks with verified source and executable identities. Those three reports
lack an equivalent complete process ledger; their own termination and cleanup
assertions remain the available evidence. The baseline separately records
4 ended process identities.

The controller restarted 30.01 seconds after the formatter froze.
The timeout occurred after 60.04 seconds, preserving the original budget.
Explicit stop completed in 0.12 seconds with no guest exit outcome.
These measurements start after the wrapper freeze; fixture transfer and
backing allocation precede that point.

All 215 workspace Rust tests pass, including the four new ownership and
migration tests. Clippy passes with warnings denied. Formatting, Python lint
and syntax, whitespace, and all 25 protocol-version checks pass. Rust and
Clippy logs are `/tmp/cell-application-formatter-final-rust.log` and
`/tmp/cell-application-formatter-final-clippy.log`.

The combined audit is `/tmp/cell-application-formatter-audit.json`.
A negative audit rejects four modified reports covering an extended deadline,
collection of uncertain storage, a missing schema fence, and an absent deleted
backing descriptor. Its driver and results are
`/tmp/cell-application-formatter-audit-negative.py` and
`/tmp/cell-application-formatter-audit-negative.json`.

| Artifact      | SHA-256                                                            |
| ------------- | ------------------------------------------------------------------ |
| Normal CLI    | `f1fe04901af498d4f983b9d3a41619c2d1fc669facfec6a166710b80dcefaa65` |
| Fault CLI     | `cfa1f55f04e118d0f0d5b58d355c16cd00da19d02a594225306814be503d1c9e` |
| Lease probe   | `65d40fa4dc60b1a5cfc4ff2ef469d884140db0b81f8c18c394732e71d38e75d0` |
| Preceding CLI | `bc1e15e692d54cc1feb57def8ad59d4f39c07abe2b8af82577f8bfae9d2425f2` |

No guest artifact changed. The guest bundle and prepared fixture identities
remain pinned in each new formatter report. The wider resource and recovery
gates remain open for concurrent artifact uploads against pending disk promises
and the remaining phase-wide interruption checks.

## Reproduced defect

The preceding executable runs `mkfs.ext4` through an unbounded `status()` wait.
Its disk receipt stays `reserved` and contains no formatter identity. The
baseline driver freezes the native process with a descriptor open on the
32 MiB staging file, kills its supervisor, and restarts the controller.
Cell then removes the instance while the formatter still holds the deleted
backing file open.

`/tmp/cell-application-formatter-baseline/report.json` records that reproduction,
the native PID and start time, the backing inode and length, and the deleted
file descriptor. The fixture terminates the native process before removing
its owned state. This is reproduction evidence, not a passing result.

The driver installs a trusted `PATH` wrapper around `mkfs.ext4`. The wrapper
opens the staging disk and stops itself before execing the actual formatter.
The same PID would execute the formatter on continuation. Successful cases
delegate to the real executable and boot the resulting filesystem in
Firecracker. A separate wrapper mode injects exit status 42. These fixtures
exercise process lifetime and ownership, not failures inside e2fsprogs.

## Implementation

Disk group receipt version 2 records `formatting_starting` before process
creation and `formatting` with the helper's PID and start time before opening
the start gate. The fixed helper validates authorization and its parent, then
executes native `mkfs.ext4` in the same process. Parent death requests `SIGKILL`.
The supervisor enforces a 60-second invocation deadline and handles stop while
formatting. It reaps the child before returning to `reserved`.

The budget starts after initial backing allocation and sync. It does not limit
application lifetime or the whole application startup path. A frozen formatter
remains killable in these tests. Uninterruptible kernel I/O can delay physical
termination, and Cell must retain storage through that delay.

Recovery proves supervisor death and rereads the final sole-writer receipt
before deciding whether any writer can survive. A durable formatter identity
permits targeted termination and subsequent collection. An authorized spawn
without a durable PID retains unknown state, pending cleanup, and disk
ownership even when the fixture independently knows that its helper ended.
The test fixture removes those two quarantined instances externally only after
all recorded processes end. Cell does not collect them automatically.

Supervisor snapshots are version 3 and distinguish unclaimed from claimed
preparation. A missing receipt after a claimed preparation is not evidence of
termination. Controller schema 22 and worker schema 9 prevent older executables
from reopening formatter-aware state.

Before migration, the daemon rejects same-boot legacy preparation whose native
formatter may be untracked. The upgrade driver compares both logical database
dumps before and after rejection. It then lets the original supervisor finish,
upgrades the node without replacing its VM, checks exec, rejects a downgrade,
and runs a new application using current ownership records. No host reboot
is performed.

## Reproduce

Use the host Rust toolchain inside the existing development environment. The
commands below use the guest bundles from this qualification; build equivalent
bundles with the [guest reproduction workflow](reproducible-guests.md) on a fresh
checkout. Choose new report directories on every run.

```sh
cargo test --workspace --all-features --locked -j 2
cargo clippy --workspace --all-targets --all-features --locked -j 2 -- -D warnings
cargo build -p cell-cli --locked -j 2
cp target/debug/cell /tmp/cell-format-normal
cargo build -p cell --example disk_lease --locked -j 2
cargo build -p cell-cli --features fault-injection --locked -j 2 --target-dir target/faults

cell_assets=/var/tmp/cell-metadata-policy-final-guests/builder.json
cell_prepared=/var/tmp/cell-readiness-checked-guests/fixture/prepared.json

uv run --no-project scripts/test_application_formatter.py \
	--cell /tmp/cell-format-normal \
	--probe target/debug/examples/disk_lease \
	--assets "$cell_assets" --prepared "$cell_prepared" \
	--diagnostic-unjailed --report-dir /tmp/cell-format-normal-evidence

uv run --no-project scripts/test_application_formatter.py \
	--cell target/faults/debug/cell \
	--probe target/debug/examples/disk_lease \
	--assets "$cell_assets" --prepared "$cell_prepared" \
	--faults --diagnostic-unjailed --report-dir /tmp/cell-format-fault-evidence

uv run --no-project scripts/test_application_formatter_upgrade.py \
	--cell /tmp/cell-format-normal --older /tmp/cell-admission-final-normal \
	--probe target/debug/examples/disk_lease \
	--assets "$cell_assets" --prepared "$cell_prepared" \
	--diagnostic-unjailed --report-dir /tmp/cell-format-upgrade-evidence
```

The upgrade driver requires an actual preceding executable with snapshot 2 and
disk group receipt 1. The baseline reproduction uses that executable with
`test_application_formatter.py --baseline`. The driver archives its source,
process observer, and formatter wrapper and hashes its executable, probe,
fixture manifest, guest bundle, and native formatter.

The report manifest binds each passing report to its archived driver and exact
executable. It also binds the observer, wrapper, probe, and input hashes where
those fields are present. The audit checks the reproduced open descriptor,
mid-invocation restart timing, pending ownership of ambiguous spawns, upgrade
refusals, and recorded process termination.

```sh
uv run --no-project scripts/audit_application_formatter.py \
	--manifest /tmp/cell-application-formatter-manifest.json \
	--normal-dir /tmp/cell-application-formatter-final-normal-2 \
	--fault-dir /tmp/cell-application-formatter-fault-acceptance-2 \
	--upgrade-dir /tmp/cell-application-formatter-upgrade-acceptance \
	--baseline-dir /tmp/cell-application-formatter-baseline \
	--baseline-cell /tmp/cell-admission-final-normal \
	--regression-dir /tmp/cell-application-formatter-leases \
	--regression-dir /tmp/cell-application-formatter-start \
	--regression-dir /tmp/cell-application-formatter-copy \
	--output /tmp/cell-application-formatter-audit.json
```
