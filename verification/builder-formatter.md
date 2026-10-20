# Host builder formatter ownership and timeout

This page retains the original formatter correction and its build evidence.
Current preparations also use the [whole-worker lifetime guard](builder-pipeline.md),
which extends recovery to the complete descendant tree and adds a total
300-second deadline. Its verification page records the current regressions.

New preparation supervisors track the host scratch formatter separately from
Firecracker. Each formatter invocation has a 60-second execution budget. On
timeout, the supervisor kills and reaps the child before reporting
`deadline_exceeded`. Controller recovery also terminates a recorded formatter
after supervisor loss and confirms its termination before deleting scratch
disks.

## Defect and correction

The preceding supervisor called `mkfs.ext4` with an unbounded `status()` wait.
Its 180-second deadline began after VMM creation and did not cover host scratch
formatting. A formatter that stopped responding could hold a builder slot
indefinitely. If the supervisor died, the formatter had no separate process
receipt.

The baseline at `/tmp/cell-builder-formatter-baseline-2` reproduces a stopped
formatter surviving supervisor loss. The preceding executable is
`/tmp/cell-metadata-policy-final-normal`, SHA-256
`8e570ca22cf3a8a6e3ffb5074737f58544d00c555b4595f732fdd42810f76451`.
The old controller preserves an unknown preparation, but cannot identify or
terminate the formatter. The fixture kills that known process itself and
removes its test data only after confirming all six recorded processes ended.
Its result is `reproduced`, not passing cleanup evidence for the old product.

The new snapshot records formatter authorization, process identity, and reaped
exit status. It binds each observed PID to its start time. Publication of the
spawn intent precedes process creation; publication of identity follows it.
An unobserved spawn remains uncertain and retains its reservations and disks.
A recorded process is terminated through the existing pidfd-based helper.

Only the supervisor writes its snapshot. The controller reads that receipt
during recovery. Missing formatter fields decode as `legacy`, which does not
prove that a formatter was never started. Older completed preparations and
live supervisors remain readable. Older controllers conservatively retain a
pre-VMM preparation whose supervisor disappears. No database, bundle, or
materialization recipe changes are needed for this additive receipt.

## Test behavior

`scripts/test_builder_formatter.py` supplies an owned PATH wrapper around the
selected native formatter. The wrapper stops itself before formatting only
when the target is a builder input disk and the test has armed that condition.
Its PID remains the child tracked by the supervisor. Successful calls exec the
actual formatter. No global executable or user filesystem metadata is changed.

The eight normal checks verify:

- The actual formatter child is stopped before any VMM is spawned.
- Controller restart adopts the same supervisor, formatter, and attempt.
- Inspection, exec on another VM, and stopping that VM remain responsive.
- The full production timeout kills and reaps the stopped child.
- Replaying the failed request retains its original result and attempt.
- A new request prepares successfully and runs an actual application VM.
- Recovery after supervisor loss terminates the recorded formatter before
  collecting its disks.
- Interrupted-request replay remains stable, and explicit retry succeeds.

The test uses the repository's Rust process probe for pidfd-safe termination.
The first driver version assumed this Python build exposed `os.pidfd_open`.
That assumption failed. Those runs are excluded; the independent receipt at
`/tmp/cell-builder-formatter-driver-error-cleanup.json` confirms termination of
their ten recorded processes. Their data and driver sources remain available.

## Limits of this change

The new budget covers each external host formatter process. It does not change
the 180-second VMM deadline. The pipeline can run two host formatter invocations
before launching the VMM. Allocation, hashing, synchronization, publication,
and kernel I/O stalls are not covered by one total wall-clock deadline.
Resources remain reserved while termination is unconfirmed. The broader
preparation-resource task therefore remains open in `todo.md`.

These results use explicit diagnostic execution and do not qualify jailed
containment. The application guest and builder bundle remain on recipe
`cell-builder-0.1.0/umoci-0.6.0/ext4-7`.

## Recorded qualification

| Artifact                                                  | SHA-256                                                            |
| --------------------------------------------------------- | ------------------------------------------------------------------ |
| `/tmp/cell-builder-formatter-qualified-normal`            | `735ee9227928527c5821dbd5a2b99b1eca8bc40efc88cd6c85b486832a61cff9` |
| `/tmp/cell-builder-formatter-qualified-fault`             | `85f741a8ce69c2e16931c1763f76df1cbcdfde79848c7563f7444d93465a66e5` |
| `/tmp/cell-builder-formatter-probe`                       | `3191e40c276d2e65934155853a1cf8730a75b905729e5bb24e5514cee9f424eb` |
| `/var/tmp/cell-metadata-policy-final-guests/builder.json` | `e7a5b3c2e9fe319b83b547c9fb29adacd46f1b29a80c935d02adcb17abd11459` |

| Report directory                               | Result          | Checks |
| ---------------------------------------------- | --------------- | -----: |
| `/tmp/cell-builder-formatter-final`            | diagnostic_pass |      8 |
| `/tmp/cell-builder-formatter-inputs-qualified` | diagnostic_pass |     29 |
| `/tmp/cell-builder-formatter-concurrency`      | diagnostic_pass |      8 |
| `/tmp/cell-builder-formatter-vm-deadline`      | diagnostic_pass |      6 |

The formatter timeout completed 62.258 seconds after submission, including host
staging. The combined inspection, unrelated exec, and stop calls took less
than one second. The test confirms actual child and supervisor termination,
removed scratch resources, stable failed-request replay, and recovery through
new imports and actual application VMs.

The input suite includes a 400 MiB file whose work tree fits the work disk but
whose filesystem estimate exceeds the 512 MiB output cap. That case fails
before publishing an image. Separate cases exercise a file-count overflow,
declared and actual expanded-byte overflows, and work-disk exhaustion. A valid
control converts first, and the final cache prune leaves no charged bytes or
leases. Two initial suite runs hit stale diagnostic assertions introduced by
earlier typed-error work. Their failed reports remain failed. The independent
receipt at `/tmp/cell-builder-formatter-input-driver-errors.json` confirms their
recorded processes ended. The corrected suite retains archived drivers and
tracks formatter processes as well as supervisors and VMMs.

Concurrency acceptance verifies independent progress, sharing of aliases and
canonical conversions, two-builder admission, adoption after lowering the
limit, and four-builder admission with a queued fifth upload. The frozen-VMM
regression uses the full production 180-second deadline after daemon loss. It
preserves the original attempt and verifies an explicit successful retry.

`/tmp/cell-builder-formatter-process-audit.json` validates the three ordinary
reports, 45 checks, and termination of 163 recorded identities. The formatter
and input reports include formatter identities. The older concurrency observer
tracks controllers, supervisors, and VMMs; it does not retain formatter PIDs.

`/tmp/cell-builder-formatter-audit.json` separately binds the formatter and input
reports to the VMM-deadline report. It verifies their 37 checks and 142 recorded
identities, plus the deadline's six checks and original supervisor and VMM.
The deadline driver has no full process ledger, so those two identities remain
a separately scoped proof. The audit validates the actual boot ID, original
attempt, failure category, timing, source archive, guest bundle, and explicit
fresh success.

All 208 workspace tests pass, including backward decoding of a snapshot without
a formatter receipt. Clippy with warnings denied, Rust formatting, focused
Python checks, whitespace checks, and all 24 version consistency checks pass.
The normal host binary was rebuilt after all-feature checks. Guest artifacts,
bundle schema, materialization recipe, and protocol versions are unchanged.

## Reproduce

Use fresh report directories:

```sh
	nix develop
	cargo build -p cell-cli --locked
	cargo build -p cell --example disk_lease --locked
	uv run --no-project scripts/build_builder.py
	uv run --no-project scripts/build_fixture.py
	uv run --no-project scripts/test_builder_formatter.py \
		--cell target/debug/cell \
		--assets fixtures/builder/builder.json \
		--prepared fixtures/hello/prepared.json \
		--diagnostic-unjailed --report-dir /tmp/cell-formatter-check
	uv run --no-project scripts/test_image_inputs.py \
		--cell target/debug/cell \
		--assets fixtures/builder/builder.json \
		--diagnostic-unjailed --report-dir /tmp/cell-input-limits
```
