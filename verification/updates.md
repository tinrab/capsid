# Revision update verification

The implemented contract is [service updates and rollback](../docs/updates.md).
The acceptance driver is [test_updates.py](../scripts/test_updates.py).
It uses a deterministic local registry, the real CLI, independent publishers,
and real Firecracker VMs.

## Reproduce

Build with the host Rust toolchain in the locked development environment:

```sh
nix develop
CARGO_INCREMENTAL=0 cargo build -p cell-cli --locked -j 2
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/build_oci_fixture.py
uv run --no-project scripts/build_oci_fixture.py --mode identity \
    --output ./fixtures/oci/identity
uv run --no-project scripts/test_updates.py \
    --assets ./fixtures/builder/builder.json --diagnostic-unjailed \
    --report-dir /tmp/cell-updates-NEW
```

Each report directory must be new. Add `--older /path/to/previous/cell` to
exercise an actual previous controller. A schema-14 executable proves that a
live publisher without handshake fencing keeps serving while replacement is
blocked. It also proves that the older controller refuses the new schema.

Build a separate fault executable:

```sh
CARGO_TARGET_DIR=/var/tmp/cell-update-fault-build CARGO_INCREMENTAL=0 \
    cargo build -p cell-cli --features cell/fault-injection --locked -j 2
uv run --no-project scripts/test_updates.py \
    --cell /var/tmp/cell-update-fault-build/debug/cell \
    --assets ./fixtures/builder/builder.json --faults --diagnostic-unjailed \
    --report-dir /tmp/cell-updates-faults-NEW
```

The fault suite exercises capacity waits and interrupts acceptance, creation,
readiness, promotion, and retirement. It also holds a completed acquisition
behind its parent's creation gate, prunes cache content, restarts the controller,
and releases the same prepared selection. The alternate image has different
defaults; the test server explicitly selects guest user `0:0` because it writes
under the fixture's root-owned `/tmp`.

For exclusive volumes, the suite pauses before candidate creation and verifies
that the previous supervisor and VMM have actually ended. It then restarts the
controller before allowing replacement. A failed stateful update is followed by
explicit rollback against the same volume and its committed contents.

Reports retain executable and driver hashes, the trusted guest bundle,
observed process identities, checks, and any retained node state. Failed or
unproven cleanup produces a nonzero exit and keeps state for inspection.
The driver removes node directories only after confirmed cleanup.

## Recorded results

On 2026-10-18, the update suites and regression suites exited zero:

| Report                                              | Checks | Executable                               |
| --------------------------------------------------- | -----: | ---------------------------------------- |
| `/tmp/cell-updates-verified/report.json`            |      9 | Normal, with actual schema-14 controller |
| `/tmp/cell-updates-faults-final/report.json`        |     12 | Fault injection                          |
| `/tmp/cell-updates-parent-workloads/report.json`    |     11 | Normal                                   |
| `/tmp/cell-updates-parent-publications/report.json` |      9 | Normal                                   |
| `/tmp/cell-updates-parent-auto-remove/report.json`  |     12 | Normal                                   |

All 53 checks record `diagnostic_pass`. The first two reports cover updates;
the others cover existing declarations, independent publication, and `--rm`.
The five crash boundaries are exercised within one fault-suite check.

The normal CLI SHA-256 is
`9fe0fdf6d4a4118cca2f029647f65148baa3c1dd4814743bd0a47a48e9f1e783`.
The fault CLI SHA-256 is
`2b18997fc517de40c44838b7dd660b94c0c816a320b9905c92dbca3e1e67271e`.
The older controller SHA-256 is
`f36e870fdd31d706b82a58a7d958e69fd45b45b72c136e15b41b0eb05d27b46d`.

The normal update report records driver SHA-256
`e6ef4cad35d71f12b681d9d9105fa34b08146bca321cce7275af524a2ecbe2d8`.
The final fault report records
`8fa7010bacebea60d45cb8f50556ef0bc77e5605e2ff3dccc7918b5506f90dfb`.
The latter resets reached markers before every pause and removes unused helpers.
`/tmp/cell-update-normal-path-audit.json` verifies that these changes leave the
normal execution path unchanged. The earlier driver is preserved at
`/tmp/cell-update-driver-e6ef.py` for that comparison.

Both update reports use builder bundle
`/var/tmp/cell-readiness-checked-guests/builder/builder.json`, SHA-256
`c13abaf0ec7c212b8cc44fc750a1c063751e78581496a6dc9e3612694367a3e6`.
No guest binaries or protocols changed for this delivery. The auto-removal
regression uses the corresponding trusted fixture at
`/var/tmp/cell-readiness-checked-guests/fixture/prepared.json`.

## Verified behavior

The recorded checks prove:

- A ready replacement receives new HTTP traffic while an established stream
  remains on the old VM. Both survive controller loss during drain. The old VM
  ends and its private disk is removed after the connection closes.
- A bounded drain deadline ends old execution and remaining streams while the
  same service publisher retains the host port.
- Failed HTTP readiness removes only the candidate. The previous instance and
  attempt continue serving; the failed candidate's output remains readable.
- Refreshing a registry tag and pruning unused cache content does not retarget
  rollback. It uses the original pinned image, launches a new private instance,
  and makes no registry request.
- Lost-response retries preserve the accepted selection. Replaying an old
  deployment receipt cannot reapply that definition over the current revision.
- Capacity pressure waits visibly without creating a candidate or stopping the
  healthy service. The same candidate selection resumes after controller loss.
- Completed acquisition of a different image remains behind its parent's
  creation gate. Its prepared selection survives cache pruning and controller
  loss; releasing the gate creates the intended instance.
- Acceptance, creation, readiness, promotion, and retirement recover without
  another candidate or a lost serving selection.
- Manual stop during candidate readiness cancels the update and remains stopped
  after recovery. Explicit start resumes the retained instance.
- Declaration removal commits stop intent for both serving and candidate
  instances and finishes their cleanup after controller loss.
- Exclusive-volume updates reject rolling replacement. A paused stateful update
  proves actual old supervisor and VMM termination before candidate creation,
  including after controller restart.
- Failed stateful readiness leaves the previous instance stopped. Explicit
  rollback preserves the same volume and the committed `one`, `two`, `broken`,
  `one` history; it does not restore an earlier data snapshot.
- An actual older publisher keeps serving while replacement is blocked before
  VM creation, and the older controller refuses schema 15.

## Supporting checks and cleanup

The workspace passed 151 Rust tests in
`/tmp/cell-update-parent-tests-final.log`. These include revision/launch identity,
equivalent submissions, historical receipt replay, preparation pinning, candidate
cancellation, promotion failure, manual stop without an automatic restart policy,
and delegated removal from older state.
Warning-denied Clippy passed in `/tmp/cell-update-parent-clippy.log`.
Formatting and `git diff --check` passed. The generated protocol table matches
all 19 authoritative constants.

`/tmp/cell-updates-verification-audit.json` checks report outcomes, executable
and driver hashes, and process identities. It found no live observed processes
among the five reports' 99 recorded identities. The first four reports record
`state_root: null`; the auto-removal driver records its process identities and
removes its session roots after successful checks. All five driver sessions
exited zero. Earlier failed runs retain separate evidence and are not counted.

The normal CLI is restored at `target/debug/cell` with the normal executable
hash above. The recorded runtime checks use explicit diagnostic execution.
Jail qualification remains deferred. This delivery does not complete milestone
3's jobs, scaling, or complete orchestration qualification.
