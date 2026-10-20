# Automatic restart verification

The implemented contract is [automatic restart](../docs/restart.md), with state and
transaction details in [the design](../docs/restart-design.md).

## Reproduce

Build the ordinary CLI and development assets sequentially inside the locked
environment:

```sh
nix develop
CARGO_INCREMENTAL=0 cargo build -p cell-cli --locked -j 2
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/build_fixture.py
uv run --no-project scripts/build_oci_fixture.py
uv run --no-project scripts/test_restart_policies.py --diagnostic-unjailed \
	--report-dir /tmp/cell-restart-NEW
```

The driver accepts `--assets` and `--prepared` for independently built bundles.
Use a new report directory. Add `--older /path/to/older/cell` to exercise a real
pre-policy executable, including capability rejection before input transfer,
live-instance upgrade, and downgrade refusal.

Build the fault executable separately to preserve the ordinary binary:

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/var/tmp/cell-restart-fault-build \
	cargo build -p cell-cli --features fault-injection --locked -j 2
uv run --no-project scripts/test_restart_policies.py --faults \
	--cell /var/tmp/cell-restart-fault-build/debug/cell \
	--diagnostic-unjailed --report-dir /tmp/cell-restart-faults-NEW
```

## Coverage

The ordinary suite drives the real CLI, controller, supervisor, guest agent,
and Firecracker. It checks:

- Conflicting automatic removal and restart fail before acquisition.
- A foreground failure retains its actual output and exit status while a later
  automatic attempt can succeed. Historical logs remain attempt-scoped.
- Confirmed application signal exits and startup failures follow `on-failure`.
- `unless-stopped` restarts a successful exit. Manual stop and explicit resume
  persist across controller loss, and old stop retries do not suppress resume.
- Stop during backoff cancels the pending retry.
- Exclusive named-volume data persists across automatic attempts and removal.
- `on-failure` blocks an unobserved result. `unless-stopped` quiesces a surviving
  VMM after supervisor loss before replacement, retaining unknown history.
- Declarative reapply keeps its revision and instance and preserves manual stop.
- The unchanged 60-second running interval resets backoff, with a later failure
  returning to the one-second delay. This test waits for actual elapsed time.
- Prior-boot records follow policy-specific uncertainty handling and retain
  manual suppression.
- An actual older daemon rejects enabled-policy input before transfer, while a
  new daemon adopts a live legacy VM with policy disabled. Downgrade then fails
  without changing that VM's attempt.

The fault suite additionally checks capacity waits without new failed attempts,
controller loss after scheduling, readiness, and automatic-start commit,
one-time deadline rebasing across boot identities, admission retry before the
first disk allocation, missing allocated disks, declaration removal while
teardown is paused, and stale running observations after controller loss.

Backoff doubling, its 60-second cap, and saturating counters have focused Rust
tests. Store tests reopen persisted plans, verify deadline and attempt identity,
preserve manual intent, distinguish internal operation source, and retain the
original uncertain result after quiescence.

## Review corrections

Quiescing an unknown execution must not complete its stop operation immediately.
`/tmp/cell-restart-stop-before.log` records the focused failure before separating
internal restart eligibility from confirmed stopped observation. The fixed
store test requires a pending stop until a terminal observation arrives.

Policy reconciliation now follows worker observation. A stale running record
cannot reset backoff before recovery reads the supervisor's current result.
The fault suite exercises this with an old saved running timestamp and an
actually terminated VM.

An existing start regression caught a changed diagnostic phrase for conflicting
mutation IDs. The original wording is preserved; internal policy-operation
source conflicts have their own diagnostic. A shared process probe also needed
to recognize Linux `ESRCH` during a `/proc` read as process termination, alongside
`ENOENT`. The earlier failure remains in
`/tmp/cell-restart-main-current.log`.

## Limits of the evidence

The schema-11 restart delivery was verified with these retained reports:

| Check                                                | Result    | Report                                              |
| ---------------------------------------------------- | --------- | --------------------------------------------------- |
| Ordinary restart and actual older-controller upgrade | 15 passed | `/tmp/cell-restart-main-checked/report.json`        |
| Restart fault boundaries and recovery                | 23 passed | `/tmp/cell-restart-faults-checked/report.json`      |
| Retained-instance start regression                   | 12 passed | `/tmp/cell-restart-start-checked/report.json`       |
| Automatic removal regression                         | 12 passed | `/tmp/cell-restart-remove-regression/report.json`   |
| Declarative workload regression                      | 11 passed | `/tmp/cell-restart-workload-regression/report.json` |

The ordinary restart and start reports used executable SHA-256
`12017dcb76ff64e4db0d34e3e348d658adf009f784768faf01b4ace1b2219c3a`.
The fault report used
`f2e414acc10854c496a3a050b84d1e0e12b5a0bf027643a8d2bb1fcc3f5beb8f`.
Both restart suites used driver
`f8d9a1bc3e36a81ff2365aa1e691889ec9748e6e3ac2b3cd65a7b6bb69be1fcc`.
The removal and workload regressions used
`d6e78a926189c7cd1a9a875477511a61e0c31a54652b92057b0e41d50028866a`,
before restoring the original conflicting-request diagnostic. The actual older
controller was schema 10, executable
`2bf51b07e9a7db43ee328dbba0250df7972249494e26352be492366bcad64c3f`.

Workspace tests passed 128 cases in `/tmp/cell-restart-rust-current.log`.
Clippy passed with warnings denied in `/tmp/cell-restart-clippy-checked.log`.
These results cover the restart delivery before subsequent retention changes.

These are real-KVM diagnostic checks. Prior-boot cases modify only owned test
journal and snapshot boot identities after the actual supervisor and VMM have
terminated. They exercise recovery decisions, not a physical host reboot or
power loss. Reports explicitly set `actual_host_reboot_exercised: false`.

The tests do not qualify jailed containment, automatic-history compaction,
health-driven restart, service updates, rollback, job retries, or distributed
placement. Those remain separate plan requirements.
