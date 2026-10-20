# Local scaling verification

The implementation accepts 0..16 desired service replicas through `deploy` and
`cell scale TARGET --replicas COUNT`. Finite jobs remain single-instance runs.
The initial workflow evidence below is historical. The completed
[scaling acceptance](scaling-qualification.md) records multi-replica updates,
rollback, interruption, capacity, and SSH checks, plus the controller admission
fix found at the sixteen-replica limit.

## Automated checks

Run the workspace checks with the host Rust toolchain:

```sh
CARGO_INCREMENTAL=0 cargo test --workspace --all-features --locked -j2
CARGO_INCREMENTAL=0 cargo clippy --workspace --all-targets --all-features --locked -j2 -- -D warnings
cargo fmt --all -- --check
uv run --no-project scripts/check_versions.py
```

This initial source had 192 passing Rust tests. The completed qualification
includes 196 tests. Scaling-specific checks cover
count-only changes without template replacement, historical receipt replay,
configured drain-policy migration, fresh incarnation identities, cancellation of an already accepted start,
restart suspension, unhealthy-first retirement, manual suspension, one candidate
across a service, and failed template generations. Boundary checks reject
invalid counts, jobs, and exclusive-volume declarations. Actual JSON and TOML
parsers reject unknown and duplicate fields after separating the template from
the desired count.

Publisher checks distinguish strict rollout acknowledgement from withdrawal.
Retirement requires the current route file to exclude every owned launch and a
fenced acknowledgement from its live publisher. A recovering publisher can
acknowledge withdrawal while unable to bind. If no producer is live, the route
must still exclude those instances and no unpublished bootstrap may hold its
lock. Drain deadlines start after withdrawal acknowledgement.

## Real CLI and KVM checks

Build a normal executable, then run:

```sh
CARGO_INCREMENTAL=0 cargo build -p cell-cli --locked -j2
uv run --no-project scripts/test_scaling.py \
  --cell target/debug/cell \
  --assets /path/to/builder.json \
  --diagnostic-unjailed \
  --report-dir /tmp/cell-scaling-unique-report
```

The driver exercises a zero-replica declaration, scale-up through one and three
VMs, balanced routing, concurrent receipt replay, live streams during scale-down,
and controller loss during scale-to-zero. It compares the persisted drain
deadline and publisher identity across recovery. After zero, it moves the
registry tag, prunes, restarts the controller, and checks that new replicas use
the original pinned image without registry access. It verifies manual stop and
rejects both writable and read-only exclusive-volume scaling before acquisition.
It also kills the publisher, holds its port with a foreign listener, and verifies
that fenced scale-to-zero finishes despite the recovered publisher's bind error.

The driver records executable, driver, and guest asset hashes plus observed
process identities. Success requires actual publisher, builder, and VM process
termination and an empty instance list after removal. Diagnostic unjailed
results establish these lifecycle behaviors on this KVM host. Jailed-system
qualification remains deferred at the user's request.

## Recorded evidence

The initial normal executable was archived as
`/tmp/cell-scaling-schema20-normal-checked`, SHA-256
`3858dedac25ea16964b08d27693673fd83fd27fa97985aa978ade76564fa67e6`.
At verification it matched `target/debug/cell`. The source passed 192 Rust tests, Clippy with
warnings denied, formatting, and all 24 protocol-version checks.

| Report directory                    | Checks | Scope                                                                                                                        |
| ----------------------------------- | -----: | ---------------------------------------------------------------------------------------------------------------------------- |
| `/tmp/cell-scaling-final-counts`    |     10 | Real scale CLI, route balance, draining, zero, pins, manual stop, exclusive-volume rejection, and publisher bind failure     |
| `/tmp/cell-scaling-final-upgrade16` |      8 | Actual schema-16 upgrade, live attempts, pending rollout, stopped volume, completed job, receipt normalization, and rollback |
| `/tmp/cell-scaling-final-workloads` |     10 | Single-service declaration, reapply, removal, name reuse, publication, and volume regression                                 |

Three earlier suites used normal executable SHA-256
`bd0508c945f4bd8d32015dba8c8218e84dde1d7e9c2b5d42bf52d72c4e55c345`:

| Report directory                       | Checks | Scope                                                                                             |
| -------------------------------------- | -----: | ------------------------------------------------------------------------------------------------- |
| `/tmp/cell-scaling-upgrade19`          |      8 | Actual previous-controller upgrade without application restart                                    |
| `/tmp/cell-scaling-updates-regression` |      7 | Single-replica rolling update, failed readiness, rollback, drain expiry, and stateful replacement |
| `/tmp/cell-scaling-jobs-regression`    |     13 | Finite-job results, retry, timeout, uncertainty, and retained volume data                         |

The final build adds preservation of custom drain policy during schema-16
migration and permits CLI scale-to-zero to finish when the recovered publisher
cannot bind. Both changes have explicit regression coverage. The earlier build
reports remain separate from the 28 latest-build KVM checks.

`/tmp/cell-scaling-evidence-audit.json` checks report status, executable and driver
hashes, empty retained state roots, cleanup errors, and actual process liveness.
All six reports passed diagnostically. Their 94 unique recorded process
identities have ended. The reports contain 56 checks across the two builds.

An initial driver invocation in `/tmp/cell-scaling-local-1` failed before any VM
creation because its readiness timeout exceeded its interval. The driver was
corrected. That failed report and its empty-process retained root remain as
superseded evidence. It is excluded from passing counts.

## Completed follow-up

[Scaling acceptance](scaling-qualification.md) closes the former follow-up checks
for multi-replica readiness, updates, rollback, count changes through rollout,
controller interruption, captured handshakes, drain expiry, exclusive volumes,
capacity bounds, old publisher capabilities, and remote control. It distinguishes
current-build evidence from earlier regression suites and superseded failures.
Subsequent [local orchestration acceptance](local-orchestration.md) closes the
remaining restart, job, readiness, rollback, removal, and retention qualification.
