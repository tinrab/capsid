# Service publication verification

This delivery gives new declared services independent TCP listener ownership.
The [contract](../docs/service-publications.md) describes lifecycle, readiness,
inspection, recovery, and upgrade behavior. Revision updates and rollback remain
open milestone 3 work.

## Reproduce

Build the CLI and trusted guests in the locked development environment, using
the host Rust toolchain:

```sh
nix develop
CARGO_INCREMENTAL=0 cargo build -p cell-cli --locked -j 2
uv run --no-project scripts/build_fixture.py
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/build_oci_fixture.py
uv run --no-project scripts/build_oci_fixture.py --mode identity \
    --output ./fixtures/oci/identity
uv run --no-project scripts/test_service_publications.py \
    --assets ./fixtures/builder/builder.json --diagnostic-unjailed \
    --report-dir /tmp/cell-service-publications-NEW
```

Use a new report directory. Add `--older /path/to/previous/cell` to exercise an
actual controller with schema 13: create and serve a legacy declaration, adopt
its original supervisor after upgrade, then prove that the previous controller
rejects schema 14.

Build fault injection separately from the normal CLI:

```sh
CARGO_TARGET_DIR=/var/tmp/cell-service-fault-build CARGO_INCREMENTAL=0 \
    cargo build -p cell-cli --features cell/fault-injection --locked -j 2
uv run --no-project scripts/test_service_publications.py \
    --cell /var/tmp/cell-service-fault-build/debug/cell \
    --assets ./fixtures/builder/builder.json --faults --diagnostic-unjailed \
    --report-dir /tmp/cell-service-publications-faults-NEW
```

Both drivers use a deterministic local registry and real Firecracker VMs.
Reports retain the executable hash, driver hash, guest bundle, observed process
identities, checks, and any retained state. Failure and unproven cleanup produce
a nonzero exit. The driver deletes its node state only after successful cleanup.

## Recorded evidence

On 2026-10-18, both service publication suites exited zero:

| Report                                                       | Checks | Executable                                  |
| ------------------------------------------------------------ | -----: | ------------------------------------------- |
| `/tmp/cell-service-publications-verified/report.json`        |     11 | Normal CLI, with actual previous controller |
| `/tmp/cell-service-publications-faults-verified/report.json` |     11 | Fault-injection CLI                         |

The normal executable SHA-256 is
`f36e870fdd31d706b82a58a7d958e69fd45b45b72c136e15b41b0eb05d27b46d`.
The fault executable SHA-256 is
`46581785f6603604cf6a92bdeff1e0da43fda71fecad7e8cd0d70aef2c4910d2`.
Both reports record driver SHA-256
`5eeed3e4d7c9ef3851749083d42d2a6b791b7b6e664a255c15b126490f4ff122`.
The previous schema-13 executable SHA-256 is
`03c4706798039616bc8abb05670a26cabe62e862da0ea2de6f73f1bab96bbe5b`.

The builder bundle is
`/var/tmp/cell-readiness-checked-guests/builder/builder.json`, SHA-256
`c13abaf0ec7c212b8cc44fc750a1c063751e78581496a6dc9e3612694367a3e6`.
No guest protocol or guest binary changed for this delivery. Controller schema
14 stores publisher ownership; service publication capability is 1. Current
versions are generated in [the protocol table](../docs/versions.md).

The suites prove:

- A service binds all requested listeners before acquisition and instance
  creation. A foreign port leaves it pending with an inspectable error; unrelated
  work progresses, and releasing the foreign port allows automatic recovery.
- Real HTTP forwarding selects the owned, ready application attempt. An
  established stream and the same VM and publisher survive controller loss.
- Readiness loss blocks new traffic while streams continue. Connection counts
  include the active attempt and drain after the client closes its response.
- Guest readiness still withdraws and restores forwarding during controller
  outage, with no VM replacement.
- Invalid target ownership and backwards generations block forwarding while
  the controller is absent. A later valid route restores it.
- Publisher death triggers rebind to the same VM. Manual stop retains the
  listener; explicit start changes the VM attempt and preserves instance files.
- A paused bootstrap owns its lock before PID publication. A duplicate exits
  without binding. Removal stays pending across controller loss, then completes
  after the paused process observes its stop marker and exits.
- Removal paused before listener close retains its declaration name across
  controller loss. Completion releases the listener, instance disks, and every
  observed owned process.
- An actual older declaration preserves its live VM-owned listener on upgrade,
  and its original controller refuses the new schema.

Both reports record `state_root: null`; their node directories were removed.
The stopped-service reservation check enables `SO_REUSEADDR` on the competing
socket, so a leftover `TIME_WAIT` connection cannot produce a false pass.
Historical failed or intermediate runs retain separate reports and node state.

## Supporting checks

The workspace suite passed 145 Rust tests in
`/tmp/cell-publisher-tests-final.log`. New checks cover route ordering and
idempotent reapply, unpublished bootstrap ownership, connection accounting,
legacy records, publication memory reservations, and deletion receipts.
Warning-denied Clippy passed in `/tmp/cell-publisher-clippy.log`.
Formatting and `git diff --check` passed. The protocol checker verified all
17 entries against their Rust constants.

The same normal executable passed the existing publication suite's 14 checks in
`/tmp/cell-service-publications-regression-final/report.json` and the workload
suite's 11 checks in `/tmp/cell-service-workloads-regression/report.json`.
Both reports record `diagnostic_pass` and `state_root: null`. Publication
regression used the current independently built fixture at
`/var/tmp/cell-readiness-checked-guests/fixture/prepared.json`, SHA-256
`6cd2329030bc29e1a9c182b7b799e33ec73853a6077cbe5e4f63acb2d21c114a`,
through the driver's `--legacy` option. An earlier run used the older workspace
fixture and failed its expected TCP-capability diagnostic because readiness
capability validation rejected that fixture first. That run is retained at
`/tmp/cell-service-publications-regression/report.json` and is not a passing result.

The normal CLI was rebuilt after fault-enabled testing and restored at
`target/debug/cell` with the normal executable hash above. The real-VM results
use explicit diagnostic execution. Jail qualification remains deferred.
