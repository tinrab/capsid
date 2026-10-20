# Persistent publisher route sets

The controller and independent publisher now exchange bounded target sets.
Each target identifies a revision, instance, and current VM attempt. A publisher
acknowledges a generation after replacing the whole routing set and collecting
connection counts, including captured handshakes. Retirement checks that the
acknowledgement matches the current desired generation and complete membership.

Declarations still accept exactly one replica. The two-VM test uses a service
and its paused rolling-update candidate, then stops the controller and drives
the protected route file directly. This verifies the routing protocol with real
VMs. It does not implement or qualify desired replica reconciliation or CLI scaling.

## Reproduce the two-VM checks

Use the host Rust toolchain in the locked development environment. Build the
trusted guest bundle and OCI fixtures as described in [workload verification](workloads.md).

```sh
nix develop
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/var/tmp/cell-route-set-fault-build \
	cargo build -p cell-cli --features fault-injection --locked -j 2
uv run --no-project scripts/test_route_sets.py \
	--cell /var/tmp/cell-route-set-fault-build/debug/cell \
	--assets ./fixtures/builder/builder.json --faults --diagnostic-unjailed \
	--report-dir /tmp/cell-route-sets-NEW
```

The checkpoint build is required to hold a ready candidate before promotion.
Each report directory must be new. The driver creates both VMs through the
normal CLI, records their identities, and checks:

- One publisher distributes 20 HTTP connections evenly across two VMs that use
  different guest ports behind the same host listener.
- TCP half-close preserves a large reverse response from a real VM.
- Freezing one Firecracker process stalls an in-flight forwarding handshake.
  Route withdrawal acknowledges that captured connection in the old attempt's
  count. New requests use the remaining VM. After resume, the captured request
  finishes on its original VM and its existing stream remains open.
- An acknowledged empty set keeps the listener and existing stream while
  rejecting new forwarding.
- Foreign revisions, generation rollback, fixed-generation membership rewrites,
  duplicate identities, and oversized sets cannot acknowledge traffic. Correcting
  a recognized rejected generation requires a later generation.
- Controller recovery reuses the attempts and publisher, then completes the
  normal update and removes the previous VM.
- Cleanup confirms that recorded publishers, VMs, and builders have ended.

The script restores a valid empty route and resumes any frozen VMM before
cleanup on failure. Failed cleanup retains the node state and returns nonzero.

## Compatibility and unit checks

Controller schema 19 prevents older controllers from changing publisher files
they cannot interpret. Config and legacy single-target routes retain version 1.
New publishers advertise route-set capability 2 and use version-2 routes and
snapshots. Guest, supervisor, and worker formats remain unchanged.

Live older publishers continue using their original format. The controller
does not replace them during upgrade and does not send them route sets.
The upgrade driver creates actual schema-18 state, verifies compatible CLI
receipt replay, upgrades the controller, and checks the unchanged serving VM,
candidate, publisher, source selection, manual stop, job result, and volume.
After publisher loss, its replacement negotiates route sets without restarting
the serving VM.

```sh
CARGO_INCREMENTAL=0 cargo build --workspace --locked -j 2
uv run --no-project scripts/test_replica_ownership.py \
	--older /path/to/schema-18/cell --older-schema 18 \
	--assets ./fixtures/builder/builder.json --diagnostic-unjailed \
	--report-dir /tmp/cell-route-set-upgrade-NEW
```

The six added Rust tests cover wire shapes, legacy snapshot and API
normalization, target limits and uniqueness, capability-gated writes, idempotent
reapply, and exact generation and membership acknowledgement. `publication.target`
is a derived compatibility field. Rust stores canonical membership in `targets`.
The existing real-socket router tests retain round-robin, no-replay, half-close,
and captured-handshake coverage.

The workspace passed 183 Rust tests, warning-denied Clippy, formatting, and all
24 generated protocol checks. See [the publication contract](../docs/service-publications.md)
for inspection fields and lifecycle behavior.

## Recorded routing evidence

`/tmp/cell-route-set-final-two-vms/report.json` passed nine real-KVM diagnostic checks.
It used checkpoint executable SHA-256
`2713e879204d8dc43dac7882a41a2bdd96eddc7b74fedc7b6a7bdf33aa8ee41c`.
The driver hash and both target tuples are recorded in that report.

The following reports passed against the final route-set implementation:

| Report directory                               | Checks | Coverage                                                                                                   |
| ---------------------------------------------- | -----: | ---------------------------------------------------------------------------------------------------------- |
| `/tmp/cell-route-set-final-two-vms`            |      9 | Two-target routing, half-close, frozen handshake, withdrawal, generation fencing, and recovery             |
| `/tmp/cell-route-set-final-upgrade18`          |      8 | Compatible old-daemon CLI replay, retained execution, legacy publisher wire, recovery, and downgrade guard |
| `/tmp/cell-route-set-final-publications`       |      9 | Listeners, readiness, accounting, publisher recovery, acquisition deferral, and removal                    |
| `/tmp/cell-route-set-final-updates`            |      9 | Actual previous-controller upgrade, update, rollback, drain, and exclusive volumes                         |
| `/tmp/cell-route-set-final-publications-fault` |     11 | Bootstrap and teardown interruptions, readiness, routing, and confirmed listener release                   |
| `/tmp/cell-route-set-final-updates-fault`      |     13 | All rollout boundaries, pinned rollback without an original VM, cancellation, and stateful cleanup         |

Normal executable SHA-256:
`e79d2968682020fa3a4fedcce9a881430f2a2577531871355dd01651e829e03f`.
The three checkpoint reports use the executable hash recorded above.
Reports include their exact driver hashes, guest bundle, and observed processes.

All six reports contain `diagnostic_pass`, no cleanup error, and no retained
node state. `/tmp/cell-route-set-evidence-audit.json` records the 59 checks and
confirms that all recorded process identities have ended. It also records a
superseded upgrade-driver failure that incorrectly expected compatible CLI
replay to fail. That run retains its diagnostic state and has no live recorded
processes. The corrected compatibility checks pass in the final upgrade report.

Diagnostic execution does not qualify the deferred jailed path. Local scaling
remains open until the CLI and reconciler deliver the complete count lifecycle.
