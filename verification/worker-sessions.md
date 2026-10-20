# Worker session verification

The qualified package adds authenticated capacity reporting and controller
connectivity for enrolled workers. Two actual worker processes use mTLS against
one controller on the same Linux kernel. Remote workload dispatch is still open.
The surviving microVM in this exercise belongs to the local controller.

## Package and source

The archive is `.artifacts/worker-sessions-ready/cell-linux-amd64.tar.gz`,
38,530,329 bytes, with SHA-256
`132c70e216fcd284e4197da1d00b4855593faf8cfeabafad8159107886e5c2a0`.
Its CLI SHA-256 is
`ce8a8b0f0bd90b2437585f7f14f7855d5638dd00fbe308f120c683ca83fbe506`.
It supports controller schema 25 and worker schema 13. The cluster registry
migrates from schema 1 to 2 without changing cluster identity or credentials.
Firecracker 1.17.0 and trusted guest artifacts match the genuine predecessor.

The predecessor archive is retained at
`.artifacts/enrollment-ready/cell-linux-amd64.tar.gz`, with SHA-256
`24544bb2e126b63190bab4eb6c7804be29a341f9850073607bff6f516aaababe`.
It uses controller schema 25, worker schema 12, and cluster registry schema 1.
Upgrade tests use this executable and its real state.

Frozen sources, test drivers, and reports are under
`.artifacts/worker-sessions-ready`. Run its `audit.py` with `uv run --offline python`
to verify archive identity, report agreement, source hashes, and ended process
identities. The qualified sources match the current source snapshot.

## Protocol guarantees

An enrolled worker durably allocates a new agent ID and increasing generation
under its daemon lock. The controller durably allocates an increasing epoch for
each listener startup. Authenticated session establishment binds those values to
the enrolled node and kernel boot identity. The worker persists its accepted
controller epoch before sending reports and rejects an older epoch.

Each report has an increasing sequence. The controller records the accepted
payload digest and acknowledgement in SQLite. An identical retry returns the
same acknowledgement without refreshing availability. Conflicting retries,
sequence gaps, superseded agents, and closed sessions are rejected.
An old disconnect cannot close a newer session.

Availability requires a report in the current listener epoch, accepted within
ten seconds according to server boot time. Historical reports remain visible
offline. Revocation overrides freshness. `cell node status` independently checks
the saved agent PID, process start ticks, and boot identity.

Certificate renewal rotates the key with one hour remaining and resumes pending
renewal after a lost response. A transient failure preserves the still-valid
credential and records the error. Expired or revoked credentials stop agent
activity. The subsequent [credential recovery increment](credential-recovery.md)
adds the explicit operator workflow while preserving node and execution history.

## Results

All 276 workspace tests passed with all features enabled. Clippy passed with
warnings denied. Real TLS tests cover automatic near-expiry renewal, resumption
of an accepted renewal before the renewal window, expired credentials,
controller restarts, and stale agents. The near-expiry fixture adjusts issuer
time; this is not a 24-hour native endurance run.

The final portable archive passed 95 native checks:

| Exercise                               | Checks |
| -------------------------------------- | -----: |
| Worker sessions                        |      8 |
| Enrollment and credential lifecycle    |     11 |
| Node identity and SSH selection        |      7 |
| Authority binding                      |      3 |
| Controller recovery                    |      6 |
| Cold restoration and offline inventory |     17 |
| Installer format compatibility         |     13 |
| Six upgrade interruption points        |     30 |

The session driver is `scripts/test_worker_sessions.py`. It proves genuine
registry migration with a surviving local VM and guest data, two live agents,
exclusive state ownership, graceful disconnect, agent restart, controller
SIGKILL and reconnection, worker SIGKILL and heartbeat expiry, and revocation.
The audit confirms that all 129 recorded process identities ended before test
state removal. Native execution uses diagnostic unjailed mode.

## Remaining scope

These checks use one kernel. They do not qualify cross-machine worker execution.
The agent reports capacity but does not reserve resources, transfer images,
launch remote attempts, or authorize proxy streams. Offline status proves no
termination or storage-release guarantee. Controller and agent generations fence
session messages; they do not reconcile arbitrary restored cluster history.
Backups still require the quiescent source and fences in [backup.md](../docs/backup.md).

The next execution step must preserve controller-owned intent and receipts while
giving workers a durable accepted-attempt projection. The existing local
`Worker::reconcile` depends on `ControllerStore`; giving each enrolled worker an
independent controller would create conflicting authorities. Controller schema
changes also need a migration protocol for the independent accepted-history
journal before adding distributed placement. See the remaining
[cluster checklist](../plan.md#open-qualification-checklist).
