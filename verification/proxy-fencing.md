# External proxy fencing

An administrator can release retained proxy route ownership after losing the
proxy state, using `cluster proxy-ownership` and `cluster fence-proxy`. The
operator must first stop the original process and all relays through an external
fence. The controller records this assertion; credential revocation and lost
heartbeats cannot prove that a disconnected proxy has stopped cached traffic.

Inspection returns the exact ownership record's SHA-256. Fencing compares that
digest under an immediate registry transaction. Any intervening accepted poll,
new actor, or listener release changes the record and rejects the stale request.
The successful transaction revokes the node, closes its ownership record, and
stores the public receipt and external evidence. A failed write rolls back all
three effects. Exact retries return the original receipt, including its timestamp,
after controller restart. Changed evidence or a different digest conflicts with
that receipt. Worker identities, unassigned proxies, and normally closed actors
cannot be fenced through this endpoint.

The receipt does not manufacture worker termination proof. It removes the
externally fenced proxy's publication barrier so ordinary reconciliation can
continue rollout or removal. The worker still reports termination and disk
cleanup. Node revocation prevents enrollment replay, renewal, recovery, or a new
proxy actor from reactivating the fenced identity. Resuming service requires a
fresh proxy identity.

Registry 6 adds `proxy_fences` and retains registry-5 route records unchanged.
Older registry-5 controllers refuse the new registry. Controller schema 35,
node journal 22, route wire version 1, guest bundle 7, and Firecracker are
unchanged. Back up the registry and its WAL along with the cluster authority.

## Qualification results

The final build passed 388 workspace Rust tests, with one existing ignored
test, and Clippy with warnings denied. Native qualification passed 21 checks:
six external fencing checks, six proxy recovery checks, and nine authorization
checks containing 60 HTTP/TLS probes. All 45 processes from the final runs ended
and their disposable state directories were removed. Across all trials, all 85
recorded processes ended and all owned temporary state was removed.

The tested development CLI SHA-256 is
`c11d85a8346314f51bf52367e71e145fa5365f796b2edab99d23f2d7163a7247`.
The genuine preceding registry-5 CLI SHA-256 is
`f4debafdcd7ac1c0e938a28b3e6f632073221ee6cfd75b3c390f2b36424145e2`.
The recovery regression uses the earlier qualified registry-5 baseline
`effca332a19d7779226d01d64bc436442f1d34746012b61333d874d5f8648a5c`.
All runs reuse the saved asset archive SHA-256
`1c0bebe7a380eab4de93fb347269dd1ead3ff0e32aa7a4b68f283606c5e05ad7`.

## Verification

Six added Rust tests cover stale snapshots, new actors after fencing, exact
receipt replay after reopening and controller generation changes, invalid
external evidence, role checks, revocation without release, and rollback when
receipt insertion fails. A registry-5 migration fixture preserves the existing
route digest and ownership barrier. Concurrent migration openers recheck the
schema after acquiring the SQLite write lock. A failure in the final migration
rolls back all earlier steps, and fresh bootstrap finishes migration before
publishing its signing identity.

The first native upgrade attempts exposed a pre-existing bootstrap race in the
genuine registry-5 executables. They are retained as failed trials with cleanup
records. The fixture helper retries only that specific table-creation error,
using the exact original endpoint. The new implementation fixes migration
locking and avoids exposing an incompletely migrated registry during bootstrap.

The native driver uses the genuine preceding registry-5 executable, a real
worker VM, and an enrolled proxy. It migrates the live controller while retaining
the worker VM, disk, attempt, and proxy actor. It then kills and reaps the actual
proxy process before deliberately deleting its state. Stale snapshots and
invalid evidence fail. Revocation alone retains ownership and blocks scale-down
VM teardown across controller SIGKILL. Explicit workload removal can stop a VM
immediately while retaining its name until publishers release, so the driver
uses scale-down to exercise the execution barrier.

The driver submits the valid fence, discards the accepted response, SIGKILLs
the controller, and replays the exact receipt. Normal worker retirement and subsequent workload removal complete.
The preceding controller refuses registry 6 without changing its database, and
the current controller retains the fence after another restart.

```sh
uv run --offline python scripts/test_proxy_fencing.py \
  --archive .artifacts/worker-failure-release/cell-linux-amd64.tar.gz \
  --cell target/debug/cell \
  --old-cell .artifacts/proxy-fencing/previous-cell \
  --report-dir /var/tmp/cell-proxy-fencing-report \
  --diagnostic-unjailed
```

The authorization regression includes worker-certificate requests to both new
administrator endpoints. The recovery regression exercises genuinely expired
proxy credentials, response loss, retained execution, registry-5 refusal, and
older proxy wire compatibility on the new registry.

These are development CLI checks on one Linux kernel in diagnostic unjailed
mode. They do not qualify a new portable package, cross-host fencing, or host
containment. The test performs its fence on the owned local process; production
power-off correctness remains the operator's responsibility.

The qualification logs, genuine predecessor executable, process observations,
frozen source, and rerunnable audit are retained under `.artifacts/proxy-fencing/`.
Terminal and file-copy forwarding through a separate proxy, portable-package
qualification, and the physical multi-host pilot remain open.
