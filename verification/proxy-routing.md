# Enrolled proxy routing

The CLI adds `cell proxy serve`, `status`, and `release`. The proxy subscribes
over role-scoped mTLS and serves TCP directly through the worker ingress path.
Service definitions retain their existing published ports and placement policy.
Proxy listeners can map those declared guest ports to different host bindings.
See [the operator workflow](../docs/proxy.md).

## Ownership and ordering

Registry 5 retains one immutable service and listener assignment per proxy node,
its durable actor generation, consecutive request receipts, controller epoch,
route acknowledgement, connection counts, and final listener release. Existing
registry-4 identities and certificates are preserved. Controller schema 35 and
node journal 22 are unchanged.

Registration commits before the proxy binds. The proxy publishes its actor
status before making any request that can acquire ownership, covering a lost
initial reply. It persists accepted controller epochs and route caches before
acknowledging installation. Same-generation route changes, older controller
epochs, superseded actors, and changed retries are rejected.

The controller aggregates proxy acknowledgements with its existing independent
publisher. A new route must pass the same withdrawal barrier before old VMs can
retire. Captured handshakes and established streams remain counted against their
actual attempts. Losing a proxy does not prove that its routes or connections
ended. Service removal waits for explicit proxy listener release.

Authentication and route acceptance share the registry write transaction with
revocation. A revoked certificate cannot obtain routes. It may only confirm
release of its own actor's listeners. Stale close requests cannot release a
new active incarnation. Closed ownership receipts remain replayable.

## Native exercise

`scripts/test_proxy_routing.py` uses the genuine preceding development CLI and
a saved portable guest bundle. It drives a registry-4 controller, an actual
worker agent, an independent publisher, an enrolled proxy, and Firecracker VMs.
The checks cover:

- Genuine registry-4 upgrade, unchanged execution, direct proxy HTTP, and no
  controller database or VM execution tree on the proxy.
- Anonymous and worker credential refusal at proxy route and release endpoints.
  Undeclared guest ports create no publication ownership.
- Cached routes, new HTTP requests, and a captured stream during controller
  SIGKILL, followed by acknowledgement in a newer controller epoch.
- A rolling update that serves a new revision while a held proxy stream keeps
  the old VMM alive. Closing that stream permits ordinary retirement.
- Proxy SIGKILL with retained ownership, blocked retirement through controller
  loss, and recovery by a newer proxy incarnation.
- Two worker attempts behind one stable proxy listener after manual scaling.
- Lost release confirmation during controller outage, live-process release
  refusal, idempotent release after reconnection, and registry-4 controller
  refusal before it can ignore the new ownership protocol.
- Revocation that stops the proxy, accepts its scoped release acknowledgement,
  preserves the worker VMs, and permits ordinary workload removal.

These checks inspect actual VMM and proxy process identities. They do not infer
VM termination from agent shutdown. The topology uses one Linux kernel with
separate state directories and real mTLS in diagnostic unjailed mode.

```sh
uv run --offline python scripts/test_proxy_routing.py \
  --archive .artifacts/worker-failure-release/cell-linux-amd64.tar.gz \
  --cell target/debug/cell \
  --old-cell .artifacts/proxy-routing/previous-cell \
  --report-dir /var/tmp/cell-proxy-routing-report \
  --diagnostic-unjailed
```

The genuine predecessor CLI SHA-256 is
`7242a8f2d934f492a4a4258e1336698f36e5bf6aa1e601aa82998538429ee73c`.
Its [qualification](proxy-enrollment.md) and frozen source remain available.
The portable asset archive SHA-256 is
`1c0bebe7a380eab4de93fb347269dd1ead3ff0e32aa7a4b68f283606c5e05ad7`.
No extra guest build or archive is needed. These are development executable
override checks, not a newly qualified portable release.

## Recorded qualification

The final default development CLI SHA-256 is
`effca332a19d7779226d01d64bc436442f1d34746012b61333d874d5f8648a5c`.
The exact executable passed 24 native checks:

| Exercise                                       | Report                     | Checks |
| ---------------------------------------------- | -------------------------- | -----: |
| Proxy routing, ownership, and release          | `native-4/report.json`     |      8 |
| Live authorization and credential rejection    | `auth-2/report.json`       |      9 |
| Proxy enrollment and genuine worker-21 upgrade | `enrollment-2/report.json` |      7 |

All 54 process identities recorded by those final exercises ended, and all
owned runtime roots were removed. The authorization suites include 62 HTTP or
TLS probes. The retained predecessor executable and portable asset archive
remain available; no duplicate guest build input was retained.

The workspace passed 379 tests with one existing ignored native helper test.
All-target, all-feature Clippy passed with warnings denied. Rust formatting,
changed-driver Ruff checks, and all 30 protocol-version checks passed.

## Verification and remaining work

Six new Rust tests cover route ownership and connection counts, exact request
replay, controller and proxy incarnation fences, immutable bindings, declared
ports, revocation with release, and release after a lost initial reply.

The first native trial expected an optional generation key to be present during
recovery. The API intentionally omits absent generations; the corrected driver
waits for the key. The next six-check trial established the routing and drain
behavior before the additional endpoint and lost-release cases were added.
Reports retain each trial's binary, driver, and cleanup evidence.

A failing regression also reproduced a restart that saved a new local actor but
never reached the controller. Release now accepts that newer stopped actor as
proof for older ownership and fences the close receipt against reopening. Older
actors still cannot release newer active ownership. The expanded native exercise
repeats the interrupted startup through actual CLI processes.

Source, driver snapshots, logs, and the qualification audit are under
`.artifacts/proxy-routing/`. See its aggregate report for the final executable,
check counts, and process cleanup.

Terminal and file-copy streams still use the controller broker. Their proxy
transport must retain attempt, action, receipt, cancellation, and helper
termination contracts. Proxy credential recovery after expiration, externally
fenced removal, physical-host qualification, and the remaining pilot fault
matrix remain open. Cached proxy restart during controller outage is not
supported. No production host-containment claim is established here.
