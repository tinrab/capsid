# Proxy enrollment verification

This page records the registry-4 identity increment. The subsequent
[routing increment](proxy-routing.md) adds serving, status, release, and registry 5.
The historical results below retain the formats they actually tested.

Proxy identities now use the existing locally generated keys, pinned cluster
CA, single-use enrollment credentials, durable pending requests, renewal
receipts, and revocations. Worker and proxy identity and renewal endpoints
check distinct registered roles. A proxy leaf has client authentication usage
without worker server authentication.

Node journal 22 adds a durable role row. Existing journals migrate as workers;
an enrolled role cannot change through another join. Missing modern role
metadata fails before migration can recreate it. Agent generation allocation
rejects proxy journals. Cluster registry 4 fences controllers that lack proxy
enrollment support. Controller schema 35, guest bundle 7, and Firecracker
1.17.0 are unchanged.

See [operator commands](../docs/proxy.md). This increment implements identity
handling. It does not deploy a proxy listener, distribute service routes, move
attachment bytes, or add reverse tunnels. Those remain in the plan.

## Native results

`.artifacts/proxy-enrollment/native-3/report.json` passed seven checks with
actual CLI processes, TLS, an enrolled worker, and a Firecracker VM:

- A genuine registry-3 controller upgrades to registry 4 while the preceding
  worker-21 agent remains online with the same VM, disk, and attempt.
- Proxy join and replay preserve the accepted node and certificate. Wrong-role
  files fail before target state creation.
- Proxy renewal rotates its local key without changing node or role. Explicit
  context selection cannot redirect these host-local operations.
- Worker and proxy identity and renewal endpoints reject the opposite role.
  Current and preceding worker binaries cannot execute proxy state. Proxy
  placement and standalone controller startup also fail.
- Removing membership leaves the proxy role intact. A worker join fails
  without consuming its worker token. Restoring the original credentials
  permits a proxy probe again.
- Upgrading the genuine worker-21 journal to 22 adopts the same live VM and
  disk. With the new agent stopped, the preceding binary independently refuses
  schema 22. The current agent reconnects and adopts that same VM again.
- Revoked proxy credentials fail after controller SIGKILL and restart. The
  unaffected worker retains its execution, then stops and removes it normally.

All 14 recorded process identities ended and the owned state root was removed.
The first driver trial read an instance name from the wrong JSON level and
failed after its first three checks. Its 11 recorded processes also ended and
its root was removed. That trial does not count toward the seven checks.

`.artifacts/proxy-enrollment/auth-2/report.json` separately passed all nine live
[authorization checks](cluster-pilot.md#live-authorization-exercise), with 58
HTTP or TLS probes against the new executable. Its 12 recorded processes ended
and its runtime root was removed. That exercise still injects fixture-only
adversarial certificates to isolate role and expiration failures. The proxy
exercise above uses actual public enrollment commands.

The qualified development CLI SHA-256 is
`7242a8f2d934f492a4a4258e1336698f36e5bf6aa1e601aa82998538429ee73c`.
The genuine predecessor and asset archive is
`.artifacts/worker-failure-release/cell-linux-amd64.tar.gz`, SHA-256
`1c0bebe7a380eab4de93fb347269dd1ead3ff0e32aa7a4b68f283606c5e05ad7`.
These exercises use a development executable override, not a newly qualified
portable release. Both topologies use one Linux kernel in diagnostic unjailed
mode.

```sh
uv run --offline python scripts/test_proxy_enrollment.py \
  --archive .artifacts/worker-failure-release/cell-linux-amd64.tar.gz \
  --cell target/debug/cell \
  --report-dir /var/tmp/cell-proxy-enrollment-report \
  --diagnostic-unjailed
uv run --offline python scripts/test_cluster_auth.py \
  --archive .artifacts/worker-failure-release/cell-linux-amd64.tar.gz \
  --cell target/debug/cell \
  --report-dir /var/tmp/cell-proxy-auth-report \
  --diagnostic-unjailed
```

Choose fresh report directories. No additional archive is needed.

## Rust and source checks

The workspace passed 373 tests with one existing ignored native helper test.
Six new tests cover proxy enrollment, role-scoped TLS, renewal and revocation,
lost enrollment and renewal replies, membership damage, worker-21 migration,
proxy agent refusal, and missing modern role metadata. All-target, all-feature
Clippy passed with warnings denied. Formatting, both changed drivers' Ruff
checks, and all 29 protocol-version checks passed.

The final default CLI build matches the native test binary. The final Rust
changes after the workspace checks updated two version doc comments; the
rebuilt executable passed both native exercises again. Logs, exact drivers,
frozen source, and a rerunnable audit are under `.artifacts/proxy-enrollment/`.

## Remaining proxy work

The future proxy process must own its advertised endpoints and route revision
receipts, renew credentials automatically, and reject stale controller or route
incarnations. Service traffic and attachment streams need separate, bounded
worker data channels with instance, attempt, action, expiry, cancellation, and
revocation checks. Moving payloads must preserve current copy receipts and
management-helper termination proof. Cached service routes may survive
controller loss only under their existing expiry and health rules.

Proxy credential recovery after expiration, portable-package qualification,
physical two-host qualification, and the remaining pilot fault cases remain
open. This increment makes no production host-containment claim.
