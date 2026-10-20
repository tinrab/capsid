# Proxy credential recovery

This records the registry-5 recovery qualification. The later
[external fencing revision](proxy-fencing.md) advances the registry to 6. The
current recovery driver checks refusal by a registry-5 controller while retaining
wire compatibility with its proxy executable. The original reports retain the
frozen driver and source that produced the registry-5 results below.

The proxy adds `recovery-request` and `recover`, using the existing protected
`cell cluster recover` operator workflow. An expired TLS credential is not
needed to generate the proxy-local key or issue the operator request. The
controller selects the existing nonrevoked node's role from its registry;
callers cannot choose a replacement role. Installation checks the retained
request, node, cluster, role, key, and issued certificate before replacing
membership.

The existing recovery receipts now support workers and proxies. The wire
request and certificate shapes, controller schema 35, node journal 22, and
registry 5 are unchanged. The preceding registry-5 implementation already
understands proxy certificates and preserves recovery records. It can serve a
recovered identity, although it cannot issue a proxy recovery certificate.
The native compatibility exercise verifies that distinction.

Recovery retains the proxy definition, cached route capabilities, process
history, and controller epoch. It never acknowledges listener release, removes
an assignment, starts a listener, or alters worker execution. Once credentials
are installed, `proxy release` can confirm the stopped actor's retained
ownership. Alternatively, serving resumes through the normal new-actor
subscription and route-acknowledgement rules.

## Tests

Three added Rust tests exercise actual TLS against the controller and cover:

- Expired proxy recovery, exact response replay, unchanged node journal and
  route files, and proxy-only certificate usage.
- State-lock exclusion, rejection through worker entry points, and rejection of
  a forged worker-role response before membership changes.
- Superseded requests and receipts, followed by revocation that cannot be
  undone through recovery.

Existing worker recovery tests run against the shared implementation. A pending
proxy recovery blocks serving before a new actor can be allocated. Public
requests contain the CSR and identifiers; the private key remains in the owned
state directory. Output-file reservation still precedes request publication or
operator issuance.

## Qualification results

The workspace passed 382 Rust tests, with one existing ignored test. Clippy
passed with warnings denied. The native recovery driver passed all six checks,
and the authorization regression passed nine checks with 58 HTTP/TLS probes.
All 29 recorded processes ended and both disposable state directories were
removed.

The tested development CLI SHA-256 is
`f4debafdcd7ac1c0e938a28b3e6f632073221ee6cfd75b3c390f2b36424145e2`.

## Native exercise

`scripts/test_proxy_recovery.py` uses an actual worker VM and a genuine preceding
registry-5 controller and proxy. It signs a genuinely expired proxy leaf inside
the disposable fixture, verifies that leaf at its former valid time, and checks
its current expiration. Probe, renewal, and listener release then fail while
route ownership remains retained and the original VMM keeps running.

The driver generates one retained request, confirms that the preceding operator
API cannot recover a proxy, and replaces the controller with the new binary.
It discards the accepted issuance response, SIGKILLs the controller, and obtains
the exact certificate through receipt replay. Installation rejects worker entry
points and forged roles, preserves the proxy's journal and route files, and
leaves the ownership barrier in place.

The driver then restarts the preceding controller. That controller verifies the
recovered identity, accepts stopped-listener release, and serves new proxy HTTP
through its preceding proxy binary. The VM, disk, attempt, and single launch
marker stay unchanged. Finally, the current controller rejects recovery for a
revoked proxy and the unaffected worker completes ordinary workload removal.

```sh
uv run --offline python scripts/test_proxy_recovery.py \
  --archive .artifacts/worker-failure-release/cell-linux-amd64.tar.gz \
  --cell target/debug/cell \
  --old-cell .artifacts/proxy-recovery/previous-cell \
  --report-dir /var/tmp/cell-proxy-recovery-report \
  --diagnostic-unjailed
```

The genuine preceding CLI SHA-256 is
`effca332a19d7779226d01d64bc436442f1d34746012b61333d874d5f8648a5c`.
Its [routing qualification](proxy-routing.md) retains the frozen source and
original evidence. The saved portable asset archive SHA-256 is
`1c0bebe7a380eab4de93fb347269dd1ead3ff0e32aa7a4b68f283606c5e05ad7`.
These checks use a development executable and one Linux kernel in diagnostic
unjailed mode, with actual CLI, TLS, and Firecracker processes. They do not
qualify a new portable package, physical cross-host recovery, or host containment.

Source, drivers, logs, process identities, and a rerunnable qualification audit
are retained under `.artifacts/proxy-recovery/`.

Externally fenced cleanup without the original proxy state, proxy assignment
reconfiguration, terminal and file-copy payload forwarding, portable-package
qualification, and the remaining pilot matrix remain open.
