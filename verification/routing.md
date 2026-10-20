# Routing sets for local replicas

The in-memory publication router now accepts up to 16 distinct VM attempts.
It selects eligible endpoints in round-robin order independently for each
listener binding. An endpoint's own port mapping supplies the guest port, so
old and new application revisions can use different guest ports behind the same
host listener.

Each TCP connection captures one endpoint and increments its attempt count
while holding the routing read lock. Route replacement takes the write lock.
This preserves the existing acknowledgement and drain guarantee. Removing an
endpoint affects new connections; captured streams keep their original attempt.
A failed selected backend does not replay application bytes on another backend.

This record covers the in-memory routing foundation. [Persistent route sets](route-sets.md)
now connect it to publisher control and acknowledgement. Declarations still
reject unsupported replica counts. [Persistent replica
ownership](replica-ownership.md) now separates serving execution from desired
configuration. Reconciliation and CLI scaling remain unfinished. The chosen
model is in [the scaling design](../docs/scaling-design.md).

## Router tests

```sh
cargo test -p cell network::tests --locked -j 2
```

The six network tests cover existing attempt accounting plus:

- Per-binding round-robin selection, differing guest-port mappings, and exclusion
  of endpoints that do not map the requested binding.
- Rejection of duplicate attempts and oversized target sets.
- Real listener distribution, a stream spanning target withdrawal, and a large
  reverse response after TCP half-close.
- Route withdrawal while an old handshake is paused, with its count already
  visible before the write-lock acknowledgement.
- A failed selected backend that receives no automatic fallback, followed by a
  successful new connection to the next target.

These tests use real TCP and Unix sockets and the production forwarding codec.
A controlled vsock peer performs the handshake and supplies application data.
It is not a microVM, and the tests do not establish service replica behavior.

## Recorded regression evidence

The workspace passed 170 Rust tests, warning-denied Clippy, formatting, and
all 22 generated version checks. Existing real-KVM diagnostic suites passed:

| Report directory                 | Checks | Coverage                                                            |
| -------------------------------- | -----: | ------------------------------------------------------------------- |
| `/tmp/cell-routing-publications` |      9 | Ownership, readiness, captured streams, crash recovery, and cleanup |
| `/tmp/cell-routing-updates`      |      7 | Update, rollback, drain, stateful ownership, and cleanup            |
| `/tmp/cell-routing-remote`       |     18 | SSH, streaming, forwarding, authentication, and cleanup             |

All reports used normal executable SHA-256
`1fe5d4d840ceaabbc650a0625b77bde8ed96ce86915b6adabac9221a56a7f97a`.
No guest protocol, persistent controller schema, or publisher-file format
changed. Diagnostic execution does not qualify the deferred jailed path.
