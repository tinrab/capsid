# Enrolled proxy attachments

Current clients route live enrolled-worker exec, terminal, logs, and file-copy
payloads through an attachment relay once a relay is configured. Controller-local
instances and older clients retain their existing transport. An unavailable
configured relay causes current remote attachments to fail; it does not silently
select controller payload forwarding.

The protected API selects immutable instance and attempt identities and retains
existing upload bindings or management intent before issuing a delegation. Each
delegation contains a one-use ticket and a 60-second client certificate. Its URI
binds the cluster, worker, instance, attempt, ticket, exact operation digest, and
proxy identity. The certificate has client authentication usage only.

The client connects to the advertised proxy using the worker's enrolled TLS
server name. The proxy bounds and parses the TLS hello, checks the dedicated
attachment ALPN, and forwards its original encrypted bytes to an acknowledged
private worker endpoint. TLS authentication and payload decryption happen at
the worker. The proxy holds no attachment private key and receives no plaintext
terminal or file data.

The worker verifies the certificate against its enrolled CA, compares the exact
ticket and action, and claims the ticket using its current worker control
session. Worker and proxy authorization run under the same registry write
transaction as claim acceptance. A second claim, a foreign session, changed
certificate, expired ticket, or superseded proxy actor is denied. Periodic
metadata checks retain the existing attempt and management authorization rules.
Controller or worker session loss cancels the channel; the application VM and
guest exec process keep their independent lifetimes.

Controller and delegated tickets share the existing 32-global and eight-worker
bounds. Delegated entries own their permits and management cleanup scopes.
Unclaimed expiry, active lease expiry, normal close, and controller shutdown
release those scopes. A management scope is created before relay selection, so
selection failure closes accepted management intent instead of leaving it open.

The worker reuses the existing guest operation and management transfer code.
Direct copy waits for the acknowledgement's end-of-stream before closing its
transport. Managed transfer sends TLS shutdown after its final acknowledgement.
Management termination, scratch ownership, immutable action identity, durable
upload receipts, and uncertainty handling remain in their existing owners.

## Relay state

Registry 7 adds `proxy_relays`. Each assignment retains an immutable advertised
address, highest process generation, consecutive sequence, exact retry digest,
controller epoch, recent control observation, and acknowledged worker addresses.
A new controller and changed worker address require acknowledgement before a
client can receive that route. Service proxy and attachment relay identities
cannot change modes. Relay heartbeats use bounded registry metadata operations,
so execution or image preparation in the controller actor cannot starve them.

An attachment relay's streams do not acquire the service publisher's durable
route barrier. Their workers require continued ephemeral controller
acknowledgements and cancel on authorization loss. Public service routing keeps
its existing cached-route and external fencing contract.

Controller schema 35, node journal 22, service ingress wire 1, service proxy
routes 1, and guest bundle 7 are unchanged. Worker attachment capability 2 adds
the direct listener alongside the reverse protocol. Old clients remain usable
against these workers. Registry-6 controllers refuse registry 7.

## Qualification results

The final source passed 399 workspace Rust tests, with one existing ignored
test, and Clippy with warnings denied. Final live qualification passed 26
checks: 11 proxy attachment checks, nine authorization checks with 68 HTTP/TLS
probes, and six external fencing regression checks. All 52 recorded processes
from the final runs ended, and all owned temporary state was removed. Across
all retained trials, all 234 recorded processes ended and fixture state was
removed.

The tested development CLI SHA-256 is
`253de4c3568bbc4919c6d6adf994db5dcf2fa911e5145662f4ad44bf406794df`.

## Verification

Eleven added Rust tests cover signed scope substitution, certificate usage,
one-use claims, node and session fences, shared capacity, expiry, shutdown
cleanup, a delayed valid authorization response, relay sequence and actor fences, controller changes, exact endpoint
acknowledgement, wrong roles, revocation, mode immutability, and registry-only
heartbeats without an execution actor. Existing worker, copy, management,
recovery, migration, and authorization tests exercise their shared code.

The native driver starts with a genuine qualified registry-6 controller and
worker and a real application VM. Upgrading both processes retains that VM,
attempt, private-disk inode, and one-time launch marker. It exercises:

- A separately enrolled relay with no KVM or guest execution.
- Signed capabilities over actual TLS, changed action denial, ordinary worker
  credential denial, and one-use replay denial.
- PTY input, initial dimensions, resize, exit status, and local terminal cleanup.
- Direct broker accounting with zero controller payload channels during the PTY.
- A 2 MiB binary upload, matching download, upload receipt replay, and encrypted
  relay byte counters exceeding the application payload in both directions.
- Controller SIGKILL, channel cancellation, and reattachment to the original
  guest command without launching it twice.
- Stopped-instance upload, download, receipt replay, management termination, and
  scratch release through the relay.
- Stopped-copy compatibility through a genuine preceding client.
- Proxy revocation, denial without controller fallback, continued application
  execution, and cleanup of management grants whose delegation fails.
- Refusal of relay actor history by the genuine registry-6 controller.

```sh
uv run --offline python scripts/test_proxy_streams.py \
  --archive .artifacts/worker-failure-release/cell-linux-amd64.tar.gz \
  --cell target/debug/cell \
  --old-cell .artifacts/proxy-streams/previous-cell \
  --report-dir /var/tmp/cell-proxy-streams-report \
  --diagnostic-unjailed
```

The genuine preceding CLI SHA-256 is
`c11d85a8346314f51bf52367e71e145fa5365f796b2edab99d23f2d7163a7247`.
The saved asset archive SHA-256 is
`1c0bebe7a380eab4de93fb347269dd1ead3ff0e32aa7a4b68f283606c5e05ad7`.
Source, executable hashes, process observations, logs, and the rerunnable audit
are retained under `.artifacts/proxy-streams/`.

These development checks use actual TLS and Firecracker on one Linux kernel in
diagnostic unjailed mode. The package checks below extend that evidence to the
portable release. Physical multi-host qualification, reverse tunnels, relay
address reconfiguration, and the broader cluster pilot remain open.

## Portable package

The static Linux amd64 package passed 69 native checks using its packaged
executable, with no executable override:

| Exercise                                                 | Checks |
| -------------------------------------------------------- | -----: |
| Attachment relay and genuine registry-6 upgrade          |     11 |
| Service routing and genuine registry-4 upgrade           |      8 |
| Expired proxy credential recovery                        |      6 |
| External proxy fencing                                   |      6 |
| Installation and all six upgrade interruption boundaries |     30 |
| Fresh execution with the checkout and Nix store hidden   |      8 |

Installation upgrades use the retained worker-failure release with controller
schema 35 and worker journal 21. The candidate uses controller schema 35,
worker journal 22, and registry schema 7. The attachment exercise preserves the
original application VM, attempt, and private disk through a genuine registry-6
controller and worker upgrade. Service routing separately upgrades registry 4.

The archive is `.artifacts/proxy-release/cell-linux-amd64.tar.gz`, 40,297,524
bytes, with SHA-256
`a358ade6b78281281d8a3b8d1ad63960243141c8d59f0d2061d1b09a8689f96f`.
Its Cell executable SHA-256 is
`7190f26c7a2a96c068fd13b18ffdf13a7de2a14aa6abb5e769e2952d440bb20a`.
Only `bin/cell` changed among the 13 packaged payload files. Guest images and
packaged installation helpers match the preceding release.

The 171 Rust source files and ten Cargo inputs match the source that passed
399 workspace tests and Clippy with warnings denied. Those results are reused;
the package exercises run the newly built static executable. The four proxy
drivers now default to the packaged executable and retain `--cell` for explicit
development overrides. The routing driver reads the declared registry schema
and uses the existing initialization retry for genuine older binaries.

Reports retain two failed routing fixture trials: an obsolete schema-5
assertion and the old executable's known initialization race. Their process
observations and cleanup remain recorded alongside the final passing runs.
The audit verifies process termination, installation unit removal, temporary
state removal, payload hashes, and unchanged tested Rust inputs:

```sh
uv run --offline python .artifacts/proxy-release/audit.py
```

To repeat the packaged attachment exercise:

```sh
uv run --offline python scripts/test_proxy_streams.py \
  --archive .artifacts/proxy-release/cell-linux-amd64.tar.gz \
  --old-cell .artifacts/proxy-streams/previous-cell \
  --report-dir /var/tmp/cell-packaged-proxy-streams-report \
  --diagnostic-unjailed
```

These package checks use real Firecracker and TLS on one Linux kernel in
diagnostic unjailed mode. They do not establish physical multi-host readiness.
