# Direct worker service ingress verification

Published cluster services use the existing independent publisher and connect
directly to a private worker data listener over mTLS. The controller daemon
authorizes routes and issues scoped credentials. It carries no application
bytes. See the [operator workflow](../docs/ingress.md).

## Authority and routing

An ingress-capable worker advertises a version-1 private endpoint through its
ordered capacity report. Published services require that capability during
placement. A preceding agent remains usable for ordinary execution but cannot
receive a published replica. The worker listener starts only after binding the
configured private address and obtaining its assigned TLS server identity.

Worker certificates retain client authentication and add server authentication
for one assigned node DNS name. The issuer overrides CSR identity requests.
The publisher connects to the advertised IP and verifies that node name through
standard TLS, without a DNS lookup. It cannot authenticate a different worker
merely because that worker has a certificate from the same CA.

Each port certificate has one canonical URI naming cluster, node, workload,
revision, instance, attempt, and guest port. It permits client authentication
only. Cached route metadata must agree with every signed field and expiry.
Ordinary worker certificates cannot authorize an application stream, and port
certificates have no registry identity for worker control APIs.

The publisher verifies the accepted revision launch and current instance attempt
through the controller's committed graph. The worker separately verifies its
accepted node, instance, attempt, workload owner, declared port, application
role, and readiness. It then performs the existing guest forwarding handshake.
Data uses the existing bounded TCP framing, including directional FIN and the
final consumption receipt. No host path or arbitrary upstream is accepted.

Route generation, complete target-set acknowledgement, and captured-handshake
counts retain the existing publication contract. Credentials refresh without
changing backend identity. Withdrawing a target collects its private credential
file; completed preparation also collects abandoned atomic-write temporaries.
Existing local publishers keep their existing route format. A known older live
publisher cannot accept a move to published cluster placement.

Controller schema 32 fences older controllers from accepting these declarations.
Worker schema 20, registry schema 3, the guest bundle, and TCP framing remain
unchanged. No new kernel or guest-agent build is required.

## Connection lifetime

Admission certificates last five minutes and refresh with one minute remaining.
Both peers check expiry before new admission. Cached credentials can admit new
connections during controller process loss until their existing deadline.
Fresh route selection and authorization require controller connectivity.

Certificate expiry does not disconnect an admitted channel. Streams retain
their selected backend, with a 24-hour maximum and a five-minute idle timeout.
Traffic in either direction resets activity. Draining, VM termination, listener
shutdown, and publisher loss can close them earlier. Broken streams are never
replayed against another target.

The worker admits 16 data connections, including TLS handshakes. Its budget is
independent of metadata and attachment channels. The existing publisher also
admits 16 connections. Handshakes are bounded to two seconds. Diagnostic
connection errors are limited to the first 16 per listener lifetime.

## Native checks

`scripts/test_remote_ingress.py` uses two actual worker processes and Firecracker
VMs. Its nine grouped checks cover:

- A published cluster service stays pending while only an older agent without
  ingress is eligible. No application instance is bound prematurely.
- Upgrading the agent renews its older client-only credential for its assigned
  server identity. The independent publisher serves HTTP from the worker VM.
  Worker execution creates no controller database or controller-host VM attempt.
- Manual scale spreads two replicas across workers behind one listener. Requests
  observe both workers through round-robin selection.
- Controller SIGKILL and restart preserve new HTTP requests, an established
  stream, the publisher process, and both actual VMM process identities.
- A direct positive probe completes the framed half-close receipt. Ordinary
  worker identity, an undeclared port, and a stale attempt receive no application
  bytes. Negative port and attempt grants are signed by the fixture authority
  to exercise worker checks independently of the normal issuer.
- Sixteen authenticated data connections saturate the selected worker. Another
  connection is rejected while management exec completes within ten seconds.
  After disconnect, a direct request to that same worker proves admission is
  reclaimed.
- A five-second test admission certificate expires while an admitted stream
  keeps delivering data. A new connection using it is rejected. The production
  five-minute issuance period is unchanged.
- Rolling replacement advances route generation, preserves a captured old
  stream during drain, and retains the same publisher and frontend listener.
- Scale-to-zero withdraws targets while retaining the listener. Declaration
  removal collects worker private disks, cached credentials, and the publisher.

The fixture starts with the genuine preceding controller and agent executable.
It upgrades the controller with the same cluster and existing enrollment state.
All exchange keys remain in private temporary directories and are removed after
owned processes terminate.

New unit checks cover private and idempotent credential preparation, changed
route fields, worker-versus-port certificate purposes, withdrawn credential and
temporary-file collection, placement capability filtering, and bidirectional
activity accounting. The activity test backdates its monotonic timestamp and
runs the production idle watcher. It does not wait five minutes or 24 hours.

## Portable package

The archive is `.artifacts/remote-ingress/cell-linux-amd64.tar.gz`, with
39,586,583 bytes.

```text
archive SHA-256: ecde235747d3d471bd9d0efaa849ea7ee313f323ca7a456b8afe276bc755b2c9
CLI SHA-256:     4604bd133ba9e5453fba7ef9b745c1e3372d5e25be9d77265b5bb241ca0ab34e
```

The genuine predecessor is
`.artifacts/worker-credential-recovery/cell-linux-amd64.tar.gz`, with SHA-256
`9511d471a4cceec7efc7d5e8069029cfcb266f6231174f786ad89f5cb95b8d4a`.
Firecracker 1.17.0 and the packaged guest inputs remain byte-identical.

The workspace passes 348 tests. Clippy passes for all targets and features with
warnings denied. The exact portable executable passes 39 native checks:

| Exercise                                                                | Checks |
| ----------------------------------------------------------------------- | -----: |
| Direct ingress, controller loss, authority, limits, expiry, and rollout |      9 |
| Interrupted forward upgrade at six installation boundaries              |     30 |
| Total                                                                   |     39 |

The installation checks preserve an older local publisher and actual VM while
the controller upgrades. They also reject an incompatible downgrade before
changing active selection.

`.artifacts/remote-ingress/qualify.py` runs these exercises sequentially.
`audit.py` in that directory verifies archive bytes, executable agreement,
296 frozen source and helper files, driver hashes, six upgrade reports,
recorded process identities, and owned cleanup. Its result is `report.json`.
All 66 recorded qualification process identities and 130 additional development
identities have ended. Temporary build inputs and development executable copies
are removed. The package, genuine predecessor, frozen sources, and reports remain.

Reproduce the feature exercise with:

```sh
	uv run --offline python scripts/test_remote_ingress.py \
	  --archive .artifacts/remote-ingress/cell-linux-amd64.tar.gz \
	  --older .artifacts/worker-credential-recovery/cell-linux-amd64.tar.gz \
	  --report-dir /var/tmp/cell-ingress-report \
	  --diagnostic-unjailed
```

These checks use one Linux kernel in diagnostic unjailed mode. They do not
qualify independent physical hosts or production containment. A separately
enrolled proxy host, moving terminal and copy traffic out of the controller,
public HTTP routing and TLS termination, and reverse tunnels remain open.
