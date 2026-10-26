# Outbound worker connectivity

Make Cell work when workers can initiate connections to the controller and a
relay but cannot accept inbound connections. Use the existing worker and proxy
roles, enrollment, private-service permissions, and workload lifecycle.

The first complete workflow is an API calling PostgreSQL at `db:5432` across two
isolated workers. Both run real Firecracker VMs. Block direct worker traffic,
keep guest internet access disabled, and leave the database host port
unpublished. Then verify attachments and published services over the same worker
connections.

This is the next local-development milestone from
[the original networking design](docs/idea.md#my-first-networking-design).
Packaging, distribution, documentation projects, physical-host qualification,
standalone public reverse tunnels, and shared workspaces stay outside this work.
The wider roadmap remains in [plan.md](plan.md).

## Start with the existing evidence

- [x] Build an outbound-only topology with two worker network namespaces, a controller, and a reachable relay. Prove that unsolicited inbound connections and direct worker traffic fail.
- [x] Enroll real workers, boot a guest on each worker without a network device, and stop and remove both attempts through outbound control. Retain the [baseline report](.artifacts/outbound/baseline-1/report.json).
- [x] Inject a failure after guest startup and verify cleanup before namespace teardown. The [fault report](.artifacts/outbound/cleanup-fault-1/report.json) deliberately fails the workflow and records successful cleanup without forced process kills.
- [x] Compare TLS with Yamux against libp2p circuit relay in the same restricted topology. Exercise concurrent streams, half-close, cancellation, slow readers, saturation, relay restart, and worker reconnect.
- [x] Select TLS with Yamux for integration. Retain the [comparison](.artifacts/outbound/transport-comparison.json) and both transport reports.

The [complete local qualification](.artifacts/outbound/qualification-3/report.json)
passes all eight runtime cases and 143 checks with one source snapshot, normal
and fault-injection builds, and matching guest assets. Source verification also
passes. The [completion audit](.artifacts/outbound/qualification-3/completion-audit.json)
verifies all 450 source hashes, both executable hashes, and the guest artifacts.
None of the 140 recorded process identities remains alive.

The [outbound smoke test](.artifacts/outbound/qualification-3/outbound/report.json)
passes 15 checks with actual Cell enrollment, two real guests, no worker TCP
listeners, and repeated attachment cleanup. The
[private-service run](.artifacts/outbound/qualification-3/outbound-private/report.json)
passes 26 checks, including PostgreSQL, terminal resize, copy replay, published
services, port forwarding, live logs, relay loss, revocation, and cleanup.

A relay-only partition test exposed missing detection of an idle broken data path.
The [reproducer](.artifacts/outbound/partition-before/report.json) fails before
the fix; the [corrected run](.artifacts/outbound/partition-after/report.json)
detects the loss while controller heartbeats continue and then reconnects.
A delayed TCP response also exposed a half-close bug in attachment disconnect
handling. The [reproducer](.artifacts/outbound/halfclose-before/report.json) fails
before the fix; the [corrected workflow](.artifacts/outbound/halfclose-after/report.json)
passes all 26 private-worker checks. Both regressions also pass in the complete
local qualification.

Both transport prototypes are removed from the working tree. Their
[verified archive](.artifacts/outbound/transport-prototypes/archive.json) retains
the sources and the exact comparison executable. The comparison's generated
identities remain distinct from the production enrollment checks. Keep libp2p
as a measured alternative to the selected transport.

## 1. Verify authenticated outbound sessions

Verify that two enrolled workers register with an enrolled relay and a client
executes a command in a real guest without any worker TCP listener.

- [x] Finish explicit worker configuration for direct ingress, outbound relay delivery, and control-only operation. Validate the relay identity and address at the boundary.
- [x] Persist the selected connectivity mode. Reconnect after restart, but treat saved configuration as intent rather than proof of a live connection.
- [x] Reuse Cell's certificate enrollment. Bind each registration to the cluster, worker identity, worker role, worker session, relay identity, relay actor, and controller epoch.
- [x] Reject registration by the wrong role, impersonation of another worker, duplicate registrations, stale sessions, and revoked nodes. Prevent an old connection's cleanup from removing its replacement.
- [x] Separate configured reachability from current availability in worker reports. Reject unsupported protocol versions and unavailable paths before workload launch side effects.
- [x] Keep management requests on the existing outbound controller path. Carry application and attachment bytes through the relay while preserving end-to-end client or source-worker authentication at the destination.
- [x] Bound connections, streams, pending opens, buffered bytes, handshake time, and idle time. Define capacity errors and use bounded reconnect backoff with jitter.
- [x] Give connection tasks explicit owners. Observe failures and cancel and join stream tasks on shutdown. Expose useful status without credentials.
- [x] Run the production relay smoke test with both workers behind the filters. Verify guest exec and bidirectional relay byte counters, and confirm that neither worker opens a TCP listener.

Acceptance: real Cell enrollment, registration, guest execution, and cleanup
pass through outbound sessions. Synthetic transport results alone do not close
this step.

## 2. Connect private services across the isolated workers

- [x] Extend private-service connection planning to select the worker's current relay path. Require the needed capabilities and current relay availability during placement.
- [x] Carry API-to-database traffic through established outbound sessions. Preserve network-scoped names, declared ports, explicit permissions, service identity, and readiness.
- [x] Authenticate the original source worker at the destination. Bind permission to the source attachment and attempt, destination service and attempt, port, current worker sessions, and expiry.
- [x] Preserve accepted request identities and network intent across stop/start and declarative reconciliation. A reconnect must not create a new workload attempt or grant new permissions.
- [x] Restrict relay delivery to enrolled workers and authorized operations. Reject arbitrary host destinations, management endpoints, metadata endpoints, and undeclared application ports.
- [x] Run an API and PostgreSQL in separate real VMs on the two isolated workers. Complete a write and read through `db:5432` with guest internet disabled and no published database host port.
- [x] Deny an unrelated caller, an undeclared port, a forged source identity, and a stale attempt. Apply the same checks when a caller uses the service address directly.

Acceptance: the database workflow passes while probes still prove that direct
worker connections and unsolicited inbound delivery are blocked.

## 3. Carry attachments and published traffic through the relay

- [x] Exercise exec, interactive terminal behavior, live logs, file copy in both directions, and declared-port forwarding through outbound worker sessions.
- [x] Deliver traffic from an enrolled proxy to a ready published service through the target worker's outbound connection.
- [x] Preserve attachment authorization, operation identities, log offsets, cancellation, and file-transfer validation. Reject unauthorized attachments and undeclared ports.
- [x] Preserve directly connected operation. Report the selected path, current connectivity, and bounded failure reasons through existing inspection commands.
- [x] Keep public listeners, management endpoints, and private-service permissions distinct. A registered relay session must not grant access to every operation on its worker.

Acceptance: all attachment operations and published-service traffic work with
worker ingress blocked. Cancellation releases capacity, and failed streams do
not replay commands or application bytes.

## 4. Recover without changing workload ownership

- [x] Define stream behavior on worker disconnect, relay loss, controller loss, permission expiry, and revocation. Deny new streams when current authority cannot be established.
- [x] Reconnect after relay restart and network interruption. Reauthenticate and reject delayed registrations, stale routes, and messages from prior worker or controller incarnations.
- [x] Preserve running VMs and attempt identities during transport failures. Report uncertain operation outcomes without automatically repeating commands or relaunching workloads.
- [x] Enforce online revocation and bound how long disconnected authorization remains valid. Cached routes and old sessions must not restore revoked access.
- [x] Interrupt the relay during a database operation and an attachment. Observe explicit failures, preserve the original VMs, and establish fresh authorized connections after recovery.
- [x] Exercise controller outage, worker restart, backend replacement, readiness failure, service name reuse, and cancellation during stream setup.
- [x] Saturate a worker's streams and test slow readers. Verify that an unrelated worker still progresses and that capacity returns after streams close.
- [x] Verify cleanup after both success and injected failure. Leave no owned VMs, listeners, connection tasks, descriptors, or network resources behind.

Acceptance: reconnect restores authorized connectivity without duplicate
execution or replay. Local execution survives a transport outage within the
existing workload policy, and revoked or stale authority stays rejected.

## 5. Qualify the complete local workflow

- [x] Extend the reusable namespace fixture and Python acceptance driver to cover the database workflow, attachments, proxy traffic, denial cases, and recovery.
- [x] Use a freshly built executable and matching guest assets, disposable state, explicit report directories, and deterministic cleanup.
- [x] Run formatting, lint, and source verification through the `justfile` inside `nix develop`. Run Python tools through `uv`.
- [x] Rerun direct private networking, setup faults, guest egress restrictions, no-NIC isolation, port publication, SSH, attachments, and cluster ingress with the same candidate executable.
- [x] Repeat stream creation, cancellation, disconnect, and recovery under bounded load. Measure latency, throughput, memory, and descriptor counts before and after each batch.
- [x] Record source, executable, guest, topology, and transport identities with the results. Record skipped checks and missing prerequisites separately from passes.
- [x] Remove unused prototype code after the selected implementation and regressions pass. Preserve enough evidence to explain the transport choice.

Finish when the API-to-PostgreSQL workflow, attachments, published traffic,
authorization failures, reconnect, revocation, and cleanup all pass with worker
ingress blocked. Existing direct connectivity and guest isolation must also pass.
Qualify these results as local tests on one Linux kernel.

## Run the complete qualification

Run inside `nix develop`. Supply the pinned PostgreSQL OCI layout and a fresh
report directory. The driver builds the normal and fault-injection executables,
builds matching guest assets, and checks source identities before and after the
runtime cases.

```sh
just qualify-outbound .artifacts/outbound/qualification-next .artifacts/outbound/postgres-oci
```

For a focused check, use `just test-outbound --relay --report-dir NEW_DIRECTORY`.
Add `--sessions-only` to check enrollment and invalid registrations without
booting guests. Use `just test-outbound-private` with explicit `--assets`,
`--layout`, `--postgres-layout`, and `--report-dir` paths for the database workflow.

Rerun the archived comparison with an explicit executable:

```sh
just compare-outbound --transport tls --probe-binary .artifacts/outbound/transport-prototypes/cell-outbound-probe --report-dir NEW_DIRECTORY
```

Use `--transport p2p` for the archived libp2p candidate. The archived sources can
rebuild that executable. Prototype comparisons and production acceptance retain
separate reports and input identities.
