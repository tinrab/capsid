# Next batch: finish usable Cell connectivity over libp2p

Run a restricted job and a service on an enrolled worker through direct or
relayed libp2p connections. Keep management responsive during stalled application
traffic, recover from interrupted authority, and explain what remains uncertain.

Libp2p is another way for Cell roles to connect. Placement, enrollment,
execution ownership, and accounting keep the same meaning across local, TCP,
and libp2p execution. This follows the small orchestration platform described in
[docs/idea.md](docs/idea.md).

## Build on the existing implementation

The project already has persistent peer identities, enrollment bindings, direct
and relay connections, application protocols, and separate management streams.
Restricted workloads already use attempt-owned HTTP/CONNECT egress and a
fixed-upstream credential broker through local or remote authority adapters.

Capacity waits retain job and standalone OCI requests before instance creation.
Explicitly targeted OCI requests retain their selected worker. Existing scenarios
cover controller restart, worker-role restart, delayed grant replies, cancellation
during preparation, and queued cancellation. Preserve those behaviors.

The [implementation checkpoint](.artifacts/restricted-egress/progress.md) records
the scope of that evidence. Direct and forced-relay partitions beyond grant expiry
and committed accounting reply loss now pass. Supervisor/proxy loss now fences
the original execution before explicit replacement. Complete bypass
protection and jailed execution still need work. Running-guest endpoint updates now
work for direct, proxy, and broker traffic, while published ports and management
remain usable. Broader bypass qualification remains open.

## 1. Protect Cell endpoints before opening new connections

- [x] Derive protected addresses from configured controller, worker, peer, and
  relay endpoints, including advertised addresses and relay hops. Include local
  interfaces and operator-supplied protections. Exclude untrusted peer claims.
- [x] Publish a bounded address snapshot that networking helpers can read
  without access to controller keys or worker credentials.
- [x] Update protection for running guests before a role opens a newly
  configured management listener. Keep old destinations protected while an
  existing execution may still use them.
- [x] Apply protection to host forwarding, DNS answers, and proxy and broker
  connections. Recheck a resolved destination before connecting. Reject
  conflicting DNS upstream configuration before activating it.
- [x] Verify ownership before changing existing firewall rules. Failed updates
  must prevent the new listener from becoming reachable by guests.
- [x] Close bypasses through IPv4-mapped IPv6, mixed DNS answers, rebinding,
  post-DNAT destinations, alternate DNS, UDP/QUIC, neighboring guests, and host
  proxies. Ensure allowed private services cannot forward arbitrary traffic.
  Report `bypass-local-01`; private backends must not have broader egress than
  their caller.

Done when a running guest loses access to an address newly configured as a Cell
endpoint, while authorized exec, logs, files, and published ports keep working.
Cover both direct guest traffic and proxy or broker requests.

Start with `cell-p2p/src/config.rs`, cluster role startup,
`cell/src/egress/linux.rs`, and `cell/src/egress/resolver.rs`.

## 2. Recover authority and accounting across broken peer paths

- [x] Interrupt a direct connection beyond authorization expiry. Stop
  unauthorized egress and reconcile the original attempt before granting new
  traffic. Repeat through a configured relay with direct access unavailable.
  Direct and forced-relay native reports are `direct-expiry-01` and
  `relay-expiry-07` under `.artifacts/restricted-egress/`; both retain the same
  attempt, grant, spent credit, deadlines, and uncertain mutation through recovery.
- [x] Recover lost reserve, dispatch, byte-charge, and close replies using the
  original operation identities. Preserve spent credit and accepted operations'
  absolute deadlines across reconnect and renewal.
  `accounting-loss-03` qualifies the gateway/ledger boundary and ledger reopen.
  `accounting-direct-01`, `accounting-relay-01`, and `accounting-tcp-01` qualify
  all four committed reply losses through enrolled adapters with counted broker
  mutations, unchanged deadlines, retained credit, and the original VM/helpers.
- [x] Distinguish worker-role restart from supervisor or network-helper
  replacement. Reject obsolete owners and delayed messages before a replacement
  serves traffic.
  Role restart retains the VM. Supervisor/proxy loss stops the old attempt;
  proven cleanup fences its grant before an explicit new attempt. Forced-relay
  reports are `ownership-supervisor-02` and `ownership-proxy-03`.
- [x] Retain stop and removal ownership through outages and placement changes.
  Accept cleanup from the original owner without restoring launch authority.
  Keep reservations when termination is uncertain.
  Reports: `cleanup-stop-01`, `cleanup-remove-01`, `cleanup-remove-relay-01`.
- [x] Preserve uncertainty when an upstream mutation may have been dispatched.
  Never replay that mutation automatically after reconnect or replacement.
  Expiry, role restart, accounting reply loss, and supervisor/proxy replacement
  retain the original uncertain operation and deadline without duplicate dispatch.

Done when reconnect completes retained cleanup and permits a new explicit
request without duplicate launches, duplicate mutations, or replenished credit.
An unreachable worker must remain distinguishable from a terminated execution.

Use `cell/src/cluster/egress/`, worker journals, and existing `cell-p2p` streams.
Keep durable operation state in Cell.

## 3. Keep management usable under application pressure

- [x] Bound pending opens, queues, buffers, sockets, and helper memory across
  direct and relay paths. Include connection setup in operation deadlines.
  `cell-p2p` priority/runtime tests; `pressure-final-direct` and `-relay`.
- [x] Preserve reserved capacity for heartbeats, stop, removal, and
  reconciliation while application streams are stalled or saturated.
  Stop completes in under 1 s with six stalled data streams; the worker stays online.
- [x] Collect forwarding tasks after handler completion, failure, timeout,
  cancellation, and half-close. Release their permits after collection.
  Stopping releases every peer stream while the clients remain blocked.
- [x] Preserve idle and absolute deadlines through stream forwarding and relay
  reconnects. Never extend an accepted operation by retrying its transport.
  `relay_limits::test_idle_relay_circuit_fails_pending_response_and_recovers_new_operations`,
  `runtime::test_dispatched_request_is_uncertain_and_never_replayed_after_reconnect`.
- [x] Report typed capacity, authorization, transport, and uncertain-outcome
  failures through existing inspection and wait commands. Redact credentials,
  authorization headers, payloads, and query strings.
  Attachments claim before preparing; unclaimed tickets fail as "not started".

Done when stalled application streams cannot prevent stop or removal, and
closing them returns their stream and helper reservations.

## 4. Finish admission and resource ownership for the workflow

- [x] Audit initial placement, dormant retries, explicit restart, service
  replacement, and recovery. Recheck and reserve capacity before every start.
  Every start path (run, restart policy, job retry, workload source and replacement,
  explicit start, worker reconcile) calls an `admit_*` check before `reserve_attempt`.
  Reports `capacity-local-01` and `capacity-libp2p-01`.
- [x] Include supervisor, networking helpers, peer runtime, and shared authority
  overhead alongside guest CPU, memory, and private disks. Charge shared
  overhead once and retain uncertain ownership until confirmed cleanup.
  `domain::reserved_memory_mib` plus `Worker::auxiliary`.
- [x] Resolve explicit `--prepared` and resolved-instance creation semantics.
  Explain how they wait for admission and preserve cancellation.
  `--prepared` and resolved-instance creation create the instance immediately.
  The worker holds it at `Pending { Admission }` without allocation or a spent
  attempt until capacity returns, and stop/remove cancels it before launch
  (`worker::tests::transient_admission_preserves_attempt_without_allocation_and_allows_cancellation`).
  Image and template runs instead queue as run intents before instance creation.
- [x] Keep automatically placed work queued when no compatible worker fits.
  Explain missing capabilities and unsupported explicit worker choices before
  spending application retries.
  Placement records why each candidate was skipped. Blocked work stays queued
  and says either "waiting for capacity" or which capability no worker offers
  (`placement::tests::blocked_placement_separates_capacity_waits_from_missing_capabilities`).
  Explicit worker choices for unsupported jobs fail in `workload/sources.rs` before retries.
- [ ] Run the complete workload under the jailer. Confirm owned processes and
  kernel resources are collected before reclaiming reservations.
  Blocked (2026-10-29): this needs real root and the host systemd manager
  (`Worker::open` root check, `systemd-run` launches). The development session
  had neither. The driver also runs fixtures inside a user and network namespace
  that host-launched jailed VMMs cannot join, so a jailed run needs a root-run
  driver variant with a host-side fixture network.

Done when a job waits without spending an attempt or execution timeout, starts
once after capacity returns, and cannot start after cancellation. Distinguish
observed process exit from confirmed kernel-resource cleanup.

## Deliver one complete local workflow

Complete the sections in order, attaching focused verification to each change.
Use one finite job and one HTTP service with disposable upstreams and fixture
credentials. Exercise capacity wait, interrupted authority, recovery, result
retrieval, revocation, and confirmed cleanup. Include a deliberately uncertain
upstream operation and show its status through the existing CLI.

Keep this feasible on the development machine:

- Run controller, worker, and optional relay as local processes. Use network
  namespaces to force relay routing. Record this as single-host evidence.
- Run native scenarios serially with at most three live VMMs globally, including
  builders and stopping guests. Prefer 512 MiB guests and 128 MiB private disks.
- Reuse prepared assets, use four Cargo build jobs, and retain at least 20 GiB
  free disk. Confirm termination before deleting execution state or reusing
  reservations.
- Follow `RUST_STYLE_GUIDE.md` and existing justfile recipes. Run host Rust inside
  `nix develop` and Python through `uv`. Consult `thirdparty/rust-libp2p` source
  and examples for transport details, then primary online documentation as needed.
- Reuse `test-p2p`, `test-p2p-control`, `test-p2p-network`, `test-p2p-cell`, and
  `test-restricted-network` for affected behavior. Keep
  `scripts/test_egress_network.py` unchanged. Avoid adding a new test framework.
- Keep sources stable during builds and native scenarios. Finish with `just lint`
  and `just verify`; restore a normal build after fault-injection scenarios.
- Record source, executable, and asset identities with observations in
  `.artifacts/restricted-egress/`. Close checklist items only for the scope
  demonstrated by that evidence.

This is a fresh project. Change internal contracts where useful without adding
unnecessary compatibility layers. A peer identity or relay reservation never
grants Cell management authority.

## Defer until this workflow is complete

Automatic discovery, public NAT traversal, browser automation, HTTP/3, general
TCP/UDP policies, transparent TLS interception, provider-specific OAuth or
signing, billing, multi-tenant permissions, warm pools, controller HA, packaging,
distribution, and documentation expansion remain separate work.

A cryptocurrency can use libp2p application protocols later. Its ledger,
transaction validation, and consensus belong to the application. Keep those
separate from Cell's enrollment and workload control.
