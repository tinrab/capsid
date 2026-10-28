# Finish libp2p as an optional Cell transport

Make libp2p another way for controllers, workers, and proxies to connect to each
other, following [the original idea](docs/idea.md). An operator should be able to
run the same job or service over TCP or libp2p, including through an explicitly
configured relay, without changing the workload declaration.

Deliver this as one substantial local development batch. Complete the Cell
transport first, then finish the small application networking interface. A future
cryptocurrency can build on that interface in a separate application; it does
not require changing Cell's scheduler or introducing consensus into Cell.

## Starting point

The worktree already contains [cell-p2p](cell-p2p/), `cell peer` commands,
persistent PeerIds, explicit permissions, TCP with Noise and Yamux, Identify,
Ping, Circuit Relay v2, Gossipsub, and an opaque-object announcement and fetch
example. Cell has peer enrollment bindings, stream adapters, peer destinations,
and role-owned runtimes. Extend these components instead of starting another
networking stack.

Existing reports under `.artifacts/libp2p/` cover direct and relayed workloads,
file transfer, private services, retained identities, and some restart and
credential workflows. Treat them as evidence for their recorded source and
binary, rather than proof that every current path is finished. The checklist
below describes the remaining deliverable; implemented pieces still need review
against the complete behavior.

## 1. Make transport selection consistent

- [x] Separate enabling a local peer runtime from choosing the controller's
  transport. Support TCP control with peer data, peer control with TCP data,
  and either transport for both. Keep the default local workflow simple.
- [x] Finish one destination and connector model for controller, worker, and
  proxy connections. Capture the selected route when an operation starts.
  Report unavailable selected transports clearly; make fallback an explicit
  configuration choice.
- [x] Validate the complete peer profile, expected remote identities, cluster
  domain, protocols, addresses, and resource limits before enrollment effects
  or listeners. Allow an operator to correct a failed initial configuration
  without manually deleting identity or membership files.
- [x] Make startup, stopped profile updates, and identity activation use the same
  validation rules. Preserve the previous valid state when an update fails.

Keep local sockets, TCP, SSH access, and existing guest networking usable.
Choosing libp2p must not publish a guest port, change guest egress, or automatically
make a guest a peer.

## 2. Complete Cell operations and authority checks

- [x] Audit enrollment, assignment delivery, ordered reports, acknowledgements,
  renewal, and recovery through peer control connections. Finish any remaining
  socket-address assumptions.
- [x] Complete source and artifact transfer, exec, logs, and binary guest file
  copy, including stopped-copy helpers. Preserve request identities, upload
  receipts, digest checks, attempt authorization, exit results, and cancellation.
- [x] Finish public proxy and cross-worker private-service forwarding over peer
  data connections. Preserve readiness, withdrawal acknowledgements, route
  generations, draining, and declared service permissions.
- [x] Match the authenticated outer peer binding to the inner credentials where
  the protocol identifies its sender. Check cluster, NodeId, role, certificate,
  PeerId, and binding generation. Define controller delegation explicitly so
  legitimate scoped forwarding remains possible.
  The delegated-proxy negative test authenticates a scoped certificate over TLS
  and exercises the same admission function used by worker attachments.
- [x] Close active operations when their authority expires, is revoked, or is
  replaced, including upgraded connections. Keep key activation, controller
  binding replacement, certificate renewal, and recovery repeatable.
- [x] Prevent application-only peers from using Cell management protocols, even
  if they share an application network or can use the relay.

A PeerId authenticates a transport identity. Cell enrollment and operation
credentials grant Cell authority. Retain the existing TLS and scoped operation
checks inside peer streams. A relay forwards connections and gains no controller
or workload authority.

## 3. Finish recovery and resource ownership

- [x] Recover new operations after peer disconnects, relay restart, and reservation
  expiry using bounded reconnect backoff. Keep retained identities stable and
  reject missing or corrupt keys rather than silently creating replacements.
- [x] Handle interrupted certificate renewal and enrollment at startup, including
  cases where the controller accepted a change before the local reply persisted.
- [x] Preserve uncertain outcomes for dispatched mutations whose responses are
  lost. Resolve them through existing receipts and reconciliation; do not replay
  them automatically on a new connection.
- [x] Bound connection, dial, stream, handler, queue, buffer, subscriber, gossip,
  and relay work. Reap completed handlers before rejecting work for capacity.
  Bound draining after a handler finishes when the remote write half stays open.
- [x] Classify Cell bulk transfers and HTTP upgrades explicitly. Artifact traffic
  must not consume the capacity reserved to keep control operations responsive.
- [x] Align memory reservations with configured networking resources, charge
  each owner once, and preserve the old reservation when configuration fails.
- [x] Make shutdown cancel pending control work, forwarding, subscriptions,
  reconnects, and relay reservations; collect tasks and remove private sockets.

A lost connection does not establish that a VM stopped. Keep execution ownership
and resource release tied to worker supervision and reconciliation.

## 4. Make the networking usable from the CLI

- [x] Provide one clear inspection view per role showing selected control and
  data destinations, local and remote PeerIds, enrollment bindings, and actual
  direct or relayed connections.
- [x] Show relay reservations, reconnect state, active work, configured limits,
  and bounded failure counters. Distinguish authorization failure, overload,
  unsupported protocol, disconnection, and uncertain operation outcome.
- [x] Make join, profile correction, restart, revocation, and explicit key
  replacement understandable from CLI errors and JSON output without inspecting
  private state files. Keep credentials and payloads out of diagnostics.

## 5. Finish a small application networking example

Keep reusable networking in `cell-p2p` and Cell management adapters in Cell.
Applications should be able to use the networking without a controller,
Firecracker, guest assets, or Cell enrollment.

- [x] Finish the Rust and private local interfaces for versioned requests, byte
  streams, publish, subscribe, and cancellation. Require explicit application
  network identifiers, peer permissions, protocols, topics, and limits.
- [x] Complete the existing opaque-object flow: announce a SHA-256 digest, fetch
  the bytes from a peer, and verify the digest before accepting the object.
  Support direct peers and an explicit relay.
- [x] Return useful bounded errors for missing objects, malformed responses,
  rejected messages, and overload. Handle duplicate announcements and slow
  subscribers without unbounded work. Leave application validity to the caller.
- [x] Demonstrate two separate application networks: messaging and retrieval
  work within each, while cross-network traffic and Cell management are denied.
  Treat network identifiers as namespaces; enforce isolation through permissions
  and authenticated protocol handling.

This provides the first building blocks for a cryptocurrency: peer identity,
message dissemination, and verified object retrieval. A later application must
choose transaction formats and signatures, ledger storage, synchronization,
validation, fork choice, and consensus. Transport identity and content hashes
alone do not establish ledger validity or permissionless Sybil resistance.

## 6. Demonstrate the finished batch on this machine

Use host processes and disposable Linux network namespaces for most development.
Begin with two peers; add one explicit relay and block the direct path to confirm
that traffic actually uses it. Use real VMs only for Cell execution paths.

- [x] Run a job and HTTP service over direct peers and through the relay. Include
  artifacts, exec, logs, running and stopped guest copy, proxy traffic, and a
  private-service call between workers.
- [x] Exercise mixed control/data transport selection. Confirm that the normal
  libp2p-disabled local workflow still works.
- [x] Restart roles and the relay, interrupt a stream, change a binding during
  active work, and exhaust application capacity. Confirm recovery of new work,
  prompt denial of stale access, responsive management, and complete cleanup.
- [x] Run standalone messaging and object retrieval without VMs, including the
  separate-network and denied-management cases.

Keep qualification focused on these behaviors and changes made in this batch.
Use [justfile](justfile) recipes inside `nix develop`, host Rust, and `uv` for
Python. Follow [RUST_STYLE_GUIDE.md](RUST_STYLE_GUIDE.md). Run `just lint`,
`just verify`, and the affected peer recipes when implementing the plan.

Prepare guest assets before application VMs. Run VM scenarios serially with at
most three live VMMs globally, including builders and stopping VMs. Use 512 MiB
guests and 128 MiB private disks where supported, four Cargo build jobs, and at
least 20 GiB free disk. Confirm process termination before reusing capacity.

Keep concise reports under `.artifacts/libp2p/` identifying the source, executable,
actual connection path, and cleanup result. Finish when the final implementation
supports the workflows above. Local namespace and unjailed runs establish local
development behavior; public internet and production qualification remain later.

## Implementation references

Use [the vendored libp2p source](thirdparty/rust-libp2p) and its examples when
working on protocol details. Cell currently pins `0.57.1`; the reference checkout
declares `0.58.0`, so verify APIs against the actual dependency. Leave the
reference checkout unchanged. Consult official upstream documentation when the
source and examples leave a question unanswered.

- [Ping](thirdparty/rust-libp2p/examples/ping) and
  [Identify](thirdparty/rust-libp2p/examples/identify): swarm setup and peer details.
- [Streams](thirdparty/rust-libp2p/examples/stream) and
  [request-response](thirdparty/rust-libp2p/protocols/request-response): operation
  adapters and request handling.
- [Relay server](thirdparty/rust-libp2p/examples/relay-server): explicit relaying.
- [Chat](thirdparty/rust-libp2p/examples/chat) and
  [file sharing](thirdparty/rust-libp2p/examples/file-sharing): message dissemination
  and object exchange. Adapt the relevant pieces with persistent identities.

Start in [Cell peer ownership](cell/src/cluster/p2p.rs),
[transport selection](cell/src/cluster/transport.rs),
[data authority](cell/src/cluster/p2p/authority.rs), and
[the reusable runtime](cell-p2p/src/runtime.rs).

## Later batches

Defer automatic discovery, Kademlia, mDNS, AutoNAT, hole punching, DCUtR, UPnP,
QUIC, browser transports, and public internet NAT qualification until explicit
peer and relay connections are complete. Defer permissionless membership and
cryptocurrency implementation to a separately designed application.

Guest peer bridges, a guest service mesh, controller HA, scheduling consensus,
replicated storage, automatic stateful failover, snapshots, warm pools, packaging,
and distribution are outside this networking batch.
