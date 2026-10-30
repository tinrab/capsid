# Next batch: prove and harden the replicated controller

The last batch added ledgers, `cell-raft`, the controller store on Raft, the
replicated registry, and controller membership. Host tests and a loopback check
pass, but no native scenario has run since the store changed underneath every
controller write. This batch proves that work on real VMs and workers, closes
the gaps that would bite in production, and then returns to features.

## Ground rules

- Keep the established guarantees: durable intent before side effects;
  uncertain outcomes are never replayed; ownership and cleanup proof before
  releasing reservations; a peer identity or relay never grants authority.
- Only the leading controller changes state or serves nodes. A follower's
  refusal must be certain ("not the leader"), never an uncertain outcome.
- A single controller stays a group of one: no extra processes, ports, or
  configuration.
- Keep `just test` and `just lint` green after each step. Every new guarantee
  gets a host test; every behavior change on a native path gets its scenario
  re-run.

## 1. Verify the native paths again

Nothing native has run since controller state moved onto Raft.

- [x] Rebuild guest fixtures and the fault-injection CLI, then re-run the
  restricted-network scenarios: local, enrolled over libp2p, relayed, cleanup
  outage, management pressure, and capacity wait. Record the reports in
  `.artifacts/restricted-egress/progress.md`.
- [x] Re-run `test-p2p-cell --relay --proxy`, `test-jobs`, `test-updates`, and
  `test-worker-intent`, which now expects `controller.db.raft` instead of the
  old authority journal.
- [x] Ledgers in a real VM: build a small image with Python and
  `examples/ledgers/`, and run the swarm and resumable-session examples against
  a local daemon and an enrolled worker.
- [x] Fix whatever these runs find before starting section 2.

## 2. Failover with real workers

The remaining item from the last batch.

- [x] Native HA scenario: three controllers plus an enrolled worker running a
  service and a job. Stop the leader during a rollout, during cleanup, and
  during a job dispatch. Check that there is no duplicate launch and no lost
  cleanup, and that the worker reconnects to the new leader and its session
  epoch advances. `just test-ha` (fault-injection build) passes all three
  failovers; each killed leader restarts as a follower.
- [x] Controller artifacts: prepared images existed only on the controller
  that prepared them, so a new leader could not serve them to workers. Every
  controller now copies the images its replicated intent references (current
  instances and ready workload sources) from its peers, leader first, over
  `/controller/v1/artifact`, verifying each manifest and object by digest.
  Worker execution poll failures are now logged.
- [x] Other controller-local state a new leader may need. Workers and proxies
  read prepared images (now including unreleased management runtime images),
  the publisher route mirror, and the replicated registry. Templates stay
  local by design: remote template placement is unsupported.
- [ ] Deferred: local image names (`image import --name`, `images.db`) are per
  controller, so a new leader cannot resolve a new revision that names a
  locally imported image. Existing revisions keep working because they pin
  prepared images; registry references work everywhere. Needs image names
  under Raft.
- [ ] Deferred: a "Tokio context is being shut down" panic was printed once by a
  daemon's main runtime during test teardown after SIGTERM. It did not
  recur in later runs and has no reproduction yet.
- [x] Old-leader fencing: a stopped leader that restarts must not dispatch,
  publish routes, or accept worker sessions before it learns the new term.
  openraft restores a restarted leader into its old term; a leader now
  confirms its term with a quorum (and applies earlier entries) before
  `is_leader()` holds or a transaction starts. Proposals time out instead of
  hanging. Host test covers the refusal.
- [x] Ledger fencing across failover: a guest's lease and attempt fencing keep
  holding when the leader changes mid-append (an uncertain append, then a retry
  with the same request ID). This found that a new leader could write from
  state older than its predecessor's last entry; the resulting changeset
  conflict stopped every member. Conflicting changesets are now rejected
  deterministically, and leaders confirm before writing.
- [x] Proxy routing across failover: published services keep serving, and the
  proxy follows the new leader for route updates. Routes were controller-local
  files, so a new leader restarted generations and the old leader's publisher
  kept serving. Published routes now live in replicated state
  (`publication_routes`), so generations continue across leaders; the leader
  mirrors them for its local publisher, and a controller that does not lead
  withdraws its publishers. `just test-ha` covers a proxied service across a
  failover and a rollout on the new leader. On separate hosts each controller
  binds the declared address on its own host; the old leader's publisher stops
  when that controller rejoins.

## 3. HA gaps

- [x] Stale controller lists: nodes enrolled before a controller joined know
  only the endpoints in their enrollment file. Carry the current controller
  list in heartbeat acknowledgements and persist it beside the membership.
  Workers learn it from heartbeat acknowledgements and proxies from route
  snapshots, into `controllers.json` beside the membership.
- [x] Raft connections: every Raft message opens a new TLS connection,
  including heartbeats. Reuse one connection per peer, or carry Raft on a
  long-lived stream. Controllers keep one connection per peer for Raft and
  artifacts; servers keep only controller connections alive. This also
  stopped a Raft message to a down peer from falling back to another
  controller.
- [x] Snapshot size: a snapshot copies every database into memory and base64
  inside JSON. Stream database copies in chunks with a binary encoding, and
  keep only the latest snapshot on disk. Snapshots are one binary file beside
  the log (`controller.db.raft.snapshot`), built and installed by streaming;
  chunks travel as base64 strings.
- [x] CLI and API on a follower: refuse writes with the leader's address, or
  forward them. Reads say when they may be stale. A follower's replies carry
  `x-cell-follower` (the leader's address); the CLI warns that reads may be
  stale and names the leader when a write is refused.
- [ ] Deferred: controller traffic over libp2p, for controllers that select
  the libp2p control transport. Raft and artifacts need peer streams between
  controllers; until then a join into a libp2p-control cluster is refused
  with a clear error instead of forming a group that cannot replicate.
- [x] Controller removal: revoke the removed node in the registry and drop its
  `controllers` row together with the Raft membership change. Document that it
  keeps a CA key. Removal also refuses the removed controller's peer
  requests. Found along the way: `cluster revoke` wrote outside a transaction,
  which only worked in tests because a test-only helper shadowed SQLite's
  `execute`; that helper is now `execute_unreplicated`.
- [ ] Deferred: a CA rotation procedure. Cell has no CA rotation; until it
  does, a removed controller's host keeps a working CA key (documented in
  `docs/cluster.md`).
- [x] Commit latency under load: measure many concurrent writers (worker
  heartbeats, ledger appends, API calls) against one controller and three.
  Batch proposals if the single writer lock becomes the bottleneck. Eight
  writers appending to a ledger (debug build, loopback, ignored test
  `commit_latency_with_one_and_three_controllers`): one controller commits
  about 300 changes per second (3.4 ms each, slowest 55 ms); three commit
  about 160 per second (6.4 ms, slowest 103 ms). That is well above heartbeat
  load (about 50 per second for 100 workers).
- [ ] Deferred: batch proposals. Not the bottleneck at measured rates;
  revisit if ledger-heavy workloads approach 150 changes per second.
- [x] Leader-only background work outside the actor: audit every task that
  writes controller or registry state (publishers, autoscale, egress, proxy
  relays) and gate each on leadership. Reconciliation, publishers, autoscale,
  pruning, pulls, and volume and template jobs run after the actor's
  leadership check; cluster routes serve only while leading; guest gateways
  write through transactions a follower refuses with a certain answer. The
  audit found that local instances (on a controller's own host) would be
  launched again by a new leader: local execution is now refused in a group of
  several controllers, and a controller cannot join while local instances
  exist.

## 4. Simplify what HA left behind

- [x] One leadership signal: the actor, the cluster listener, and the gateways
  each check leadership separately. Expose one watch channel and react to
  transitions in one place. The group publishes confirmed leadership on a
  watch channel (a newly claimed term is confirmed with a quorum first); the
  listener reacts to it instead of polling, and the actor and transactions
  share the same per-term confirmation.
- [x] Remove the single-controller assumptions in `Info` (`controller_node` and
  a single `endpoint`) by making the controller list primary. `Info` names
  every controller in `controllers`; a controller's own node and endpoint
  live in its `Identity`. Requests, attachments, and workspace data try each
  controller; node protection covers all of them. Re-enrollment and recovery
  no longer reject a grant issued by a different controller of the same
  cluster.
- [x] Review `store::authority` and `cell-raft::database` for paths left over
  from the journal design, and split `authority.rs` (group lifecycle,
  connections, transactions) if it stays large. `authority.rs` now holds
  paths, epochs, and shared groups; `authority/group.rs` the Raft member and
  leadership; `authority/connection.rs` connections and transactions.
  `journal_path` became `log_path`.

## 5. Features

Only after sections 1 and 2 pass.

- [ ] Deferred: per-replica volumes, a volume template that creates
  `db-0-data`, `db-1-data`, and so on, and moves with the replica ordinal, so
  stateful services can run more than one replica. It touches volume
  ownership, placement pinning, scaling, rollback, and removal; plan it as its
  own batch with a design pass first.
- [x] Replacement events: a controller-written ledger per workload recording
  replica replacements and rollouts, readable by bound guests. Opt-in with
  `events = true`: deploy creates `NAME-events`, and every workload change
  records revision changes, rollout phases, replica bindings, and removals in
  the same transaction. The ledger keeps its newest 1000 entries, so it never
  blocks a rollout.
- [x] Ledger quality of life: `cell ledger watch` in the CLI, and lease renewal
  in the Python client. `cell ledger read --follow` already watches; the
  Python client adds `Ledger.hold(ttl_millis)`, which renews the lease in the
  background for a `with` block and releases it on exit.

## Done when

- The restricted-network scenarios, `test-p2p-cell`, and the ledger examples in
  a real VM pass on the Raft-backed store.
- A three-controller cluster loses its leader during a rollout, a cleanup, and
  a job dispatch with an enrolled worker, with no duplicate launch, no lost
  cleanup, and the worker reconnected to the new leader.
- Nodes learn about new controllers without re-enrolling, Raft reuses
  connections, and snapshots stream.
- `just test` and `just lint` pass.
