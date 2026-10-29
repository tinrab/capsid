# Next batch: simplicity and refactoring pass

Make Cell a system that one operator can understand end to end, as
[docs/idea.md](docs/idea.md) intends. The user should see what is running, who
owns it, what it can reach, and what happens when a machine disappears. Most
features exist now. This batch removes accidental complexity instead of adding
capability.

Current shape:
- The `cell` crate alone is about 107k lines. `worker.rs` has 3,005 lines and
  `api/control.rs` 1,253.
- There are 72 `*VERSION` constants and about 160 legacy or compatibility paths.
- About 69 call sites branch on whether a worker is local or enrolled.
- The CLI has 47 top-level commands, including internal helper processes.
- Fault-injection hooks have 263 call sites.

## Ground rules

- This is a fresh project. Delete compatibility code, migrations, and old
  formats instead of preserving them. Existing local state may be discarded.
- No new features. Keep behavior and guarantees that are already established:
  - durable intent before side effects;
  - uncertain outcomes are never replayed;
  - ownership and cleanup proof before releasing reservations;
  - restricted egress and broker semantics;
  - a peer identity or relay never grants management authority.
- Out of scope: distribution, installation, packaging, docs, release
  verification, the jailer, and controller HA.
- Work in small steps. Keep `just test` and `just lint` green after each step.
  Re-run an affected native scenario only when a behavior path changed.
- Follow `RUST_STYLE_GUIDE.md`. Prefer deleting code to abstracting it.

## 1. Remove compatibility baggage

- [x] Replace incremental controller and worker migrations with one current
  schema per database. Drop `user_version` upgrade paths.
  Controller, worker journal, and cluster registry each create one schema at version 1 and reject any other; data migrations and the authority journal's schema migration are gone.
- [x] Remove legacy readers and writers. Examples:
  - legacy disk and formatter ownership in `disk.rs`;
  - older network lease formats;
  - supervisor snapshot schemas `1 | 2 | 4 | 5`;
  - legacy restart records;
  - legacy publication routes;
  - `GatewayKind` fallback to the HTTP API;
  - copy tickets for older sessions.
  Removed: legacy disk/formatter ownership and the upgrade refusal, supervisor snapshot 1|2|4|5, lease 1..4, legacy publication routes and snapshots, publisher capability negotiation, controller storage upgrade checks. `GatewayKind` is a local-versus-enrolled split and moves to section 2.
- [x] Collapse the per-feature version constants into one cluster protocol
  version, one guest protocol version, and one on-disk state version. A mismatch
  is a clear startup error, not a negotiated degradation.
  `versions::CLUSTER` covers every role-to-role message, `versions::STATE` every durable record, `api::VERSION` the CLI and SSH framing, and `cell_protocol::VERSION` (now 3) every guest service and manifest. Guest manifests and runtime negotiation no longer carry feature versions; only the boot-dependent `workspace_mounts` capability remains. Guest fixtures are rebuilt. The version table lists 10 contracts, down from 47.
- [x] Replace per-feature capability version fields in node reports
  (`restricted_egress_version`, `workspace_data_version`,
  `remote_copy_version`, and others) with one capability set derived from
  configuration, such as public egress, restricted egress, private networks,
  and ingress.
  `node::Capability` set with `Inspection::has`; `Ack.volumes` is a boolean.
- [x] Delete the tests that only exist to prove old formats remain readable.
  Also removed the upgrade and compatibility scripts and `compatibility.json`.

## 2. One execution path

Decision: do not route the local worker through an in-process enrollment. The
worker already executes local and enrolled intent through one `Worker` and the
`IntentStore` interface. Durable lifecycle intent is already one controller
path (`store.request`). An in-process enrollment would add a network protocol
inside one process and require cluster versions of every local-only feature.
Instead, the remaining forks were moved behind single adapters.

- [x] One worker execution path. `Worker` drops its `remote_egress` and
  `remote_secret_source` fields and branches. Egress grants, egress cleanup
  (with termination proof), the restricted authority endpoint, and secret
  delivery are `IntentStore` methods. The controller store implements them
  locally. `worker::runtime::Enrolled` implements them over the cluster
  adapters (`worker::Authority`).
- [x] One attachment path. `api::attachments::select` resolves a local VM to
  `Selection::Local { socket, attempt, running }` after the same ownership
  checks. `ApiState::guest_control` sends exec, exec sessions, and exec status
  to local or remote guests outside the control actor, where these calls used
  to block every other request. The `Exec`, `ExecSession`, `ExecStatus`, and
  `SessionAttach` actions are gone. Copy and TCP attachments already used the
  same select-then-I/O shape.
- [x] Local-only features are limited explicitly, not reimplemented: template
  capture, checkpoints, warm pools, autoscaling, and HTTP activation reject
  enrolled instances with a clear error.
- [x] `cell up` remains the local daemon: controller plus local node in one
  process. Enrolled roles keep their own commands; the proxy role exists for
  multi-host ingress only.

Reports: `phase2-local`, `phase2-libp2p`, `phase2-pressure`.

## 3. Converge on the idea's concepts

Decision: present the idea's model to users without renaming internal types.
A crate-wide rename and a rewrite of about 1,500 scripted CLI invocations would
add risk and change no behavior. The mapping is fixed and visible in
`cell --help`:

| Idea | Cell |
| --- | --- |
| Sandbox | instance (`run`, `ps`, `inspect`, `exec`, `cp`, `logs`, `stop`, `rm`, and so on) |
| Allocation | attempt (internal; shown by `attempts`) |
| Job, Service | workload of kind job or service (`deploy`, `workload`, `scale`) |
| Template | template, plus images it is prepared from (`template`, `image`, `pull`) |

- [x] Decide and record the mapping. User-facing help says "sandbox"; internal
  names stay `Instance`, `AttemptId`, and `Workload`.
- [x] Job groups stay a named extra, the job queue. Members are already
  ordinary jobs; the group only adds a shared concurrency budget and admission
  order, which a per-job field cannot express.
- [x] Warm pools stay a named extra: prepared capacity of a template with
  exclusive claims. Their lifecycle (fill, claim, release) does not fit
  template immutability.
- [x] Extras reviewed: standalone tunnels removed (phase 1). Checkpoints are
  sandbox operations. Workspaces (shared trees) and volumes (exclusive block
  devices) differ in sharing and ownership. Networks, secrets, and egress
  policies are operator resources. Context, ssh, and the node, worker, proxy,
  cluster, and peer commands are host and cluster operations.
- [x] The CLI lists commands by concept (sandboxes, jobs and services,
  templates, resources, hosts and clusters) and prints the concept map in
  `cell --help`. Verbs were already consistent within each noun.
- [x] Internal helper processes are under hidden `cell internal`.
- [x] Waiting states name their cause. Sandboxes carry typed `PendingReason`s
  and startup stages, queued runs carry their stage, and placement names the
  missing capability or "waiting for capacity". Blocked service replicas carry
  a reason.

## 4. Simplify connectivity

- [x] Keep two transports: TLS over TCP, and libp2p, including relays. Evaluate
  removing the separate outbound relay worker mode (`Connectivity::Outbound`)
  in favor of libp2p relays. Fold `ControlOnly` and `Direct` into the transport
  choice.
  Done: the outbound relay worker mode, `Ingress::Outbound`, the
  `/proxy/v1/outbound` route, and its scripts and recipes are gone. Workers
  behind NAT use libp2p relays. `cluster::connectivity::Connectivity` is the one
  worker transport choice (`ControlOnly`, `Direct`, `Libp2p`).
- [x] Use one destination and connector type for control, bulk, and data across
  controller, worker, and proxy roles.
  Done: `node::Destination` plus `cluster::connect_destination` (bounded dial,
  TCP or a libp2p protocol through the role's peer runtime) back the
  controller transport, worker data, proxy relay forwarding, peer attachments,
  and the CLI's TCP delegations. The CLI still reaches libp2p destinations
  through its daemon because it owns no peer runtime.
- [x] Unify the polling and direct attachment protocols into one
  claim-before-prepare handshake.
  Done: both paths claim first, then share `attachments::worker::answer`
  (prepare, one `Handshake` frame, transfer or graceful shutdown).
- [x] Reduce peer profile and transport configuration to the minimum.
  Everything else should be derived defaults.
  Done: Cell derives the management section (domain, protocols, priority);
  profiles that set different protocols are rejected. Only `network` and
  `listen` are required; every other peer profile field defaults.

## 5. Module and code structure

- [x] Split `worker.rs` into admission, reconciliation, launch, and cleanup
  modules. Split `supervisor.rs` and `disk.rs` along the same ownership
  boundaries.
  `worker.rs` is now 264 lines plus `admission`, `reconcile`, `launch`, and `tests` modules. `supervisor.rs` is split into `prepare` and `monitor`; `disk.rs` into `formatter`; both have separate test modules.
- [x] Replace the large `api/control.rs` action match with per-resource handler
  modules. Keep one place that maps errors to API responses.
  `api/control.rs` keeps the request-ID and checkpoint guards and routes to 13 resource modules under `api/control/`, each receiving an `Owners` borrow.
- [ ] Organize the store around the user concepts after section 3. Remove
  per-feature tables that duplicate instance or allocation state.
- [x] Consolidate repeated resource accounting, such as memory and disk
  reservations and placement memory, into one admission model shared by
  controller placement and worker admission.
  `domain::execution_memory_mib` is the one per-execution formula; placement passes worker-reported overheads.
- [ ] Reduce fault injection to a small set of named seams behind one trait or
  module. Remove scattered ad hoc checkpoints that no test uses.
  Partial: the four checkpoint variants are one generic `fault::checkpoint` keyed by a `Subject` identity. The remaining dedicated seams (`reply`, `delay_reply`, `run_blocked`, capacity and restart hooks) are each used by a scenario.
- [ ] Collapse error handling onto one error type with retained categories:
  capacity, authorization, transport, uncertain, invalid, and not found.
  Replace string matching on error messages.
  Partial: categories already exist as `error::Category`, and no production code matches on error text (only test assertions do). Still separate: `StoreError`, `ApiError`, `ImageError`, `RunError`.
- [ ] Remove dead code, unused public items, and single-use abstractions found
  along the way.

## 6. Tests and scenario drivers

- [ ] Keep host tests focused on guarantees, not internal formats. Delete tests
  made obsolete by sections 1 to 5.
- [ ] Consolidate the Python scenario drivers (`restricted_*.py`,
  `test_restricted_network.py`, and others) into fewer composable scenarios that
  share one session, fixture, and peer-path helper.
- [ ] Make `just test` the single source check. Remove justfile recipes for
  deleted features.

## Done when

- Every user-visible command and API resource maps to Template, Sandbox, Job,
  or Service, or to a small set of explicitly justified extras.
- The idea's single-host workflow and an enrolled-worker workflow run through
  the same code path.
- No compatibility readers or migrations remain. Version checks are a handful
  of constants.
- The `cell` crate is substantially smaller, and no module mixes unrelated
  ownership boundaries.
- `just test` and `just lint` pass. These native scenarios are re-run once and
  pass:
  - restricted workloads, local and over libp2p;
  - the cleanup outage scenario;
  - the management pressure scenario;
  - the capacity wait scenario.
