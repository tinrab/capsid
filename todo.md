# Next batch: replicated ledgers

Give code running inside a microVM durable, ordered, fenced state that outlives
the VM. Then use the same machinery to replicate the controller. The VM is
disposable; the log is not.

The target experience:

```sh
cell ledger create tasks
```

```toml
# service, job, or template definition
ledgers = [{ name = "tasks", access = "append" }]
```

```sh
# inside the VM: no credentials, no cluster addresses, no Raft library
curl -X POST --unix-socket /run/cell/cell.sock http://cell/ledgers/tasks/entries -d '{"url":"..."}'
# → {"index": 42}
curl --unix-socket /run/cell/cell.sock 'http://cell/ledgers/tasks/entries?from=40&wait_millis=10000'
```

How the roles fit:

- Controllers (`cell daemon`, `cell up`) are the only Raft voters. A cluster has
  1, 3, or 5 of them. A single host is a Raft group of one and behaves as it
  does today.
- Workers and proxies never vote. They send requests to the current leader over
  the existing TLS or libp2p control transport.
- A guest reaches a log only through its own worker. The worker attaches the
  guest's sandbox and attempt identity; the guest never supplies them.
- Two kinds of state share the machinery: application logs, which user code
  sees, and Cell's own controller state, which it never sees.

## Ground rules

- Keep the established guarantees: durable intent before side effects;
  uncertain outcomes are never replayed; ownership and cleanup proof before
  releasing reservations; a peer identity or relay never grants authority.
- Local and enrolled workers use the same code path through `IntentStore`.
- The single-host experience must not change. A cluster of one controller has
  no extra processes, ports, or configuration.
- Ship the log API on one controller first (sections 1 to 4). Raft (sections 6
  to 8) starts only after the API has been used by the examples in section 5.
- Keep `just test` and `just lint` green after each step. Native scenarios and
  qualification are deferred; add host tests for every new guarantee.
- Out of scope: Byzantine fault tolerance, cross-region clusters, logs as a
  general Kafka or etcd replacement, and deterministic replication of whole VMs.

## 0. Decisions to record before coding

- [x] Name: the resource is a **ledger** (`cell ledger`, `/ledgers/...`), because
  `cell logs` already shows sandbox output.
- [x] Guest endpoint: the agent serves HTTP on `/run/cell/cell.sock` (a tmpfs, not
  the persistent overlay) and on `127.0.0.1:7377` for clients without Unix
  socket support, such as busybox `wget`. Both are spliced to vsock port 1033
  (`cell_protocol::ledger`). No NIC is needed, so isolated sandboxes can use
  ledgers. The agent serves them only when the boot arguments carry
  `cell.ledgers=1`.
- [x] Entry model: an entry is any JSON value up to 64 KiB, so guests can send
  `curl -d '{...}'` without base64. Indexes are dense `u64` values starting at
  1 and are never reused. Each ledger has entry and byte budgets.
- [x] Access levels: `read` and `append`. Leases and snapshots need `append`.
  Bindings are pinned to ledger IDs when the sandbox is created. Runs and
  workload revisions are checked when accepted. A bound ledger cannot be removed.
- [x] Consensus library: openraft 0.9 with `storage-v2`. raft-rs 0.7 was last
  released in 2023 and needs prost 0.11, rust-protobuf 2, protobuf-build, and
  slog. openraft is async on tokio like Cell, uses serde types so RPCs can use
  the existing JSON transports, and includes joint-consensus membership with
  learners, snapshot transfer, and linearizable reads, which section 7 needs.

## 1. Ledger resource on one controller

- [x] Domain types: `LedgerId`, `Ledger`, `Entry`, `Writer`, and `Binding`
  (`cell/src/ledger.rs`), with `ledgers` on `RunSpec`, `InstanceSpec`, and the
  workload `Template`.
- [x] Store: `ledgers`, `ledger_entries`, and `ledger_snapshots` tables, plus
  receipts in the shared `requests` table. A retried append returns its
  original index and never appends twice.
- [x] Limits: entries over budget fail with `QuotaExceeded`; truncation happens
  only through a snapshot.
- [x] API and CLI: `cell ledger create | ls | inspect | rm | append | snapshot |
  read [--follow]` and `cell run --ledger NAME[:read]`. Workload definitions
  take `ledgers = [{ name = "...", access = "append" }]`.
- [x] Removal releases the name, deletes entries, and keeps a tombstone.
  Removal is refused while a sandbox, pending run, or workload binds the ledger.

## 2. Guest access path

- [x] `cell-protocol::ledger`: vsock port, socket path, loopback address, boot
  argument, and connection limit. Requests and replies are plain HTTP and JSON.
- [x] `cell-agent`: serves both local endpoints and splices bytes to the host.
  It never interprets requests.
- [x] Worker gateway (`ledger::gateway`): a per-attempt listener on the VMM's
  vsock port. It admits only the attempt's own VMM process and serves
  `GET /ledgers`, `GET|POST /ledgers/NAME/entries`, `POST /ledgers/NAME/snapshot`,
  and `POST /ledgers/NAME/lease`.
- [x] Authority: the local worker goes through the API socket
  (`/v1/ledger-guest`). An enrolled worker sends `/worker/v1/ledger` over the
  bulk path, authenticated by its session.
- [x] Failure behavior: an unreachable authority returns a categorized error.
  Guests retry an append safely by sending the same `x-cell-request-id`.
- [x] Verified by hand with a local VM: a busybox guest appended and read, and
  the entry was attributed to its attempt. The enrolled path has host tests
  only; native scenarios are deferred.

## 3. Ordering, fencing, and snapshots

- [x] Conditional append: `expected_next` (`?expect_next=N` for guests).
- [x] Attempt fencing: the controller admits a guest operation only from the
  sandbox's current attempt, on the relaying node, while it is desired Running.
- [x] Leases: `POST /ledgers/NAME/lease?ttl_millis=N` returns a token, and
  writes present it in `x-cell-lease`. While a lease is held, other writes
  fail; a stale token fails even after expiry. A holder whose attempt stops
  loses the lease immediately. Renewal keeps the token.
- [x] Watch: `wait_millis` long-polls for entries at `from`. Reads are by index,
  so a reader resumes after any restart without gaps or duplicates.
- [x] Snapshots: `snapshot(index, data)` deletes the entries it covers. A reader
  behind the truncation point gets the snapshot and then the rest.
- [x] Host tests: replay, compare-and-set, budgets, paging, attempt fencing,
  binding enforcement, removal refusal, snapshots, and lease takeover.

## 4. Stateful workloads that run their own consensus

Independent of Cell ledgers. It lets etcd or a raft-rs application run as a
service.

- [x] Stable replica identity: replicas keep their ordinal, and a replacement
  for an unreachable replica takes over the retiring replica's ordinal. The
  guest sees `CELL_WORKLOAD`, `CELL_REPLICA` (such as `db-0`), and
  `CELL_REPLICA_ORDINAL`.
- [ ] Deferred: per-replica volumes, a volume template that creates
  `db-0-data`, `db-1-data`, and so on, and moves with the ordinal. Today
  exclusive volumes limit a service to one replica. This is new volume
  lifecycle work, not on the controller-HA path.
- [x] Ordered replacement: rolling updates already start a candidate, wait for
  readiness, and retire the old replica, one replica at a time.
- [x] Disruption budget: not needed yet. Drain migrates one replica per workload
  at a time, starts the candidate before retiring the old replica, and never
  moves exclusive-storage services automatically. A `min_available` setting
  would only constrain explicit scale-down, which is operator intent.
- [ ] Deferred: replacement events. Inspection shows `failure` and `rollout` on
  each replica. A stable event feed, possibly a controller-written ledger,
  waits for a consumer that needs it.

## 5. Examples that exercise the API

- [x] Agent swarm (`examples/ledgers/swarm.py`): the coordinator publishes tasks
  with deterministic request IDs, so a restart republishes nothing. Workers
  claim tasks through ledger order, so each task runs exactly once.
- [x] Resumable agent session (`examples/ledgers/session.py`): it holds the
  lease, restores from the snapshot and the entries after it, appends with
  `expect_next`, and snapshots every 20 steps.
- [x] A minimal client: `examples/ledgers/cell_ledger.py`, standard library
  only, using the Unix socket with a loopback fallback.
- [x] Host test: `scripts/test_ledger_client.py` (part of `just test`) runs the
  client and both examples against an in-memory fake of the guest API.
  Example definitions are parsed and validated by a `cell-cli` test.
- [x] Revision: the examples needed nothing beyond sections 1 to 3.
  Deterministic request IDs and `tail` covered restart and catch-up.

## 6. Consensus layer

- [x] `cell-raft` crate over openraft: `start`, `initialize`, and `propose`,
  plus a deterministic `Machine` trait (apply, snapshot, restore). Commands and
  replies are JSON strings.
- [x] Storage: the Raft log, vote, committed index, and snapshots in one SQLite
  file per member (WAL, `synchronous=FULL`). It passes openraft's storage
  conformance suite.
- [x] Transport abstraction: `Request` and `Response` are serde types, and any
  `Transport` (async `call`) carries them. `serve` handles inbound requests.
- [x] Controller transport: done in section 7, because it needs controller
  credentials.
- [x] Persistent state machine: `DatabaseStore` makes a SQLite database the
  machine. Commands are session changesets (base64 in JSON). Applying an entry
  records the applied log ID in the same transaction. Snapshots are database
  copies, and a database older than the snapshot is restored from it on start.
  It passes the conformance suite and in-process cluster tests, including
  catch-up by database copy.
- [x] Application ledgers on the group: ledgers live in `controller.db`, which
  is now the group's machine (section 8), so an append is acknowledged after
  commit.
- [x] Deterministic apply: the `Machine` contract forbids time and randomness;
  callers put controller time into the command, as ledger appends already do.
- [x] Host tests with in-process clusters of 1, 3, and 5 members over a
  JSON-round-tripping router:
  - local commit and recovery from the database;
  - replication and leader loss;
  - a partitioned leader that cannot commit and rejoins without its stale
    write;
  - catch-up from a snapshot after the log is purged;
  - growth through learners and shrinking membership.

## 7. Controller membership

- [x] `cell cluster controllers` shows this member, its role, term, leader,
  voters, learners, and log, applied, and snapshot positions.
- [x] Roles and join: `cell cluster token --role controller` issues a
  single-use credential. `cell node join-controller --state-dir DIR
  --enrollment-file FILE --address ADDR` registers the node with the leader
  over `/cluster/v1/join-controller`. It receives a member ID, the history
  identity, and the cluster identity including the CA key, and stages an empty
  log. Its daemon starts as a learner, receives state from the leader, and the
  leader promotes caught-up learners to voters on every tick.
- [x] `cell cluster controller-remove MEMBER` removes a member through joint
  consensus. The removed controller keeps its copy of the CA key.
- [x] Controller transport: Raft requests over the cluster's mutual TLS
  (`/controller/v1/raft`). Each controller signs its own short-lived controller
  certificate with the CA key. Peers are authorized by that certificate's
  controller identity, which is also how a joining controller with no registry
  yet accepts the leader. Controller traffic over libp2p is not supported yet.
- [x] Leader routing: a follower's listener serves only controller traffic and
  answers everything else with "not the leader" plus the leader's address.
  Enrollment files carry every controller endpoint (`Info.controllers`).
  Worker and proxy clients follow the leader hint, or move to the next
  endpoint when a connection is refused. Requests that may have run are never
  retried elsewhere. Nodes enrolled before a controller joined know only the
  endpoints they were given.
- [x] Reconcilers, scheduling, learner promotion, and node traffic run only on
  the leader. On taking leadership, a controller publishes its Raft address and
  starts a new controller epoch, which fences sessions from the previous leader.
- [x] Live check on loopback: three controllers joined, the leader stopped,
  another member won term 2 and accepted writes that replicated, and followers
  refused writes.

Decisions taken (recommended options):

1. Cluster registry: a separate database (`controller.db.registry`)
   replicated through the same controller log. Each command names its target
   database. Each database records the last entry applied to it, and overall
   progress lives in the log, so applying one database never takes another
   database's write lock. Registry transactions wrap controller commits
   (registry before controller), so a single shared database would deadlock.
2. Cluster CA key: sent once to a joining controller over the join exchange and
   kept out of the replicated databases.
3. Managed secrets: every controller runs with the same `--secret-key-file`.
   A controller checks its key against the replicated binding at start, and a
   joining controller checks again once the binding arrives, reporting a
   mismatch. A mismatched key can never decrypt, so it fails closed.

## 8. Controller state on Raft

- [x] Replicate changesets, not commands: a transaction runs locally as
  before, its SQLite session changeset is proposed, the local transaction rolls
  back, and the group's machine applies the committed changeset. No store
  method needed rewriting.
- [x] The Raft log (`controller.db.raft`) replaces the authority journal and its
  checkpoints. The history identity that workers bind to is a label in the log
  and a replicated row, so a mismatched log and database are refused. A lock
  file allows one process per log; handles in one process share the group.
- [x] Recovery: a deleted or rolled-back database is rebuilt from the snapshot
  plus the log. A missing log is never recreated over existing state. A failed
  apply fences reads until a restart re-applies. Offline recovery inspection
  requires every logged entry to be applied.
- [x] Cost: about 2.7 ms per commit against 2.1 ms for the old journal (release
  build, 500 inserts).
- [x] Side effects only after commit and only on the leader: followers refuse
  every write with a certain "not the leader" (no poisoning), the actor
  reconciles only while leading, and the listener serves nodes only while
  leading.
- [x] Host test: three in-process controllers join, replicate, fail over when
  the leader stops, keep accepting writes, and the old leader rejoins as a
  follower.
- [ ] Deferred: failover during dispatch, rollout, and cleanup with real
  workers (no duplicate launch, no lost cleanup). These need enrolled workers
  and are native scenarios, deferred with the others.

## Done when

- A sandbox, job, or service can bind a log and use it through
  `/run/cell/cell.sock`, locally and on an enrolled worker, with identical
  definitions.
- Appends are idempotent, ordered, and fenced to the current attempt or lease.
  Snapshots bound log growth.
- The swarm and resumable-session examples work.
- A three-controller cluster keeps accepting appends and API changes after
  losing any one controller. A single host still runs with one process and no
  extra configuration.
- `just test` and `just lint` pass. Native scenarios are re-run in a later batch.
