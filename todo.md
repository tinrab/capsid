# Next batch: the guest protocol

A program inside a sandbox talks to Cell through one local socket and one
versioned protocol. Whatever Cell process runs the VM (a local daemon or an
enrolled worker) serves it, attaches the caller's identity, and forwards work
that needs cluster authority to the leading controller. Guests never hold
credentials, never learn where controllers are, and never speak Raft or
libp2p themselves: they get those guarantees through the protocol.

Today the socket (`/run/cell/cell.sock`, `127.0.0.1:7377`, vsock port 1033)
exists only for ledgers, is enabled only when a sandbox binds a ledger
(`cell.ledgers=1`), and is served by `ledger::gateway`. This batch makes it the
general guest interface and builds the first capabilities on it.

## Ground rules

- Identity comes from the host (supervisor state for the VMM that connected),
  never from the request.
- A guest can do only what its declaration grants, and a child can never get
  more than its parent. Refusals are certain and categorized.
- Every mutation takes a request ID, so a retry after a lost response never
  repeats it.
- Plain HTTP/1.1 and JSON on the socket, so any language works without an SDK;
  long polling for anything a guest watches.
- Keep `just test` and `just lint` green; every guarantee gets a host test.

## 1. One protocol

- [x] Define the protocol in `cell-protocol`: a version prefix (`/v1/...`),
  the error shape (status, `code`, `error`) shared with the operator API,
  request ID and long-poll conventions, and limits. `cell_protocol::guest`
  holds the socket, port, version, and request header; replies use the
  operator API's error shape.
- [x] Serve the socket for every sandbox, not only those with ledger bindings.
  Replace `cell.ledgers=1` with a general boot argument and keep one vsock
  port. Every sandbox boots with `cell.guest=1`.
- [x] Turn `ledger::gateway` into a guest gateway with a router per area, and
  move ledgers under it unchanged in behavior. The enrolled-worker relay
  (`cluster::ledgers`) becomes a generic relay for guest requests that need the
  controller. `guest::gateway` routes `/v1/self`, `/v1/ledgers`, and
  `/v1/children`; one `GuestCall` goes to `/v1/guest` locally or
  `/worker/v1/guest` from a worker, and `guest::execute` checks the caller's
  current attempt once for every area.
- [x] Capability declarations: one place in a workload or run declaration that
  lists what the guest may use (ledgers as today; the areas below as they
  land), pinned per revision like ledger bindings. Kept as one field per area
  (`ledgers`, `children`) on the template, run, and instance specs, pinned
  with them; a wrapper table would add nesting without adding a rule.

## 2. Self

- [x] `GET /v1/self`: workload, replica name and ordinal, instance, attempt,
  node, declared resources and capabilities, and the controller's view of
  readiness. Replaces reading `CELL_*` environment variables. Answered by the
  host from its record of the instance, without a controller call; readiness
  is left out because that record is a snapshot.
- [ ] Deferred: report readiness and a short status message from inside the
  guest. Readiness flows through the supervisor and worker observation
  pipeline; probes already cover it, and a guest-written ledger can carry
  status.

## 3. Children

The agent-swarm feature: a sandbox starts and manages other sandboxes.

- [x] Budgets: a declaration grants a guest the right to spawn, with limits on
  concurrent children, total CPU and memory, allowed images or templates, and
  egress no wider than its own. Enforced by the controller in the same
  transaction that accepts a child. `children = { max, cpu, memory, images }`;
  children are workloads linked to the parent instance, and cannot publish,
  mount, join private networks, take secrets, autoscale, or start children.
- [x] Spawn, inspect, exec, logs, wait, and stop for children through the
  socket, reusing runs, jobs, warm pools, and request IDs. Spawn, list,
  inspect, wait (long poll for a job's result), and remove, through workloads
  and their request IDs.
- [ ] Deferred: exec and logs for children through the socket. Both stream
  from the child's worker; children report results through ledgers instead.
- [x] Lifetime: stopping or removing a parent stops its children; an uncertain
  parent makes its children uncertain rather than orphaned; children are listed
  with their parent. The leader removes children of parents that stopped,
  finished, or were removed; a parent whose outcome is unknown keeps them.
- [x] Children may be given bindings to their parent's ledgers, so results flow
  back without any network path between them. Never with more access than
  the parent has.
- [x] Children placed on other workers work the same way: the parent's host
  relays to the controller, and the child's host serves the child. A parent
  on an enrolled worker gets cluster-placed children.

## 4. Python client

- [x] Replace `cell_ledger.py` with one standard-library-only `cell.py`
  covering self, ledgers, and children, with typed errors.
- [x] Rewrite the swarm example so the coordinator spawns its workers itself,
  and extend `just test-ledgers` (renamed for the guest protocol) to run it in
  real VMs locally and on an enrolled worker. `just test-guest-protocol` passes both
  ways.

## 5. Later

- [ ] Deferred: peer channels, streams or publish/subscribe between sandboxes
  over Cell's libp2p network, scoped by declaration, without exposing host
  peer keys.
- [ ] Deferred: brokered secrets and egress credentials through the same
  protocol, replacing the separate broker URL.

## Agent swarm evaluation (2026-10-30)

`just test-crawler-swarm` runs `examples/crawler`: a coordinator sandbox starts
headless-Chromium crawlers as its children, which load real public sites and
report through ledgers. Release build, one host: 4 crawlers load 8 sites in
9 s end to end (import 18 s for a 344 MB image); 8 crawlers load 24 pages in
25 s; with one busy crawler's VM killed, 24 pages finish in 26 s.

- [x] Images over 512 MiB could not be prepared: the builder's input disk had
  16 MiB of ext4 headroom, and the source, work, and output limits were all
  512 MiB. Builder disks now size from the archive; sources may be 4 GiB and
  prepared filesystems 8 GiB.
- [x] Preparation spent 23 s unpacking in a 1-vCPU, 256 MiB builder. The
  builder now has 2 vCPUs and 1 GiB; a 344 MB image prepares in 18 s instead
  of 38 s.
- [x] A sandbox's 65th local socket call failed with a connection reset: the
  gateway kept connections alive, a guest's close never reached the host
  through the VMM's vsock, and every connection held a guest slot (64 per VM)
  and a host slot (256) forever. The gateway now serves one request per
  connection, with a header deadline. `test-guest-protocol` makes 150 calls.
- [x] A crawler whose VM died lost the task it had won. With
  `restart = "unless-stopped"`, a child restarts as the same replica after an
  unknown outcome and redoes its own tasks; `on-failure` deliberately does not
  retry an unknown outcome. The Python client takes `restart`.
- [ ] Deferred: faster cold starts for burst swarms. Doubling crawlers barely
  shortens a short swarm, because each child boots a VM and a browser; warm
  pools for children would help.

## Done when

- One versioned protocol serves every sandbox, with ledgers moved onto it.
- A Python program in a sandbox can read its identity, append to ledgers, and
  spawn and manage bounded children, locally and on enrolled workers.
- A coordinator sandbox runs the swarm example end to end by itself.
- `just test` and `just lint` pass.
