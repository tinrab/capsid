# Next batch: brokered secrets and live attachment for agent trees

The previous batch made agent trees debuggable and nestable: a sandbox starts
bounded children, nests them up to four levels, reads their logs and failure
reasons, and the whole tree ends with its root. Two gaps block real LLM agents:

- An agent calling a model API needs a credential. Today it must arrive as an
  environment value, which the guest can read, leak, and hand to every child.
- A parent cannot watch a running child on an enrolled worker or run a command
  in it. Child logs on enrolled workers appear only after an attempt ends.

Much of the machinery exists. Restricted egress already has broker routes:
fixed-upstream HTTPS routes that add a pinned managed secret as
`Authorization` or `X-API-Key`, with per-attempt limits and usage accounting,
locally and on enrolled workers (`cell egress`, `just test-restricted-network
--broker`). Operator logs and exec already reach running VMs on enrolled
workers through attachment tickets (`cluster::attachments`,
`api::attachments::select`). This batch brings both to the guest protocol and
to children, rather than building new paths.

Correction to the last batch's notes: the operator's `cell logs` and `cell
exec` do work live on enrolled workers. Only the guest's child routes used the
retained-log path (`logs::retained`), which stops at running remote attempts.

## Ground rules

- A secret's value never enters a guest, a ledger, a log, an inspection, or
  the controller's replicated log. Guests see route names and usage only.
- Children never get more than their parent: a child uses no policy, or its
  parent's own pinned policy and therefore the same broker routes.
- Every guest attachment is bound to one child replica's instance and attempt,
  checked in the actor, with network I/O outside it, as operator attachments
  are. A parent never reaches a VM that is not its child.
- Keep `just test` and `just lint` green; every guarantee gets a host test;
  `just test-guest-protocol` passes locally and with `--enrolled`, and
  `just test-restricted-network --broker` still passes.

## 1. Brokered secrets for agents

- [x] Brokers beside public egress. One model: brokers stay in policies, and a
  new egress mode `brokered:UUID:REVISION` (CLI `--egress-policy
  brokered:NAME`) gives public access plus the pinned policy's broker routes.
  The attempt gets the same grant and host gateway as restricted egress, the
  public firewall plus the gateway port, and `CELL_BROKER_URL` without proxy
  settings. Placement needs both public and restricted egress capability.
- [x] Streaming responses. The broker already streams frame by frame with an
  idle timeout; `test-restricted-network --broker` checks the first event
  arrives before the upstream continues, now under `--brokered` too.
- [x] Discovery through the socket: `GET /v1/brokers` lists routes with URL,
  methods, paths, usage, and remaining allowance from the attempt's grant;
  `/v1/self` shows the egress selection. No CA is needed: the guest speaks
  plain HTTP to the gateway on its private link, and TLS ends on the host.
- [x] Children get brokers by using their parent's own pinned policy. A child
  may use none, public (if the parent is public or brokered), or the parent's
  exact policy, never another one. This also closed a hole: a public parent
  could give a child any restricted policy and its credentials.
- [ ] Deferred: carving a child's broker allowance from its parent's. Each
  attempt gets the policy's limits, so a tree spends at most the policy's
  limits times its children budget. Carving needs cross-grant accounting;
  revisit when a real deployment needs a tree-wide spend cap.
- [x] The Python client: `cell.brokers()` and `cell.broker(name)` (base URL
  for an SDK's `base_url`).
- [x] Refusals stay categorized by the gateway's `x-cell-egress-error`
  (`policy_denied`, `quota_exceeded`, `authority_unavailable`,
  `upstream_or_authority_failure`).
- [x] Host tests: child egress narrowing, and broker listing with usage and
  without the credential.

## 2. Live attachment for children

- [x] Live child logs, local and enrolled. The actor selects with the
  operator's `api::select` and replies `Attach`; the local API handler or the
  worker relay route performs the I/O outside the actor (attachment ticket to
  the worker, or the local VM socket). A worker now returns empty output for
  an attempt that has not started, instead of `ENOENT`.
- [x] Follow mode: `logs?wait_millis=` and `Child.follow()`.
- [x] Child exec with a bounded result: `POST /v1/children/{name}/exec`
  (`Child.exec`), `GET .../exec/{request}` (`Child.command`). Guest command
  receipts make a retried request run once; the attempt is pinned, so a query
  after a restart is refused. No stdin yet.
- [x] Attachment capacity: guest attachments share the operator limits (32,
  eight per worker) and are refused as busy when full. No reservation until a
  workload shows contention.
- [x] Host tests: own children only, not-running and stale-attempt refusals.
  `test-guest-protocol` follows a running child and runs a command in it,
  locally and enrolled.

## 3. Evaluate with an agent tree

- [x] `examples/ledgers/agents.py`: a planner calls a model through its broker,
  publishes tasks, starts answerers with its pinned policy, gathers answers
  from a ledger, follows an answerer's live output, and runs a command in it.
  `just test-restricted-network --vm --broker [--enrolled] --agents ARCHIVE`
  runs it against a fake streaming model with a real TLS upstream.
- [x] Results: local 19 s for 6 answers by 3 answerers; first token 0.13 s for
  the planner, 0.29 to 0.39 s for answerers (0.11 to 0.20 s enrolled).
- [x] Found and fixed: idle children made brokered calls 30 times slower.
  Ledger long-polls were 100 ms polls of the controller actor, so three idle
  answerers pushed each controller round trip from 12 ms to 130 ms and a
  model call's first token from 0.10 s to 2.6 to 3.3 s. Reads now wait where
  the ledger lives for an append (a process-wide commit signal, at most 5 s
  per decision), for the local API, the worker relay, and operator reads;
  child inspect and log waits poll every 500 ms. Same first token: 0.15 s.
- [x] Also found: the brokered proxy refused to start beside public egress,
  and brokered guests got proxy settings; both fixed.
- [ ] Deferred: a real API run needs an operator's key as a managed secret.

## Later

- [ ] Automatic restart for cluster-placed instances. Children of a sandbox on
  a worker inherit cluster placement, where `restart` is refused, so the agent
  example runs without it and the crawler example works only locally.
- [ ] Ledger calls under load: with eight Chromium crawlers on a 20-core host,
  each append or read takes 0.4 to 0.5 s while the store write itself takes
  4 ms, with polling or commit waits alike. Find where the daemon queues.
- [ ] Per-ledger wakes: an append wakes every waiting reader in the process.
- [ ] Peer channels between sandboxes, if ledgers prove too slow or small for
  agent-to-agent traffic.
- [ ] Warm children, if agent workloads turn out to be many short children.
- [ ] Stateful replicated services: per-replica volumes and stable peer
  addresses.
- [ ] Guest-reported readiness and status through the socket.

## Done when

- [x] An agent with public egress calls a model API through a broker with a key
  it never sees, streaming the reply, and its children use the same pinned
  routes (not a narrower carved slice; deferred above).
- [x] A parent tails a running child's logs and runs a bounded command in it,
  locally and on an enrolled worker.
- [x] The example agent tree runs locally and enrolled against a fake streaming
  upstream.
- [x] `just test`, `just lint`, `just test-guest-protocol` (local and
  `--enrolled`), and `just test-restricted-network --broker` (also
  `--brokered`) pass.
