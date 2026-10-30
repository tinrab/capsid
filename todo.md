# Next batch: reliable agent trees on a cluster

Agent trees now run end to end. A sandbox calls model APIs through brokers with
keys it never holds, starts bounded and nested children, follows their live
output, and runs commands in them, locally and on enrolled workers. The last
two evaluations, the crawler swarm and the brokered agent tree, left three gaps
that matter for real use:

- A crash on a worker is not recovered. Children of a sandbox on a worker
  inherit cluster placement, where `restart` is refused. The agent example runs
  without restart; the crawler's killed-worker test passes only locally.
- Ledger calls are slow under load. With eight Chromium crawlers on a 20-core
  host, each append or read takes 0.4 to 0.5 s while the store write takes
  4 ms. The cause is unknown.
- Nothing has run against a real model API, only a fake streaming upstream.

This batch closes them, then finishes smaller follow-ups the last batch
deferred.

## Ground rules

- Guarantees stay: identity attached by the host, budgets enforced where a
  child is accepted, request IDs for every mutation, children never exceeding
  their parent, secret values never entering a guest, log, ledger, or the
  replicated controller log.
- A restart never runs two executions of one replica at once, and never
  retries an unknown outcome under `on-failure`. Termination proof comes from
  the worker that ran the attempt.
- Measure before changing performance, with the numbers recorded here.
- Keep `just test` and `just lint` green; every guarantee gets a host test.
  These pass at the end: `just test-guest-protocol` (local and `--enrolled`),
  `just test-restricted-network --vm --broker` (also `--brokered`, and
  `--agents` local and `--enrolled`), and `just test-crawler-swarm` (local, and
  `--kill-worker`).

## 1. Automatic restart on enrolled workers

- [x] Design note: "Enrolled workers" in `docs/restart-design.md`, and a
  paragraph in `docs/restart.md`. Proof is the worker's reported ownership
  record with cleanup done; an unreachable worker never proves termination,
  so its plans wait (failover moves services, restart never does); a new
  leader rebases a plan's delay once onto its own boot clock.
- [x] `restart` is accepted with cluster placement and for remote runs; the
  refusals in `workload::Spec::validate` and the remote run checks are gone.
- [x] The leader's restart reconciler handles remote instances: termination
  from the worker's report, then the instance's own worker must be available,
  not draining or failed, and have room (`placement::admit_restart`), all
  checked again in the start transaction. It waits with the reason otherwise.
- [x] Found and fixed: a worker refused a new attempt after a killed VM,
  because its record of the old attempt said `unknown`, not stopped. With
  termination confirmed, an unknown outcome is now accepted; the controller
  retries one only under `unless-stopped`.
- [x] Stop, removal, and orphan reaping suspend remote restarts through the
  same start transaction checks as locally.
- [x] Host tests: a remote restart needs the worker's termination proof, its
  own worker as a candidate, and replays once; a worker accepts an unknown
  outcome's successor only with confirmed termination.
- [x] Real VMs: `test-crawler-swarm --enrolled --kill-worker` kills a crawler
  on the worker; it restarts and all 24 pages finish (23 s). The agent tree
  kills an answerer's VM as soon as it runs, locally and enrolled; the planner
  finishes only because it restarts. `agents.py` uses `unless-stopped` again.

## 2. Ledger and guest call latency under load

- [x] Measured with temporary counters in the state actor during the
  eight-crawler swarm: in a loaded 5 s window it handled 262 messages and ran
  262 reconciliation passes, spending 4.6 s in reconciliation (about 17 ms per
  pass) and 0.4 s on messages. It reconciled after every message, so each
  guest call waited behind a pass.
- [x] Fix: the actor reconciles at most every 50 ms (its idle cadence) and
  handles messages in between.
- [x] Result under the eight-crawler load: a guest claim append or read takes
  5 to 6 ms at the median (p90 23 to 26 ms, max 71 ms), was about 450 ms. The
  24-page swarm takes 12.0 to 12.5 s, was 24 to 38 s. Target met.
- [ ] Deferred: per-ledger wakes, pooled gateway connections, and serving
  reads outside the actor. None matters at these numbers.

## 3. A real model API

- [x] `examples/ledgers/anthropic.sh` stores the key from stdin and publishes
  an Anthropic route and the `agents` policy; `examples/ledgers/agents.toml`
  deploys the planner (`MODEL` selects the model).
- [x] `agents.py` uses the official `anthropic` SDK with `base_url` set to the
  broker and a placeholder key. The fake upstream now speaks Anthropic's
  streaming events and requires `anthropic-version`.
- [x] Found and fixed before any real call: the broker forwarded only
  `Accept`, `Content-Type`, and `Content-Length`, so Anthropic would reject
  every request without `anthropic-version`. Routes now list
  `request_headers` and `response_headers` to pass, validated so they can
  never carry credentials, cookies, routing, or framing.
- [x] Checked by reading the broker: request bodies have no size limit beyond
  the byte allowance (16 KiB was the fake upstream's); the idle timeout counts
  bytes flowing, and Anthropic's stream sends pings; `429` passes through with
  `Retry-After`, and the route can add `x-should-retry` and rate-limit headers;
  `Accept-Encoding` is not forwarded, so replies come uncompressed.
- [ ] Deferred: the real run needs an operator's API key
  (`./anthropic.sh < key`, then `cell deploy agents.toml --egress-policy
  brokered:agents`). Record time to first token and what broke when run.

## 4. Follow-ups from the last batch

- [ ] Deferred: tree-wide spend caps. Each attempt gets the policy's limits, so
  a tree spends at most those times its children budget; carving needs
  allowances shared across grants. Do it when one cap must cover a tree.
- [ ] Deferred: stdin for child commands. The guest agent's bounded exec has
  no input channel; only streaming sessions do. Pass data in `argv` or a file
  until a workload needs more.
- [x] Inspecting broker usage: `cell egress status INSTANCE` covers it, now
  documented.
- [x] Documentation: brokered egress in `docs/networking.md`, and the guest
  socket's routes in the new `docs/guest.md`.

## Later

- [ ] Real model API run, when a key is available (section 3).
- [ ] Peer channels between sandboxes, if ledgers prove too slow or small for
  agent-to-agent traffic.
- [ ] Warm children, if agent workloads turn out to be many short children.
- [ ] Stateful replicated services: per-replica volumes and stable peer
  addresses.
- [ ] Guest-reported readiness and status through the socket.

## Done when

- [x] A crawler or answerer whose VM dies on an enrolled worker restarts as the
  same replica and finishes its work, with no double execution.
- [x] Guest ledger calls under the eight-crawler load meet the latency target,
  with before and after numbers recorded.
- [ ] The agent tree has run against a real model API: deferred until a key
  is available; the broker and example are ready for it.
- [x] The follow-ups are done or deferred with reasons.
- [x] `just test`, `just lint`, and the acceptance runs in the ground rules
  pass.
