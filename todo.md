# Next batch: fast, debuggable agent trees

The guest protocol works end to end: a sandbox reads its identity, uses
ledgers, and starts bounded children that end with it, locally and on enrolled
workers. The crawler swarm (`just test-crawler-swarm`) ran it on real websites
and fixed what it found. Two gaps remain for real agent workloads:

- Children start cold. Each child boots a VM and its application (a browser)
  from scratch, so a short or bursty swarm spends most of its time starting.
  Doubling the crawlers barely shortened a 24-page run.
- Agent trees are hard to debug and only one level deep. A coordinator cannot
  see why a child failed, and a child cannot start its own workers.

This batch makes children start warm, gives parents visibility into them, and
lets trees nest.

## Ground rules

- Guarantees stay as they are: identity attached by the host, budgets enforced
  in the transaction that accepts a child, request IDs for every mutation,
  children never exceeding their parent, children ending with their parent.
- Measure before and after with `just test-crawler-swarm` (release build): time
  from spawn to first report, and total time for 8 and 24 pages.
- Keep `just test` and `just lint` green; every guarantee gets a host test;
  `just test-guest-protocol` and `just test-crawler-swarm` pass locally, and the
  guest protocol also with `--enrolled`.

## 1. Warm children

- [x] Measure first. `test-crawler-swarm` now records each crawler's start
  (release build, 8 crawlers, 24 pages, 21 s): from the coordinator's spawn,
  supervision starts at 0.3 s, files are ready at 0.9 s, the VMM starts at
  1.2 s, the guest agent is ready at 2.1 s, and the worker process runs at
  2.3 s. First reports arrive 2.4 to 8 s after that: the example starts
  Chromium for every page, and the claim protocol serializes losers.
- [ ] Deferred: warm children (pools, templates, or checkpoints). Cell's part
  of a child's start is about 2.3 s of a 21 s swarm; warm VMs would save at
  most that, while the browser per page dominates. Revisit for swarms of very
  short children, or with a checkpoint that keeps the application running.

## 2. Visibility into children

- [x] Child logs through the socket
  (`GET /v1/children/{name}/logs?replica&attempt&serial&offset`), bounded,
  for the current or an earlier attempt of a replica. Local children read the
  attempt's retained files; enrolled children read the controller's completion
  logs once an attempt ends.
- [ ] Deferred: live logs of a running child on an enrolled worker. The
  controller has no live attachment route to worker logs yet (the operator's
  `cell logs` has the same gap); add both together.
- [ ] Deferred: child exec through the socket. It needs the same worker
  attachment route, and the crawler run never needed it: logs and inspection
  explained every failure.
- [x] Failure detail: a child's inspection already carries each replica's
  instance with its observed state (failed stage and reason, exit outcome, or
  unknown), so no new field was needed.
- [x] The Python client (`Child.logs(replica, attempt)`) and crawler example
  use them: the coordinator prints each failed, stopped, or restarted crawler
  once with the ended attempt's output. `--kill-worker` shows the restart.

## 3. Nested trees

- [x] A child may declare its own `children` budget. Its own resources and its
  budget both count against the parent's budget; its budget images must be a
  subset of the parent's, and egress and ledger access never widen.
- [x] Removal and orphan cleanup cover every level: a child whose parent ended
  is reaped, so removing a root removes the tree level by level.
- [x] A depth limit of four levels below the operator's sandbox, refused with
  `permission_denied`.
- [x] A two-level example: `crawler.py coordinate-tree` starts team leads,
  each starting its own crawlers; `just test-crawler-swarm --leads 2
  --workers 3` crawled all 8 sites in 17 s and waited for every lead and
  crawler to be removed. Crawlers ran 4.3 to 4.7 s after the coordinator's
  spawn, about 2.2 s later than in a flat tree (one extra VM start).

## 4. Later

Deferred to the next batch; none of them blocked this one.

- [ ] Peer channels: streams or publish/subscribe between sandboxes over Cell's
  libp2p network, scoped by declaration, for chatty or large traffic that
  ledgers carry poorly.
- [ ] Stateful replicated services: per-replica volumes and stable peer
  addresses, so guests can run their own Raft or etcd clusters on Cell.
- [ ] Guest-reported readiness and status, and brokered secrets and egress
  credentials through the guest protocol.

## Done when

- A 24-page crawler swarm spends measurably less time starting children, with
  the numbers recorded. Deferred with the numbers in section 1: Cell's start
  is not where the time goes.
- A coordinator can read a failed child's logs and failure reason through its
  socket, locally and on an enrolled worker (enrolled: once the attempt ends).
- A two-level agent tree runs and is removed as a whole.
- `just test` and `just lint` pass.
