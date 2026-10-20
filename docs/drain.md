# Drain an enrolled worker

Draining disables new placement on a worker and moves stateless cluster services
through their ordinary rollout policy. The controller retains the drain request
through restarts. Worker connectivity and scheduling policy are separate.

```sh
cell cluster nodes
cell cluster drain NODE_ID --timeout-seconds 300 --detach --json
cell cluster drain-status NODE_ID
cell cluster resume NODE_ID
```

Omit `--detach` to wait for completion. The command returns a nonzero status when
operator action is needed or its deadline has elapsed. `--json` returns the
current policy and blockers. Node listings show scheduling as disabled while a
drain remains selected, including after it completes. Only `resume` re-enables
placement.

The CLI prints the request UUID. Reuse `--request-id UUID` after a lost response.
Replaying an old drain cannot undo a later resume. Replaying an old resume
cannot undo a later drain. Such replies show the current policy and report that
the request was superseded.

## Service replacement

A service is eligible when it uses cluster placement and has no local volume
mounts. A manually stopped service remains stopped. The controller selects the
same immutable revision on another eligible worker and keeps the workload's
desired count and configuration generation. It makes at most one replacement
at a time per service.

Replacement uses the service's update strategy, readiness checks, traffic drain
timeout, and termination proof. A rolling update preserves the healthy instance
while another worker lacks capacity. Stable ingress keeps its existing listener
and publisher. Captured streams follow the ordinary workload drain contract.
If a candidate fails, that drain request does not launch a stream of retries.
Resolve the failure and issue a new drain request to authorize another attempt.

Existing rollouts finish before node evacuation starts another replacement.
Resuming scheduling does not reverse replacement work already accepted.

## Retained ownership

The drain response lists work that still belongs to the worker:

- Explicit instances, including stopped instances, need operator action.
- Named volumes remain on their owning node, including unmounted volumes.
- Volume-backed services remain pinned to that node.
- Active jobs finish under their existing run policy and retry budget. Completed
  or uncertain runs remain blockers while their instance data is retained.
- Previously accepted explicit acquisitions remain visible until resolved or
  cancelled.

New explicit instances, manual starts, named volumes, and new operator-requested
job runs are refused on a draining worker. Existing request receipts still
replay. Scheduling filters the worker in the same transaction that allocates a
new instance.

The node deadline is an observation deadline, not permission to discard data or
kill jobs. Its range is 1 to 86,400 seconds, with a 300-second default. Expiry
reports `deadline_exceeded` and keeps scheduling disabled. Already accepted
service cleanup continues, but no new evacuation rollout starts after that
deadline. Work is `drained` only when the controller has removal proof for all
retained instances and volumes. Immutable image caches and worker identity are
retained.

Handle volume availability and backups explicitly. Drain does not copy local
storage or turn uncertain job results into retries. Automatic
[stateless replacement after worker loss](failure.md) is a separate policy.
Controller schema 34 preserves the drain policy, replay receipts, and
replacement ownership; earlier controllers refuse upgraded state.
