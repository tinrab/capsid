# Queue-driven scale-to-zero and automatic wake-up

Let a local queue service release every worker VM when idle, then wake when new
work arrives. Keep the application coordinator running on the host so it can
report demand while the service has no workers.

Demonstrate two batches with worker counts of zero, one, two, one, zero, and one.
Use the existing service controller and queue protocol throughout.

## Completed local milestone

The [completion summary](.artifacts/queue-scale-zero/summary.json) records
evidence for all 35 acceptance criteria. The normal and fault workflows pass
40 checks, with another 35 checks for template jobs and standalone templates.
All runs use diagnostic unjailed VMs and peak at two actual live VMMs.
These results qualify local application behavior. Jailer containment and
multi-host operation remain outside this milestone.

Build on the [workload model](docs/idea.md#four-main-user-facing-concepts),
[workload scaling](docs/idea.md#separate-workload-scaling-from-machine-provisioning),
and [application queue protocol](docs/workloads.md#autoscale-application-queue-workers).
Keep task delivery, results, retries, and external side effects in the application.

## Stay within this dev machine's limits

Use one daemon, a prepared Python filesystem template, and a host-side queue
coordinator. Remove the preparation sandbox before starting service workers.
Use 512 MiB guests and 128 MiB private disks matching the template.

Keep the service between zero and two replicas. Allow at most three actual live
VMM processes across the workflow, including builders, replacements, and VMs
still stopping. Wait for termination before reusing capacity. Serialize operations
that would exceed this limit.

Preserve at least 20 GiB of free disk space and retain unrelated artifacts.
Keep replica disks under worker admission and templates under the storage budget.
Use four Cargo jobs inside `nix develop` and run Python tools through `uv`.

## 1. Make automatic zero an explicit queue policy

- [x] Accept `min_replicas = 0` for local queue services through declarations, authenticated APIs, and the CLI. Preserve the default minimum of one, replica bounds, and initial-count validation.
- [x] Support ordinary image sources and saved filesystem templates through the existing service lifecycle. Leave finite jobs, cluster placement, and exclusive storage outside automatic scaling.
- [x] Reject a zero minimum for connection-based policies with an actionable input error. Preserve their current scaling behavior.
- [x] Distinguish automatic sleep from manual scale-to-zero and pause. Require explicit resume after a manual override and preserve reporter-generation rules.

## 2. Observe demand without a worker VM

The application coordinator owns reporter authority. Each worker report still
identifies the current instance and execution attempt.

- [x] Allow reporter registration, inspection, and fresh demand reports at zero replicas. Accept an empty worker list when active tasks are zero.
- [x] Require complete coverage of eligible workers as replicas start or retire. Reject inconsistent activity, stale attempts, conflicting sequences, and reordered reports.
- [x] Hold the current intent when reports are missing, expired, incomplete, or from an earlier daemon or reporter. An identical retry must not refresh receipt time.
- [x] Keep queued demand independent of worker lifetime. Require fresh observations after daemon restart before accepting another scaling decision.

## 3. Retire the final worker through the idle handshake

Collect task results before acknowledging idle retirement. Retirement removes
the replica's disk, and the next activation creates a fresh disk.

- [x] Stop the selected worker from claiming tasks. Require an acknowledgement that its exact attempt holds no work before committing the final scale-down.
- [x] Require a fresh, complete report showing that demand permits zero. Preserve busy workers when the queue is empty but tasks remain active.
- [x] Cancel quiescence when new demand arrives through the existing cancellation handshake. Keep the claim barrier until cancellation is acknowledged or retirement completes.
- [x] Recover the same retirement identity after daemon restart. Reject stale acknowledgements after attempt replacement, policy changes, or operation completion.
- [x] Confirm VMM termination and disk cleanup before reporting the service asleep or releasing its resource reservations.

## 4. Activate through durable service reconciliation

Reuse observation windows and cooldowns. Keep image acquisition deferred for a
never-started image revision, then retain its resolved source for later wakes.
Template revisions pin their source when the declaration is accepted.

- [x] Activate one replica when fresh authoritative reports show queued work. Use the existing queue policy and maximum count for subsequent scale-out.
- [x] Commit the decision and stable launch identity before creating a VM. Coalesce repeated reports and recover the accepted launch after a lost response or daemon restart.
- [x] Leave activation pending when worker capacity is unavailable. Avoid duplicate instances and execution attempts consumed by capacity waits.
- [x] Use the accepted revision's immutable source and effective configuration. Retain image and template references while asleep, waking, or waiting for capacity.
- [x] Let accepted services wake after template deletion intent and cache pruning. Reject new consumers of a deleting template and retain historical rollback references.
- [x] Preserve queued work when demand arrives during final termination. Finish cleanup before starting a fresh attempt, and respect the actual VMM ceiling.

## 5. Preserve operator control and show actual progress

Use existing workload and autoscale commands. Derive lifecycle inspection from
durable intent, replica state, and cleanup rather than adding another controller.

- [x] Distinguish asleep, waking, capacity waits, demand waits, final retirement, and operator pause. Do not equate a desired count of zero with completed cleanup.
- [x] Expose report freshness, the accepted decision, launch identity, pinned source, and actionable blocked reasons through inspection and JSON output.
- [x] Preserve manual scale, pause, resume, update, rollback, and removal at zero and during activation. Fence reports after removal and prevent automatic demand from overriding manual zero.
- [x] Let an update accepted while asleep select the next activation's revision. Preserve the desired count and existing policy ownership rules.
- [x] Retain publication listeners at zero with the existing no-ready-target behavior. Incoming connections must not wake workers or buffer requests.
- [x] Update applicable capability and persisted-format versions. Keep secrets out of inspection and captured templates, and keep reporter authority with the coordinator.

## 6. Demonstrate two useful batches locally

Reuse the prepared Python worker and coordinator from the service milestone.
Use short tasks with identifiable results and an optimized host binary.

- [x] Deploy a template service with zero initial replicas, minimum zero, and maximum two. Register and report demand without an application VMM.
- [x] Submit a batch that activates one worker and scales to two. Collect distinct results from both workers using the prepared dependency without installation.
- [x] Keep a task active after the queue empties. Collect every result before acknowledging the final idle worker.
- [x] Confirm zero actual worker VMMs between batches. Wake a fresh replica from the same immutable source and record the full zero, one, two, one, zero, one sequence.
- [x] Restart the daemon during accepted activation or final retirement. Recover the original decision and operation identities without duplicate task execution.
- [x] Exercise a capacity wait, demand during retirement, and stale reports without losing queued work or creating extra launches. Show that manual zero requires explicit resume.
- [x] Request template deletion while asleep, prune unused images, and wake from the retained source. Release the source after workload removal and confirmed cleanup.

Measure demand-to-readiness and demand-to-first-result for wake-up. Record actual
process counts alongside desired replicas. Label diagnostic unjailed runs as local
application evidence without claiming jailer containment.

## 7. Review the final source and record completion

Follow [RUST_STYLE_GUIDE.md](RUST_STYLE_GUIDE.md) and use the
[justfile recipes](justfile). Keep verification focused on this feature and the
normal project checks.

- [x] Build the final host binaries and any changed guest assets. Run `just lint`, `just verify`, and `just test-queue-scale-zero` with the required normal and fault cases.
- [x] Write `.artifacts/queue-scale-zero/summary.json` with source, binary, and guest-asset identities. Include task results, transitions, wake-up timings, retained references, peak actual VMM count, cleanup, free disk space, and evidence for each acceptance criterion.
- [x] Verify shared image-service, template-job, and standalone-template behavior. Preserve earlier reports and store all new results under `.artifacts/queue-scale-zero/`.

Retain the [template-service summary](.artifacts/template-services/summary.json),
[service workflow](.artifacts/template-services/final-normal-5/report.json),
[template-job report](.artifacts/template-services/job-regression/report.json),
and [standalone-template report](.artifacts/template-services/standalone-regression/report.json)
unchanged. Mark this checklist complete only after reviewing the final evidence.

## Defer to later milestones

- HTTP request buffering, connection-triggered activation, and public wake-up gateways.
- Automatic session checkpointing, stateful hibernation, and restoration of retired worker disks.
- Warm sandbox pools, worker leasing, and cross-job process reuse.
- Memory-snapshot templates, live forks, startup acceleration, and private-disk resizing.
- Remote template distribution, multi-host scheduling, registries, and packaging.
- Cloning shared workspaces, named volumes, private-network membership, or external application state.
- New queue adapters, workflow engines, generic task protocols, and exactly-once external effects.
- Browser-agent swarms, new runtimes, replicated storage, controller HA, libp2p, and large concurrency targets.
