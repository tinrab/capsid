# Queue-driven worker autoscaling

Extend Cell's local service autoscaler to run background workers from reported
queue demand. Start with one worker, add a second when work accumulates, and
return to one after a worker finishes its task. Preserve work in progress even
when the queue is empty.

This follows the [workload-scaling plan](docs/idea.md#separate-workload-scaling-from-machine-provisioning)
and supports agent workloads that distribute tasks among isolated workers.
Keep the first implementation to one queue and one local worker service.

The local milestone is complete. The [completion summary](.artifacts/queue-autoscale/summary.json)
maps all 38 items to implementation and verification evidence. The local VM
runs use diagnostic execution on this host.

## Reuse the existing service controller

[Connection autoscaling](docs/workloads.md#autoscale-a-local-service) already
provides policy ownership, observation windows, cooldowns, durable decisions,
operator overrides, and restart recovery. Extend those contracts and reuse
ordinary readiness, placement, resource admission, and termination handling.

Finite job groups already dispatch queued jobs up to their concurrency limit.
This milestone covers long-lived services that consume an application queue.

Keep the completed milestone reports as historical evidence:

- [Connection autoscaling](.artifacts/autoscale/summary.json).
- [Shared workspaces](.artifacts/workspaces/final-summary.json).
- [Standalone tunnels](.artifacts/tunnels/summary.json).
- [Session checkpoint and resume](.artifacts/checkpoints/summary.json).

## Fit the workflow to this dev machine

Use one standalone daemon, a small host-side queue coordinator, and one or two
worker VMs. Start with one active task per worker, 256 MiB guests, and small
private disks. Prepare images before running the workflow.

Keep at most three VMM processes alive, including builders, rollout candidates,
and VMs still stopping. Preserve at least 20 GiB of free disk space and retain
unrelated artifacts. Use four Cargo jobs inside `nix develop` and run Python
tools through `uv`.

Use an application fixture as the coordinator. It can dispatch tasks through
existing authorized instance attachments. Keep queue storage, task delivery,
retries, and application side effects under the application's ownership.

## 1. Define queue policy and reporter ownership

Choose one demand source per service, either managed TCP connections or an
application queue. Keep their units and retirement rules explicit.

- [x] Add an opt-in queue policy with replica bounds, work capacity per replica, observation windows, a cooldown, report expiry, and an idle-wait deadline.
- [x] Validate replica bounds and positive, bounded capacities and durations. Use a minimum of one and a maximum of two in the local workflow.
- [x] Support local worker services without requiring a published application port. Retain existing restrictions on storage that cannot support multiple replicas.
- [x] Register one authoritative reporter per queue policy through authenticated management operations. Support explicit replacement and revocation.
- [x] Bind reporter authority to the immutable workload ID, policy generation, and reporter epoch. Preserve operation identities across retries and workload name reuse.
- [x] Preserve manual scale, pause, resume, instance suspension, deployment, rollback, and removal ownership rules. Reject decisions superseded by an operator or policy change.

## 2. Accept fresh, complete demand reports

Report queue-wide demand once. Define queued tasks as waiting work and active
tasks as claimed work, with no overlap between those counts.

- [x] Accept queued count, active count, and oldest waiting task age. Validate values and consistency before accepting a report.
- [x] Record reporter identity, epoch, sequence, and controller receipt time. Deduplicate identical retries and reject conflicting retries, reordered reports, and stale authority.
- [x] Distinguish a fresh empty queue from missing, expired, incomplete, or failed reporting. Hold the desired count when required observations are unavailable.
- [x] Require fresh observations after reporter replacement or daemon restart. Restart observation windows conservatively.
- [x] Bind worker activity to the current instance and execution attempt. Exclude stale attempts from available capacity.
- [x] Keep bounded inspection state for the last useful report and decision. Use oldest-task age for inspection initially.

## 3. Scale up from queued and active work

Calculate demand as `ceil((queued + active) / capacity_per_replica)`, then
clamp the result to the policy bounds. An empty queue with two busy workers
still represents demand for two workers when each handles one task.

- [x] Change the desired count by at most one replica after the observation window. Apply the existing cooldown behavior.
- [x] Hold further decisions while startup, admission, rollout, or a previous retirement remains unresolved.
- [x] Record each accepted decision with its request ID, policy and workload generations, source report, previous count, target count, and reason.
- [x] Reuse pinned images, readiness, and resource admission. Leave capacity-blocked intent pending without repeatedly allocating execution attempts.
- [x] Recover an accepted scale-up after daemon restart with the same operation identity and replica ownership.

## 4. Retire the worker that acknowledged idle

An activity count of zero can race with a worker claiming another task.
Define a cooperation protocol that stops new claims before the selected
worker acknowledges idle. Use authenticated management paths for control and
acknowledgement.

- [x] Select a specific current worker attempt and persist a retirement operation before requesting quiescence.
- [x] Require idle acknowledgement to mean that the worker holds no application work and cannot claim more until cancellation or termination.
- [x] Bind control messages and acknowledgements to the retirement ID, workload and policy generations, instance, and attempt. Reject delayed acknowledgements from earlier operations or attempts.
- [x] Decrement the desired count and retire that acknowledged worker atomically. Prevent ordinary replica selection from substituting a different, busy worker.
- [x] Retain resource ownership until actual termination is proven. Keep application completion separate from TCP connection draining.
- [x] Bound the idle wait. On timeout or lost acknowledgement, preserve the worker, expose the uncertain state, and support fenced cancellation or retry.
- [x] Recover the existing handshake after daemon restart before selecting another worker or allowing task claims to resume.
- [x] Resolve pending retirement explicitly when an operator pauses, scales, updates, rolls back, or removes the service. Keep automatic idle retirement distinct from operator-requested termination.

## 5. Expose reporting and control through the CLI

Keep policy configuration in the service declaration. Extend workload
inspection and add a small reporting interface usable by the coordinator.

- [x] Add authenticated API and CLI operations for reporter ownership, reports, worker control, and acknowledgements. Provide JSON output and stable request IDs for mutations.
- [x] Show the demand source, reporter epoch, sequence, report age, queued and active counts, and oldest waiting task age.
- [x] Show desired and ready replicas, policy ownership, the last decision, and waits for reports, observation windows, cooldown, capacity, readiness, or rollout.
- [x] Show the selected retirement attempt, quiescence, acknowledgement, timeout, cancellation, and recovery state.
- [x] Keep task payloads and credentials out of inspection and logs. Preserve the existing connection-policy workflow.

## 6. Complete one local worker workflow

Use short, controlled tasks so the result demonstrates useful processing
within the machine's limits. Keep verification focused on this feature and
the normal project checks.

- [x] Submit a batch to one ready worker and show a second worker processing queued tasks after scale-up.
- [x] Empty the queue while both workers remain busy. Confirm that neither active attempt is automatically stopped.
- [x] Finish one worker's task, quiesce and acknowledge that worker, then return to one replica while the other worker continues its task.
- [x] Demonstrate stale, missing, reordered, and conflicting reports producing an inspectable hold or rejection.
- [x] Demonstrate operator overrides, a capacity wait, and an idle-acknowledgement timeout without interrupting useful work.
- [x] Restart the daemon around accepted scale-up and pending retirement. Recover the same operations without duplicate replicas or stopping a busy replacement.
- [x] Follow [RUST_STYLE_GUIDE.md](RUST_STYLE_GUIDE.md) and run applicable checks through [justfile](justfile).
- [x] Record task completion, source and binary identities, limitations, process cleanup, and disk usage in a small milestone summary.

State the fixture's task delivery and retry semantics. Do not claim
exactly-once effects for arbitrary external work.

## Defer broader scaling and infrastructure

Leave these features for later milestones:

- Finite job-group autoscaling, multiple reporters, queue-service adapters, and generic metric expressions.
- Scale-to-zero, request buffering, wake-up, prepared-capacity pools, and automatic idle-session checkpointing.
- CPU and memory demand metrics, a separate scaler process, machine provisioning, and multi-host queue scaling.
- Prepared-environment cloning and startup acceleration. Measure the complete startup path before choosing a mechanism, and keep clone identity separate from session resume.
- Full browser-agent swarms, additional runtimes and architectures, replicated storage, controller HA, and libp2p.
- Hosted relay management, packaging, distribution, large concurrency targets, and long qualification runs.
