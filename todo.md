# Local service autoscaling

Local stateless services can add a replica when connection demand stays high,
then drain back to their minimum after demand subsides. The completed local
workflow scales one service between one and two replicas.

Follow the workload-scaling direction in [the original idea](docs/idea.md#separate-workload-scaling-from-machine-provisioning).
The controller owns desired replica counts. Existing reconciliation owns
placement, readiness, resource admission, routing, and termination.

The workspace, tunnel, and session-checkpoint milestones are complete. Keep
these reports as historical evidence:

- [Shared workspaces](.artifacts/workspaces/final-summary.json).
- [Standalone tunnels](.artifacts/tunnels/summary.json).
- [Session checkpoint and resume](.artifacts/checkpoints/summary.json).

## Completed local milestone

The controller now owns opt-in connection policies, durable count decisions,
and operator pause/resume. Timestamped publisher samples identify their current
serving attempts. Inspection explains demand, sample age, thresholds, and waits.

The [completion summary](.artifacts/autoscale/summary.json) maps every checklist
item to implementation and verification evidence. The final native runs cover
scale-up, draining, manual suspension and overrides, stale metrics, daemon
restart, capacity waits, and unresolved rollouts. They use diagnostic execution
with at most two application VMMs. Separate-host and jailed qualification remain
outside this milestone.

Configure a service through `[autoscale]` and use `cell workload autoscale pause`
and `resume` for explicit ownership changes. See the
[local autoscaling guide](docs/workloads.md#autoscale-a-local-service) for the
policy fields, commands, and exact reapply behavior.

## Keep development within this machine's limits

Use one standalone daemon and one stateless service with managed TCP
publications. Reuse prepared images and start with 256 MiB guests and small
private disks. Set the demonstration policy to a minimum of one replica and a
maximum of two.

Keep the existing ceiling of three VMM processes, including builders,
replacement candidates, and VMs still stopping. Run image preparation before
the scaling workflow. Preserve at least 20 GiB of free disk space and retain
unrelated artifacts.

Use four Cargo jobs inside `nix develop`. Run Python tools through `uv`.
Keep verification focused on the feature and the normal project checks.

## 1. Define policy ownership and operator control

Extend the existing service declaration and controller state. Run the first
scaler inside the daemon's control loop. Give each enabled service one durable
policy owner.

- [x] Add an opt-in policy with minimum and maximum replicas, upper and lower connection thresholds, observation windows, and a cooldown.
- [x] Validate bounds against existing service limits. Require a minimum of at least one, a lower threshold below the upper threshold, and finite positive timing values.
- [x] Initially support standalone stateless services with managed publications. Reject finite jobs, standalone instances, cluster placement, and attachments that cannot safely support multiple replicas.
- [x] Make a fresh manual `cell scale` operation pause autoscaling atomically with the count change, including a manual count of zero.
- [x] Add explicit pause and resume operations. Make deployment reapply, policy replacement, rollback, and declaration removal preserve a clear owner for the desired count.
- [x] Preserve manual instance suspension. Autoscaling must not replace a manually stopped replica merely to undo the operator's action.

A replayed historical manual request must return its original receipt without
pausing a policy that the operator subsequently resumed. A paused policy keeps
its configuration but makes no automatic count changes.

## 2. Turn publication counts into a usable demand signal

Start with active TCP connections through service-owned publications.
[Publications::connections](cell/src/network.rs) already tracks connections by
attempt, and [the publisher](cell/src/publication.rs) records those counts.
Expose enough ownership and freshness information for a scaling decision.

- [x] Bind samples to the workload, publisher identity, route generation, and current replica attempts. Record sample time and completeness.
- [x] Aggregate connections across the service's managed listeners and calculate demand per ready serving replica.
- [x] Report connections on draining attempts separately. Exclude stale attempts and avoid counting the same connection twice.
- [x] Distinguish a fresh complete sample with zero connections from a missing, stale, partial, or failed sample.
- [x] Keep the desired count unchanged when the required metrics are unavailable or no eligible replica is ready.

Connection counts measure open TCP connections. Idle keep-alive connections
and WebSockets count too. Do not label the metric as request rate, queue depth,
CPU utilization, or application throughput. Direct instance attachments and
other traffic that bypasses the managed publication are outside this signal.

## 3. Reconcile bounded scaling decisions

Reuse the existing controller scaling operation and
[service scaling behavior](docs/workloads.md#scale-a-service). Keep automatic
and operator-originated decisions distinct so automatic changes do not pause
their own policy.

- [x] Scale up by one replica when demand stays above the upper threshold for the configured observation window.
- [x] Scale down by one only after demand stays below the lower threshold for the longer scale-down window.
- [x] Enforce policy bounds and cooldowns. Hold further decisions while replicas are starting, admission is blocked, a rollout is unresolved, or a previous scale-down is draining.
- [x] Give each automatic decision a durable idempotency identity. Record its sampled demand, prior count, target count, policy generation, and reason.
- [x] Accept the decision only if the policy and workload generations still match. Discard proposals superseded by manual changes, updates, pause, or removal.
- [x] Keep existing resource admission authoritative. Capacity pressure must leave useful pending intent without repeatedly allocating attempts or changing the desired count.
- [x] Reuse readiness-gated routing for scale-up and withdrawal acknowledgement, connection draining, deadlines, and termination proof for scale-down.
- [x] Recover accepted decisions after daemon restart. Require fresh observations before a new decision, and preserve or conservatively restart cooldown and stabilization windows.

Treat scaling between one and two replicas as the first complete workflow. The policy can use
the existing replica limit, but this milestone does not require a large local
replica count or a new placement system.

## 4. Explain and control the policy through the CLI

Configure the policy through the service declaration and provide explicit
CLI and API operations to pause and resume it. Extend existing workload
inspection and JSON output.

- [x] Show whether the policy is enabled, active, paused, or blocked, alongside its configured bounds and thresholds.
- [x] Show observed connection demand, eligible ready replicas, sample freshness, desired count, and actual replica progress.
- [x] Report the last decision and explain waits for a threshold, observation window, cooldown, readiness, rollout, drain, or capacity.
- [x] Make policy mutations and pause and resume requests idempotent. Reject conflicting reuse of a request identity and preserve the target across name reuse.
- [x] Keep ordinary `cell scale` behavior available when no policy is enabled. Leave template revisions and pinned image selection unchanged by automatic count changes.

Keep inspection bounded. Store the last useful decision and recovery state
without introducing an unbounded metrics history or a separate monitoring
platform.

## 5. Deliver one useful local workflow

Use a small application that holds connections long enough to create
controlled demand. Drive it through the managed service publication.

- [x] Start at one ready replica, sustain enough connections to trigger scale-up, and show that the second replica becomes ready and receives new connections.
- [x] Close the extra connections, wait through stabilization, and show that Cell drains back to one without interrupting a connection that finishes within the drain deadline.
- [x] Show that stale or unavailable samples hold the desired count, while a fresh zero sample can eventually permit scale-down.
- [x] Manually scale or pause the policy under load. Show that the automatic loop respects the operator's action until explicit resume.
- [x] Restart the daemon around an accepted decision and confirm recovery without duplicate replicas or stale decisions overriding newer intent.
- [x] Show that capacity pressure and an unresolved rollout produce an inspectable wait while the healthy serving replica remains available.
- [x] Follow [RUST_STYLE_GUIDE.md](RUST_STYLE_GUIDE.md) and run the applicable normal checks from [justfile](justfile).
- [x] Record the completed workflow, source identity, remaining limits, process cleanup, and disk usage in a small milestone summary.

Focus on delivering this feature. Avoid a separate large qualification project,
high-concurrency target, or long soak.

## Keep later work separate

Add application-reported queue depth and queue age after the connection-based
policy is useful. Those signals can later support agent workers and job-group
concurrency without pretending that open connections describe every workload.

Defer automatic scale-to-zero, request buffering and wake-up, machine
provisioning, multi-host autoscaling, CPU and memory metrics, generic metrics
adapters, prepared-capacity pools, and a separately deployed `cell scaler` role.
Checkpoint-based idle suspension and resume need a separate policy for session
ownership and incoming work.

Prepared-environment cloning and startup acceleration remain possible next
features. Keep clone identity and credentials separate from resuming an
existing session. Defer checkpoint integration, additional runtimes and
architectures, replicated storage, controller HA, libp2p, hosted relay
management, packaging, and distribution from this local development milestone.
