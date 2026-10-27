# Template-backed local services and queue autoscaling

Run a long-lived local service from a saved filesystem template. Reuse that
prepared environment for each replica, scale a Python queue worker from one
to two replicas and back, then update its template and roll back.

Build on the [workload model](docs/idea.md#four-main-user-facing-concepts),
[service updates](docs/updates.md), and [local replica ownership](docs/scaling-design.md).
Keep this milestone on one dev machine.

## Completed local milestone

The [completion summary](.artifacts/template-services/summary.json) records evidence
for all 37 checklist items, including the prepared service workflow and template
job and standalone regressions. The workflow uses diagnostic unjailed VMs.
See the summary for measured resource limits and the exact binary and guest assets.

## Reuse the completed foundations

Standalone templates, template-backed finite jobs, service revisions, and queue
autoscaling already work. Extend those paths instead of adding another launcher
or scaling controller.

Earlier milestone reports use `.artifacts/template-jobs/`,
`.artifacts/templates/`, `.artifacts/queue-autoscale/`, and `.artifacts/autoscale/`.
These local artifacts are absent from this checkout. Preserve any retained copies
and record service integration separately under `.artifacts/template-services/`.

Saved templates contain a prepared filesystem and boot dependencies. Each new
replica cold-boots its own private disk. Keep memory snapshots and startup
acceleration outside this milestone.

## Fit the workflow to this dev machine

Use one daemon and two versions of a small Python worker template. Prepare both
templates before starting the service, then stop or remove their source sandboxes.
Use a host-side queue fixture so the demo needs no coordinator VM.

Use 512 MiB guests and 128 MiB private disks matching the captured templates.
Keep the service between one and two replicas. Allow at most three live VMM
processes in the entire workflow, including builders, management guests,
replacement replicas, and VMs still stopping.

Allow one replacement at a time. Serialize scale changes and updates when their
combined resource use would exceed the limit. Count actual live VMMs rather
than desired replicas, and wait for termination before reusing their capacity.

Preserve at least 20 GiB of free disk space and retain unrelated artifacts.
Keep clone disks under worker admission and templates under the existing storage
budget. Use four Cargo jobs inside `nix develop` and run Python tools through `uv`.

## 1. Accept saved templates in local service declarations

Reuse the source selection introduced for finite jobs. Resolve the saved source
once for each accepted service revision.

- [x] Allow local services to select exactly one image or saved template through existing declarations and authenticated APIs. Keep remote template placement unsupported.
- [x] Pin the immutable template ID, manifest, compatible boot dependencies, and effective configuration when accepting a revision, before any capacity wait.
- [x] Apply the service command, environment, credentials, readiness, and publications through ordinary validation. Keep preparation-only runtime settings out of replicas.
- [x] Enforce the captured private-disk capacity and existing storage restrictions. Return actionable errors for unsupported combinations.
- [x] Preserve the accepted source across request replay, daemon restart, template deletion intent, and template name reuse.

## 2. Launch replicas through the existing service lifecycle

A new replica receives an independent template copy and fresh runtime identities.
An ordinary restart retains that replica's disk under the existing restart rules.

- [x] Reuse durable replica creation, supervision, worker admission, and cleanup. Preserve image-backed services, template jobs, and standalone template runs.
- [x] Give each new replica fresh instance, operation, guest, and management identities. Keep template contents and sibling disks unchanged by replica writes.
- [x] Gate stable service publications on readiness. Keep failed or unready candidates out of routing.
- [x] Keep scale-out and replacement launches queued when capacity is unavailable. Avoid duplicate instances and execution attempts spent on capacity waits.
- [x] Recover accepted revisions, replica launches, and pending cleanup after daemon restart without changing their pinned sources.

## 3. Preserve updates, rollback, and template ownership

Use ordinary revision updates and rollback. A rollback selects the historical
revision's immutable source, even if its original template name now identifies
something else.

- [x] Update between two saved templates through the existing rollout phases. Also support changes between image and template sources under the same service rules.
- [x] Keep the usable revision serving when a candidate fails readiness. Preserve stable publications and the existing connection-drain behavior.
- [x] Roll back from the historical pinned source with fresh replica disks. Keep the current desired replica count and existing manual-override semantics.
- [x] Retain template and image references for desired revisions, serving replicas, pending launches, rollout candidates, retiring instances, and rollback-eligible revisions.
- [x] Reject new declarations that select a template after deletion intent. Let an already accepted revision complete its pending launches and continue its permitted replacements and scaling from the pinned source.
- [x] Show which revisions and instances block template collection. Retain the source while rollback remains available, and release references through ordinary workload removal and confirmed cleanup.
- [x] Preserve ownership through daemon restart and cache pruning. Require termination and disk-ownership proofs before cleanup releases capacity or references.

Extend the existing revision and template reference tracking. Keep historical
revision retention explicit so template deletion cannot silently remove rollback.

## 4. Scale prepared queue workers with the existing policy

Reuse application queue reports, observation windows, cooldowns, and cooperative
idle retirement. Configure the local workflow with a minimum of one replica and
a maximum of two.

- [x] Launch every added worker from the active revision's pinned template. Bind reported activity to its fresh instance and attempt identities. Keep reporter authority in the application coordinator.
- [x] Preserve queued and active demand accounting. Missing, stale, or incomplete reports must hold the current count rather than authorize speculative retirement.
- [x] Quiesce the selected worker before automatic scale-down. Require its acknowledgement that it has stopped claiming tasks and has no active work.
- [x] Match idle acknowledgements to the current worker attempt and retirement operation. Reject stale acknowledgements after restart or replacement.
- [x] Preserve manual scale, update, rollback, and removal behavior for pending autoscale operations. Keep policy pause and resume behavior visible.
- [x] Serialize conflicting rollout and scaling decisions through existing ownership rules. Leave blocked work inspectable until capacity becomes available.

Use the existing application queue protocol. Keep task execution and external
side effects under the application's current delivery guarantees.

## 5. Expose the accepted source and pending work

Complete the operator workflow through existing service, template, and autoscale
commands and their JSON output.

- [x] Show each revision's immutable source and each replica's serving revision. Distinguish the saved filesystem template from the service configuration revision.
- [x] Show readiness failures, capacity waits, rollout progress, queue demand, and pending idle acknowledgement without hiding ordinary service state.
- [x] Preserve stable mutation request IDs and original accepted targets after lost responses. Reject conflicting request reuse.
- [x] Expose template deletion blockers without credentials or application file contents. Update applicable persisted-format and API capability versions with compatibility handling.

## 6. Complete one useful local workflow

Prepare two Python worker templates with a small installed dependency and distinct
version responses. Keep their runtime queue credentials out of the captured disks.
Use short tasks that produce identifiable results.

- [x] Start one worker after removing its preparation sandbox. Show that the worker imports the installed dependency without installation and becomes ready through a stable publication.
- [x] Submit a batch that causes scale-out to two workers. Collect results from both workers and show independent disks and fresh identities.
- [x] Keep an active task running after the queue becomes empty. Return to one worker only after the selected worker quiesces and acknowledges that it is idle.
- [x] Update to the second template one replica at a time. Show the new version through the stable publication, then roll back to the first pinned source.
- [x] Exercise one failed-readiness candidate and preserve the serving revision. Restart the daemon with an accepted operation pending and recover its original identity.
- [x] Request template deletion while a service revision still owns it. Reject new consumers, preserve accepted scaling and rollback, and collect only after all owning workloads and instances release it.
- [x] Replay an accepted request and reuse a template name without changing historical source identities. Preserve required template dependencies through cache pruning.

Keep verification focused on this workflow and the normal project checks.
Reuse existing fixtures and scripts where they already drive the required behavior.

## 7. Close the milestone with current evidence

Follow [RUST_STYLE_GUIDE.md](RUST_STYLE_GUIDE.md) and use [justfile](justfile)
recipes for formatting, linting, builds, and verification.

- [x] Rebuild host binaries and any changed guest assets from the final source. Run `just lint`, `just verify`, and the focused local service workflow.
- [x] Save a completion summary under `.artifacts/template-services/` with source and binary identities, guest assets, replica counts, task results, update and rollback outcomes, template references, cleanup, peak live VMM count, and remaining disk space.
- [x] Preserve any retained reports from earlier milestones, including shared workspaces, tunnels, and session checkpoints. Keep their results separate from this milestone's evidence.

## Defer broader orchestration and acceleration

Leave these features for later milestones:

- Warm sandbox pools, worker leasing, and cross-job process reuse.
- Memory-snapshot templates, live forks, startup acceleration, and private-disk resizing.
- Automatic idle checkpointing, scale-to-zero, request buffering, and wake-up.
- Remote template distribution, multi-host template scheduling, registries, and packaging.
- Cloning shared workspaces, named volumes, private-network membership, or external application state.
- New queue adapters, workflow engines, generic task protocols, and exactly-once external effects.
- Browser-agent swarms, new runtimes, replicated storage, controller HA, libp2p, and large concurrency targets.
