# Template-backed finite jobs and job groups

Run finite tasks from a saved filesystem template through the existing job
and job-group commands. Prepare a Python environment once, submit four tasks
with different inputs, and collect their results with concurrency limited to two.

Follow the [workload model in the original idea](docs/idea.md#four-main-user-facing-concepts).
Keep this milestone local. Extend the existing job lifecycle, admission, and
result handling to use reusable environments.

## Completed local milestone

The [completion summary](.artifacts/template-jobs/summary.json) records evidence
for all 32 checklist items. The [local batch workflow](.artifacts/template-jobs/final-normal/report.json)
passed 18 checks, including retained-disk retries, an explicit rerun after deletion
intent, output collection, and name reuse. The standalone-template regression
passed 17 checks, and two focused image-job regression checks also passed.

The instrumented workflows used at most two VMMs and completed without forced
cleanup. Earlier milestone reports remain unchanged.

## Build on the completed template milestone

Standalone template capture and cloning already work through `cell template`
and `cell run --template`. Reuse their immutable manifests, independent disks,
guest identity initialization, storage budgets, and deletion rules.

Keep the [template completion summary](.artifacts/templates/summary.json),
[normal workflow](.artifacts/templates/final-normal/report.json), and
[fault workflow](.artifacts/templates/final-faults/report.json) unchanged.
They qualify standalone cloning. Record evidence for job integration separately.

Reuse ordinary finite jobs and durable job groups for submission, queue order,
concurrency, timeouts, cancellation, retries, logs, and retained results.

## Fit the workflow to this dev machine

Use one daemon, one saved template, and four short Python tasks. Limit the group
to two concurrent jobs with 512 MiB guests and 128 MiB private disks. Prepare the
image and template, then stop or remove the source before dispatching the batch.

Keep at most three VMM processes alive, including builders, management guests,
and VMs still stopping. Copy results after application VMs have stopped, and
bound concurrent management guests. Preserve at least 20 GiB of free disk space
and retain unrelated artifacts.

Use four Cargo jobs inside `nix develop` and run Python tools through `uv`.
Keep clone storage under ordinary worker admission and template storage under
the existing aggregate budget.

## 1. Add template sources to local finite-job declarations

Allow a job to select exactly one image or saved template. Use shared source
selection and validation across ordinary jobs and group submissions.

- [x] Represent image and template selections explicitly. Reject missing, conflicting, and unsupported source combinations before accepting work.
- [x] Support saved templates for local finite jobs submitted through the existing declaration and group APIs. Reject template sources for services and remote placement with actionable errors.
- [x] Resolve a template name to its immutable ID when accepting the declaration or group submission, before any concurrency wait.
- [x] Persist the selected manifest, compatible boot dependencies, captured process defaults, and effective job configuration. Preserve that selection across retries, daemon restart, deletion intent, and name reuse.
- [x] Apply job commands, arguments, environment, credentials, readiness, and attachments through existing validation. Exclude the preparation sandbox's runtime environment overrides.
- [x] Require the captured private-disk capacity and expose the required size when rejecting a mismatch.

Keep source selection reusable for later service integration. Leave service
behavior unchanged during this milestone.

## 2. Dispatch through the ordinary job lifecycle

Each new job starts with an independent copy of the template disk and fresh
instance, attempt, operation, guest, and management identities.

- [x] Launch template-backed jobs through existing durable creation and supervision. Preserve image-backed jobs and standalone template runs.
- [x] Reuse group admission and worker resource checks. A queued member or capacity wait must not allocate repeated instances or consume execution attempts.
- [x] Preserve finite-job timeouts, known-failure retries, explicit reruns, cancellation, unknown outcomes, and retained results.
- [x] Keep each job's disk and generated identity across its ordinary retries, following the existing retained-instance contract. Do not silently replace that disk with a fresh template copy.
- [x] Require termination and disk-ownership proofs before retry or removal. Reacquire group and worker capacity before restarting a member that released its slot.
- [x] Recover accepted submissions, queued members, active instances, and retry intent after daemon restart without duplicate execution or lost group membership.

A separate submission creates a separate sandbox. A retry can observe writes
from that job's earlier attempts. Preserve uncertainty about external effects
and require the existing explicit acknowledgement before rerunning unknown work.

## 3. Keep templates pinned throughout queued and retained work

A queued group member can own a template before a child run intent or
instance exists. Track that ownership directly in the accepted job declaration.

- [x] Pin templates and immutable image dependencies for accepted declarations, queued members, pending creation, active attempts, and retained job instances.
- [x] Carry references through dispatch, retry, cancellation, workload removal, and controller recovery without a collection gap.
- [x] Block new submissions after template deletion is accepted. Allow already accepted jobs to dispatch from their pinned source when capacity becomes available.
- [x] Retain references while a stopped job remains available for explicit retry. Release them after removal and confirmed cleanup permit collection.
- [x] Preserve accepted submission and deletion targets across request replay and name reuse. Keep template dependencies available through cache pruning.

Use the existing template lifecycle and bounded catalogue. Avoid a second
reference system that disagrees with ordinary run or instance ownership.

## 4. Expose source identity and useful job results

Keep the existing job commands as the operator workflow. Complete source
selection through declarations, authenticated API requests, and JSON output.

- [x] Show the selected source, immutable template and manifest identities, effective command, resource limits, and compatibility blockers in job inspection.
- [x] Show group members waiting for concurrency, worker capacity, or source preparation without hiding their ordinary job state.
- [x] Preserve stable mutation request IDs, reject conflicting retries, and return the original accepted target after lost responses.
- [x] Use existing exit results, logs, and file copy to collect per-job outputs. Retain the owning instance while an output copy or management guest needs its disk.
- [x] Keep credentials and application file contents out of source metadata and inspection summaries. Update applicable format and capability versions with the implementation.

## 5. Complete one useful local batch

Use the small Python dependency and prepared project from the standalone
milestone. Give each task a distinct input through its command or environment.
Have each task print a structured result and write a small output file.

- [x] Prepare one template, remove its source sandbox, and submit four jobs to a group with concurrency two.
- [x] Show every job importing the prepared dependency without installation. Collect all four results and output files through existing commands.
- [x] Show independent job disks and fresh initial identities. A write in one job must leave the template and sibling jobs unchanged.
- [x] Demonstrate a known-failure retry retaining its own disk changes and respecting attempt and capacity limits. Confirm that success and cancellation schedule no retry.
- [x] Restart the daemon while accepted work is queued or active. Recover the original submissions, group membership, pinned source, and eventual results.
- [x] Request template deletion with an accepted member still queued. Reject new submissions, let the accepted batch finish, and collect the template after retained jobs and management owners release it.
- [x] Demonstrate request replay, template name reuse, and cache pruning without changing accepted source identities.

Keep verification focused on completing the feature and normal project checks.
Use short tasks and bounded fault cases within the machine limits above.

## 6. Close the milestone with current evidence

Follow [RUST_STYLE_GUIDE.md](RUST_STYLE_GUIDE.md) and use [justfile](justfile)
recipes for formatting, linting, builds, and verification.

- [x] Rebuild host binaries and any changed guest assets from the final source. Run `just lint`, `just verify`, and the focused local batch workflow.
- [x] Save a completion summary under `.artifacts/template-jobs/` with source, binary, and asset identities, task results, retry outcomes, template references, storage use, peak VMM count, cleanup, and remaining disk space.
- [x] Preserve earlier reports for [queue autoscaling](.artifacts/queue-autoscale/summary.json), [connection autoscaling](.artifacts/autoscale/summary.json), [shared workspaces](.artifacts/workspaces/final-summary.json), [tunnels](.artifacts/tunnels/summary.json), and [session checkpoints](.artifacts/checkpoints/summary.json).

## Defer broader orchestration and acceleration

Leave these features for later milestones:

- Template-backed services and queue-driven autoscaling workers.
- Warm sandbox pools, reusable worker leasing, and cross-job process reuse.
- Memory-snapshot templates, live forks, startup acceleration, and private-disk resizing.
- Automatic idle checkpointing, scale-to-zero, request buffering, and wake-up.
- Remote template distribution, multi-host template scheduling, registries, and packaging.
- Cloning shared workspaces, named volumes, private-network membership, or external application state.
- New workflow engines, queue-service adapters, generic task protocols, and exactly-once external effects.
- Full browser-agent swarms, new runtimes, replicated storage, controller HA, libp2p, and large concurrency targets.
