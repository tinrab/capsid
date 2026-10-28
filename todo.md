# Local warm sandbox pools and exclusive leases

Keep a prepared sandbox running so a caller can claim it and execute useful work
without waiting for another VM boot. After release, destroy that sandbox and
replenish the pool with a fresh clone of its filesystem template.

Deliver pool management, exclusive claims, bounded lifetimes, recovery, and one
complete application workflow as a single local feature batch. This develops the
[prepared-environment use case](docs/idea.md#9-scaling-and-rust-useful-choices-kept-in-proportion)
alongside Cell's existing services and jobs.

## Completed local milestone

The [completion summary](.artifacts/warm-sandbox-pools/summary.json) records
all 35 criteria, 41 native checks, final source gates, and confirmed cleanup.
The normal and injected-fault workflows peak at two actual live VMMs.
These diagnostic unjailed runs qualify local application behavior.

## Build on the current runtime

Reuse immutable filesystem templates, ordinary instance execution, worker
admission, durable launch identities, and confirmed resource cleanup. Use the
existing exec, copy, logs, and inspection paths after a caller claims a sandbox.
Keep scheduling and lifecycle authority in the controller.

The HTTP activation implementation already holds requests, wakes services,
scales with demand, and drains responses. Its normal and fault workflow reports
are under `.artifacts/http-activation/`. Finish its outstanding shared-behavior
checks and evidence audit before changing those shared paths. Preserve the
reports under `.artifacts/queue-scale-zero/` and
`.artifacts/template-services/`.

Filesystem templates prepare dependencies ahead of time but still require a
cold boot for each clone. This batch moves that boot before the claim. Keep
memory snapshots and restoration out of the pool implementation.

## Fit the workflow to this dev machine

Use one daemon and one local pool. Prepare a small Python environment with a
locally available dependency, capture its filesystem template, and remove the
preparation sandbox before filling the pool.

Use 512 MiB guests and 128 MiB private disks matching the template. Start with
one ready sandbox and a pool limit of two total sandboxes. Count starting,
ready, leased, and retiring members against that limit until their resources
are confirmed released.

Allow at most three actual live VMM processes across preparation, pool members,
management operations, and interrupted cleanup. Serialize operations when
necessary. Preserve unrelated artifacts and at least 20 GiB of free disk space.
Use four Cargo jobs inside `nix develop` and run Python tools through `uv`.

## 1. Define a pool with a pinned source and bounded capacity

A pool owns a fixed template selection and sandbox configuration. Its ready
target describes unclaimed sandboxes. Its total limit includes sandboxes
currently leased to callers.

- [x] Add local pool declarations, authenticated APIs, and CLI commands for create, list, inspect, pause, resume, and removal. Validate names, ready targets, total limits, resource settings, and lease limits before side effects.
- [x] Resolve a template name to its immutable identity when accepting the pool. Retain that source through template deletion intent and image pruning until all pool ownership ends.
- [x] Give every member a durable pool, instance, launch, and attempt identity. Expose starting, ready, leased, retiring, failed, and uncertain execution states without treating an unreachable process as terminated.
- [x] Make the template and sandbox configuration immutable for this batch. Require a new pool for a different environment. Allow changes to the ready target and total limit without interrupting existing leases.

Support existing isolated and public egress settings with their normal admission
costs. Initially reject published ports, private-network attachments, managed
secret bindings, named volumes, and shared workspaces. Keep pool preparation
free of caller-specific credentials and data.

## 2. Fill and replenish through ordinary admission

Use a long-lived idle application that keeps the sandbox available for exec.
Mark a member ready only after guest management and the configured application
readiness check succeed.

- [x] Reconcile the ready target through stable durable launches. Coalesce repeated reconciliation and leave launches pending when host capacity is unavailable.
- [x] Charge guest RAM, supervisor overhead, networking, private disks, and concurrent preparation through the existing worker admission rules. Include every live or uncertain member in pool capacity accounting.
- [x] Replenish after a successful claim when the total limit permits. Wait for confirmed termination and disk cleanup before replacing a released or failed member that still consumes capacity.
- [x] Bound repeated boot and readiness failures with backoff and an inspectable failure state. Keep unrelated workloads responsive and allow the operator to pause a failing pool.

An idle member remains private to the pool. Reject ordinary user exec, copy,
start, and mutation operations against unclaimed members. Pool inspection can
show their identities without making them ordinary available sandboxes.

## 3. Claim one sandbox exclusively

A successful claim transfers one ready member to a lease. Return the lease ID,
instance ID, exact attempt, and expiry so the caller can use existing commands.
The lease identifies ownership within the existing administrative API. It does
not introduce tenant authentication or grant access to the control socket.

- [x] Atomically assign a ready member to one lease. Never return the same member to two callers, including concurrent requests and retries after a lost response.
- [x] Accept a stable request ID. Repeating the same claim returns the same result, while conflicting reuse fails. A retried request must not silently allocate a replacement after its original lease ends.
- [x] Support an immediate claim and an optional bounded wait for readiness. Bound waiter count and deadlines, expose exhaustion clearly, and remove cancelled waiters without undoing a committed lease.
- [x] Define the claim commit as the ownership boundary. Cancellation before commit removes the wait. Disconnection after commit leaves a retrievable lease that expires normally.
- [x] Fence pool management against leased members. Permit ordinary exec, copy, and logs for the claimed instance, while preserving its captured attempt and preventing automatic replacement under the same lease.

Use a finite default lease duration and a configured maximum. Claim-time
customization is limited to the lease duration. Callers run their commands and
upload task data after the claim.

## 4. Release and expire leases without reusing caller state

Release always retires the claimed sandbox. A replacement boots from the pinned
template with a fresh writable disk and fresh execution identity.

- [x] Make release idempotent and fence it by lease and attempt. A delayed release cannot terminate another lease or a replacement member.
- [x] Enforce lease expiry locally while the controller is unavailable. Persist the accepted deadline, recover it conservatively after restart, and never extend a lease because the controller restarted.
- [x] On release, expiry, application exit, or confirmed member failure, close attachments and use ordinary stop and removal. Retain reservations while termination or cleanup remains uncertain.
- [x] Never return a previously leased sandbox to the ready set. Confirm that files, processes, command receipts, and caller data from one lease are absent in its replacement.
- [x] Preserve the actual outcome when an application exits early or a VM disappears. Report the lease as ended or uncertain instead of transparently attaching it to a new attempt.

Keep lease renewal outside this batch. A caller that needs more time chooses a
longer permitted duration when claiming.

## 5. Recover ownership and honor operator controls

- [x] Recover pool members and committed leases after controller restart without duplicate VMs, duplicate claims, or lost source references. Revalidate member readiness before accepting new claims.
- [x] Pause new claims and replenishment while preserving existing leases until release or expiry. Resume explicitly through the operator API.
- [x] When reducing the ready target or total limit, retire excess unclaimed members first. If leases keep the pool above its new limit, report that condition and block new claims and launches until capacity permits.
- [x] Fence claims and replenishment during pool removal. Fail uncommitted waiters, stop unclaimed members, and let existing leases finish within their deadlines. Offer explicit forced removal to terminate them immediately.
- [x] Release the pool name and template reference only after all members, launches, and instance resources are collected. A new pool with the same name receives a fresh identity.

Existing leased commands can continue during a controller outage within their
locally enforced lifetime. New claims wait for controller recovery. A dead
worker or host does not imply that its execution stopped.

## 6. Make the workflow usable through the CLI

- [x] Show the pinned template, ready target, total limit, member counts, capacity waits, readiness failures, and pending cleanup in pool inspection and JSON output.
- [x] Show claim status, instance and attempt IDs, accepted deadline, and terminal outcome. Support looking up a claim by its request ID after a lost response.
- [x] Provide claim output that scripts can consume directly with existing exec, copy, and logs commands. Keep pool configuration separate from task inputs.
- [x] Add bounded diagnostics and applicable API capability and persisted-format versions. Keep task contents, credentials, and command output out of pool lifecycle records.

## 7. Complete one useful application workflow

Use a prepared Python sandbox that can import its dependency immediately. Run a
small task through exec, copy a result out, release the lease, and claim another
fresh sandbox. No model API, browser download, or external registry is required
for the demonstration.

- [x] Fill the pool to one ready member, then claim it and run a successful command without creating or booting another VM for that claim.
- [x] Claim two distinct members concurrently within the total limit. Show bounded exhaustion for another caller, then release one lease and satisfy a waiting claim only after cleanup and replenishment.
- [x] Write caller-specific state in one lease and prove the next lease starts from the template. Record distinct instance, attempt, and application identities.
- [x] Exercise a lost claim response, controller restart with active leases, a capacity wait, local lease expiry during an outage, and interrupted cleanup. Confirm exclusive ownership and no excess VMMs.
- [x] Pause and resume the pool, request template deletion, prune unused images, and replenish from the retained source. Remove the pool and confirm zero owned VMMs, disks, waiters, and retained template references.

Measure pool creation to readiness, ready claim to successful command, and
replenishment to readiness. Compare the ready claim with a fresh cold clone of
the same template. Record actual process counts and admission reservations.
Make no startup-speed promise before those measurements exist.

## 8. Close the batch with focused evidence

Follow [RUST_STYLE_GUIDE.md](RUST_STYLE_GUIDE.md) and the
[justfile](justfile) recipes. Keep validation tied to this workflow and the
shared lifecycle paths it changes.

- [x] Finish the HTTP activation evidence closeout, including its outstanding shared TCP, queue, image-service, and template-service checks. Preserve the earlier reports separately. The [HTTP summary](.artifacts/http-activation/summary.json) records 38 verified criteria and 83 native checks.
- [x] Build final host binaries and any changed guest assets. Run `just lint`, `just verify`, and the local pool workflow through a justfile recipe.
- [x] Record source and artifact identities, claim receipts, timing results, capacity bounds, and confirmed cleanup under `.artifacts/warm-sandbox-pools/`. Update only the existing command references needed to use the feature.

Label diagnostic unjailed runs as local application evidence. Retain the existing
qualification boundaries for jailer containment and independent physical hosts.

## Defer broader work

- Memory-snapshot templates, live forks, automatic session checkpointing, and snapshot-based pool replenishment.
- Returning used sandboxes to the pool, in-place reset, cross-caller reuse, and transparent replacement of leased attempts.
- Lease renewal, tenant credentials, per-tenant quotas, and multi-user authorization.
- Remote pools, cross-host placement, shared pool capacity, libp2p, and controller HA.
- Managed-secret injection at claim time, shared workspaces, named volumes, and private-network attachment for pool members.
- Using warm members for service replicas, HTTP activation, or durable job retries.
- Public gateways, TLS automation, registries, packaging, and distribution.
