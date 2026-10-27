# Reusable sandbox templates

Finish reusable filesystem templates for local standalone sandboxes. Prepare a
Python environment once, capture it, then start two independent sandboxes that
can run the prepared task without installing dependencies again.

This follows the [template direction in the original idea](docs/idea.md#7-snapshots-would-be-valuable-but-they-deserve-their-own-design).
Each clone starts through the ordinary cold-boot path. Keep session checkpoints
for resuming a particular instance and give templates their own lifecycle.

## Completed local workflow

The implementation supports capture, independent clones, inspection, deletion,
and recovery through `cell template` and `cell run --template`. The synchronous
capture command waits for confirmed cleanup after an explicit source stop.
Capturing a running source returns a conflict.

The [completion summary](.artifacts/templates/summary.json) records evidence for
each checklist item. The [normal workflow](.artifacts/templates/final-normal/report.json)
passed 17 checks, and the [fault workflow](.artifacts/templates/final-faults/report.json)
passed 21. Both used at most two VMMs and finished without forced cleanup.

- [x] Make the preparation, stop, and capture sequence complete using observable lifecycle state. Preserve actionable rejection while a disk owner remains active.
- [x] Finish one successful capture and clone before extending the command family or adding another workload source.

Reuse existing image preparation, disk leases, admission, exec, file copy,
supervision, and controller recovery throughout the implementation.

## Keep the work within this machine's limits

Use one daemon and prepare the image before starting the source and clones.
Start with 512 MiB guests and 128 MiB private disks for a small Python dependency.
Keep at most three VMM processes alive, counting preparation guests, management
guests, and VMs still stopping. Stop a clone before starting a replacement.

Preserve at least 20 GiB of free disk space. Count capture staging and retained
boot dependencies against template storage. Keep clone disks under ordinary
instance admission. Use four Cargo jobs inside `nix develop` and run Python
tools through `uv`.

## 1. Finish consistent capture and immutable publication

Use an opaque copy of the stopped source's private ext4 disk. Retain the pinned
application image beneath its writable overlay. Preserve application files,
overlay deletions, permissions, ownership, symlinks, and hard links.

- [x] Require a local standalone source with retained private storage. Reject managed secrets, external storage, workspace attachments, private-network membership, automatic restart, and automatic removal.
- [x] Confirm that application, management, and formatter writers have terminated. Hold disk ownership against start, upload, deletion, and competing captures until capture finishes.
- [x] Copy guest-modified disks without mounting or interpreting their filesystems on the host. Bound copy work and preserve the source on failure.
- [x] Hash and sync artifacts before atomic publication. Recover an interrupted publication under the same template and source-attempt identities.
- [x] Record the format version, immutable template ID, source provenance, hashes, sizes, and exact image, kernel, runtime, and layout requirements.

Capture trusted preparation environments before injecting tenant credentials.
Rejecting managed secret references cannot detect secrets saved in arbitrary
application files.

## 2. Make every clone an independent sandbox

Resolve a template name once when accepting a run. Persist the immutable
selection and effective configuration so retries cannot select a replacement
template with the same name.

- [x] Give each clone fresh instance, attempt, operation, management, and network identities. Start with fresh logs, exec history, and readiness state.
- [x] Reset generated guest machine identity and Cell copy and identity bookkeeping on the initial clone boot. Preserve the clone's own state on later starts.
- [x] Copy the captured disk into independently owned writable storage. Keep template artifacts immutable and preserve changes across ordinary clone stop and start.
- [x] Define captured command and process defaults. Exclude source environment overrides and require fresh credentials, attachments, publications, and readiness configuration through existing run validation.
- [x] Require the captured private-disk capacity for this milestone. Report an explicit error for a different size and make the required size visible in inspection.
- [x] Reuse normal admission and termination proofs. Keep capacity-blocked creation pending without repeatedly allocating attempts, and recover accepted runs without duplicate instances.

Clones inherit deliberately saved application files. They start fresh processes
and connections. External databases and previously issued side effects remain
outside the capture.

## 3. Finish the template lifecycle and CLI

Complete `cell template create`, `ls`, `inspect`, and `rm`, together with
`cell run --template`. Use the existing authenticated management API.

- [x] Support stable request IDs and JSON output for template mutations. Reject conflicting retries and preserve accepted targets after deletion or name reuse.
- [x] Expose lifecycle state, blockers, source identity, compatibility requirements, sizes, storage reservations, and references that prevent collection.
- [x] Enforce the bounded catalogue and aggregate storage budget, including staging and pinned dependencies. Retain ownership while publication or cleanup remains uncertain.
- [x] Pin template dependencies through cache pruning. Keep pending runs and retained clone instances as explicit consumers.
- [x] Persist deletion intent before blocking new consumers. Let already accepted consumers finish, then collect artifacts only after references and disk owners release them.
- [x] Recover interrupted capture, clone preparation, and deletion. Keep credentials and application file contents out of catalogue metadata and logs.

## 4. Complete the Python workflow

Use one small dependency and a short task. Keep verification part of finishing
this feature and use the normal project checks.

- [x] Install the dependency and project files in the source, stop it, and capture a ready template.
- [x] Remove the source and prune unused image cache entries. Create two usable clones from the retained template and run the task without reinstalling dependencies.
- [x] Verify preserved file metadata and a file deleted from the base image during preparation. Change and delete clone files without changing the sibling or template.
- [x] Confirm that source credentials and Cell management bookkeeping do not carry into clones, and that clone machine identities differ.
- [x] Exercise request replay, name reuse, daemon restart during accepted work, and a capacity wait without duplicate instances or attempts.
- [x] Request template deletion while a consumer holds a reference. Show that new runs are rejected, accepted runs remain usable, and final removal releases the artifacts.

## 5. Measure startup and close the milestone

Compare ordinary cached-image creation with template creation using the same
application and resource limits. Record image acquisition, dependency
installation, and template capture separately from subsequent starts.

- [x] Measure private-disk preparation, VMM startup, guest-management readiness, and request-to-first-successful-command using release builds.
- [x] Report a few local starts, the observed costs, and remaining limitations. Choose later acceleration work from those measurements.
- [x] Rebuild host binaries and guest assets from the final source. Run `just lint`, `just verify`, and the focused template workflow through `justfile` inside `nix develop`.
- [x] Save a small completion summary under `.artifacts/templates/` with source, binary, and asset identities, storage use, peak VMM count, cleanup results, and remaining disk space.

Retain the earlier milestone reports unchanged:

- [Queue-driven autoscaling](.artifacts/queue-autoscale/summary.json).
- [Connection autoscaling](.artifacts/autoscale/summary.json).
- [Shared workspaces](.artifacts/workspaces/final-summary.json).
- [Standalone tunnels](.artifacts/tunnels/summary.json).
- [Session checkpoints](.artifacts/checkpoints/summary.json).

## Leave broader features for later

- Template sources for services, jobs, autoscaling, and prepared-capacity pools.
- Memory snapshots, live forks, process-state cloning, and private-disk resizing.
- Automatic idle checkpointing, scale-to-zero, request buffering, and wake-up.
- Cloning shared workspaces, named volumes, private-network membership, or external application state.
- Remote template distribution, cross-architecture cloning, registries, and packaging.
- Full browser-agent swarms, new runtimes, replicated storage, controller HA, and libp2p.
- Hosted relays, multi-host expansion, large concurrency targets, and long qualification campaigns.
