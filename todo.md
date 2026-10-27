# Local session checkpoint and resume

Make it practical to pause a development session, release its VM resources,
and resume the same processes later. Preserve application memory and the
instance's private disk together. Keep this milestone on one development host.

The direction comes from the [snapshot proposal](docs/idea.md#7-snapshots-would-be-valuable-but-they-deserve-their-own-design)
and the [later capabilities plan](plan.md#later-capabilities).

## Completed local milestone

Checkpoint creation, suspension, restore, and deletion now work through the
selected standalone daemon. The [completion summary](.artifacts/checkpoints/summary.json)
maps this checklist to source checks and native workflow reports.

The native workflow preserves memory and disk state across daemon restart,
rebinds the guest to a new attempt, and reconnects declared-port forwarding
and existing HTTP and WebSocket tunnel connectors. Recovery covers source
supervisor loss before publication, after publication, and after VMM exit.
Storage and admission failures preserve ownership and usable retained state.

Native runs use one 256 MiB diagnostic guest with a 64 MiB private disk.
They do not qualify jailed containment, cross-host restore, or preservation
of external network connections. Clients must establish fresh connections.
The normal workspace checks pass. Detailed counts and binary identities are
in the completion summary.

Keep the [workspace](.artifacts/workspaces/final-summary.json) and
[tunnel](.artifacts/tunnels/summary.json) milestone reports as historical evidence.

## Keep the first version small

Support a standalone instance with its own private writable disk, on the same
host, under the same owner and instance identity. Restore its saved runtime
configuration and immutable image assets under a new attempt.

Reject controller-managed workloads, named volumes, shared workspaces,
private-network attachments, and managed-secret references. Explain which
attachment prevents checkpoint creation, including attachments awaiting cleanup.

Use these limits during development:

- Run one checkpoint guest at a time, initially with 256 to 512 MiB RAM and a small private disk.
- Keep one retained checkpoint. Enforce a 4 GiB aggregate budget for checkpoint files, staging, and extra restore copies.
- Preserve at least 20 GiB of free disk space. Count logical file sizes, including sparse memory files, before accepting work.
- Keep the existing ceiling of three VMM processes, including builders and VMs still stopping.
- Use four Cargo jobs inside `nix develop`. Run Python tools through `uv` and preserve unrelated artifacts.

## 1. Finish lifecycle ownership and recovery

Checkpoint state belongs to a durable operation record, separate from the
supervisor's existing `Snapshot` status record. Keep desired instance state
separate from evidence about the actual VMM process.

- [x] Review serialization of checkpoint, start, stop, restore, removal, and attachment changes for the same instance.
- [x] Keep automatic restart disabled while suspended and after a failed restore. Never substitute a cold boot for restore.
- [x] Recover creation interrupted before publication, after publication, and during source VMM shutdown.
- [x] Confirm source process exit before releasing CPU, RAM, or disk ownership. Retain ownership and a useful error when the outcome is uncertain.
- [x] Recover pending operations after daemon restart without duplicating capture or allocating another restore attempt.
- [x] Preserve request receipts across checkpoint deletion and name reuse. A retried request must keep its original target.

## 2. Complete the suspend and restore contract

Capture a full Firecracker snapshot plus an opaque copy of the private disk.
Never mount or parse a guest-modified filesystem on the host.

- [x] Quiesce application execution through the guest agent, then pause the VMM before copying mutable disk state.
- [x] Keep capture, cancellation, shutdown, and guest rebinding bounded by deadlines. Handle application exit during quiescence.
- [x] Publish the manifest only after memory, machine state, and disk files are durable in private storage.
- [x] Check file sizes, digests, format version, image identities, owner, and host compatibility before launching a restored VMM.
- [x] Reacquire CPU, RAM, disk, and declared-port reservations through existing admission rules. Leave the checkpoint usable if capacity is unavailable.
- [x] Restore into a separate attempt directory without changing retained checkpoint files. Keep required backing files and image assets pinned.
- [x] Bind the guest agent to the new attempt before releasing application execution. Reject control requests and grants from the source attempt.
- [x] Keep instance removal and checkpoint deletion blocked while retained state or a live VMM still requires their files.

A checkpoint preserves local VM state. It cannot undo external API calls,
remote database writes, or other completed side effects. Do not replay an
interrupted application request automatically.

## 3. Reconnect the resumed session

Close terminal attachments and existing forwarded streams when suspension
begins. Keep an instance-target tunnel route registered but unavailable while
the instance is suspended.

- [x] Recreate guest management attachments and declared-port listeners under the restored attempt.
- [x] Report readiness only after the guest control path and restored application are available.
- [x] Let an existing instance-target tunnel connector resolve the new authorized attempt for fresh requests.
- [x] Confirm that old TCP and WebSocket streams close and that clients can establish new connections after restore.

## 4. Make the CLI useful for daily work

Keep the current explicit workflow:

```sh
cell checkpoint create dev --name paused-work
cell checkpoint ls --json
cell checkpoint inspect paused-work --json
cell restore paused-work
cell checkpoint rm paused-work
```

Creation suspends the instance and releases its VM. Restore resumes that same
instance. Commands use the selected Cell daemon; an SSH context does not move
checkpoint files between hosts.

- [x] Show checkpoint identity, source attempt, operation state, stored bytes, compatibility requirements, and the last error.
- [x] Keep `--request-id` and JSON output usable when a command loses its reply or times out with an operation still pending.
- [x] Distinguish unsupported attachments, unavailable capacity, incompatible snapshots, corruption, and uncertain process ownership.
- [x] Keep memory, disk copies, and metadata private. Do not print their contents in logs.
- [x] Reclaim checkpoint storage and release image references only after their last owner is gone.

## 5. Finish one complete local workflow

Use one small session to finish the feature. Avoid a separate large
qualification project.

- [x] Change application memory and private-disk state, suspend, restart the daemon, and resume without rerunning initialization.
- [x] Confirm that the source VMM exits during suspension and that restore obtains resources for exactly one new attempt.
- [x] Use guest exec, declared-port forwarding, and an existing instance-target tunnel after restore.
- [x] Interrupt checkpoint creation with a daemon restart and retry the same request. Preserve one operation and reconcile its owning processes.
- [x] Reject a corrupt checkpoint before launching a VMM. Preserve diagnostics and allow explicit cleanup.
- [x] Follow [RUST_STYLE_GUIDE.md](RUST_STYLE_GUIDE.md) and run the applicable normal checks through [justfile](justfile).
- [x] Record a final summary for the finished source, including remaining limitations, process cleanup, and disk usage.

## Defer the next expansion

After this workflow is useful, reconsider workload autoscaling based on actual
local usage. Keep it outside the checkpoint milestone.

Defer template cloning, startup acceleration, differential snapshots,
cross-host restore, live migration, checkpoint export, automatic idle suspension,
and restore with shared workspaces or named volumes. Managed-secret restore
needs a separate revocation contract for credentials retained in memory.

Keep libp2p, alternative runtimes, additional architectures, replicated storage,
controller HA, hosted relay management, automatic DNS and certificates,
packaging, distribution, large concurrency targets, and long soaks outside
this local development plan.
