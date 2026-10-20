# Worker state filesystem exhaustion

The archive passes seventeen checks. This exercise fills a dedicated 1 GiB filesystem containing an enrolled
worker's package and state until the kernel returns `ENOSPC`. A real application
VM is already running there. The controller and another worker retain separate
storage on the invoking host.

The bounded filesystem is tmpfs inside a disposable NixOS VM with 4 GiB of RAM.
It tests the runtime's response to state storage exhaustion; it does not emulate
physical block-device latency, power loss, or an out-of-memory event. Both Linux
kernels share physical hardware. The test uses diagnostic unjailed mode.

## Lifecycle checks

The driver runs these steps in addition to the existing cross-kernel cluster,
reply-loss, controller recovery, and stale-observation checks:

1. Start an instance on the remote worker, read its private boot marker, and
   record its actual VMM identity. Complete guest `sync` before filling the
   filesystem so the retention check covers flushed writes.
2. Fill the dedicated worker filesystem until a real write returns `ENOSPC`
   and the available block count reaches zero. The helper refuses the root
   filesystem, a mount other than the dedicated `/var/tmp` tmpfs, and a
   filesystem larger than 1 GiB.
3. Boot another instance on the unaffected worker and execute a guest command.
4. Accept a stop request for the affected instance. Preserve its attempt and
   refuse to claim it is stopped if its actual VMM is still live. The read-only
   probe avoids writing its process ledger while storage is full.
5. Delete the filler, restart the worker agent if it exited, and complete the
   original stop. Replaying the same request preserves that stopped attempt.
6. Explicitly start a new attempt and wait for both boot markers from the retained
   private disk. Stop and remove both test instances, then verify disk cleanup.

The filler is also removed before fixture cleanup on failure. The owned VM's
root, disk, temporary store image, and SSH key are removed after independent
remote cleanup checks. No host filesystem is filled or shared into the VM.

The first trial hit the safety guard before filling anything. NixOS's QEMU
module overrides ordinary filesystem settings, so the scratch mount must use
`virtualisation.fileSystems`. Its failed release check also interrupted normal
cleanup. Cleanup now unlinks this owned fixture's filler before reading worker
state, even if a fill was refused. Mount preflight runs after fixture creation
and before enrollment. The first trial's VM exited, and remaining source fixture state was independently
checked and removed. That failure and cleanup evidence are retained under
`before-vm-filesystem-override`. A second trial put mount preflight before
fixture creation; it failed without starting any workload. Its source and VM
state were also checked and removed, and its evidence is retained under
`before-preflight-order`.

## Reproduction and evidence

Use the command from [the stale-observation exercise](stale-worker-observation.md#run-and-evidence),
add `--worker-disk-full`, and configure the disposable worker VM with
`workerScratchMiB = 1024`. The default VM definition leaves `/var/tmp` unchanged.
The fill mode refuses an ordinary worker root filesystem.

Evidence and the runnable audit are under `.artifacts/worker-disk-pressure/`.
The unchanged archive SHA-256 is
`2e6f8dd9d1084dba61554a7f79535710bbb2ed131ea835e76defb5d482112226`.
The report records actual filler bytes, filesystem capacity, available space,
accepted stop identity, VM identity, explicit replacement attempt, retained
markers, and cleanup. The thirteen preceding workflow checks plus four added
pressure checks make seventeen checks in this run.

The runtime's 173 Rust files and ten Cargo inputs remain unchanged from the
release that passed 406 workspace tests and Clippy with warnings denied.
Controller-disk exhaustion, simultaneous memory pressure or output floods,
and physical-host fault qualification remain open in the pilot matrix.

The 768 MiB trial could not admit its first service after extracting the package:
only 500,649,984 bytes remained, below the runtime's 512 MiB disk headroom.
SSH readback confirmed that condition, and the fixture was interrupted with
normal cleanup. That evidence is retained under `before-headroom`. The final
fixture uses 1 GiB, enough for ordinary admission before deliberate exhaustion.

An immediate marker read after an explicit restart failed in the first full
pressure run. That run did not retain the observed contents, so it cannot
distinguish startup timing from a persistence failure. The driver now records
content changes and waits for the application's own second marker, rather than
using VM running state as application readiness. The earlier run and its
successful cleanup remain under `before-application-ready`.

## Unflushed retention check

The instrumented unflushed trial failed its marker-retention check after worker
state exhaustion and supervisor failure. It read one boot marker before filling
storage. After stop recovery and a new attempt, repeated guest reads returned
one marker instead of two. Independent live CLI readback confirmed the new
attempt and the same one-marker contents. That reproduction, the worker's
storage-error log, and complete cleanup are retained under `unflushed-loss`.

Waiting for the marker did not resolve that trial. Its evidence is consistent
with losing a buffered guest write, but it does not independently identify which
start produced the remaining marker. The positive retention case explicitly
syncs inside the guest before exhaustion and retains both markers after restart.
Applications must flush durable state; controller acceptance or a successful
read does not flush a guest filesystem. Buffered-write retention through abrupt
supervisor failure remains unqualified. This test also does not establish
physical-device power-loss durability or arbitrary filesystem recovery.

In the final run the original VMM had already exited when stop ownership was
sampled under full storage. The controller still reported running until later
worker reconciliation. This run establishes recovery after that failure; it
does not establish uninterrupted application execution during exhaustion.
All fourteen recorded local and eleven remote process identities ended.
Independent SSH readback found no surviving fixture processes, roots, units,
or host filesystem shares before the outer VM exited.
