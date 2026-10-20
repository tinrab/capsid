# Quiet VM supervision during worker storage exhaustion

The portable archive passes 45 diagnostic checks: seventeen cross-kernel
workflow and VM-survival checks, eight fresh-package checks, and twenty format
compatibility checks. All 406 workspace Rust tests pass, with one existing
ignored test, and Clippy passes with warnings denied.

The supervisor previously rewrote the application log and status snapshot on
every successful guest status poll, even when both were unchanged. The loop
sleeps 50 ms between polls. Once worker storage filled, one of those redundant writes
failed and the supervisor's cleanup terminated its VMM.

The supervisor now remembers the last successfully published snapshot and log
end offset. It writes a new snapshot only when its value changes, and writes
application logs only when their end offset advances. The initial empty log is
still published. Readiness changes, exit results, and final available output
still require successful durable publication before the guest exit is
acknowledged. Actual write errors continue to propagate.

Snapshot, VMM, and disk-claim equality derive from their existing typed fields.
There is no on-disk format or protocol change. The comparison includes the
whole snapshot, so later lifecycle fields cannot silently bypass publication.

## Real storage-exhaustion regression

The regression uses the [bounded worker state filesystem fixture](worker-disk-pressure.md)
with `--require-vm-survival`. It fills an owned 1 GiB tmpfs inside a disposable
NixOS worker VM to real ENOSPC, with zero available space. A quiet application
is already running there. Another worker must still boot and execute work.

While storage remains full, the test requires the original application VMM's
exact PID and start time to remain live. The status and application-log file
inodes and modification times must match their values before exhaustion.
The controller accepts a stop intent without declaring that live VM stopped.
After space is released, the original stop completes; an explicit new attempt
reads both guest-flushed boot markers. The driver must remove both nodes and the outer VM after the test.

The preceding archive's retained test records the original VMM already exited
under the same filesystem pressure. The new test adds a strict survival
assertion, rather than treating eventual recovery as proof of availability.

Evidence is retained under `.artifacts/quiet-supervisor-release/` and
`.artifacts/quiet-supervisor-pressure/`. The release audit checks the actual
archive payload, current source fingerprints, Rust checks, packaged acceptance,
process identities, independent SSH cleanup, and removal of temporary inputs.

## Limits

This removes unnecessary writes for unchanged quiet applications. New output,
readiness transitions, and lifecycle changes still need storage. It does not
promise uninterrupted execution when those writes fail, or guarantee unflushed
guest data survives an abrupt VM failure. Physical disk failure, controller
storage exhaustion, output floods combined with disk pressure, and physical
multi-host qualification remain separate pilot work.

## Build and qualification evidence

The archive SHA-256 is
`abd9ac1a80108019258e6e02ea794cf7ec64bf9f7c09b7d1a149c2e3d184f470`.
The CLI SHA-256 is
`4e0ca5abff0126a4dfed47ee1e35df3d9ed28f12928ac3f14a2412a106c11e02`.
Only `bin/cell` changes from the preceding archive. Database formats remain
controller 35 and worker 22. Only `cell/src/supervisor.rs` changes among the
183 Rust and Cargo build inputs.

The final pressure report requires `--require-vm-survival`. It records zero
available bytes, the original live VMM identity, unchanged status and log
publication metadata, confirmed stop recovery, and both retained boot markers.
All fourteen local and eleven remote process identities end. Independent SSH
readback finds no surviving target fixture processes, directories, service
units, or host shares. The outer VM exits and its disk and SSH key are removed.

The first static build failed on host Btrfs after Rust tests and Clippy passed.
A retry built in owned RAM-backed compiler storage, which was then removed.
Host storage initially also prevented default CLI replacement, Nix fixture
setup, and format checks. Those failures remain in the retained logs. After
the goal resumed, an owned atomic-write probe passed; the default CLI was
replaced with the exact staged build and all 45 pending checks passed. Passing
Rust checks were reused because all build inputs were unchanged.

The final status is `.artifacts/quiet-supervisor-release/qualification.json`.
Run `.artifacts/quiet-supervisor-release/audit.py` to check the package, source
fingerprints, test results, actual ended process identities, and cleanup. See
[local release status](../docs/release-status.md) for the archive selection.
